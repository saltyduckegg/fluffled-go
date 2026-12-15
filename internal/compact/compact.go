// Package compact rewrites a conversation into a summary plus its recent turns.
//
// It exists so that a session that outgrows one upstream key never reaches the
// next key as the same long prefix: the key sees a summary, not the original.
// The summary is produced once and reused, so later turns cost nothing extra.
package compact

import (
	"bytes"
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/netdial"
)

var (
	// ErrQuota means the token plan is too low to spend on a summary. It is
	// kept for compatibility; the chain now reports ErrUnavailable when every
	// provider and the fallback have failed.
	ErrQuota = errors.New("compaction skipped: token plan is low")
	// ErrUnavailable means no provider in the chain and no fallback produced a
	// summary. A moved request must be refused rather than forwarded whole.
	ErrUnavailable = errors.New("compaction unavailable")
	// ErrBadRequest means the body could not be parsed as a chat request.
	ErrBadRequest = errors.New("malformed request body")
	// ErrNothingToSummarize means a moved conversation is short enough that the
	// whole body is the verbatim tail a move forwards raw: there is no older
	// prefix to hide, so no summary is needed. A caller may forward the body
	// unchanged; refusing it would pin a conversation a client-side compaction
	// has just shortened.
	ErrNothingToSummarize = errors.New("nothing to summarize")
)

const defaultMaxInputTokens = 500_000

const instruction = `Compress the conversation above into a handoff brief for a coding agent that will continue the work.
Keep, and do not omit:
- the user's goal and every constraint they stated
- every file path touched and why
- decisions made, and the reason for each
- what was verified and how
- what is still open
Drop greetings, repeated tool output and superseded plans.
Write terse markdown.`

// Client talks to an OpenAI-compatible summariser endpoint.
type Client struct {
	Base  string
	Key   string
	Model string
	HTTP  *http.Client
}

func NewClient(base, key, model string) *Client {
	return &Client{
		Base:  strings.TrimRight(base, "/"),
		Key:   key,
		Model: model,
		HTTP:  &http.Client{Timeout: 5 * time.Minute, Transport: netdial.Transport(http.ProxyFromEnvironment)},
	}
}

// Quota is the share of the five-hour window still available, in percent.
type Quota struct {
	Percent int
	Weekly  int
}

func (c *Client) Quota(ctx context.Context) (Quota, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.Base+"/token_plan/remains", nil)
	if err != nil {
		return Quota{}, err
	}
	req.Header.Set("Authorization", "Bearer "+c.Key)

	resp, err := c.HTTP.Do(req)
	if err != nil {
		return Quota{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return Quota{}, fmt.Errorf("quota: %d", resp.StatusCode)
	}

	var payload struct {
		Models []struct {
			Name    string `json:"model_name"`
			Percent int    `json:"current_interval_remaining_percent"`
			Weekly  int    `json:"current_weekly_remaining_percent"`
		} `json:"model_remains"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return Quota{}, err
	}
	for _, m := range payload.Models {
		if m.Name == "general" {
			return Quota{Percent: m.Percent, Weekly: m.Weekly}, nil
		}
	}
	return Quota{}, fmt.Errorf("quota: no general bucket")
}

// Summarize turns text into a brief. Thinking is disabled: a summary does not
// need it, and the saved tokens matter. The MiniMax-specific thinking field is
// sent only for the M3 models whose request contract defines it; the DeepSeek
// models served by MiniMax and OpenDesign do not receive a vendor field they do
// not document.
func (c *Client) Summarize(ctx context.Context, text string) (string, error) {
	payload := map[string]any{
		"model":      c.Model,
		"max_tokens": 6000,
		"messages": []map[string]string{
			{"role": "user", "content": text + "\n\n" + instruction},
		},
	}
	if needsThinkingField(c.Model) {
		payload["thinking"] = map[string]string{"type": thinkingMode(c.Model)}
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.Base+"/chat/completions", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "Bearer "+c.Key)
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.HTTP.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return "", fmt.Errorf("summarize: %d %s", resp.StatusCode, string(msg))
	}
	return readSummary(resp)
}

// readSummary parses an OpenAI-compatible chat response, preferring content
// and falling back to reasoning_content. Both the MiniMax-shaped client and the
// hub's Go fallback use it.
func readSummary(resp *http.Response) (string, error) {
	var out struct {
		Choices []struct {
			FinishReason string `json:"finish_reason"`
			Message      struct {
				Content          string `json:"content"`
				ReasoningContent string `json:"reasoning_content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", err
	}
	if len(out.Choices) == 0 {
		return "", fmt.Errorf("summarize: empty response")
	}
	msg := out.Choices[0].Message
	if strings.TrimSpace(msg.Content) != "" {
		return msg.Content, nil
	}
	// Adaptive-thinking models can put the whole answer in reasoning_content.
	if strings.TrimSpace(msg.ReasoningContent) != "" {
		return msg.ReasoningContent, nil
	}
	return "", fmt.Errorf("summarize: empty content (finish_reason %q)", out.Choices[0].FinishReason)
}

// Config tunes the manager. Provider limits and quota floors live on each
// Provider, so two providers can be tuned independently.
type Config struct {
	// KeepRecent is how many trailing messages stay verbatim.
	KeepRecent int
	// CacheSize is how many conversation summaries are kept before the oldest goes.
	CacheSize int
}

func (c *Config) defaults() {
	if c.KeepRecent <= 0 {
		c.KeepRecent = 8
	}
	if c.CacheSize <= 0 {
		c.CacheSize = 256
	}
}

// Provider is one summariser in the ordered chain. QuotaFloor 0 skips the
// quota probe; MaxInputTokens <= 0 defaults to 500000.
type Provider struct {
	Name           string
	Client         *Client
	QuotaFloor     float64
	MaxInputTokens int
}

// Status is the last chain outcome, exposed through /status. It changes only
// when the chain runs, never on cache reuse or an unmoved request.
type Status struct {
	LastProvider string
	Fallback     bool
	LastError    string
	LastAt       time.Time
}

// Manager keeps summaries per conversation.
//
// OpenCode sends one affinity id for a session and all its subagents, so a
// cache keyed by that id would be overwritten every time a subagent ran and
// would never be reused. The manager keys on the conversation instead, keeps a
// few prefixes per conversation (a client compaction changes the prefix), and
// serializes summaries for one conversation so concurrent turns do not pay for
// the same summary twice. Entries are evicted oldest-first once CacheSize
// conversations are stored, so memory stays bounded.
//
// Summaries come from the first provider in Providers whose quota allows it
// and whose call succeeds, then from Fallback, then nowhere: Prepare returns
// ErrUnavailable so the hub refuses a moved request instead of forwarding the
// original prefix. A moved body with no prefix before KeepRecent is not a
// failure: Prepare returns ErrNothingToSummarize and the caller forwards it.
type Manager struct {
	cfg       Config
	providers []Provider
	fallback  *Fallback

	// secrets and bases are redacted from status and logs.
	secrets []string
	bases   []string

	mu     sync.Mutex
	cached map[string]*bucket
	order  *list.List // conversation ids, most recently used first
	locks  map[string]*keyLock
	status Status // guarded by mu
}

// maxPrefixesPerConversation bounds the prefixes kept for one conversation:
// the current one plus a few recent client compactions.
const maxPrefixesPerConversation = 4

type entry struct {
	cut    int
	prefix [sha256.Size]byte
	text   string
}

type bucket struct {
	entries []*entry
	elem    *list.Element
}

// keyLock serializes the summary work of one conversation.
type keyLock struct {
	ch   chan struct{}
	refs int
}

func NewManager(cfg Config, providers []Provider, fallback *Fallback) *Manager {
	cfg.defaults()
	m := &Manager{
		cfg:       cfg,
		providers: make([]Provider, len(providers)),
		fallback:  fallback,
		cached:    map[string]*bucket{},
		order:     list.New(),
		locks:     map[string]*keyLock{},
	}
	copy(m.providers, providers)
	for i := range m.providers {
		p := &m.providers[i]
		if p.MaxInputTokens <= 0 {
			p.MaxInputTokens = defaultMaxInputTokens
		}
		if p.Client != nil {
			if p.Client.Key != "" {
				m.secrets = append(m.secrets, p.Client.Key)
			}
			if p.Client.Base != "" {
				m.bases = append(m.bases, p.Client.Base)
			}
		}
	}
	if fallback != nil {
		if fallback.MaxInputTokens <= 0 {
			fallback.MaxInputTokens = defaultMaxInputTokens
		}
		if fallback.AuthValue != "" {
			m.secrets = append(m.secrets, fallback.AuthValue)
		}
		if fallback.Base != "" {
			m.bases = append(m.bases, fallback.Base)
		}
	}
	return m
}

// Status returns the last chain outcome.
func (m *Manager) Status() Status {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.status
}

// setStatus records a chain outcome.
func (m *Manager) setStatus(provider string, fallback bool, lastError string, at time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.status = Status{
		LastProvider: provider,
		Fallback:     fallback,
		LastError:    m.sanitize(lastError),
		LastAt:       at,
	}
}

// sanitize redacts every configured key and provider base, then bounds the
// length so a status line cannot grow without limit.
func (m *Manager) sanitize(s string) string {
	for _, secret := range m.secrets {
		s = strings.ReplaceAll(s, secret, "[redacted]")
	}
	for _, base := range m.bases {
		s = strings.ReplaceAll(s, base, "[redacted]")
	}
	const limit = 200
	if len(s) > limit {
		s = s[:limit]
	}
	return s
}

// fallbackLabel names what the chain tries after provider i: the next
// configured provider, the Go fallback, or nothing left.
func (m *Manager) fallbackLabel(i int) string {
	if i+1 < len(m.providers) {
		return m.providers[i+1].Name
	}
	if m.fallback != nil {
		return "go:" + m.fallback.Model
	}
	return "no provider or fallback left"
}

// failureClass turns a provider error into the short category status and logs
// carry. The raw error can contain a URL or response body, so it never leaves
// this function unclassified.
func failureClass(err error) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return "timeout"
	}
	msg := err.Error()
	if rest, ok := strings.CutPrefix(msg, "summarize: "); ok {
		code, _, _ := strings.Cut(rest, " ")
		if _, parseErr := strconv.Atoi(code); parseErr == nil {
			return "http " + code
		}
		switch {
		case strings.HasPrefix(rest, "empty content"):
			return "empty content"
		case strings.HasPrefix(rest, "empty response"):
			return "empty response"
		}
		return "failed"
	}
	var syn *json.SyntaxError
	if errors.As(err, &syn) {
		return "malformed response"
	}
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return "malformed response"
	}
	return "unavailable"
}

// needsThinkingField reports whether the model is a MiniMax M3 model whose
// request contract defines the thinking field. Other summariser models (the
// DeepSeek ones MiniMax and OpenDesign serve) get no vendor-specific field.
func needsThinkingField(model string) bool {
	lower := strings.ToLower(model)
	return strings.Contains(lower, "minimax") || strings.Contains(lower, "m3")
}

// thinkingMode returns the value the configured model accepts. MiniMax-M3
// rejects thinking.type=disabled on M3.1-Flash, which requires adaptive
// thinking; M3 itself must stay disabled, or its reasoning is written into the
// summary content as a <think> block.
func thinkingMode(model string) string {
	if strings.Contains(strings.ToLower(model), "m3.1") {
		return "adaptive"
	}
	return "disabled"
}

// Prepare returns the body to send to the account that will serve the request.
// A conversation that has a cached summary keeps being rewritten on later
// turns, so the old prefix never comes back; a conversation with no summary is
// only summarized when moved is true, which is what a move off another account
// means.
//
// A moved conversation whose whole body is already the verbatim tail (nothing
// before KeepRecent to replace) returns ErrNothingToSummarize: no earlier
// prefix exists to hide, so the caller forwards the body as it is. Every other
// failure to summarize stays ErrUnavailable.
func (m *Manager) Prepare(ctx context.Context, conversation string, body []byte, moved bool) ([]byte, error) {
	p, err := Parse(body)
	if err != nil {
		return nil, err
	}
	// Reuse first: a summary already on record covers the body's own prefix, so
	// it is applied even when the body is short (a client can retry an older,
	// shorter prefix) and no raw prefix is sent to the new account.
	if out, ok := m.reuse(conversation, p); ok {
		log.Printf("compact: %s reused summary, %d -> %d bytes", short(conversation), len(body), len(out))
		return out, nil
	}
	if len(p.Messages) <= m.cfg.KeepRecent {
		if moved {
			return nil, ErrNothingToSummarize
		}
		return body, nil
	}
	if !moved {
		return body, nil
	}

	cut := p.PlanCut(m.cfg.KeepRecent)
	if cut <= 0 {
		return nil, ErrNothingToSummarize
	}

	unlock, err := m.lockConversation(ctx, conversation)
	if err != nil {
		return nil, err
	}
	defer unlock()

	// Another turn may have summarized the same prefix while this one waited.
	if out, ok := m.reuse(conversation, p); ok {
		log.Printf("compact: %s reused summary after waiting, %d -> %d bytes", short(conversation), len(body), len(out))
		return out, nil
	}

	text := p.TextFor(cut)
	last := ""
	for i, prov := range m.providers {
		next := m.fallbackLabel(i)
		if prov.Client == nil {
			last = prov.Name + ": unavailable"
			log.Printf("WARN compact: %s unavailable: no client; falling back to %s", prov.Name, next)
			continue
		}
		if prov.QuotaFloor > 0 {
			qctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			q, err := prov.Client.Quota(qctx)
			cancel()
			if err != nil {
				last = prov.Name + ": unavailable"
				log.Printf("WARN compact: %s unavailable: %s; falling back to %s", prov.Name, failureClass(err), next)
				continue
			}
			if float64(q.Percent)/100 < prov.QuotaFloor {
				last = fmt.Sprintf("%s quota %d%% below %.0f%%", prov.Name, q.Percent, prov.QuotaFloor*100)
				log.Printf("WARN compact: %s; falling back to %s", last, next)
				continue
			}
		}
		summary, err := summarizeSplit(ctx, text, prov.MaxInputTokens, prov.Client.Summarize)
		if err != nil {
			last = prov.Name + ": " + failureClass(err)
			log.Printf("WARN compact: %s failed: %s; falling back to %s", prov.Name, failureClass(err), next)
			continue
		}
		out, err := p.Rewrite(summary, cut)
		if err != nil {
			return nil, err
		}
		m.store(conversation, cut, p.Messages[:cut], summary)
		m.setStatus(prov.Name, false, "", time.Now())
		log.Printf("compact: %s summarized %d messages via %s, %d -> %d bytes", short(conversation), cut, prov.Name, len(body), len(out))
		return out, nil
	}

	if m.fallback != nil {
		summary, err := summarizeSplit(ctx, text, m.fallback.MaxInputTokens, m.fallback.Summarize)
		if err == nil {
			out, err := p.Rewrite(summary, cut)
			if err != nil {
				return nil, err
			}
			m.store(conversation, cut, p.Messages[:cut], summary)
			m.setStatus("go:"+m.fallback.Model, true, "", time.Now())
			log.Printf("WARN compact: all providers failed; used Go fallback %s; the original conversation was sent to this hub's Go account", m.fallback.Model)
			return out, nil
		}
		last = "go:" + m.fallback.Model + ": " + failureClass(err)
	}

	if last == "" {
		last = "no provider or fallback available"
	}
	last = m.sanitize(last)
	m.setStatus("", false, last, time.Now())
	log.Printf("WARN compact: no provider or fallback available; refusing the original (503)")
	return nil, fmt.Errorf("%w: %s", ErrUnavailable, last)
}

// reuse returns the stored rewrite when one of the conversation's known
// prefixes is unchanged.
func (m *Manager) reuse(conversation string, p *Payload) ([]byte, bool) {
	m.mu.Lock()
	b := m.cached[conversation]
	var entries []*entry
	if b != nil {
		entries = append(entries, b.entries...)
		m.order.MoveToFront(b.elem)
	}
	m.mu.Unlock()

	for _, e := range entries {
		if e.cut <= 0 || e.cut >= len(p.Messages) {
			continue
		}
		if hashMessages(p.Messages[:e.cut]) != e.prefix {
			continue
		}
		out, err := p.Rewrite(e.text, e.cut)
		if err != nil {
			continue
		}
		return out, true
	}
	return nil, false
}

func (m *Manager) store(conversation string, cut int, prefix []json.RawMessage, text string) {
	hash := hashMessages(prefix)

	m.mu.Lock()
	defer m.mu.Unlock()
	b := m.cached[conversation]
	if b == nil {
		b = &bucket{}
		b.elem = m.order.PushFront(conversation)
		m.cached[conversation] = b
	} else {
		m.order.MoveToFront(b.elem)
	}
	for i, e := range b.entries {
		if e.cut == cut && e.prefix == hash {
			// Replace the entry rather than mutate it: a concurrent reuse may
			// still hold the old pointer.
			b.entries[i] = &entry{cut: cut, prefix: hash, text: text}
			return
		}
	}
	b.entries = append([]*entry{{cut: cut, prefix: hash, text: text}}, b.entries...)
	if len(b.entries) > maxPrefixesPerConversation {
		b.entries = b.entries[:maxPrefixesPerConversation]
	}
	for len(m.cached) > m.cfg.CacheSize {
		oldest := m.order.Back()
		if oldest == nil {
			break
		}
		m.order.Remove(oldest)
		delete(m.cached, oldest.Value.(string))
	}
}

// lockConversation serializes summary work for one conversation; the last user
// removes the lock so the map stays bounded. Waiting respects ctx, so a client
// that disconnects does not hold a handler behind a slow summary.
func (m *Manager) lockConversation(ctx context.Context, conversation string) (func(), error) {
	m.mu.Lock()
	l := m.locks[conversation]
	if l == nil {
		l = &keyLock{ch: make(chan struct{}, 1)}
		m.locks[conversation] = l
	}
	l.refs++
	m.mu.Unlock()

	select {
	case l.ch <- struct{}{}:
	case <-ctx.Done():
		m.mu.Lock()
		l.refs--
		if l.refs == 0 {
			delete(m.locks, conversation)
		}
		m.mu.Unlock()
		return nil, ctx.Err()
	}
	return func() {
		<-l.ch
		m.mu.Lock()
		l.refs--
		if l.refs == 0 {
			delete(m.locks, conversation)
		}
		m.mu.Unlock()
	}, nil
}

// hashMessages fingerprints a message prefix, so a rewritten body and the one
// it came from are told apart without keeping the original.
func hashMessages(msgs []json.RawMessage) [sha256.Size]byte {
	h := sha256.New()
	var n [8]byte
	for _, msg := range msgs {
		binary.BigEndian.PutUint64(n[:], uint64(len(msg)))
		h.Write(n[:])
		h.Write(msg)
	}
	var out [sha256.Size]byte
	copy(out[:], h.Sum(nil))
	return out
}

func short(s string) string {
	if len(s) <= 8 {
		return s
	}
	return s[:8]
}

// summarizeSplit keeps each call under the long-context surcharge by cutting
// the text into pieces, then joining the pieces' summaries. maxInput comes from
// the provider (or fallback), so providers can be tuned independently.
func summarizeSplit(ctx context.Context, text string, maxInput int, call func(context.Context, string) (string, error)) (string, error) {
	if maxInput <= 0 {
		maxInput = defaultMaxInputTokens
	}
	if EstimateTokens(text) <= maxInput {
		return call(ctx, text)
	}

	parts := splitEven(text, maxInput)
	out := make([]string, 0, len(parts))
	for i, part := range parts {
		s, err := call(ctx, fmt.Sprintf("Part %d of %d.\n\n%s", i+1, len(parts), part))
		if err != nil {
			return "", err
		}
		out = append(out, s)
	}
	return strings.Join(out, "\n\n"), nil
}

// EstimateTokens is the usual characters-over-four approximation.
func EstimateTokens(s string) int { return len(s) / 4 }

func splitEven(s string, maxTokens int) []string {
	maxChars := maxTokens * 4
	if len(s) <= maxChars {
		return []string{s}
	}
	n := (len(s) + maxChars - 1) / maxChars
	size := (len(s) + n - 1) / n
	var out []string
	for i := 0; i < len(s); i += size {
		end := i + size
		if end > len(s) {
			end = len(s)
		}
		out = append(out, s[i:end])
	}
	return out
}
