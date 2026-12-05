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
	"net/http"
	"strings"
	"sync"
	"time"
)

var (
	// ErrQuota means the token plan is too low to spend on a summary.
	ErrQuota = errors.New("compaction skipped: token plan is low")
	// ErrBadRequest means the body could not be parsed as a chat request.
	ErrBadRequest = errors.New("malformed request body")
)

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
		HTTP:  &http.Client{Timeout: 5 * time.Minute},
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
// need it, and the saved tokens matter.
func (c *Client) Summarize(ctx context.Context, text string) (string, error) {
	body, err := json.Marshal(map[string]any{
		"model":      c.Model,
		"max_tokens": 6000,
		"thinking":   map[string]string{"type": "disabled"},
		"messages": []map[string]string{
			{"role": "user", "content": text + "\n\n" + instruction},
		},
	})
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

	var out struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", err
	}
	if len(out.Choices) == 0 {
		return "", fmt.Errorf("summarize: empty response")
	}
	return out.Choices[0].Message.Content, nil
}

// Config tunes the manager.
type Config struct {
	// QuotaFloor is the lowest five-hour percentage worth compacting at.
	QuotaFloor float64
	// MaxInputTokens caps one summarization call; longer text is split.
	MaxInputTokens int
	// KeepRecent is how many trailing messages stay verbatim.
	KeepRecent int
	// CacheSize is how many session summaries are kept before the oldest goes.
	CacheSize int
}

func (c *Config) defaults() {
	if c.QuotaFloor <= 0 {
		c.QuotaFloor = 0.20
	}
	if c.MaxInputTokens <= 0 {
		c.MaxInputTokens = 500_000
	}
	if c.KeepRecent <= 0 {
		c.KeepRecent = 8
	}
	if c.CacheSize <= 0 {
		c.CacheSize = 256
	}
}

// Manager keeps one summary per session move.
//
// The summary covers messages before a fixed cut. Later turns of the same
// session resend the same prefix plus new messages, so the stored summary is
// reused as long as that prefix is unchanged; only a client-side compaction or
// a different conversation replaces it. Entries are evicted oldest-first once
// CacheSize is reached, so memory stays bounded.
type Manager struct {
	cfg    Config
	client *Client

	mu     sync.Mutex
	cached map[string]*entry
	order  *list.List // session ids, most recently used first
}

type entry struct {
	cut    int
	prefix [sha256.Size]byte
	text   string
	elem   *list.Element
}

func NewManager(cfg Config, c *Client) *Manager {
	cfg.defaults()
	return &Manager{
		cfg:    cfg,
		client: c,
		cached: map[string]*entry{},
		order:  list.New(),
	}
}

// Prepare returns the body to send to the account that will serve the request.
// A session that has a cached summary keeps being rewritten on later turns, so
// the old prefix never comes back; a session with no summary is only summarized
// when moved is true, which is what a move off another account means.
func (m *Manager) Prepare(ctx context.Context, session string, body []byte, moved bool) ([]byte, error) {
	p, err := Parse(body)
	if err != nil {
		return nil, err
	}
	if len(p.Messages) <= m.cfg.KeepRecent {
		return body, nil
	}
	if out, ok := m.reuse(session, p); ok {
		return out, nil
	}
	if !moved {
		return body, nil
	}

	cut := p.PlanCut(m.cfg.KeepRecent)
	if cut <= 0 {
		return body, nil
	}

	q, err := m.client.Quota(ctx)
	if err != nil {
		return nil, err
	}
	if float64(q.Percent)/100 < m.cfg.QuotaFloor {
		return nil, ErrQuota
	}

	summary, err := m.summarizeSplit(ctx, p.TextFor(cut))
	if err != nil {
		return nil, err
	}
	out, err := p.Rewrite(summary, cut)
	if err != nil {
		return nil, err
	}
	m.store(session, cut, p.Messages[:cut], summary)
	log.Printf("compact: %s summarized %d messages, %d -> %d bytes", short(session), cut, len(body), len(out))
	return out, nil
}

// reuse returns the stored rewrite when the session's prefix is unchanged.
func (m *Manager) reuse(session string, p *Payload) ([]byte, bool) {
	m.mu.Lock()
	e, ok := m.cached[session]
	if ok {
		m.order.MoveToFront(e.elem)
	}
	m.mu.Unlock()
	if !ok || e.cut <= 0 || e.cut >= len(p.Messages) {
		return nil, false
	}
	if hashMessages(p.Messages[:e.cut]) != e.prefix {
		return nil, false
	}
	out, err := p.Rewrite(e.text, e.cut)
	if err != nil {
		return nil, false
	}
	return out, true
}

func (m *Manager) store(session string, cut int, prefix []json.RawMessage, text string) {
	hash := hashMessages(prefix)

	m.mu.Lock()
	defer m.mu.Unlock()
	if e, ok := m.cached[session]; ok {
		e.cut, e.prefix, e.text = cut, hash, text
		m.order.MoveToFront(e.elem)
		return
	}
	e := &entry{cut: cut, prefix: hash, text: text}
	e.elem = m.order.PushFront(session)
	m.cached[session] = e
	for len(m.cached) > m.cfg.CacheSize {
		oldest := m.order.Back()
		if oldest == nil {
			break
		}
		m.order.Remove(oldest)
		delete(m.cached, oldest.Value.(string))
	}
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
// the text into pieces, then joining the pieces' summaries.
func (m *Manager) summarizeSplit(ctx context.Context, text string) (string, error) {
	if EstimateTokens(text) <= m.cfg.MaxInputTokens {
		return m.client.Summarize(ctx, text)
	}

	parts := splitEven(text, m.cfg.MaxInputTokens)
	out := make([]string, 0, len(parts))
	for i, part := range parts {
		s, err := m.client.Summarize(ctx, fmt.Sprintf("Part %d of %d.\n\n%s", i+1, len(parts), part))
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
