// Package compact rewrites a conversation into a summary plus its recent turns.
//
// It exists so that a session that outgrows one Go key never reaches the next
// key as the same long prefix: the key sees a summary, not the original. The
// summary is produced once and reused, so later turns cost nothing extra.
package compact

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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

// Client talks to a MiniMax-compatible endpoint.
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
}

// Manager knows which account has been serving each session.
type Manager struct {
	cfg    Config
	client *Client

	mu     sync.Mutex
	owners map[string]string // session id -> account that serves it
}

func NewManager(cfg Config, c *Client) *Manager {
	cfg.defaults()
	return &Manager{cfg: cfg, client: c, owners: map[string]string{}}
}

// Owner reports the account last seen serving a session, if any.
func (m *Manager) Owner(session string) (string, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	account, ok := m.owners[session]
	return account, ok
}

func (m *Manager) setOwner(session, account string) {
	m.mu.Lock()
	m.owners[session] = account
	m.mu.Unlock()
}

// Prepare returns the body to send to the given account. A session keeps its
// full prefix on the account that has been serving it; only a session moving to
// a different account is summarized, and only then does MiniMax get called.
func (m *Manager) Prepare(ctx context.Context, session, account string, body []byte) ([]byte, error) {
	p, err := Parse(body)
	if err != nil {
		return nil, err
	}

	owner, seen := m.Owner(session)
	if !seen {
		m.setOwner(session, account)
		return body, nil
	}
	if owner == account {
		return body, nil
	}
	if len(p.Messages) <= m.cfg.KeepRecent {
		m.setOwner(session, account)
		return body, nil
	}

	q, err := m.client.Quota(ctx)
	if err != nil {
		return nil, err
	}
	if float64(q.Percent)/100 < m.cfg.QuotaFloor {
		return nil, ErrQuota
	}

	cut := p.PlanCut(m.cfg.KeepRecent)
	if cut <= 0 {
		m.setOwner(session, account)
		return body, nil
	}

	summary, err := m.summarizeSplit(ctx, p.TextFor(cut))
	if err != nil {
		return nil, err
	}

	m.setOwner(session, account)
	return p.Rewrite(summary, cut)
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
