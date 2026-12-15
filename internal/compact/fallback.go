package compact

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/netdial"
)

// Fallback summarises through this hub's own Go account when every configured
// provider has failed. It uses the hub provider's base URL, path prefix, auth
// header/scheme and extra headers, but never the MiniMax-specific thinking
// field: the Go endpoint is not promised to accept it.
type Fallback struct {
	Base         string
	PathPrefix   string
	Model        string
	AuthHeader   string
	AuthValue    string
	ExtraHeaders map[string]string
	// SessionHeader is the Go provider's routing header. OpenCode Go rejects a
	// request without a session id, so the fallback supplies its own ephemeral
	// id, just as provider probes do.
	SessionHeader string
	sessionValue  string
	// MaxInputTokens caps one fallback call; longer text is split.
	MaxInputTokens int
	HTTP           *http.Client
}

// defaultGoFallbackModel is the model the hub's own OpenCode Go account serves
// when go_fallback names none. It matches config.DefaultGoFallbackModel; compact
// does not import config, so the two constants are kept in step by hand.
const defaultGoFallbackModel = "deepseek-v4.1-flash"

// NewFallback builds the last-resort summariser. An empty model defaults to
// deepseek-v4.1-flash and a non-positive input limit defaults to 500000. A
// non-empty sessionHeader gets one ephemeral session id reused for every
// fallback call, so split summaries stay on the same route.
func NewFallback(base, pathPrefix, model, authHeader, authValue, sessionHeader string, extraHeaders map[string]string, maxInput int) *Fallback {
	if model == "" {
		model = defaultGoFallbackModel
	}
	if maxInput <= 0 {
		maxInput = defaultMaxInputTokens
	}
	headers := make(map[string]string, len(extraHeaders))
	for k, v := range extraHeaders {
		headers[k] = v
	}
	sessionValue := ""
	if sessionHeader != "" {
		sessionValue = ephemeralCompactSession()
	}
	return &Fallback{
		Base:           strings.TrimRight(base, "/"),
		PathPrefix:     strings.TrimRight(pathPrefix, "/"),
		Model:          model,
		AuthHeader:     authHeader,
		AuthValue:      authValue,
		ExtraHeaders:   headers,
		SessionHeader:  sessionHeader,
		sessionValue:   sessionValue,
		MaxInputTokens: maxInput,
		HTTP:           &http.Client{Timeout: 5 * time.Minute, Transport: netdial.Transport(http.ProxyFromEnvironment)},
	}
}

func ephemeralCompactSession() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err == nil {
		return "fluffle-compact-" + hex.EncodeToString(b[:])
	}
	return fmt.Sprintf("fluffle-compact-%d", time.Now().UnixNano())
}

// Summarize sends one OpenAI-compatible chat request to the hub's Go upstream.
func (f *Fallback) Summarize(ctx context.Context, text string) (string, error) {
	body, err := json.Marshal(map[string]any{
		"model":      f.Model,
		"max_tokens": 6000,
		"messages": []map[string]string{
			{"role": "user", "content": text + "\n\n" + instruction},
		},
	})
	if err != nil {
		return "", err
	}

	// The hub provider's path_prefix precedes the client's API path, and the
	// OpenAI-compatible client path is /v1/chat/completions. The edge joins the
	// same three parts (base + path_prefix + request path), so the fallback
	// must keep the /v1 segment to reach the same endpoint.
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, f.Base+f.PathPrefix+"/v1/chat/completions", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	if f.AuthHeader != "" {
		req.Header.Set(f.AuthHeader, f.AuthValue)
	}
	for k, v := range f.ExtraHeaders {
		req.Header.Set(k, v)
	}
	if f.SessionHeader != "" && f.sessionValue != "" {
		req.Header.Set(f.SessionHeader, f.sessionValue)
	}

	resp, err := f.HTTP.Do(req)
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
