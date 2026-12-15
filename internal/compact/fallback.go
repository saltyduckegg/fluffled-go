package compact

import (
	"bytes"
	"context"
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
	// MaxInputTokens caps one fallback call; longer text is split.
	MaxInputTokens int
	HTTP           *http.Client
}

// defaultGoFallbackModel is the model the hub's own OpenCode Go account serves
// when go_fallback names none. It matches config.DefaultGoFallbackModel; compact
// does not import config, so the two constants are kept in step by hand.
const defaultGoFallbackModel = "deepseek-v4.1-flash"

// NewFallback builds the last-resort summariser. An empty model defaults to
// deepseek-v4.1-flash and a non-positive input limit defaults to 500000.
func NewFallback(base, pathPrefix, model, authHeader, authValue string, extraHeaders map[string]string, maxInput int) *Fallback {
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
	return &Fallback{
		Base:           strings.TrimRight(base, "/"),
		PathPrefix:     strings.TrimRight(pathPrefix, "/"),
		Model:          model,
		AuthHeader:     authHeader,
		AuthValue:      authValue,
		ExtraHeaders:   headers,
		MaxInputTokens: maxInput,
		HTTP:           &http.Client{Timeout: 5 * time.Minute, Transport: netdial.Transport(http.ProxyFromEnvironment)},
	}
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
