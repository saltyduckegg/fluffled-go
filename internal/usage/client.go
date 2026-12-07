package usage

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/meter"
	"github.com/saltyduckegg/fluffled-go/internal/netdial"
)

// Client reads a key's live allowance from the configured usage endpoint.
type Client struct {
	URL          string
	AuthHeader   string
	AuthValue    string
	ExtraHeaders map[string]string
	HTTP         *http.Client
}

// New builds a client for an already-resolved usage endpoint.
func New(endpoint, authHeader, authValue string, extraHeaders map[string]string) *Client {
	return &Client{
		URL:          endpoint,
		AuthHeader:   authHeader,
		AuthValue:    authValue,
		ExtraHeaders: extraHeaders,
		HTTP:         &http.Client{Timeout: 15 * time.Second, Transport: netdial.Transport(http.ProxyFromEnvironment)},
	}
}

type payload struct {
	Usage struct {
		Rolling meter.Window `json:"rolling"`
		Weekly  meter.Window `json:"weekly"`
		Monthly meter.Window `json:"monthly"`
	} `json:"usage"`
}

// Fetch asks the upstream how much of each window is used.
func (c *Client) Fetch(ctx context.Context) (meter.Snapshot, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.URL, nil)
	if err != nil {
		return meter.Snapshot{}, err
	}
	if c.AuthHeader != "" {
		req.Header.Set(c.AuthHeader, c.AuthValue)
	}
	for k, v := range c.ExtraHeaders {
		req.Header.Set(k, v)
	}

	resp, err := c.HTTP.Do(req)
	if err != nil {
		return meter.Snapshot{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return meter.Snapshot{}, fmt.Errorf("usage: %d %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var p payload
	if err := json.NewDecoder(resp.Body).Decode(&p); err != nil {
		return meter.Snapshot{}, fmt.Errorf("usage: decode: %w", err)
	}
	return meter.Snapshot{
		Rolling:   p.Usage.Rolling,
		Weekly:    p.Usage.Weekly,
		Monthly:   p.Usage.Monthly,
		FetchedAt: time.Now(),
	}, nil
}
