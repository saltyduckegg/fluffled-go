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
)

// Client reads a key's live allowance from the configured usage endpoint.
type Client struct {
	URL        string
	Key        string
	AuthHeader string
	AuthScheme string
	HTTP       *http.Client
}

// New builds a client for usageURL, resolved against base when it is a path.
func New(base, key, usageURL, authHeader, authScheme string) *Client {
	u := usageURL
	if !strings.HasPrefix(u, "http://") && !strings.HasPrefix(u, "https://") {
		u = strings.TrimRight(base, "/") + "/" + strings.TrimLeft(u, "/")
	}
	return &Client{
		URL:        u,
		Key:        key,
		AuthHeader: authHeader,
		AuthScheme: authScheme,
		HTTP:       &http.Client{Timeout: 15 * time.Second},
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
		value := c.Key
		if c.AuthScheme != "" {
			value = c.AuthScheme + " " + c.Key
		}
		req.Header.Set(c.AuthHeader, value)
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
