package usage

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/lizz/Trinitydeepseek1017/internal/meter"
)

// Client reads a key's live allowance from the Go usage endpoint.
type Client struct {
	Base string
	Key  string
	HTTP *http.Client
}

func New(base, key string) *Client {
	return &Client{
		Base: strings.TrimRight(base, "/"),
		Key:  key,
		HTTP: &http.Client{Timeout: 15 * time.Second},
	}
}

type payload struct {
	Usage struct {
		Rolling meter.Window `json:"rolling"`
		Weekly  meter.Window `json:"weekly"`
		Monthly meter.Window `json:"monthly"`
	} `json:"usage"`
}

// Fetch asks the Go service how much of each window is used.
func (c *Client) Fetch(ctx context.Context) (meter.Snapshot, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.Base+"/inference/go/v1/usage", nil)
	if err != nil {
		return meter.Snapshot{}, err
	}
	req.Header.Set("Authorization", "Bearer "+c.Key)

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
