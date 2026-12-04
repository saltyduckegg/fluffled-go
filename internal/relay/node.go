package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"

	"github.com/lizz/Trinitydeepseek1017/internal/tlsutil"
	"github.com/lizz/Trinitydeepseek1017/internal/tunnel"
)

// Join dials the hub, introduces this node, and returns the live session.
func Join(ctx context.Context, addr, fingerprint, id, token string) (*tunnel.Session, error) {
	sess, err := tunnel.Dial(ctx, addr, tlsutil.ClientConfig(fingerprint))
	if err != nil {
		return nil, err
	}

	body, _ := json.Marshal(map[string]string{"id": id, "token": token})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://hub/hello", bytes.NewReader(body))
	if err != nil {
		_ = sess.Close()
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := sess.Transport().RoundTrip(req)
	if err != nil {
		_ = sess.Close()
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		_ = sess.Close()
		return nil, fmt.Errorf("hub refused hello: %d %s", resp.StatusCode, string(msg))
	}
	return sess, nil
}
