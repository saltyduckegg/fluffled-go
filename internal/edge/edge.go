// Package edge is the local endpoint OpenCode talks to.
//
// It forwards every request to the Go service with this node's own credential
// and with the session id rewritten for that credential. It never buffers a
// streaming response.
package edge

import (
	"bytes"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/lizz/Trinitydeepseek1017/internal/config"
	"github.com/lizz/Trinitydeepseek1017/internal/session"
)

type Edge struct {
	cfg    *config.Config
	key    string
	ns     [16]byte
	client *http.Client
}

func New(cfg *config.Config, key string) (*Edge, error) {
	ns, err := session.Parse(cfg.SessionNamespace)
	if err != nil {
		return nil, err
	}
	return &Edge{
		cfg: cfg,
		key: key,
		ns:  ns,
		client: &http.Client{
			Transport: &http.Transport{
				Proxy:               http.ProxyFromEnvironment,
				MaxIdleConnsPerHost: 32,
				IdleConnTimeout:     90 * time.Second,
			},
		},
	}, nil
}

func (e *Edge) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/healthz" {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok")
		return
	}

	start := time.Now()
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	if sid := r.Header.Get("X-Opencode-Session"); sid != "" {
		r.Header.Set("X-Opencode-Session", session.For(e.ns, sid, e.cfg.KeyID))
	}
	r.Header.Set("Authorization", "Bearer "+e.key)

	target := strings.TrimRight(e.cfg.Upstream, "/") + e.cfg.PathPrefix + r.URL.Path
	if r.URL.RawQuery != "" {
		target += "?" + r.URL.RawQuery
	}

	req, err := http.NewRequestWithContext(r.Context(), r.Method, target, bytes.NewReader(body))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	copyHeader(req.Header, r.Header)
	req.Header.Del("Host")
	req.Header.Del("Content-Length")

	resp, err := e.client.Do(req)
	if err != nil {
		log.Printf("upstream: %v", err)
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	log.Printf("%s %s -> %d in %s", r.Method, r.URL.Path, resp.StatusCode, time.Since(start).Round(time.Millisecond))

	copyHeader(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)

	flusher, _ := w.(http.Flusher)
	buf := make([]byte, 32*1024)
	for {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			if _, werr := w.Write(buf[:n]); werr != nil {
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
		if rerr != nil {
			return
		}
	}
}

func copyHeader(dst, src http.Header) {
	for k, vv := range src {
		for _, v := range vv {
			dst.Add(k, v)
		}
	}
}
