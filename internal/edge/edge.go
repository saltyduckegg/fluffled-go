// Package edge is the local endpoint OpenCode talks to.
//
// It forwards every request to the Go service with this node's own credential
// and with the session id rewritten for that credential. It never buffers a
// streaming response, and it reports each request's usage as it finishes.
package edge

import (
	"bytes"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/lizz/Trinitydeepseek1017/internal/config"
	"github.com/lizz/Trinitydeepseek1017/internal/meter"
	"github.com/lizz/Trinitydeepseek1017/internal/session"
)

const tailLimit = 256 * 1024

type Edge struct {
	cfg    *config.Config
	key    string
	ns     [16]byte
	client *http.Client
	// OnReport is called once per request that reported its usage.
	OnReport func(meter.Report)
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
	tail := &ring{max: tailLimit}
	buf := make([]byte, 32*1024)
	for {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			tail.Write(buf[:n])
			if _, werr := w.Write(buf[:n]); werr != nil {
				break
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
		if rerr != nil {
			break
		}
	}

	if e.OnReport != nil {
		if rep, ok := meter.ParseReport(tail.Bytes()); ok {
			e.OnReport(rep)
			log.Printf("usage allowance=%.8f list=%.8f in=%d out=%d cache=%d", rep.Allowance, rep.ListCost, rep.Input, rep.Output, rep.CacheRead)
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

// ring keeps the last max bytes written to it.
type ring struct {
	buf []byte
	max int
}

func (r *ring) Write(p []byte) {
	r.buf = append(r.buf, p...)
	if len(r.buf) > r.max {
		r.buf = r.buf[len(r.buf)-r.max:]
	}
}

func (r *ring) Bytes() []byte { return r.buf }
