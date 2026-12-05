// Command probe is the M0 traffic probe.
//
// It sits between an OpenAI-compatible client and its upstream, forwards every
// request unchanged, and records two things we need before building the router:
//
//  1. the exact request headers the client sends, and
//  2. where the per-request allowance shows up in the streamed response.
//
// It is a development tool. It logs request bodies' size but never their
// contents, and it masks credentials.
package main

import (
	"bytes"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"regexp"
	"strings"
	"time"
)

var (
	addr     = flag.String("addr", "127.0.0.1:8787", "listen address for the local client")
	upstream = flag.String("upstream", "", "upstream base URL (required)")
	tailMax  = flag.Int("tail", 256*1024, "how many bytes of the response tail to keep")
)

var client = &http.Client{
	Transport: &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		MaxIdleConnsPerHost: 16,
		IdleConnTimeout:     90 * time.Second,
	},
}

func main() {
	flag.Parse()
	log.SetFlags(log.Ltime | log.Lmicroseconds)
	if *upstream == "" {
		log.Fatal("-upstream is required")
	}
	log.Printf("probe %s -> %s", *addr, *upstream)
	http.HandleFunc("/", handle)
	log.Fatal(http.ListenAndServe(*addr, nil))
}

func handle(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	log.Printf("=== %s %s body=%dB", r.Method, r.URL.RequestURI(), len(body))
	logHeaders("req", r.Header)

	target := strings.TrimRight(*upstream, "/") + r.URL.RequestURI()
	req, err := http.NewRequestWithContext(r.Context(), r.Method, target, bytes.NewReader(body))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	copyHeader(req.Header, r.Header)
	req.Header.Del("Host")

	resp, err := client.Do(req)
	if err != nil {
		log.Printf("upstream error: %v", err)
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	log.Printf("<- %d %s", resp.StatusCode, resp.Header.Get("Content-Type"))
	logHeaders("resp", resp.Header)

	for k, vv := range resp.Header {
		for _, v := range vv {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)

	tail := newTail(*tailMax)
	flusher, _ := w.(http.Flusher)
	buf := make([]byte, 32*1024)
	var total int64
	for {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			total += int64(n)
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
	report(tail.Bytes(), total, time.Since(start))
}

func copyHeader(dst, src http.Header) {
	for k, vv := range src {
		for _, v := range vv {
			dst.Add(k, v)
		}
	}
}

var secretHeader = regexp.MustCompile(`(?i)^(authorization|x-api-key|cookie)$`)

func logHeaders(kind string, h http.Header) {
	for k, vv := range h {
		for _, v := range vv {
			if secretHeader.MatchString(k) {
				v = mask(v)
			}
			log.Printf("  %s %s: %s", kind, k, v)
		}
	}
}

func mask(v string) string {
	if len(v) <= 12 {
		return "***"
	}
	return v[:8] + "…" + v[len(v)-4:]
}

var interesting = regexp.MustCompile(`"(allowance|usage|cost|prompt_tokens|completion_tokens|total_tokens)"`)

func report(tail []byte, total int64, d time.Duration) {
	log.Printf("--- end %dB in %s", total, d)

	// The last chunk of an SSE stream is where a trailing usage object lands.
	raw := string(tail)
	if len(raw) > 1500 {
		raw = raw[len(raw)-1500:]
	}
	log.Printf("TAIL-RAW %q", raw)

	seen := map[string]bool{}
	for _, line := range strings.Split(string(tail), "\n") {
		line = strings.TrimSpace(line)
		if !interesting.MatchString(line) || seen[line] {
			continue
		}
		seen[line] = true
		if len(line) > 800 {
			line = line[:800] + "…"
		}
		fmt.Printf("TAIL-HIT %s\n", line)
	}
}

type tail struct {
	buf []byte
	max int
}

func newTail(max int) *tail { return &tail{max: max} }

func (t *tail) Write(p []byte) {
	t.buf = append(t.buf, p...)
	if len(t.buf) > t.max {
		t.buf = t.buf[len(t.buf)-t.max:]
	}
}

func (t *tail) Bytes() []byte { return t.buf }
