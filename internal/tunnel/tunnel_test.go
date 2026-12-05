package tunnel

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

// TestStreamsWithoutBuffering proves the hub can read the first chunk of an SSE
// response before the node has produced the second one. A buffering relay would
// deadlock here, because the handler waits for the test to release it.
func TestStreamsWithoutBuffering(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	release := make(chan struct{})
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		fl, _ := w.(http.Flusher)
		_, _ = io.WriteString(w, "data: first\n\n")
		fl.Flush()
		<-release
		_, _ = io.WriteString(w, "data: second\n\n")
		fl.Flush()
	})

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		s, err := Wrap(conn)
		if err != nil {
			return
		}
		_ = s.Serve(h)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	sess, err := Dial(ctx, ln.Addr().String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	client := &http.Client{Transport: sess.Transport()}
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://node/v1/chat/completions", nil)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	br := bufio.NewReader(resp.Body)
	line, err := br.ReadString('\n')
	if err != nil {
		t.Fatalf("first line: %v", err)
	}
	if strings.TrimSpace(line) != "data: first" {
		t.Fatalf("first line = %q", line)
	}

	close(release)

	rest, err := io.ReadAll(br)
	if err != nil {
		t.Fatalf("rest: %v", err)
	}
	if !strings.Contains(string(rest), "data: second") {
		t.Fatalf("rest = %q", rest)
	}
}

// TestServeMarksRequestsRelayed checks that a request arriving over a tunnel is
// marked, so the edge can tell it from a local client request without a header.
func TestServeMarksRequestsRelayed(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	got := make(chan bool, 1)
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got <- Relayed(r.Context())
		w.WriteHeader(http.StatusOK)
	})

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		s, err := Wrap(conn)
		if err != nil {
			return
		}
		_ = s.Serve(h)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	sess, err := Dial(ctx, ln.Addr().String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	client := &http.Client{Transport: sess.Transport()}
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://node/status", nil)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()

	select {
	case v := <-got:
		if !v {
			t.Fatal("tunnel request was not marked relayed")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("request never reached the node")
	}
}

// TestRequestReachesNode checks that the method, path, headers and body survive.
func TestRequestReachesNode(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	got := make(chan string, 1)
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got <- fmt.Sprintf("%s %s %s %s", r.Method, r.URL.Path, r.Header.Get("X-Opencode-Session"), string(b))
		_, _ = io.WriteString(w, "ok")
	})

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		s, err := Wrap(conn)
		if err != nil {
			return
		}
		_ = s.Serve(h)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	sess, err := Dial(ctx, ln.Addr().String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	client := &http.Client{Transport: sess.Transport()}
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://node/v1/chat/completions", strings.NewReader(`{"a":1}`))
	req.Header.Set("X-Opencode-Session", "sess-1")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()

	select {
	case v := <-got:
		if v != `POST /v1/chat/completions sess-1 {"a":1}` {
			t.Fatalf("node saw %q", v)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("request never reached the node")
	}
}
