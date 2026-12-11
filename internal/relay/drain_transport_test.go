package relay

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type heldFinalChunkListener struct {
	net.Listener
	blocked chan struct{}
	release chan struct{}
}

func (l heldFinalChunkListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return heldFinalChunkConn{Conn: conn, blocked: l.blocked, release: l.release}, nil
}

type heldFinalChunkConn struct {
	net.Conn
	blocked chan struct{}
	release chan struct{}
}

func (c heldFinalChunkConn) Write(p []byte) (int, error) {
	if bytes.Equal(p, []byte("0\r\n\r\n")) {
		close(c.blocked)
		<-c.release
	}
	return c.Conn.Write(p)
}

func TestQuiesceWaitsForFinalHTTPChunk(t *testing.T) {
	releaseUpstream := make(chan struct{})
	finishUpstream := sync.OnceFunc(func() { close(releaseUpstream) })
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: start\n\n")
		w.(http.Flusher).Flush()
		<-releaseUpstream
		fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	defer upstream.Close()

	edge := newEdge(t, "review", upstream.URL)
	hub := NewHub(edge, nil, 0, nil, 0, nil)
	server := httptest.NewUnstartedServer(hub)
	blocked, release := make(chan struct{}), make(chan struct{})
	finishClient := sync.OnceFunc(func() { close(release) })
	server.Listener = heldFinalChunkListener{Listener: server.Listener, blocked: blocked, release: release}
	hub.TrackDrainResponses(server.Config)
	server.Start()
	defer server.Close()
	defer finishClient()
	defer finishUpstream()

	client := server.Client()
	client.Timeout = 5 * time.Second
	response, err := client.Post(server.URL+"/v1/chat/completions", "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()

	hub.BeginQuiesce(time.Minute)
	finishUpstream()
	select {
	case <-blocked:
	case <-time.After(3 * time.Second):
		t.Fatal("terminal chunk write did not start")
	}
	if state := hub.DrainSnapshot(); state.State != "quiescing" || state.InFlight != 1 {
		t.Fatalf("drain status while terminal chunk is still blocked = %+v", state)
	}

	finishClient()
	got, err := io.ReadAll(response.Body)
	if err != nil || string(got) != "data: start\n\ndata: [DONE]\n\n" {
		t.Fatalf("stream body = %q, %v", got, err)
	}
	eventually(t, func() bool {
		state := hub.DrainSnapshot()
		return state.State == "ready" && state.InFlight == 0
	})
}
