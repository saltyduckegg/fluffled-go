// Package tunnel carries HTTP requests between a node and the hub.
//
// Each side keeps one multiplexed connection. The hub opens a fresh stream per
// relayed request, and the node serves plain HTTP on those streams, so streaming
// responses (SSE) work without any buffering of our own.
package tunnel

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"time"

	"github.com/hashicorp/yamux"
	"github.com/saltyduckegg/fluffled-go/internal/netdial"
)

// Session is one multiplexed link, from either end.
type Session struct {
	inner *yamux.Session
}

// Dial opens a link to the hub. A nil tlsCfg uses plain TCP.
func Dial(ctx context.Context, addr string, tlsCfg *tls.Config) (*Session, error) {
	var d netdial.Dialer
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	if tlsCfg != nil {
		tc := tls.Client(conn, tlsCfg)
		if err := tc.HandshakeContext(ctx); err != nil {
			_ = conn.Close()
			return nil, err
		}
		conn = tc
	}
	s, err := yamux.Client(conn, nil)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	return &Session{inner: s}, nil
}

// Wrap takes over an accepted connection on the hub side.
func Wrap(conn net.Conn) (*Session, error) {
	s, err := yamux.Server(conn, nil)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	return &Session{inner: s}, nil
}

func (s *Session) Close() error { return s.inner.Close() }

// Serve runs an HTTP server over every stream the peer opens.
//
// Every request that arrives here came from the peer, so it is marked as
// relayed. The edge uses that mark instead of a synthetic "forwarded" header:
// the identity of the sender is the authenticated tunnel, not something the
// client can put in a header.
func (s *Session) Serve(h http.Handler) error {
	return s.ServeServer(&http.Server{
		Handler:           h,
		ReadHeaderTimeout: 10 * time.Second,
	})
}

// ServeServer runs a configured HTTP server over the session's streams, with
// the same relayed-request marker as Serve. It takes ownership of srv.
func (s *Session) ServeServer(srv *http.Server) error {
	handler := srv.Handler
	if handler == nil {
		handler = http.DefaultServeMux
	}
	srv.Handler = markRelayed(handler)
	return srv.Serve(&streamListener{s: s.inner})
}

type relayedKey struct{}

// WithRelayed marks a request as having arrived over a tunnel.
func WithRelayed(ctx context.Context) context.Context {
	return context.WithValue(ctx, relayedKey{}, true)
}

// Relayed reports whether a request arrived over a tunnel.
func Relayed(ctx context.Context) bool {
	ok, _ := ctx.Value(relayedKey{}).(bool)
	return ok
}

func markRelayed(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.ServeHTTP(w, r.WithContext(WithRelayed(r.Context())))
	})
}

// Transport returns an HTTP transport that opens a stream per request.
func (s *Session) Transport() *http.Transport {
	return &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return s.inner.OpenStream()
		},
		DisableKeepAlives:   true,
		MaxIdleConns:        0,
		IdleConnTimeout:     time.Minute,
		TLSHandshakeTimeout: 10 * time.Second,
	}
}

// streamListener turns new yamux streams into accepted connections.
type streamListener struct {
	s *yamux.Session
}

func (l *streamListener) Accept() (net.Conn, error) { return l.s.AcceptStream() }
func (l *streamListener) Close() error              { return l.s.Close() }
func (l *streamListener) Addr() net.Addr            { return l.s.LocalAddr() }
