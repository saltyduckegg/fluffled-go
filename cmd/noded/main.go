// Command noded is the daemon every node runs.
//
// As a node it serves the local OpenCode client, forwards to the Go service
// with its own key, and spills to the hub when the key runs low. As a hub it
// also accepts other nodes and routes their spilled requests.
package main

import (
	"context"
	"crypto/tls"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/lizz/Trinitydeepseek1017/internal/compact"
	"github.com/lizz/Trinitydeepseek1017/internal/config"
	"github.com/lizz/Trinitydeepseek1017/internal/edge"
	"github.com/lizz/Trinitydeepseek1017/internal/relay"
	"github.com/lizz/Trinitydeepseek1017/internal/status"
	"github.com/lizz/Trinitydeepseek1017/internal/tlsutil"
	"github.com/lizz/Trinitydeepseek1017/internal/tunnel"
	"github.com/lizz/Trinitydeepseek1017/internal/usage"
)

func main() {
	var cfgPath string
	flag.StringVar(&cfgPath, "config", "config.json", "path to the node configuration")
	flag.Parse()

	log.SetFlags(log.Ltime | log.Lmicroseconds)

	cfg, err := config.Load(cfgPath)
	if err != nil {
		log.Fatalf("config: %v", err)
	}
	key, err := cfg.Key()
	if err != nil {
		log.Fatalf("key: %v", err)
	}
	e, err := edge.New(cfg, key)
	if err != nil {
		log.Fatalf("edge: %v", err)
	}

	store := &status.Store{}
	e.OnReport = store.AddReport

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go pollUsage(ctx, usage.New(cfg.Upstream, key), store, 60*time.Second)

	headroom := func() (float64, bool) {
		snap, ok := store.Get()
		if !ok {
			return 0, false
		}
		return snap.Headroom(), true
	}

	mux := http.NewServeMux()
	mux.Handle("/status", status.Handler(cfg.KeyID, store))
	mux.Handle("/", e)

	if cfg.Role == "hub" {
		runHub(cfg, e, headroom, mux)
		return
	}

	if cfg.Hub != nil {
		sess, err := relay.Join(context.Background(), cfg.Hub.Addr, cfg.Hub.Fingerprint, cfg.ID, cfg.Hub.Token)
		if err != nil {
			log.Fatalf("join hub: %v", err)
		}
		go func() { _ = sess.Serve(e) }()
		e.Spill = relay.NewSpiller(sess, cfg.SpillBelow, headroom)
		log.Printf("joined hub %s", cfg.Hub.Addr)
	}

	log.Printf("node %s listening %s -> %s%s (spill below %.0f%%)", cfg.ID, cfg.Listen, cfg.Upstream, cfg.PathPrefix, cfg.SpillBelow*100)
	log.Fatal((&http.Server{Addr: cfg.Listen, Handler: mux, ReadHeaderTimeout: 10 * time.Second}).ListenAndServe())
}

func runHub(cfg *config.Config, e *edge.Edge, headroom func() (float64, bool), mux *http.ServeMux) {
	cert, err := tlsutil.LoadOrCreate(cfg.TLSCert, cfg.TLSKey)
	if err != nil {
		log.Fatalf("tls: %v", err)
	}

	var compactor *compact.Manager
	if cfg.Compact != nil {
		key, err := os.ReadFile(cfg.Compact.KeyFile)
		if err != nil {
			log.Fatalf("compact key: %v", err)
		}
		client := compact.NewClient(cfg.Compact.Base, strings.TrimSpace(string(key)), cfg.Compact.Model)
		compactor = compact.NewManager(compact.Config{
			QuotaFloor:     cfg.Compact.QuotaFloor,
			MaxInputTokens: cfg.Compact.MaxInput,
			KeepRecent:     cfg.Compact.KeepRecent,
		}, client)
		log.Printf("compaction via %s %s (floor %.0f%%)", cfg.Compact.Base, cfg.Compact.Model, cfg.Compact.QuotaFloor*100)
	}

	hub := relay.NewHub(e, cfg.Peers, cfg.SpillBelow, headroom, compactor)

	ln, err := tls.Listen("tcp", cfg.ForwardListen, &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	})
	if err != nil {
		log.Fatalf("forward listen: %v", err)
	}
	go acceptNodes(ln, hub)

	log.Printf("hub %s local %s forward %s (%d peers)", cfg.ID, cfg.Listen, cfg.ForwardListen, len(cfg.Peers))
	log.Printf("hub certificate fingerprint: %s", tlsutil.Fingerprint(cert))
	log.Fatal((&http.Server{Addr: cfg.Listen, Handler: mux, ReadHeaderTimeout: 10 * time.Second}).ListenAndServe())
}

func acceptNodes(ln net.Listener, hub *relay.Hub) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		go func(c net.Conn) {
			sess, err := tunnel.Wrap(c)
			if err != nil {
				return
			}
			_ = hub.ServeSession(sess)
		}(conn)
	}
}

func pollUsage(ctx context.Context, c *usage.Client, st *status.Store, every time.Duration) {
	fetch := func() {
		ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		snap, err := c.Fetch(ctx)
		if err != nil {
			st.Fail(err)
			log.Printf("usage: %v", err)
			return
		}
		st.Set(snap)
	}

	fetch()
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			fetch()
		}
	}
}
