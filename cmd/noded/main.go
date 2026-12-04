// Command noded is the daemon every node runs: it serves the local OpenCode
// client, forwards to the Go service with this node's own key, and tracks how
// much of that key's allowance is left.
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"time"

	"github.com/lizz/Trinitydeepseek1017/internal/config"
	"github.com/lizz/Trinitydeepseek1017/internal/edge"
	"github.com/lizz/Trinitydeepseek1017/internal/status"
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

	mux := http.NewServeMux()
	mux.Handle("/status", status.Handler(cfg.KeyID, store))
	mux.Handle("/", e)

	srv := &http.Server{
		Addr:              cfg.Listen,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	log.Printf("noded %s -> %s%s (key %s)", cfg.Listen, cfg.Upstream, cfg.PathPrefix, cfg.KeyID)
	log.Fatal(srv.ListenAndServe())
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
