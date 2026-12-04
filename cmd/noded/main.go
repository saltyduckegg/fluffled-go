// Command noded is the daemon every node runs: it serves the local OpenCode
// client and forwards to the Go service with this node's own key.
package main

import (
	"flag"
	"log"
	"net/http"
	"time"

	"github.com/lizz/Trinitydeepseek1017/internal/config"
	"github.com/lizz/Trinitydeepseek1017/internal/edge"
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

	srv := &http.Server{
		Addr:              cfg.Listen,
		Handler:           e,
		ReadHeaderTimeout: 10 * time.Second,
	}
	log.Printf("noded %s -> %s%s (key %s)", cfg.Listen, cfg.Upstream, cfg.PathPrefix, cfg.KeyID)
	log.Fatal(srv.ListenAndServe())
}
