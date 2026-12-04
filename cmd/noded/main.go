// Command noded is the daemon every node runs.
//
// As a node it serves the local OpenCode client, forwards to the Go service
// with its own key, and may move a session to the hub after a 429. As a hub it
// also accepts other nodes and routes their requests.
package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"flag"
	"log"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/lizz/Trinitydeepseek1017/internal/compact"
	"github.com/lizz/Trinitydeepseek1017/internal/config"
	"github.com/lizz/Trinitydeepseek1017/internal/edge"
	"github.com/lizz/Trinitydeepseek1017/internal/health"
	"github.com/lizz/Trinitydeepseek1017/internal/relay"
	"github.com/lizz/Trinitydeepseek1017/internal/status"
	"github.com/lizz/Trinitydeepseek1017/internal/tlsutil"
	"github.com/lizz/Trinitydeepseek1017/internal/tunnel"
	"github.com/lizz/Trinitydeepseek1017/internal/usage"
)

const statusTTL = 20 * time.Minute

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
	statusHandler := status.Handler(cfg.KeyID, store)
	uc := usage.New(cfg.Upstream, key)

	headroom := func(ctx context.Context) (float64, bool) {
		if snap, ok := store.Get(); ok && time.Since(snap.FetchedAt) < statusTTL {
			return snap.Headroom(), true
		}
		ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		snap, err := uc.Fetch(ctx)
		if err != nil {
			store.Fail(err)
			if old, ok := store.Get(); ok {
				return old.Headroom(), true
			}
			return 0, false
		}
		store.Set(snap)
		return snap.Headroom(), true
	}

	mux := http.NewServeMux()
	mux.Handle("/status", statusHandler)
	mux.Handle("/", e)

	if cfg.Role == "hub" {
		runHub(cfg, e, headroom, mux, statusHandler)
		return
	}

	if cfg.Hub != nil {
		sess, err := relay.Join(context.Background(), cfg.Hub.Addr, cfg.Hub.Fingerprint, cfg.ID, cfg.Hub.Token)
		if err != nil {
			log.Fatalf("join hub: %v", err)
		}
		go func() { _ = sess.Serve(e) }()

		peers := []string{"hub"}
		decider := health.NewDecider(cfg.ID, statusTTL, health.DefaultPolicy(), peerStatus(sess.Transport()))
		router := relay.NewNodeRouter(cfg.ID, peers, decider, sess, headroom)
		e.Fwd = router
		go probeLoop(decider, peers)
		log.Printf("joined hub %s, peers %v", cfg.Hub.Addr, peers)
	}

	log.Printf("node %s listening %s -> %s%s", cfg.ID, cfg.Listen, cfg.Upstream, cfg.PathPrefix)
	log.Fatal((&http.Server{Addr: cfg.Listen, Handler: mux, ReadHeaderTimeout: 10 * time.Second}).ListenAndServe())
}

// peerStatus reads a node's headroom over the tunnel.
func peerStatus(tr *http.Transport) health.Fetch {
	return func(ctx context.Context, id string) (float64, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+id+"/status", nil)
		if err != nil {
			return 0, err
		}
		resp, err := tr.RoundTrip(req)
		if err != nil {
			return 0, err
		}
		defer resp.Body.Close()
		var v struct {
			Headroom float64 `json:"headroom"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&v); err != nil {
			return 0, err
		}
		return v.Headroom, nil
	}
}

// probeLoop asks one random peer, now and then, at most every five hours.
func probeLoop(d *health.Decider, peers []string) {
	for {
		wait := time.Duration(rand.Int64N(int64(5 * time.Hour)))
		time.Sleep(wait)
		peer := peers[rand.IntN(len(peers))]
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		if _, ok := d.Ensure(ctx, peer); ok {
			log.Printf("probe: %s refreshed", peer)
		}
		cancel()
	}
}

func runHub(cfg *config.Config, e *edge.Edge, headroom func(context.Context) (float64, bool), mux *http.ServeMux, statusHandler http.Handler) {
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
	hub.Status = statusHandler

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
