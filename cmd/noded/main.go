// Command noded is the daemon every node runs.
//
// As a node it serves the local OpenCode client, forwards to the Go service
// with its own key, and moves sessions when the numbers favour it. As a hub it
// also accepts other nodes and routes their requests.
package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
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
	"github.com/lizz/Trinitydeepseek1017/internal/health"
	"github.com/lizz/Trinitydeepseek1017/internal/relay"
	"github.com/lizz/Trinitydeepseek1017/internal/status"
	"github.com/lizz/Trinitydeepseek1017/internal/tlsutil"
	"github.com/lizz/Trinitydeepseek1017/internal/tunnel"
	"github.com/lizz/Trinitydeepseek1017/internal/usage"
)

const (
	statusTTL = 20 * time.Minute
	target    = 0.90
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
	statusHandler := status.Handler(cfg.KeyID, store)
	uc := usage.New(cfg.Upstream, key)

	localStatus := func(ctx context.Context) (health.Status, bool) {
		snap, ok := store.Get()
		if !ok || time.Since(snap.FetchedAt) > statusTTL {
			ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
			defer cancel()
			fresh, err := uc.Fetch(ctx)
			if err != nil {
				log.Printf("local status: %v", err)
				store.Fail(err)
				if !ok {
					return health.Status{}, false
				}
			} else {
				store.Set(fresh)
				snap = fresh
			}
		}
		return health.Status{
			MonthlyPct: float64(snap.Monthly.Percent) / 100,
			ResetAt:    snap.Monthly.ResetsAt,
			Headroom:   snap.Headroom(),
		}, true
	}

	headroom := func(ctx context.Context) (float64, bool) {
		s, ok := localStatus(ctx)
		return s.Headroom, ok
	}

	// Warm the status once so /status has something to show immediately.
	if _, ok := localStatus(context.Background()); !ok {
		log.Printf("local status unavailable at startup")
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

		router := relay.NewNodeRouter(
			cfg.ID, []string{"hub"}, target, health.DefaultPolicy(), sess,
			localStatus, peerStatus(sess.Transport()),
		)
		e.Fwd = router
		log.Printf("joined hub %s (target %.0f%%)", cfg.Hub.Addr, target*100)
	}

	log.Printf("node %s listening %s -> %s%s", cfg.ID, cfg.Listen, cfg.Upstream, cfg.PathPrefix)
	log.Fatal((&http.Server{Addr: cfg.Listen, Handler: mux, ReadHeaderTimeout: 10 * time.Second}).ListenAndServe())
}

// peerStatus reads a node's status over the tunnel.
func peerStatus(tr *http.Transport) func(context.Context, string) (health.Status, bool) {
	return func(ctx context.Context, id string) (health.Status, bool) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+id+"/status", nil)
		if err != nil {
			return health.Status{}, false
		}
		resp, err := tr.RoundTrip(req)
		if err != nil {
			log.Printf("peer status %s: %v", id, err)
			return health.Status{}, false
		}
		defer resp.Body.Close()

		var v struct {
			OK       bool    `json:"ok"`
			Headroom float64 `json:"headroom"`
			Windows  struct {
				Monthly struct {
					Percent  int       `json:"percent"`
					ResetsAt time.Time `json:"resetsAt"`
				} `json:"monthly"`
			} `json:"windows"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&v); err != nil {
			log.Printf("peer status %s: decode: %v", id, err)
			return health.Status{}, false
		}
		if !v.OK {
			return health.Status{}, false
		}
		return health.Status{
			MonthlyPct: float64(v.Windows.Monthly.Percent) / 100,
			ResetAt:    v.Windows.Monthly.ResetsAt,
			Headroom:   v.Headroom,
		}, true
	}
}

func runHub(cfg *config.Config, e *edge.Edge, headroom func(context.Context) (float64, bool), mux *http.ServeMux, statusHandler http.Handler) {
	cert, err := tlsutil.LoadOrCreate(cfg.TLSCert, cfg.TLSKey)
	if err != nil {
		log.Fatalf("tls: %v", err)
	}

	// Warm the hub's own status so peers can read it immediately.
	if _, ok := headroom(context.Background()); !ok {
		log.Printf("hub status unavailable at startup")
	}

	var compactor *compact.Manager
	if cfg.Compact != nil && cfg.Compact.OnMove {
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
		log.Printf("safe mode: compaction via %s %s on an account move (floor %.0f%%)", cfg.Compact.Base, cfg.Compact.Model, cfg.Compact.QuotaFloor*100)
	} else {
		log.Printf("safe mode off: a session moving accounts keeps its full prefix")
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
