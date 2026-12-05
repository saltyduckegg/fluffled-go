// Command fluffled is the daemon every node runs.
//
// As a node it serves the local OpenAI-compatible client, forwards to the
// configured upstream with its own key, and moves sessions when the numbers
// favour it. As a hub it also accepts other nodes and routes their requests.
package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"flag"
	"log"
	"net"
	"net/http"
	"net/url"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/compact"
	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/edge"
	"github.com/saltyduckegg/fluffled-go/internal/health"
	"github.com/saltyduckegg/fluffled-go/internal/relay"
	"github.com/saltyduckegg/fluffled-go/internal/status"
	"github.com/saltyduckegg/fluffled-go/internal/tlsutil"
	"github.com/saltyduckegg/fluffled-go/internal/tunnel"
	"github.com/saltyduckegg/fluffled-go/internal/usage"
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
	e.StartClientIdentity(context.Background())

	store := &status.Store{}
	e.OnReport = store.AddReport
	statusHandler := status.Handler(cfg.KeyID, store)
	var uc *usage.Client
	if endpoint := cfg.Provider.UsageEndpoint(); endpoint != "" {
		uc = usage.New(endpoint, cfg.Provider.AuthHeader, cfg.Provider.AuthValue(key), cfg.Provider.ExtraHeaders)
	}

	localStatus := func(ctx context.Context) (health.Status, bool) {
		if uc == nil {
			return health.Status{}, false
		}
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

	// Warm the status once so /status has something to show immediately.
	if _, ok := localStatus(context.Background()); !ok {
		log.Printf("local status unavailable at startup")
	}

	mux := http.NewServeMux()
	mux.Handle("/status", statusHandler)
	mux.Handle("/", e)

	if cfg.Role == "hub" {
		runHub(cfg, e, localStatus, mux, statusHandler)
		return
	}

	if cfg.Hub != nil {
		go joinHub(cfg, e, mux, localStatus)
	}

	log.Printf("node %s listening %s -> %s (%s%s)", cfg.ID, cfg.Listen, cfg.Provider.Name, cfg.Provider.BaseURL, cfg.Provider.PathPrefix)
	log.Fatal((&http.Server{Addr: cfg.Listen, Handler: mux, ReadHeaderTimeout: 10 * time.Second}).ListenAndServe())
}

// joinHub keeps the tunnel up. A hub restart or a dropped link ends Serve, so
// the node rejoins with a backoff instead of silently serving locally forever.
// While the tunnel is down it clears the router, which makes requests use this
// node's own key rather than fail.
func joinHub(cfg *config.Config, e *edge.Edge, handler http.Handler, localStatus func(context.Context) (health.Status, bool)) {
	backoff := time.Second
	for {
		sess, err := relay.Join(context.Background(), cfg.Hub.Addr, cfg.Hub.Fingerprint, cfg.ID, cfg.Hub.Token)
		if err != nil {
			log.Printf("join hub: %v (retry in %s)", err, backoff)
			time.Sleep(backoff)
			backoff = min(backoff*2, 30*time.Second)
			continue
		}
		backoff = time.Second

		router := relay.NewNodeRouter(
			cfg.ID, []string{"hub"}, cfg.Target, cfg.Policy(), sess,
			localStatus, peerStatus(sess.Transport()),
		)
		router.PoolStatus = poolStatus(cfg.ID, sess.Transport())
		e.SetForwarder(router)
		log.Printf("joined hub %s (target %.0f%%)", cfg.Hub.Addr, cfg.Target*100)

		// Serve the whole mux, so the hub can also read this node's /status
		// and place new sessions by pace instead of guessing.
		_ = sess.Serve(handler)

		e.SetForwarder(nil)
		log.Printf("hub connection closed; rejoining")
		time.Sleep(time.Second)
	}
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

// poolStatus reads the hub's whole placement pool over the tunnel, so a node
// compares itself against every account that may serve it. It asks on /status,
// which an old hub already answers: the old hub returns its normal status, the
// parser sees no pool, and the router falls back to the gateway alone.
func poolStatus(source string, tr *http.Transport) func(context.Context) ([]relay.PoolNode, bool) {
	return func(ctx context.Context) ([]relay.PoolNode, bool) {
		u := "http://hub/status?pool=1&source=" + url.QueryEscape(source)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			return nil, false
		}
		resp, err := tr.RoundTrip(req)
		if err != nil {
			log.Printf("pool status: %v", err)
			return nil, false
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return nil, false
		}

		var v struct {
			OK    bool `json:"ok"`
			Nodes []struct {
				ID         string    `json:"id"`
				MonthlyPct int       `json:"monthlyPct"`
				ResetsAt   time.Time `json:"resetsAt"`
				Headroom   float64   `json:"headroom"`
			} `json:"nodes"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&v); err != nil {
			log.Printf("pool status: decode: %v", err)
			return nil, false
		}
		if !v.OK || len(v.Nodes) == 0 {
			return nil, false
		}
		out := make([]relay.PoolNode, 0, len(v.Nodes))
		for _, n := range v.Nodes {
			out = append(out, relay.PoolNode{
				ID: n.ID,
				Status: health.Status{
					MonthlyPct: float64(n.MonthlyPct) / 100,
					ResetAt:    n.ResetsAt,
					Headroom:   n.Headroom,
				},
			})
		}
		return out, true
	}
}

func runHub(cfg *config.Config, e *edge.Edge, localStatus func(context.Context) (health.Status, bool), mux *http.ServeMux, statusHandler http.Handler) {
	cert, err := tlsutil.LoadOrCreate(cfg.TLSCert, cfg.TLSKey)
	if err != nil {
		log.Fatalf("tls: %v", err)
	}

	// Warm the hub's own status so peers can read it immediately.
	if _, ok := localStatus(context.Background()); !ok {
		log.Printf("hub status unavailable at startup")
	}

	var compactor *compact.Manager
	if cfg.Compact != nil {
		key, err := config.ReadSecret(cfg.Compact.KeyFile)
		if err != nil {
			log.Fatalf("compact key: %v", err)
		}
		client := compact.NewClient(cfg.Compact.Base, key, cfg.Compact.Model)
		compactor = compact.NewManager(compact.Config{
			QuotaFloor:     cfg.Compact.QuotaFloor,
			MaxInputTokens: cfg.Compact.MaxInput,
			KeepRecent:     cfg.Compact.KeepRecent,
			CacheSize:      cfg.Compact.CacheSize,
		}, client)
		log.Printf("compaction via %s %s on a move between accounts (floor %.0f%%)", cfg.Compact.Base, cfg.Compact.Model, cfg.Compact.QuotaFloor*100)
	}

	hub := relay.NewHub(e, cfg.Peers, cfg.SpillBelow, localStatus, cfg.Target, compactor)
	hub.Status = hub.StatusHandler(statusHandler)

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
