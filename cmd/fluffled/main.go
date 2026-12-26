// Command fluffled is the daemon every node runs.
//
// As a node it serves the local OpenAI-compatible client, forwards to the
// configured upstream with its own key, and moves sessions when the numbers
// favour it. As a hub it also accepts other nodes and peer hubs and routes
// their requests.
package main

import (
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/compact"
	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/edge"
	"github.com/saltyduckegg/fluffled-go/internal/egress"
	"github.com/saltyduckegg/fluffled-go/internal/health"
	"github.com/saltyduckegg/fluffled-go/internal/meter"
	"github.com/saltyduckegg/fluffled-go/internal/netdial"
	"github.com/saltyduckegg/fluffled-go/internal/relay"
	"github.com/saltyduckegg/fluffled-go/internal/status"
	"github.com/saltyduckegg/fluffled-go/internal/tlsutil"
	"github.com/saltyduckegg/fluffled-go/internal/tunnel"
	"github.com/saltyduckegg/fluffled-go/internal/usage"
)

const (
	defaultStatusRefresh = 120 * time.Second
	defaultStatusMaxAge  = 300 * time.Second
	// statusFetchTimeout bounds an on-demand usage fetch. The background
	// refresher owns retries, so a placement must not block on a slow upstream.
	statusFetchTimeout = 5 * time.Second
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
	family, err := netdial.ParseFamily(cfg.Network.Family)
	if err != nil {
		log.Fatalf("network: %v", err)
	}
	netdial.Configure(family)
	log.Printf("outbound connections: %s address family", family)
	key, err := cfg.Key()
	if err != nil {
		log.Fatalf("key: %v", err)
	}
	e, err := edge.New(cfg, key)
	if err != nil {
		log.Fatalf("edge: %v", err)
	}
	e.StartClientIdentity(context.Background())

	// Build the compaction chain before the status handler, so /status can
	// report its last outcome. Only a hub compacts.
	var compactor *compact.Manager
	if cfg.Role == "hub" && cfg.Compact != nil {
		compactor, err = newCompactor(cfg, key)
		if err != nil {
			log.Fatalf("compact: %v", err)
		}
	}
	var compactStatus func() *status.Compact
	if compactor != nil {
		compactStatus = func() *status.Compact {
			st := compactor.Status()
			lastAt := ""
			if !st.LastAt.IsZero() {
				lastAt = st.LastAt.Format(time.RFC3339)
			}
			return &status.Compact{
				LastProvider: st.LastProvider,
				Fallback:     st.Fallback,
				LastError:    st.LastError,
				LastAt:       lastAt,
			}
		}
	}

	store := &status.Store{}
	e.OnReport = store.AddReport

	refreshEvery := time.Duration(cfg.StatusRefreshSeconds) * time.Second
	if refreshEvery <= 0 {
		refreshEvery = defaultStatusRefresh
	}
	maxAge := time.Duration(cfg.StatusMaxAgeSeconds) * time.Second
	if maxAge <= 0 {
		maxAge = defaultStatusMaxAge
	}
	egressHealth := egress.New(cfg.EgressFailureThreshold, time.Duration(cfg.EgressCooldownSeconds)*time.Second)
	e.SetEgress(egressHealth)

	var hubRef *relay.Hub
	statusHandler := status.HandlerWithOptions(status.Options{
		ID:     cfg.ID,
		Role:   cfg.Role,
		MaxAge: maxAge,
		Egress: egressHealth.Snapshot,
		Draining: func() bool {
			return hubRef != nil && hubRef.Draining()
		},
		Compact: compactStatus,
		HubPlacement: func() *status.HubPlacement {
			if hubRef == nil {
				return nil
			}
			entries, capacity, healthy := hubRef.PlacementJournal.Snapshot()
			return &status.HubPlacement{Healthy: healthy, Entries: entries, Capacity: capacity}
		},
		Providers:      e.StatusProviders,
		ActiveProvider: e.ActiveProvider,
		OpenDesign: func() *status.OpenDesignStatus {
			if hubRef != nil {
				return hubRef.OpenDesignStatus()
			}
			return e.OpenDesignStatus()
		},
		Placement: func() *status.PlacementStatus {
			if hubRef != nil {
				return hubRef.PlacementStatus()
			}
			return nil
		},
	}, cfg.KeyID, store)

	// Build one independent usage poller per configured provider, each using
	// its own usage URL, auth header, extra headers and local key. The first
	// provider with a usage endpoint also feeds the legacy top-level status
	// store and placement view, so a preferred provider without a usage
	// endpoint (for example OpenDesign) does not hide the node from hub
	// placement or make its own routed status unavailable.
	providers := cfg.ResolvedProviders()
	providerFetchers := make([]func(context.Context) (meter.Snapshot, error), len(providers))
	statusProviderIdx := -1
	for i := range providers {
		p := providers[i]
		providerKey := key
		if len(cfg.Providers) > 0 {
			k, kerr := config.ReadSecret(p.KeyFile)
			if kerr != nil {
				log.Fatalf("provider %q key: %v", p.Name, kerr)
			}
			providerKey = k
		}
		endpoint := p.UsageEndpoint()
		if endpoint == "" {
			continue
		}
		if statusProviderIdx < 0 {
			statusProviderIdx = i
		}
		uc := usage.New(endpoint, p.AuthHeader, p.AuthValue(providerKey), p.ExtraHeaders)
		name := p.Name
		providerFetchers[i] = func(ctx context.Context) (meter.Snapshot, error) {
			snap, ferr := uc.Fetch(ctx)
			e.SetProviderUsage(name, snap, ferr)
			return snap, ferr
		}
	}
	var fetchStatus func(context.Context) (meter.Snapshot, error)
	if statusProviderIdx >= 0 {
		fetchStatus = providerFetchers[statusProviderIdx]
	}
	if fetchStatus != nil {
		go runStatusRefresh(context.Background(), refreshEvery, fetchStatus, store)
	}
	localStatus := newLocalStatus(fetchStatus, store, maxAge, refreshEvery, egressHealth.ServeLocal)

	// Warm the status-feeding provider once so /status has something to show
	// immediately.
	if _, ok := localStatus(context.Background()); !ok {
		log.Printf("local status unavailable at startup")
	}
	// Every other provider with a usage endpoint is warmed and refreshed
	// independently; a failure on one leaves every other provider's snapshot
	// and error separate.
	for i := range providers {
		if i == statusProviderIdx {
			continue
		}
		fetch := providerFetchers[i]
		if fetch == nil {
			continue
		}
		name := providers[i].Name
		warmCtx, cancel := context.WithTimeout(context.Background(), statusFetchTimeout)
		_, werr := fetch(warmCtx)
		cancel()
		if werr != nil {
			log.Printf("provider %s usage unavailable at startup: %v", name, werr)
		}
		go runProviderRefresh(context.Background(), refreshEvery, name, fetch)
	}

	mux := http.NewServeMux()
	if cfg.Role == "hub" {
		mux.Handle("/status", statusHandler)
	} else {
		// A node accepts the hub's internal OpenDesign probe control only over
		// its authenticated tunnel; local clients still see normal status.
		mux.Handle("/status", edge.WrapProviderControlStatus(statusHandler, e))
	}

	if cfg.Role == "hub" {
		runHub(cfg, e, localStatus, mux, statusHandler, compactor, func(h *relay.Hub) { hubRef = h })
		return
	}

	mux.Handle("/", e)
	startNode(cfg, e, mux, localStatus)

	if len(providers) == 1 {
		p := providers[0]
		log.Printf("node %s listening %s -> %s (%s%s)", cfg.ID, cfg.Listen, p.Name, p.BaseURL, p.PathPrefix)
	} else {
		log.Printf("node %s listening %s -> %s", cfg.ID, cfg.Listen, providerChainSummary(providers))
	}
	log.Fatal((&http.Server{Addr: cfg.Listen, Handler: mux, ReadHeaderTimeout: 10 * time.Second}).ListenAndServe())
}

// providerChainSummary names providers in priority order without credentials.
func providerChainSummary(providers []config.Provider) string {
	parts := make([]string, 0, len(providers))
	for _, p := range providers {
		part := p.Name + " " + p.BaseURL + p.PathPrefix
		if p.Model != "" {
			part += " model=" + p.Model
		}
		parts = append(parts, part)
	}
	return strings.Join(parts, " -> ")
}

// newLocalStatus returns the placement view of this account. The first fetch
// and a stale snapshot after the refresh interval are filled on demand, but a
// stale snapshot with a recent fetch failure is returned as-is: the background
// refresher owns the retry, so a placement never waits on the upstream again.
func newLocalStatus(fetch func(context.Context) (meter.Snapshot, error), store *status.Store, maxAge, refreshEvery time.Duration, serveLocal func() bool) func(context.Context) (health.Status, bool) {
	if maxAge <= 0 {
		maxAge = defaultStatusMaxAge
	}
	if refreshEvery <= 0 {
		refreshEvery = defaultStatusRefresh
	}
	return func(ctx context.Context) (health.Status, bool) {
		if fetch == nil {
			return health.Status{}, false
		}
		snap, ok := store.Get()
		stale := !ok || time.Since(snap.FetchedAt) > maxAge
		if ok && stale {
			if last := store.LastFailure(); !last.IsZero() && last.After(snap.FetchedAt) && time.Since(last) < refreshEvery {
				// A recent failure already told us the upstream is unwell.
				// Keep the old snapshot visible and let the refresher retry.
				return localStatusView(snap, maxAge, serveLocal), true
			}
		}
		if stale {
			fetchCtx, cancel := context.WithTimeout(ctx, statusFetchTimeout)
			fresh, err := fetch(fetchCtx)
			cancel()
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
		return localStatusView(snap, maxAge, serveLocal), true
	}
}

// localStatusView is the placement view of one snapshot.
func localStatusView(snap meter.Snapshot, maxAge time.Duration, serveLocal func() bool) health.Status {
	egressOK := true
	if serveLocal != nil {
		egressOK = serveLocal()
	}
	return health.Status{
		MonthlyPct:   float64(snap.Monthly.Percent) / 100,
		ResetAt:      snap.Monthly.ResetsAt,
		Headroom:     snap.Headroom(),
		Stale:        time.Since(snap.FetchedAt) > maxAge,
		EgressFailed: !egressOK,
	}
}

// runStatusRefresh fetches the usage snapshot on its own schedule, independent
// of placement. A process with no request still refreshes, so a hub's snapshot
// cannot go stale just because nobody asked. A failed fetch is recorded and the
// next tick tries again; the loop stops when ctx is done.
func runStatusRefresh(ctx context.Context, interval time.Duration, fetch func(context.Context) (meter.Snapshot, error), store *status.Store) {
	if interval <= 0 {
		interval = defaultStatusRefresh
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			fetchCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
			snap, err := fetch(fetchCtx)
			cancel()
			if err != nil {
				log.Printf("status refresh: %v", err)
				store.Fail(err)
				continue
			}
			store.Set(snap)
		}
	}
}

// runProviderRefresh fetches one non-primary provider's usage snapshot on its
// own schedule. A failure is stored on that provider only and the next tick
// retries; the loop stops when ctx is done.
func runProviderRefresh(ctx context.Context, interval time.Duration, name string, fetch func(context.Context) (meter.Snapshot, error)) {
	if interval <= 0 {
		interval = defaultStatusRefresh
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			fetchCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
			_, err := fetch(fetchCtx)
			cancel()
			if err != nil {
				log.Printf("provider %s usage refresh: %v", name, err)
			}
		}
	}
}

// statusMaxAge returns the configured freshness limit or its default.
func statusMaxAge(cfg *config.Config) time.Duration {
	d := time.Duration(cfg.StatusMaxAgeSeconds) * time.Second
	if d <= 0 {
		return defaultStatusMaxAge
	}
	return d
}

// startNode keeps one tunnel per configured hub. A hub restart or a dropped
// link ends Serve, so that link rejoins with a backoff while the others keep
// working. With no hub reachable the router serves sessions with this node's
// own key instead of failing.
func startNode(cfg *config.Config, e *edge.Edge, handler http.Handler, localStatus func(context.Context) (health.Status, bool)) {
	hubs := cfg.HubList()
	if len(hubs) == 0 {
		return
	}
	links := make([]*relay.HubLink, 0, len(hubs))
	for _, h := range hubs {
		links = append(links, &relay.HubLink{
			ID:          h.ID,
			Addr:        h.Addr,
			Token:       h.Token,
			Fingerprint: h.Fingerprint,
			ClientCert:  h.ClientCert,
			ClientKey:   h.ClientKey,
		})
	}
	router := relay.NewNodeRouter(cfg.ID, links, cfg.Target, cfg.Policy(), localStatus)
	router.SessionHeader = e.SessionHeader()
	// A local OpenDesign window-exhaustion block is reported promptly to every
	// connected hub over its tunnel, with the effective deadline, without
	// waiting for the status cache to expire.
	e.SetOpenDesignBlockDeadlineReporter(func(provider string, at, until time.Time) {
		router.ReportOpenDesignBlockUntil(provider, at, until)
	})
	router.SetStatusMaxAge(statusMaxAge(cfg))
	// A node persists the affinities it has placed, so a restart or an evicted
	// session record still moves a known conversation instead of first-placing
	// it raw on another account. An unusable path only disables persistence:
	// routing keeps working, but with an in-memory degraded set so a lost set
	// never first-places raw.
	seen, err := relay.OpenSeenAffinity(cfg.SessionStateFile, cfg.SessionSalt)
	if err != nil {
		log.Printf("session state: %s: %v; affinity persistence disabled; every affinity not yet placed is treated as moved", cfg.SessionStateFile, err)
		router.Seen = relay.NewDegradedSeenAffinity()
	} else {
		router.Seen = seen
	}
	e.SetForwarder(router)

	info := relay.HelloInfo{
		ID:        cfg.ID,
		Role:      config.KindNode,
		KeyID:     cfg.KeyID,
		ClusterID: cfg.ClusterID,
		SaltFP:    relay.SaltFingerprint(cfg.SessionSalt),
		AccountFP: e.AccountFingerprint(),
	}
	for _, l := range links {
		go joinHubLoop(context.Background(), router, info, l, handler)
	}
}

// joinHubLoop keeps one hub tunnel up and marks the link unhealthy while it is
// down, so new sessions pick another hub.
func joinHubLoop(ctx context.Context, router *relay.NodeRouter, base relay.HelloInfo, l *relay.HubLink, handler http.Handler) {
	backoff := time.Second
	for {
		sess, err := router.JoinLink(ctx, l, base)
		if err != nil {
			log.Printf("join hub %q: %v (retry in %s)", l.ID, err, backoff)
			time.Sleep(backoff)
			backoff = min(backoff*2, 30*time.Second)
			continue
		}
		backoff = time.Second
		router.SetLink(l.ID, sess, true)
		log.Printf("joined hub %q at %s (target %.0f%%)", l.ID, l.Addr, router.TargetPct*100)

		linkCtx, cancelLink := context.WithCancel(ctx)
		go router.PollLink(linkCtx, l.ID, 10*time.Second, 5*time.Second, 5*time.Second)

		// Serve the whole mux, so the hub can also read this node's /status
		// and place new sessions by pace instead of guessing.
		_ = sess.Serve(handler)
		cancelLink()

		router.SetLink(l.ID, nil, false)
		log.Printf("hub %q connection closed; rejoining", l.ID)
		time.Sleep(time.Second)
	}
}

// pollDraining is now NodeRouter.PollLink: it bounds each probe so a hung hub
// is marked unhealthy instead of staying a new-session candidate.

func runHub(cfg *config.Config, e *edge.Edge, localStatus func(context.Context) (health.Status, bool), mux *http.ServeMux, statusHandler http.Handler, compactor *compact.Manager, register func(*relay.Hub)) {
	cert, err := tlsutil.LoadOrCreate(cfg.TLSCert, cfg.TLSKey)
	if err != nil {
		log.Fatalf("tls: %v", err)
	}

	// Warm the hub's own status so peers can read it immediately.
	if _, ok := localStatus(context.Background()); !ok {
		log.Printf("hub status unavailable at startup")
	}

	hub := relay.NewHub(e, cfg.Peers, cfg.SpillBelow, localStatus, cfg.Target, compactor)
	hub.ID = cfg.ID
	hub.KeyID = cfg.KeyID
	hub.ClusterID = cfg.ClusterID
	hub.SaltFP = relay.SaltFingerprint(cfg.SessionSalt)
	hub.PlacementJournal = relay.OpenHubPlacementJournal(cfg.HubPlacementStateFile, hub.SelfID(), cfg.SessionSalt)
	hub.MaxStatusAge = statusMaxAge(cfg)
	hub.OpenDesignBlock = cfg.OpenDesignBlockDuration()
	hub.OpenDesignPeakShare = cfg.OpenDesignPeakShareValue()
	hub.OpenDesignOffPeakShare = cfg.OpenDesignOffPeakShareValue()
	hub.ProbeTimeout = cfg.OpenDesignProbeTimeoutDuration() + 3*time.Second
	hub.Status = hub.StatusHandler(statusHandler)
	register(hub)
	go hub.RunProviderControl(context.Background())

	mux.Handle("/admin/drain", drainHandler(hub, cfg.AdminToken))
	mux.Handle("/", hub)

	tlsCfg, err := tlsutil.ServerConfig(cert, cfg.ClientCA)
	if err != nil {
		log.Fatalf("tls: %v", err)
	}
	ln, err := tls.Listen("tcp", cfg.ForwardListen, tlsCfg)
	if err != nil {
		log.Fatalf("forward listen: %v", err)
	}
	go acceptNodes(ln, hub)

	// A hub dials the lexicographically smaller id of each pair; the larger id
	// accepts through the forward listener.
	for _, p := range cfg.Peers {
		if p.EffectiveKind() != config.KindHub {
			continue
		}
		if cfg.ID < p.ID {
			go dialHubLoop(context.Background(), hub, p)
		}
	}

	log.Printf("hub %s local %s forward %s (%d peers)", cfg.ID, cfg.Listen, cfg.ForwardListen, len(cfg.Peers))
	log.Printf("hub certificate fingerprint: %s", tlsutil.Fingerprint(cert))
	server := &http.Server{Addr: cfg.Listen, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	hub.TrackDrainResponses(server)
	log.Fatal(server.ListenAndServe())
}

// goFallbackProvider returns the configured OpenCode Go provider the Go
// fallback must use, with that provider's own key. A hub whose provider chain
// has no opencode-go account gets no fallback: another provider's base or key
// must never be used for the OpenCode route. The legacy single-provider form is
// the hub's own OpenCode Go account and keeps using the hub key.
func goFallbackProvider(cfg *config.Config, hubKey string) (config.Provider, string, bool) {
	if len(cfg.Providers) == 0 {
		p := cfg.Provider
		if p.Name == "" {
			p.Name = "upstream"
		}
		return p, hubKey, true
	}
	for i := range cfg.Providers {
		p := cfg.Providers[i]
		if p.Name != edge.OpencodeProviderName {
			continue
		}
		key, err := config.ReadSecret(p.KeyFile)
		if err != nil {
			log.Printf("WARN compact: %s key: %v; Go fallback disabled", edge.OpencodeProviderName, err)
			return config.Provider{}, "", false
		}
		return p, key, true
	}
	return config.Provider{}, "", false
}

// newCompactor builds the ordered provider chain and the optional Go fallback
// from the configuration. Provider keys and the hub's own key are read once at
// startup; there is no hot reload.
func newCompactor(cfg *config.Config, hubKey string) (*compact.Manager, error) {
	c := cfg.Compact
	providers := c.Resolve()
	keys, err := c.ProviderKeys()
	if err != nil {
		return nil, err
	}

	chain := make([]compact.Provider, 0, len(providers))
	labels := make([]string, 0, len(providers))
	floors := make([]string, 0, len(providers))
	for i, p := range providers {
		chain = append(chain, compact.Provider{
			Name:           p.Name,
			Client:         compact.NewClient(p.Base, keys[i], p.Model),
			QuotaFloor:     p.Floor(),
			MaxInputTokens: p.MaxInput,
		})
		labels = append(labels, p.Name+"/"+p.Model)
		if p.Floor() > 0 {
			floors = append(floors, fmt.Sprintf("%s %.0f%%", p.Name, p.Floor()*100))
		}
	}

	fallbackCfg := c.EffectiveGoFallback()
	goProvider, goKey, goOK := goFallbackProvider(cfg, hubKey)
	var fallback *compact.Fallback
	if fallbackCfg.Enabled != nil && *fallbackCfg.Enabled {
		if !goOK {
			log.Printf("WARN compact: no %s provider is configured; the Go fallback is disabled so no non-OpenCode provider is used for it", edge.OpencodeProviderName)
		} else {
			fallback = compact.NewFallback(
				goProvider.BaseURL,
				goProvider.PathPrefix,
				fallbackCfg.Model,
				goProvider.AuthHeader,
				goProvider.AuthValue(goKey),
				goProvider.SessionHeader,
				goProvider.ExtraHeaders,
				fallbackCfg.MaxInput,
			)
			log.Printf("WARN compact: Go fallback is enabled (model %s); when every provider fails the original conversation is sent to this hub's Go account; set go_fallback.enabled=false to disable", fallbackCfg.Model)
		}
	}

	line := "compaction via " + strings.Join(labels, ", ")
	if fallback != nil {
		line += "; Go fallback " + fallbackCfg.Model
	}
	line += " on a move between accounts"
	if len(floors) > 0 {
		line += " (floor " + strings.Join(floors, ", ") + ")"
	}
	log.Print(line)

	return compact.NewManager(compact.Config{
		KeepRecent: c.KeepRecent,
		CacheSize:  c.CacheSize,
	}, chain, fallback), nil
}

// dialHubLoop keeps the hub-to-hub link up. The link is used in both
// directions: this hub sends egress over it and serves the peer's egress on it.
func dialHubLoop(ctx context.Context, hub *relay.Hub, p config.Peer) {
	backoff := time.Second
	for {
		sess, err := hub.DialPeer(ctx, p)
		if err != nil {
			log.Printf("hub peer %q: %v (retry in %s)", p.ID, err, backoff)
			time.Sleep(backoff)
			backoff = min(backoff*2, 30*time.Second)
			continue
		}
		backoff = time.Second
		log.Printf("hub: peer %q connected", p.ID)
		_ = hub.ServeSession(sess)
		log.Printf("hub: peer %q disconnected; rejoining", p.ID)
		time.Sleep(time.Second)
	}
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
