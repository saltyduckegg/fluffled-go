package main

import (
	"encoding/json"
	"log"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/relay"
)

const (
	defaultQuiesceSeconds = 30
	maxQuiesceSeconds     = 600
)

func drainHandler(hub *relay.Hub, token string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		host, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil || !net.ParseIP(host).IsLoopback() || (token != "" && r.Header.Get("X-Admin-Token") != token) {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		switch r.Method {
		case http.MethodGet:
		case http.MethodPost:
			query := r.URL.Query()
			if query.Get("off") == "1" || query.Get("quiesce") != "1" {
				enabled := query.Get("off") != "1"
				hub.SetDraining(enabled)
				log.Printf("hub: draining=%v", enabled)
				w.WriteHeader(http.StatusNoContent)
				return
			}
			seconds := defaultQuiesceSeconds
			if value := query.Get("timeout_seconds"); value != "" {
				seconds, err = strconv.Atoi(value)
				if err != nil || seconds < 1 || seconds > maxQuiesceSeconds {
					http.Error(w, "timeout_seconds must be between 1 and 600", http.StatusBadRequest)
					return
				}
			}
			hub.BeginQuiesce(time.Duration(seconds) * time.Second)
		default:
			w.Header().Set("Allow", "GET, POST")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(hub.DrainSnapshot())
	}
}
