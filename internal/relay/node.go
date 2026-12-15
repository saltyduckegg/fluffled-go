package relay

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/tlsutil"
	"github.com/saltyduckegg/fluffled-go/internal/tunnel"
)

// HelloInfo is what a node or hub sends when it joins a hub.
type HelloInfo struct {
	ID        string `json:"id"`
	Token     string `json:"token"`
	Role      string `json:"role,omitempty"`
	KeyID     string `json:"key_id,omitempty"`
	ClusterID string `json:"cluster_id,omitempty"`
	SaltFP    string `json:"salt_fp,omitempty"`
	AccountFP string `json:"account_fp,omitempty"`
}

type helloReply struct {
	ID        string `json:"id"`
	AccountFP string `json:"account_fp,omitempty"`
}

// SaltFingerprint is a stable fingerprint of a session salt. It lets a hub
// refuse two nodes that reuse one salt without ever sending the salt itself.
func SaltFingerprint(salt string) string {
	sum := sha256.Sum256([]byte(salt))
	return hex.EncodeToString(sum[:])
}

// Join dials the hub, introduces this node or peer hub, and returns the live
// session and the id the hub answered with.
func Join(ctx context.Context, addr, fingerprint, host string, info HelloInfo) (*tunnel.Session, string, error) {
	return JoinWithConfig(ctx, addr, fingerprint, "", "", host, info)
}

// JoinWithConfig is Join with an optional client certificate for an mTLS
// listener.
func JoinWithConfig(ctx context.Context, addr, fingerprint, clientCert, clientKey, host string, info HelloInfo) (*tunnel.Session, string, error) {
	sess, reply, err := joinWithConfig(ctx, addr, fingerprint, clientCert, clientKey, host, info)
	return sess, reply.ID, err
}

func joinWithConfig(ctx context.Context, addr, fingerprint, clientCert, clientKey, host string, info HelloInfo) (*tunnel.Session, helloReply, error) {
	if host == "" {
		host = "fluffle"
	}
	tlsCfg, err := tlsutil.ClientConfigWithCert(fingerprint, clientCert, clientKey)
	if err != nil {
		return nil, helloReply{}, err
	}
	sess, err := tunnel.Dial(ctx, addr, tlsCfg)
	if err != nil {
		return nil, helloReply{}, err
	}

	body, _ := json.Marshal(info)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+host+"/hello", bytes.NewReader(body))
	if err != nil {
		_ = sess.Close()
		return nil, helloReply{}, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := sess.Transport().RoundTrip(req)
	if err != nil {
		_ = sess.Close()
		return nil, helloReply{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		_ = sess.Close()
		return nil, helloReply{}, fmt.Errorf("hub refused hello: %d %s", resp.StatusCode, string(msg))
	}
	var out helloReply
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&out); err != nil {
		_ = sess.Close()
		return nil, helloReply{}, fmt.Errorf("hub hello response: %w", err)
	}
	return sess, out, nil
}

// JoinLink dials one configured hub, lets the id it answers with in /hello
// become authoritative, and records the live session on the link. The
// configured id is only a provisional label: a legacy "hub" block has no id at
// all, and the hub may call itself something else.
func (r *NodeRouter) JoinLink(ctx context.Context, l *HubLink, info HelloInfo) (*tunnel.Session, error) {
	info.Token = l.Token
	sess, peerID, err := JoinWithConfig(ctx, l.Addr, l.Fingerprint, l.ClientCert, l.ClientKey, l.ID, info)
	if err != nil {
		return nil, err
	}
	if peerID == "" || peerID == info.ID {
		// An old hub echoes the node's id in /hello instead of its own. Keep
		// the configured/provisional label so the owner id never becomes this
		// node's id (which would turn follow-up requests into local serving).
		peerID = l.ID
	}
	r.RenameLink(l, peerID)
	r.SetLink(peerID, sess, true)
	return sess, nil
}

// DialPeer dials a kind-hub peer, registers it as a terminal link, and returns
// the session so the caller can serve reverse requests on it.
func (h *Hub) DialPeer(ctx context.Context, p config.Peer) (*tunnel.Session, error) {
	info := HelloInfo{
		ID:        h.SelfID(),
		Token:     p.Token,
		Role:      config.KindHub,
		KeyID:     h.selfKeyID(),
		ClusterID: h.ClusterID,
		SaltFP:    h.SaltFP,
		AccountFP: h.edge.AccountFingerprint(),
	}
	sess, reply, err := joinWithConfig(ctx, p.Addr, p.Fingerprint, p.ClientCert, p.ClientKey, p.ID, info)
	if err != nil {
		return nil, err
	}
	peerID := reply.ID
	if peerID == "" {
		peerID = p.ID
	}
	if peerID != p.ID {
		_ = sess.Close()
		return nil, fmt.Errorf("hub peer %q answered as %q", p.ID, peerID)
	}
	h.mu.Lock()
	var stale *tunnel.Session
	if old := h.links[peerID]; old != nil && old.sess != sess {
		delete(h.bySession, old.sess)
		delete(h.kinds, old.sess)
		stale = old.sess
	}
	h.links[peerID] = &link{sess: sess, tr: sess.Transport(), kind: config.KindHub, accountFP: reply.AccountFP}
	h.bySession[sess] = peerID
	h.kinds[sess] = config.KindHub
	h.mu.Unlock()
	if stale != nil {
		log.Printf("hub: replaced stale link for %q", peerID)
		_ = stale.Close()
	}
	go func() {
		time.Sleep(20 * time.Millisecond)
		h.syncProviderStateWith(peerID)
	}()
	return sess, nil
}
