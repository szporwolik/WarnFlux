package web

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

// meshNodeInfoReply is what the panel gets back from one key refresh: the
// channels the request went out on and the ones that failed with a reason a
// human can read.
type meshNodeInfoReply struct {
	Channels []int    `json:"channels"`
	Failed   []string `json:"failed,omitempty"`
}

// nodeInfoRefreshBudget bounds one station-wide key refresh: a handful of
// broadcast frames, so a slow transmission slot must not hold the request open.
const nodeInfoRefreshBudget = 20 * time.Second

// handleMeshtasticNodeInfoRefresh asks every node on the station's configured
// channels to re-announce its NodeInfo — and with it its public key (admin only;
// CSRF-guarded because it transmits on the radio).
//
// It is the remedy for the one direct-message failure the station cannot repair
// on its own: a peer whose cached public key went stale. The radio keeps
// encrypting with the old key, the peer cannot decode the frames and stays
// silent, and no acknowledgment ever says "key problem" — the station only sees
// "no response". The ask is a channel BROADCAST on purpose: it reaches the peer
// even when the direct-message key is wrong, and the answer refreshes it.
func (s *Server) handleMeshtasticNodeInfoRefresh(w http.ResponseWriter, r *http.Request) {
	sess := s.sessions.currentSession(r)
	if err := r.ParseForm(); err != nil || !s.requireStateChange(w, r, sess) {
		return // requireStateChange already answered with the refusal
	}
	if s.meshtastic == nil || !s.meshtastic.Enabled() {
		http.Error(w, "meshtastic disabled", http.StatusNotFound)
		return
	}
	if !s.meshtastic.Connected() {
		http.Error(w, "the radio is not connected", http.StatusConflict)
		return
	}
	channels := s.meshtastic.EnabledChannels()
	if len(channels) == 0 {
		http.Error(w, "no channel is configured on the radio", http.StatusConflict)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), nodeInfoRefreshBudget)
	defer cancel()
	reply := meshNodeInfoReply{}
	for _, idx := range channels {
		if err := s.meshtastic.RefreshPeerKeys(ctx, idx); err != nil {
			reply.Failed = append(reply.Failed, fmt.Sprintf("ch%d: %v", idx, err))
			continue
		}
		reply.Channels = append(reply.Channels, idx)
	}
	s.audit(sess.username, "meshtastic-nodeinfo-refresh", fmt.Sprintf("channels=%v failed=%d", reply.Channels, len(reply.Failed)))
	if len(reply.Channels) == 0 {
		http.Error(w, fmt.Sprintf("node info refresh failed: %v", reply.Failed), http.StatusBadGateway)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if err := json.NewEncoder(w).Encode(reply); err != nil {
		s.logger.Warn("web: encode meshtastic node info reply failed", "error", err)
	}
}
