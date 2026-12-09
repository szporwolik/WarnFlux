package web

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"time"
)

// radioProfileBudget bounds one profile pass: a handful of admin frames, each
// waiting for the device's verdict, so a stuck radio cannot hold the request.
const radioProfileBudget = 30 * time.Second

// handleMeshtasticRadio reports the radio's own configuration as it last
// reported it (admin only, read-only): the panel shows the values that decide
// how far the station is heard and how often it announces itself, without an
// external tool.
func (s *Server) handleMeshtasticRadio(w http.ResponseWriter, r *http.Request) {
	if s.meshtastic == nil || !s.meshtastic.Enabled() {
		http.Error(w, "meshtastic disabled", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if err := json.NewEncoder(w).Encode(s.meshtastic.RadioConfig()); err != nil {
		s.logger.Warn("web: encode meshtastic radio config failed", "error", err)
	}
}

// handleMeshtasticRadioProfile applies the station profile to the radio from the
// panel (admin only; CSRF-guarded because it reconfigures the device). It is the
// native replacement for the ad-hoc tooling: the hub's own session does the
// write, so the panel never has to be stopped for a configuration change.
func (s *Server) handleMeshtasticRadioProfile(w http.ResponseWriter, r *http.Request) {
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
	ctx, cancel := context.WithTimeout(r.Context(), radioProfileBudget)
	defer cancel()
	rep, err := s.meshtastic.ApplySOSNAProfile(ctx)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	s.audit(sess.username, "meshtastic-radio-profile",
		"changed="+strconv.Itoa(len(rep.Changed))+" failed="+strconv.Itoa(len(rep.Failed)))
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if err := json.NewEncoder(w).Encode(rep); err != nil {
		s.logger.Warn("web: encode meshtastic profile report failed", "error", err)
	}
}
