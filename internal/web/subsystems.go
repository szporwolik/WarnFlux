package web

import "github.com/szporwolik/WarnFlux/internal/plugin"

// Radio subsystems: the hub flags say what the configuration carries, not what
// is running. The APRS hub stays enabled on a station without any APRS backend
// (the ADS-B source reads its area of interest from it), so the UI treats APRS
// as on only while at least one APRS source plugin is really enabled as well.
//
// A router that knows none of the subsystem's plugin types (minimal
// constructions, tests) leaves the decision to the hub flag.

func (s *Server) subsystemActive(hubEnabled bool, types ...string) bool {
	if !hubEnabled {
		return false
	}
	if s.router == nil {
		return true
	}
	seen := false
	for _, st := range s.router.Statuses() {
		for _, t := range types {
			if st.Type != t {
				continue
			}
			seen = true
			if st.State != plugin.StateDisabled {
				return true
			}
		}
	}
	return !seen
}

// aprsActive reports whether an APRS backend is running (the aprs-inet or
// aprs-radio source plugin is enabled). A server built without the hub
// (minimal constructions, tests) keeps the menu entry: nothing says the
// subsystem is off.
func (s *Server) aprsActive() bool {
	return s.aprs == nil || s.subsystemActive(s.aprs.Enabled(), "aprs-inet", "aprs-radio")
}

// meshActive reports whether the Meshtastic node integration is running (the
// meshtastic source plugin is enabled on an enabled hub).
func (s *Server) meshActive() bool {
	return s.meshtastic == nil || s.subsystemActive(s.meshtastic.Enabled(), "meshtastic")
}

// gsmActive reports whether the GSM modem integration is enabled.
func (s *Server) gsmActive() bool {
	return s.gsm == nil || s.gsm.Enabled()
}
