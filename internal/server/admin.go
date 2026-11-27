package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/pprof"
	"strings"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// adminHandler serves /livez, /readyz, /status, /metrics and /debug/pprof.
// pprof is on the admin listener only, never the client port.
func (s *Server) adminHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, "ok")
	})
	mux.HandleFunc("GET /readyz", s.readyz)
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		enc.Encode(s.Status())
	})
	mux.Handle("GET /metrics", promhttp.HandlerFor(s.m.reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	return mux
}

// readyz prints rqlite-style check lines; 503 if any fails. ?noleader skips
// the leader check (useful while a cluster bootstraps).
func (s *Server) readyz(w http.ResponseWriter, r *http.Request) {
	st := s.Status()
	var b strings.Builder
	ok := true
	check := func(name string, pass bool, why string) {
		if pass {
			fmt.Fprintf(&b, "[+]%s ok\n", name)
			return
		}
		ok = false
		fmt.Fprintf(&b, "[-]%s failed: %s\n", name, why)
	}
	check("node", s.ready.Load(), "not serving")
	if _, skip := r.URL.Query()["noleader"]; !skip {
		check("leader", st.Leader != 0, "no known leader")
	}
	check("store", st.Err == "", st.Err)
	if !ok {
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	w.Write([]byte(b.String()))
}
