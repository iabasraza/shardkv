package inspector

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/iabasraza/shardkv/pkg/kvdb"
)

const defaultWriteDeadline = 5 * time.Second

// StoreReader is the small consumer-side interface the inspector needs.
type StoreReader interface {
	Stats() kvdb.Stats
	Scan(limit int) []kvdb.KeyInfo
}

// NewHandler mounts live inspection endpoints using Go's stdlib ServeMux:
//   - GET /healthz  -> liveness check ("ok")
//   - GET /stats    -> JSON snapshot of Stats
//   - GET /keys     -> JSON key metadata list (?limit=50)
//   - GET /metrics  -> Prometheus-style plain-text counters
//   - GET /events   -> Server-Sent Events (SSE) stream pushing Stats every interval
func NewHandler(store StoreReader, eventInterval time.Duration) http.Handler {
	if eventInterval <= 0 {
		eventInterval = time.Second
	}

	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", withWriteDeadline(defaultWriteDeadline, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = w.Write([]byte("ok\n"))
	}))

	mux.HandleFunc("GET /stats", withWriteDeadline(defaultWriteDeadline, func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, store.Stats())
	}))

	mux.HandleFunc("GET /keys", withWriteDeadline(defaultWriteDeadline, func(w http.ResponseWriter, r *http.Request) {
		limit := 50
		if raw := r.URL.Query().Get("limit"); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil || n < 0 {
				http.Error(w, "invalid limit", http.StatusBadRequest)
				return
			}
			limit = n
		}
		writeJSON(w, http.StatusOK, store.Scan(limit))
	}))

	mux.HandleFunc("GET /metrics", withWriteDeadline(defaultWriteDeadline, func(w http.ResponseWriter, r *http.Request) {
		st := store.Stats()
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		fmt.Fprintf(w, "shardkv_keys %d\n", st.Keys)
		fmt.Fprintf(w, "shardkv_approx_bytes %d\n", st.ApproxBytes)
		fmt.Fprintf(w, "shardkv_hits_total %d\n", st.Hits)
		fmt.Fprintf(w, "shardkv_misses_total %d\n", st.Misses)
		fmt.Fprintf(w, "shardkv_sets_total %d\n", st.Sets)
		fmt.Fprintf(w, "shardkv_deletes_total %d\n", st.Deletes)
		fmt.Fprintf(w, "shardkv_evictions_total %d\n", st.Evictions)
	}))

	mux.HandleFunc("GET /events", func(w http.ResponseWriter, r *http.Request) {
		// Clear any server write deadline so long-lived SSE streams stay open.
		rc := http.NewResponseController(w)
		_ = rc.SetWriteDeadline(time.Time{})

		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming unsupported", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")

		send := func() error {
			data, err := json.Marshal(store.Stats())
			if err != nil {
				return err
			}
			if _, err := fmt.Fprintf(w, "event: stats\ndata: %s\n\n", data); err != nil {
				return err
			}
			flusher.Flush()
			return nil
		}

		if err := send(); err != nil {
			return
		}

		ticker := time.NewTicker(eventInterval)
		defer ticker.Stop()

		for {
			select {
			case <-r.Context().Done():
				return
			case <-ticker.C:
				if err := send(); err != nil {
					return
				}
			}
		}
	})

	return mux
}

// withWriteDeadline sets a per-route write deadline using http.ResponseController.
func withWriteDeadline(d time.Duration, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if d > 0 {
			rc := http.NewResponseController(w)
			_ = rc.SetWriteDeadline(time.Now().Add(d))
		}
		next(w, r)
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
