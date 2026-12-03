package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func main() {
	benchMode := flag.Bool("bench", false, "Run local throughput, latency, and Docker sync benchmarks")
	flag.Parse()

	if *benchMode {
		runBenchmarks()
		return
	}

	instanceID := envOrDefault("INSTANCE_ID", "local")
	port := envOrDefault("PORT", "8000")

	engine := NewFlagEngine(defaultDBURL(), defaultRedisURL(), 500, time.Second)
	startCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if err := engine.Start(startCtx); err != nil {
		log.Fatalf("failed to start engine: %v", err)
	}
	defer engine.Stop()

	mux := http.NewServeMux()

	mux.HandleFunc("PUT /flags/{key}", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Enabled         *bool    `json:"enabled"`
			RolloutPct      int      `json:"rollout_pct"`
			TargetCountries []string `json:"target_countries"`
			Allowlist       []string `json:"allowlist"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
			return
		}
		if body.RolloutPct < 0 || body.RolloutPct > 100 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "rollout_pct must be 0..100"})
			return
		}
		enabled := true
		if body.Enabled != nil {
			enabled = *body.Enabled
		}
		updated, err := engine.UpsertFlag(r.Context(), Flag{
			FlagKey:         r.PathValue("key"),
			Enabled:         enabled,
			RolloutPct:      body.RolloutPct,
			TargetCountries: body.TargetCountries,
			Allowlist:       body.Allowlist,
		})
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"instance": instanceID,
			"status":   "synced_via_pubsub",
			"flag":     updated,
		})
	})

	mux.HandleFunc("POST /flags/{key}/kill", func(w http.ResponseWriter, r *http.Request) {
		killed, found, err := engine.KillFlag(r.Context(), r.PathValue("key"))
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		if !found {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "flag not found"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"instance": instanceID,
			"status":   "global_kill_switch_triggered",
			"flag":     killed,
		})
	})

	mux.HandleFunc("POST /telemetry/outcome", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			FlagKey string `json:"flag_key"`
			Variant string `json:"variant"`
			IsError bool   `json:"is_error"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.FlagKey == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "flag_key and variant required"})
			return
		}
		rolledBack, err := engine.RecordOutcome(r.Context(), body.FlagKey, body.Variant, body.IsError)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"instance":             instanceID,
			"auto_rollback_tripped": rolledBack,
		})
	})

	mux.HandleFunc("GET /evaluate", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		flagKey := q.Get("flag_key")
		userID := q.Get("user_id")
		country := q.Get("country")
		if flagKey == "" || userID == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "flag_key and user_id are required"})
			return
		}
		res, found, err := engine.Evaluate(r.Context(), flagKey, userID, country, true)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		if !found {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "flag not found"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"instance": instanceID,
			"flag_key": res.FlagKey,
			"user_id":  res.UserID,
			"variant":  res.Variant,
			"reason":   res.Reason,
		})
	})

	mux.HandleFunc("GET /analytics/{key}", func(w http.ResponseWriter, r *http.Request) {
		_ = engine.FlushNow(r.Context())
		summary, err := engine.GetRolloutSummary(r.Context(), r.PathValue("key"))
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"flag_key": r.PathValue("key"),
			"summary":  summary,
		})
	})

	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"instance": instanceID,
			"metrics":  engine.Metrics(),
		})
	})

	srv := &http.Server{
		Addr:         ":" + port,
		Handler:      mux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	go func() {
		log.Printf("CanaryGate (%s) listening on :%s", instanceID, port)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server error: %v", err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	_ = srv.Shutdown(shutdownCtx)
}