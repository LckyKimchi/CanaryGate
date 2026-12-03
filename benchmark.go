package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sort"
	"sync"
	"time"
)

func percentile(values []float64, pct float64) float64 {
	cp := make([]float64, len(values))
	copy(cp, values)
	sort.Float64s(cp)
	idx := int(float64(len(cp)) * pct)
	if idx >= len(cp) {
		idx = len(cp) - 1
	}
	return cp[idx]
}

func httpJSON(method, url string, payload any) (map[string]any, error) {
	var body *bytes.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			return nil, err
		}
		body = bytes.NewReader(raw)
	} else {
		body = bytes.NewReader(nil)
	}

	req, err := http.NewRequest(method, url, body)
	if err != nil {
		return nil, err
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return out, nil
}

func runBenchmarks() {
	ctx := context.Background()
	engine := NewFlagEngine(defaultDBURL(), defaultRedisURL(), 1000, 500*time.Millisecond)
	if err := engine.Start(ctx); err != nil {
		log.Fatalf("failed to start benchmark engine: %v", err)
	}
	defer engine.Stop()

	flagKey := "bench_new_recommendation_feed"
	_, err := engine.UpsertFlag(ctx, Flag{
		FlagKey:         flagKey,
		Enabled:         true,
		RolloutPct:      25,
		TargetCountries: []string{"US", "CA"},
	})
	if err != nil {
		log.Fatalf("upsert failed: %v", err)
	}

	// 1. Direct PostgreSQL lookup vs. Local RWMutex Cache p95 latency
	dbLatencies := make([]float64, 200)
	for i := 0; i < 200; i++ {
		start := time.Now()
		f, _, err := engine.FetchFlagFromDB(ctx, flagKey)
		if err != nil {
			log.Fatalf("db fetch failed: %v", err)
		}
		EvaluateRule(f, fmt.Sprintf("user_%d", i), "US")
		dbLatencies[i] = float64(time.Since(start).Microseconds()) / 1000.0
	}

	// Simulate 1 cold cache miss so hit rate measures real fallback behavior
	engine.EvictLocalCache(flagKey)
	_, _, _ = engine.Evaluate(ctx, flagKey, "cold_start_user", "US", false)

	cacheLatencies := make([]float64, 200)
	for i := 0; i < 200; i++ {
		start := time.Now()
		_, _, _ = engine.Evaluate(ctx, flagKey, fmt.Sprintf("user_%d", i), "US", false)
		cacheLatencies[i] = float64(time.Since(start).Microseconds()) / 1000.0
	}

	// 2. Concurrent Go evaluation throughput (200,000 evaluations across 8 goroutines)
	const workers = 8
	const perWorker = 25_000
	totalEvals := workers * perWorker

	var wg sync.WaitGroup
	t0 := time.Now()
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				_, _, _ = engine.Evaluate(ctx, flagKey, fmt.Sprintf("u_%d_%d", workerID, i), "US", false)
			}
		}(w)
	}
	wg.Wait()
	evalElapsed := time.Since(t0)
	evalsPerSec := float64(totalEvals) / evalElapsed.Seconds()

	// 3. Batched PostgreSQL COPY exposure telemetry (10,000 rows)
	t1 := time.Now()
	for i := 0; i < 10_000; i++ {
		_, _, _ = engine.Evaluate(ctx, flagKey, fmt.Sprintf("exp_%d", i), "US", true)
	}
	if err := engine.FlushNow(ctx); err != nil {
		log.Fatalf("flush failed: %v", err)
	}
	flushElapsed := time.Since(t1)
	writesPerSec := 10_000.0 / flushElapsed.Seconds()

	// 4. Live Cross-Container Kill-Switch Sync (app-1:8001 -> Redis Pub/Sub -> app-2:8002)
	syncMs := -1.0
	_, putErr := httpJSON("PUT", "http://localhost:8001/flags/live_canary_test", map[string]any{
		"enabled":          true,
		"rollout_pct":      100,
		"target_countries": []string{},
		"allowlist":        []string{},
	})
	if putErr == nil {
		time.Sleep(100 * time.Millisecond)
		tKill := time.Now()
		if _, err := httpJSON("POST", "http://localhost:8001/flags/live_canary_test/kill", nil); err == nil {
			for time.Since(tKill) < 3*time.Second {
				res, err := httpJSON("GET", "http://localhost:8002/evaluate?flag_key=live_canary_test&user_id=u1", nil)
				if err == nil && res["reason"] == "kill_switch" {
					syncMs = float64(time.Since(tKill).Microseconds()) / 1000.0
					break
				}
			}
		}
	}

	m := engine.Metrics()
	dbP95 := percentile(dbLatencies, 0.95)
	cacheP95 := percentile(cacheLatencies, 0.95)
	speedup := (1.0 - cacheP95/dbP95) * 100.0

	fmt.Println("\n=== REAL CANARYGATE BENCHMARK RESULTS ===")
	fmt.Printf("Concurrent Throughput:   %.0f evals/sec (8 goroutines | Cache Hit Rate: %.2f%%)\n", evalsPerSec, m.HitRatePct)
	fmt.Printf("Eval Latency p95:        Direct Postgres = %.3f ms -> Local Cache = %.4f ms (%.1f%% faster)\n", dbP95, cacheP95, speedup)
	fmt.Printf("Batched Postgres COPY:   10,000 exposures in %.3fs (%.0f writes/sec)\n", flushElapsed.Seconds(), writesPerSec)
	if syncMs >= 0 {
		fmt.Printf("Docker Kill-Switch Sync: app-1 -> Redis Pub/Sub -> app-2 in %.2f ms\n", syncMs)
	} else {
		fmt.Println("Docker Kill-Switch Sync: skipped (start containers with 'docker compose up --build -d')")
	}
}