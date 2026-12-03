package main

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func waitUntil(timeout time.Duration, check func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if check() {
			return true
		}
		time.Sleep(15 * time.Millisecond)
	}
	return false
}

func TestMonotonicProgressiveRollout(t *testing.T) {
	// Users enabled at 10% MUST stay enabled when ramping to 50% (zero flickering)
	stage10 := Flag{FlagKey: "new_player_ui", Enabled: true, RolloutPct: 10}
	stage50 := Flag{FlagKey: "new_player_ui", Enabled: true, RolloutPct: 50}

	count10, count50 := 0, 0
	for i := 0; i < 1000; i++ {
		uid := fmt.Sprintf("user_%d", i)
		v10, _ := EvaluateRule(stage10, uid, "US")
		v50, _ := EvaluateRule(stage50, uid, "US")
		if v10 == "treatment" {
			count10++
			if v50 != "treatment" {
				t.Fatalf("user %s lost treatment when ramping 10%% -> 50%%", uid)
			}
		}
		if v50 == "treatment" {
			count50++
		}
	}
	if count10 < 70 || count10 > 130 {
		t.Fatalf("expected ~100 users at 10%% rollout, got %d", count10)
	}
	if count50 < 440 || count50 > 560 {
		t.Fatalf("expected ~500 users at 50%% rollout, got %d", count50)
	}
}

func TestRedisPubSubSyncAndAutoRollback(t *testing.T) {
	ctx := context.Background()
	nodeA := NewFlagEngine(defaultDBURL(), defaultRedisURL(), 100, 200*time.Millisecond)
	nodeB := NewFlagEngine(defaultDBURL(), defaultRedisURL(), 100, 200*time.Millisecond)

	if err := nodeA.Start(ctx); err != nil {
		t.Fatalf("start nodeA: %v", err)
	}
	defer nodeA.Stop()

	if err := nodeB.Start(ctx); err != nil {
		t.Fatalf("start nodeB: %v", err)
	}
	defer nodeB.Stop()

	flagKey := "ci_canary_rollback_flag"
	_, err := nodeA.UpsertFlag(ctx, Flag{
		FlagKey:         flagKey,
		Enabled:         true,
		RolloutPct:      100,
		TargetCountries: []string{"US"},
	})
	if err != nil {
		t.Fatalf("upsert failed: %v", err)
	}

	// Verify nodeB receives the flag update via Redis Pub/Sub
	synced := waitUntil(2*time.Second, func() bool {
		res, found, _ := nodeB.Evaluate(ctx, flagKey, "user_99", "US", false)
		return found && res.Variant == "treatment"
	})
	if !synced {
		t.Fatalf("nodeB did not receive Pub/Sub flag update in time")
	}

	// Country mismatch should return control
	resUK, _, _ := nodeB.Evaluate(ctx, flagKey, "user_99", "UK", false)
	if resUK.Variant != "control" || resUK.Reason != "country_mismatch" {
		t.Fatalf("expected UK country_mismatch, got %+v", resUK)
	}

	// Simulate 18 healthy requests + 2 errors (10% error rate > 5% threshold) -> auto-rollback!
	tripped := false
	for i := 0; i < 20; i++ {
		rolledBack, err := nodeA.RecordOutcome(ctx, flagKey, "treatment", i >= 18)
		if err != nil {
			t.Fatalf("record outcome failed: %v", err)
		}
		if rolledBack {
			tripped = true
		}
	}
	if !tripped {
		t.Fatalf("expected automatic canary rollback to trip at 10%% error rate")
	}

	// Verify nodeB immediately flips to kill_switch via Redis Pub/Sub
	killedOnB := waitUntil(2*time.Second, func() bool {
		res, _, _ := nodeB.Evaluate(ctx, flagKey, "user_99", "US", false)
		return res.Variant == "control" && res.Reason == "kill_switch"
	})
	if !killedOnB {
		t.Fatalf("nodeB did not receive auto-rollback kill-switch via Pub/Sub")
	}
}

func TestBatchedPostgresTelemetryAndSummary(t *testing.T) {
	ctx := context.Background()
	node := NewFlagEngine(defaultDBURL(), defaultRedisURL(), 50, 200*time.Millisecond)
	if err := node.Start(ctx); err != nil {
		t.Fatalf("start node: %v", err)
	}
	defer node.Stop()

	flagKey := fmt.Sprintf("ci_telemetry_%d", time.Now().UnixNano())
	_, err := node.UpsertFlag(ctx, Flag{FlagKey: flagKey, Enabled: true, RolloutPct: 50})
	if err != nil {
		t.Fatalf("upsert failed: %v", err)
	}

	for i := 0; i < 100; i++ {
		if _, _, err := node.Evaluate(ctx, flagKey, fmt.Sprintf("user_%d", i), "US", true); err != nil {
			t.Fatalf("evaluate failed: %v", err)
		}
	}
	if err := node.FlushNow(ctx); err != nil {
		t.Fatalf("flush failed: %v", err)
	}

	summary, err := node.GetRolloutSummary(ctx, flagKey)
	if err != nil {
		t.Fatalf("summary failed: %v", err)
	}

	var totalExposures int64
	var totalPct float64
	for _, s := range summary {
		totalExposures += s.Exposures
		totalPct += s.TrafficPct
	}
	if totalExposures != 100 {
		t.Fatalf("expected 100 exposures, got %d", totalExposures)
	}
	if totalPct < 99.9 || totalPct > 100.1 {
		t.Fatalf("expected traffic split to sum to 100%%, got %.2f%%", totalPct)
	}
}