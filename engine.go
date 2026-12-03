package main

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

const (
	pubsubChannel          = "canarygate:flag_updates"
	rollbackMinSamples     = 20
	rollbackErrorThreshold = 0.05 // 5% error rate triggers automatic global kill-switch
)

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func defaultDBURL() string {
	return envOrDefault("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/canarygate?sslmode=disable")
}

func defaultRedisURL() string {
	return envOrDefault("REDIS_URL", "redis://localhost:6379/0")
}

type Flag struct {
	FlagKey         string   `json:"flag_key"`
	Enabled         bool     `json:"enabled"`
	RolloutPct      int      `json:"rollout_pct"`
	TargetCountries []string `json:"target_countries"`
	Allowlist       []string `json:"allowlist"`
}

type EvalResult struct {
	FlagKey string `json:"flag_key"`
	UserID  string `json:"user_id"`
	Variant string `json:"variant"`
	Reason  string `json:"reason"`
}

type Exposure struct {
	FlagKey     string
	UserID      string
	Variant     string
	Reason      string
	EvaluatedAt time.Time
}

type RolloutSummary struct {
	Variant     string  `json:"variant"`
	Exposures   int64   `json:"exposures"`
	UniqueUsers int64   `json:"unique_users"`
	TrafficPct  float64 `json:"traffic_pct"`
}

type EngineMetrics struct {
	CachedFlags         int     `json:"cached_flags"`
	CacheHits           int64   `json:"cache_hits"`
	CacheMisses         int64   `json:"cache_misses"`
	HitRatePct          float64 `json:"hit_rate_pct"`
	PubSubSyncsReceived int64   `json:"pubsub_syncs_received"`
	AutoRollbacks       int64   `json:"auto_rollbacks"`
	ExposuresFlushed    int64   `json:"exposures_flushed"`
	QueuedExposures     int     `json:"queued_exposures"`
}

type flagHealth struct {
	treatmentTotal  int
	treatmentErrors int
}

// ComputeBucket deterministically hashes (flagKey, userID) to a permanent bucket [0, 99].
// Because the bucket never changes, ramping 10% -> 50% -> 100% never flickers existing users.
func ComputeBucket(flagKey, userID string) int {
	sum := sha256.Sum256([]byte(flagKey + ":" + userID))
	return int(binary.BigEndian.Uint32(sum[:4]) % 100)
}

// EvaluateRule checks kill-switch, QA allowlist, country targeting, and progressive rollout %.
func EvaluateRule(flag Flag, userID, country string) (string, string) {
	if !flag.Enabled {
		return "control", "kill_switch"
	}
	for _, allowed := range flag.Allowlist {
		if allowed == userID {
			return "treatment", "allowlist"
		}
	}
	if len(flag.TargetCountries) > 0 {
		upper := strings.ToUpper(strings.TrimSpace(country))
		matched := false
		for _, c := range flag.TargetCountries {
			if c == upper {
				matched = true
				break
			}
		}
		if !matched {
			return "control", "country_mismatch"
		}
	}
	if ComputeBucket(flag.FlagKey, userID) < flag.RolloutPct {
		return "treatment", "rollout_bucket"
	}
	return "control", "rollout_bucket"
}

type FlagEngine struct {
	dbURL         string
	redisURL      string
	batchSize     int
	flushInterval time.Duration

	pool *pgxpool.Pool
	rdb  *redis.Client
	sub  *redis.PubSub

	mu     sync.RWMutex
	cache  map[string]Flag
	health map[string]*flagHealth

	hits             atomic.Int64
	misses           atomic.Int64
	syncEvents       atomic.Int64
	autoRollbacks    atomic.Int64
	exposuresFlushed atomic.Int64

	expCh    chan Exposure
	flushReq chan chan error
	cancel   context.CancelFunc
	wg       sync.WaitGroup
}

func NewFlagEngine(dbURL, redisURL string, batchSize int, flushInterval time.Duration) *FlagEngine {
	return &FlagEngine{
		dbURL:         dbURL,
		redisURL:      redisURL,
		batchSize:     batchSize,
		flushInterval: flushInterval,
		cache:         make(map[string]Flag),
		health:        make(map[string]*flagHealth),
		expCh:         make(chan Exposure, 25000),
		flushReq:      make(chan chan error, 16),
	}
}

func (e *FlagEngine) Start(ctx context.Context) error {
	pool, err := pgxpool.New(ctx, e.dbURL)
	if err != nil {
		return fmt.Errorf("connect postgres: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return fmt.Errorf("ping postgres: %w", err)
	}
	e.pool = pool

	opts, err := redis.ParseURL(e.redisURL)
	if err != nil {
		e.pool.Close()
		return fmt.Errorf("parse redis url: %w", err)
	}
	e.rdb = redis.NewClient(opts)
	if err := e.rdb.Ping(ctx).Err(); err != nil {
		_ = e.rdb.Close()
		e.pool.Close()
		return fmt.Errorf("ping redis: %w", err)
	}

	if err := e.initSchema(ctx); err != nil {
		e.Stop()
		return err
	}
	if err := e.loadAllFlags(ctx); err != nil {
		e.Stop()
		return err
	}

	runCtx, cancel := context.WithCancel(context.Background())
	e.cancel = cancel

	// Wait for Redis subscription handshake so zero Pub/Sub broadcasts are missed
	e.sub = e.rdb.Subscribe(runCtx, pubsubChannel)
	if _, err := e.sub.Receive(ctx); err != nil {
		e.Stop()
		return fmt.Errorf("subscribe redis: %w", err)
	}
	ch := e.sub.Channel()

	e.wg.Add(2)
	go e.listenPubSub(ch)
	go e.flushLoop(runCtx)
	return nil
}

func (e *FlagEngine) Stop() {
	if e.cancel != nil {
		e.cancel()
	}
	if e.sub != nil {
		_ = e.sub.Close()
	}
	e.wg.Wait()
	if e.rdb != nil {
		_ = e.rdb.Close()
	}
	if e.pool != nil {
		e.pool.Close()
	}
}

func (e *FlagEngine) initSchema(ctx context.Context) error {
	ddl := `
	CREATE TABLE IF NOT EXISTS feature_flags (
		flag_key         TEXT PRIMARY KEY,
		enabled          BOOLEAN NOT NULL DEFAULT TRUE,
		rollout_pct      INTEGER NOT NULL CHECK (rollout_pct BETWEEN 0 AND 100),
		target_countries JSONB NOT NULL DEFAULT '[]'::jsonb,
		allowlist        JSONB NOT NULL DEFAULT '[]'::jsonb,
		updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
	);
	CREATE TABLE IF NOT EXISTS exposure_logs (
		id           BIGSERIAL PRIMARY KEY,
		flag_key     TEXT NOT NULL,
		user_id      TEXT NOT NULL,
		variant      TEXT NOT NULL,
		reason       TEXT NOT NULL,
		evaluated_at TIMESTAMPTZ NOT NULL
	);
	CREATE INDEX IF NOT EXISTS idx_exposures_flag_variant
		ON exposure_logs (flag_key, variant);
	`
	_, err := e.pool.Exec(ctx, ddl)
	return err
}

func (e *FlagEngine) loadAllFlags(ctx context.Context) error {
	rows, err := e.pool.Query(ctx, `
		SELECT flag_key, enabled, rollout_pct, target_countries, allowlist
		FROM feature_flags
	`)
	if err != nil {
		return err
	}
	defer rows.Close()

	loaded := make(map[string]Flag)
	for rows.Next() {
		var f Flag
		var countriesRaw, allowRaw []byte
		if err := rows.Scan(&f.FlagKey, &f.Enabled, &f.RolloutPct, &countriesRaw, &allowRaw); err != nil {
			return err
		}
		_ = json.Unmarshal(countriesRaw, &f.TargetCountries)
		_ = json.Unmarshal(allowRaw, &f.Allowlist)
		loaded[f.FlagKey] = f
	}

	e.mu.Lock()
	e.cache = loaded
	e.mu.Unlock()
	return rows.Err()
}

func (e *FlagEngine) listenPubSub(ch <-chan *redis.Message) {
	defer e.wg.Done()
	for msg := range ch {
		var f Flag
		if err := json.Unmarshal([]byte(msg.Payload), &f); err != nil {
			continue
		}
		e.mu.Lock()
		e.cache[f.FlagKey] = f
		if f.Enabled {
			delete(e.health, f.FlagKey)
		}
		e.mu.Unlock()
		e.syncEvents.Add(1)
	}
}

func (e *FlagEngine) UpsertFlag(ctx context.Context, flag Flag) (Flag, error) {
	countries := make([]string, 0, len(flag.TargetCountries))
	for _, c := range flag.TargetCountries {
		if trimmed := strings.ToUpper(strings.TrimSpace(c)); trimmed != "" {
			countries = append(countries, trimmed)
		}
	}
	allowlist := make([]string, len(flag.Allowlist))
	copy(allowlist, flag.Allowlist)

	flag.TargetCountries = countries
	flag.Allowlist = allowlist

	countriesJSON, _ := json.Marshal(countries)
	allowJSON, _ := json.Marshal(allowlist)

	_, err := e.pool.Exec(ctx, `
		INSERT INTO feature_flags (flag_key, enabled, rollout_pct, target_countries, allowlist, updated_at)
		VALUES ($1, $2, $3, $4::jsonb, $5::jsonb, NOW())
		ON CONFLICT (flag_key) DO UPDATE SET
			enabled = EXCLUDED.enabled,
			rollout_pct = EXCLUDED.rollout_pct,
			target_countries = EXCLUDED.target_countries,
			allowlist = EXCLUDED.allowlist,
			updated_at = NOW()
	`, flag.FlagKey, flag.Enabled, flag.RolloutPct, countriesJSON, allowJSON)
	if err != nil {
		return Flag{}, err
	}

	e.mu.Lock()
	e.cache[flag.FlagKey] = flag
	delete(e.health, flag.FlagKey)
	e.mu.Unlock()

	payload, _ := json.Marshal(flag)
	if err := e.rdb.Publish(ctx, pubsubChannel, payload).Err(); err != nil {
		return Flag{}, fmt.Errorf("publish redis update: %w", err)
	}
	return flag, nil
}

func (e *FlagEngine) KillFlag(ctx context.Context, flagKey string) (Flag, bool, error) {
	var f Flag
	var countriesRaw, allowRaw []byte
	err := e.pool.QueryRow(ctx, `
		UPDATE feature_flags
		SET enabled = FALSE, updated_at = NOW()
		WHERE flag_key = $1
		RETURNING flag_key, enabled, rollout_pct, target_countries, allowlist
	`, flagKey).Scan(&f.FlagKey, &f.Enabled, &f.RolloutPct, &countriesRaw, &allowRaw)

	if errors.Is(err, pgx.ErrNoRows) {
		return Flag{}, false, nil
	}
	if err != nil {
		return Flag{}, false, err
	}
	_ = json.Unmarshal(countriesRaw, &f.TargetCountries)
	_ = json.Unmarshal(allowRaw, &f.Allowlist)

	e.mu.Lock()
	e.cache[f.FlagKey] = f
	e.mu.Unlock()

	payload, _ := json.Marshal(f)
	if err := e.rdb.Publish(ctx, pubsubChannel, payload).Err(); err != nil {
		return Flag{}, true, fmt.Errorf("publish kill-switch: %w", err)
	}
	return f, true, nil
}

// RecordOutcome tracks treatment error rates and triggers an automatic global kill-switch
// if errors exceed 5% across at least 20 canary requests.
func (e *FlagEngine) RecordOutcome(ctx context.Context, flagKey, variant string, isError bool) (bool, error) {
	if variant != "treatment" {
		return false, nil
	}

	shouldRollback := false
	e.mu.Lock()
	flag, ok := e.cache[flagKey]
	if ok && flag.Enabled {
		h := e.health[flagKey]
		if h == nil {
			h = &flagHealth{}
			e.health[flagKey] = h
		}
		h.treatmentTotal++
		if isError {
			h.treatmentErrors++
		}
		if h.treatmentTotal >= rollbackMinSamples &&
			float64(h.treatmentErrors)/float64(h.treatmentTotal) > rollbackErrorThreshold {
			flag.Enabled = false
			e.cache[flagKey] = flag
			shouldRollback = true
		}
	}
	e.mu.Unlock()

	if shouldRollback {
		_, found, err := e.KillFlag(ctx, flagKey)
		if err != nil {
			return false, err
		}
		if found {
			e.autoRollbacks.Add(1)
			return true, nil
		}
	}
	return false, nil
}

func (e *FlagEngine) FetchFlagFromDB(ctx context.Context, flagKey string) (Flag, bool, error) {
	var f Flag
	var countriesRaw, allowRaw []byte
	err := e.pool.QueryRow(ctx, `
		SELECT flag_key, enabled, rollout_pct, target_countries, allowlist
		FROM feature_flags
		WHERE flag_key = $1
	`, flagKey).Scan(&f.FlagKey, &f.Enabled, &f.RolloutPct, &countriesRaw, &allowRaw)

	if errors.Is(err, pgx.ErrNoRows) {
		return Flag{}, false, nil
	}
	if err != nil {
		return Flag{}, false, err
	}
	_ = json.Unmarshal(countriesRaw, &f.TargetCountries)
	_ = json.Unmarshal(allowRaw, &f.Allowlist)
	return f, true, nil
}

func (e *FlagEngine) EvictLocalCache(flagKey string) {
	e.mu.Lock()
	delete(e.cache, flagKey)
	e.mu.Unlock()
}

func (e *FlagEngine) Evaluate(ctx context.Context, flagKey, userID, country string, recordExposure bool) (EvalResult, bool, error) {
	e.mu.RLock()
	flag, ok := e.cache[flagKey]
	e.mu.RUnlock()

	if ok {
		e.hits.Add(1)
	} else {
		e.misses.Add(1)
		var found bool
		var err error
		flag, found, err = e.FetchFlagFromDB(ctx, flagKey)
		if err != nil || !found {
			return EvalResult{}, found, err
		}
		e.mu.Lock()
		e.cache[flagKey] = flag
		e.mu.Unlock()
	}

	variant, reason := EvaluateRule(flag, userID, country)
	if recordExposure {
		select {
		case e.expCh <- Exposure{
			FlagKey:     flagKey,
			UserID:      userID,
			Variant:     variant,
			Reason:      reason,
			EvaluatedAt: time.Now().UTC(),
		}:
		default:
			// Shed telemetry rather than blocking user-facing flag checks under spike load
		}
	}

	return EvalResult{
		FlagKey: flagKey,
		UserID:  userID,
		Variant: variant,
		Reason:  reason,
	}, true, nil
}

func (e *FlagEngine) writeBatch(ctx context.Context, batch []Exposure) error {
	if len(batch) == 0 {
		return nil
	}
	rows := make([][]any, len(batch))
	for i, ex := range batch {
		rows[i] = []any{ex.FlagKey, ex.UserID, ex.Variant, ex.Reason, ex.EvaluatedAt}
	}
	_, err := e.pool.CopyFrom(
		ctx,
		pgx.Identifier{"exposure_logs"},
		[]string{"flag_key", "user_id", "variant", "reason", "evaluated_at"},
		pgx.CopyFromRows(rows),
	)
	if err == nil {
		e.exposuresFlushed.Add(int64(len(batch)))
	}
	return err
}

func (e *FlagEngine) FlushNow(ctx context.Context) error {
	done := make(chan error, 1)
	select {
	case e.flushReq <- done:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (e *FlagEngine) flushLoop(ctx context.Context) {
	defer e.wg.Done()
	ticker := time.NewTicker(e.flushInterval)
	defer ticker.Stop()

	batch := make([]Exposure, 0, e.batchSize)

	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		writeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := e.writeBatch(writeCtx, batch)
		batch = batch[:0]
		return err
	}

	drain := func() {
		for {
			select {
			case ex := <-e.expCh:
				batch = append(batch, ex)
				if len(batch) >= e.batchSize {
					_ = flush()
				}
			default:
				return
			}
		}
	}

	for {
		select {
		case ex := <-e.expCh:
			batch = append(batch, ex)
			if len(batch) >= e.batchSize {
				_ = flush()
			}
		case <-ticker.C:
			_ = flush()
		case done := <-e.flushReq:
			drain()
			done <- flush()
		case <-ctx.Done():
			drain()
			_ = flush()
			return
		}
	}
}

func (e *FlagEngine) GetRolloutSummary(ctx context.Context, flagKey string) ([]RolloutSummary, error) {
	rows, err := e.pool.Query(ctx, `
		WITH counts AS (
			SELECT variant, COUNT(*) AS exposures, COUNT(DISTINCT user_id) AS unique_users
			FROM exposure_logs
			WHERE flag_key = $1
			GROUP BY variant
		)
		SELECT
			variant,
			exposures,
			unique_users,
			ROUND(100.0 * exposures / NULLIF(SUM(exposures) OVER (), 0), 2)::float8 AS traffic_pct
		FROM counts
		ORDER BY exposures DESC
	`, flagKey)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]RolloutSummary, 0)
	for rows.Next() {
		var s RolloutSummary
		if err := rows.Scan(&s.Variant, &s.Exposures, &s.UniqueUsers, &s.TrafficPct); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (e *FlagEngine) Metrics() EngineMetrics {
	e.mu.RLock()
	cached := len(e.cache)
	e.mu.RUnlock()

	hits := e.hits.Load()
	misses := e.misses.Load()
	total := hits + misses
	hitRate := 0.0
	if total > 0 {
		hitRate = float64(hits) / float64(total) * 100.0
	}
	return EngineMetrics{
		CachedFlags:         cached,
		CacheHits:           hits,
		CacheMisses:         misses,
		HitRatePct:          hitRate,
		PubSubSyncsReceived: e.syncEvents.Load(),
		AutoRollbacks:       e.autoRollbacks.Load(),
		ExposuresFlushed:    e.exposuresFlushed.Load(),
		QueuedExposures:     len(e.expCh),
	}
}