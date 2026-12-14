package cache

import (
	"context"
	"errors"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"smart-metrics-service/analytics"
	"smart-metrics-service/models"
)

func TestSnapshotConsistency(t *testing.T) {
	addr := os.Getenv("REDIS_TEST_ADDR")

	if addr == "" {
		t.Skip("REDIS_TEST_ADDR is not configured")
	}

	if addr != "smart-metrics-redis-test:6379" {
		t.Fatal("snapshot test requires isolated test Redis")
	}

	ctx, cancel := context.WithTimeout(
		context.Background(),
		15*time.Second,
	)
	defer cancel()

	client := redis.NewClient(&redis.Options{
		Addr: addr,
		DB:   14,
	})
	defer client.Close()

	c := &RedisCache{
		client: client,
		ttl:    5 * time.Minute,
	}

	keys := []string{
		LatestAnalysisKey,
		LatestSequenceKey,
		LatestSnapshotKey,
	}

	if err := client.Del(ctx, keys...).Err(); err != nil {
		t.Fatal(err)
	}

	defer client.Del(context.Background(), keys...)

	history := make([]models.Metric, 50)

	for i := range history {
		history[i] = models.Metric{
			CPU: float64(48 + i%5),
			RPS: float64(980 + i%41),
		}
	}

	snapshot := models.AnalysisSnapshot{
		Sequence: 1051,
		Metric: models.Metric{
			Timestamp: time.Now().UTC(),
			CPU:       95,
			RPS:       3000,
		},
		History:    history,
		WindowSize: 50,
		Threshold:  2.0,
	}

	result, err := analytics.Recompute(
		ctx,
		snapshot.Metric,
		snapshot.History,
		snapshot.Sequence,
		snapshot.WindowSize,
		snapshot.Threshold,
	)
	if err != nil {
		t.Fatal(err)
	}

	if err := c.SetLatestWithSnapshot(
		ctx, result, snapshot,
	); err != nil {
		t.Fatal(err)
	}

	cached, err := c.GetLatest(ctx)
	if err != nil {
		t.Fatal(err)
	}

	stored, err := c.GetLatestSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}

	recomputed, err := analytics.Recompute(
		ctx,
		stored.Metric,
		stored.History,
		stored.Sequence,
		stored.WindowSize,
		stored.Threshold,
	)
	if err != nil {
		t.Fatal(err)
	}

	if !reflect.DeepEqual(cached, recomputed) {
		t.Fatal("cached and recomputed results differ")
	}

	t.Log("Cached and recomputed results: identical")
	t.Logf("Sequence: %d", cached.Sequence)
	t.Logf("Anomaly detected: %t", cached.IsAnomaly)

	staleSnapshot := snapshot
	staleSnapshot.Sequence = 1050
	staleSnapshot.Metric.CPU = 50

	staleResult, err := analytics.Recompute(
		ctx,
		staleSnapshot.Metric,
		staleSnapshot.History,
		staleSnapshot.Sequence,
		staleSnapshot.WindowSize,
		staleSnapshot.Threshold,
	)
	if err != nil {
		t.Fatal(err)
	}

	if err := c.SetLatestWithSnapshot(
		ctx, staleResult, staleSnapshot,
	); err != nil {
		t.Fatal(err)
	}

	cachedAfter, err := c.GetLatest(ctx)
	if err != nil {
		t.Fatal(err)
	}

	snapshotAfter, err := c.GetLatestSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if !reflect.DeepEqual(cached, cachedAfter) ||
		!reflect.DeepEqual(stored, snapshotAfter) {
		t.Fatal("stale write modified stored data")
	}

	t.Log("Stale result and snapshot rejected: OK")

	cacheTTL, err := client.TTL(
		ctx, LatestAnalysisKey,
	).Result()
	if err != nil {
		t.Fatal(err)
	}

	snapshotTTL, err := client.TTL(
		ctx, LatestSnapshotKey,
	).Result()
	if err != nil {
		t.Fatal(err)
	}

	if cacheTTL <= 0 {
		t.Fatal("cached result must have a positive TTL")
	}

	if snapshotTTL != time.Duration(-1) {
		t.Fatal("snapshot must not expire")
	}

	t.Logf("Cache TTL: %s", cacheTTL)
	t.Log("Snapshot persistence: OK")

	if err := c.DeleteLatest(ctx); err != nil {
		t.Fatal(err)
	}

	if _, err := c.GetLatest(ctx); !errors.Is(
		err, ErrCacheMiss,
	) {
		t.Fatalf("expected cache miss, got: %v", err)
	}

	stored, err = c.GetLatestSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}

	recomputed, err = analytics.Recompute(
		ctx,
		stored.Metric,
		stored.History,
		stored.Sequence,
		stored.WindowSize,
		stored.Threshold,
	)
	if err != nil {
		t.Fatal(err)
	}

	if !reflect.DeepEqual(cached, recomputed) {
		t.Fatal("recomputation after cache miss differs")
	}

	t.Log("Cache miss simulation: OK")
	t.Log("Recomputation without cached result: OK")
	t.Log("Snapshot consistency: OK")
}
