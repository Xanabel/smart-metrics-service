package cache

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"smart-metrics-service/models"
)

func TestHistoryMigration(t *testing.T) {
	addr := os.Getenv("REDIS_TEST_ADDR")

	if addr == "" {
		t.Skip("REDIS_TEST_ADDR is not configured")
	}

	if addr != "smart-metrics-redis-test:6379" {
		t.Fatal("migration test requires isolated test Redis")
	}

	ctx, cancel := context.WithTimeout(
		context.Background(),
		10*time.Second,
	)
	defer cancel()

	client := redis.NewClient(&redis.Options{
		Addr: addr,
		DB:   15,
	})
	defer client.Close()

	c := &RedisCache{client: client}

	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}

	if err := client.Del(
		ctx, HistoryKey, SequenceKey,
	).Err(); err != nil {
		t.Fatal(err)
	}

	defer client.Del(
		context.Background(),
		HistoryKey,
		SequenceKey,
	)

	legacy := `{"timestamp":"2026-12-10T12:00:00Z","cpu":50.25,"rps":1001.5}`

	for i := 0; i < 50; i++ {
		if err := client.RPush(
			ctx, HistoryKey, legacy,
		).Err(); err != nil {
			t.Fatal(err)
		}
	}

	if err := client.Set(
		ctx, SequenceKey, 1000, 0,
	).Err(); err != nil {
		t.Fatal(err)
	}

	t.Log("Legacy JSON history: 50 records")

	metric := models.Metric{
		Timestamp: time.Now().UTC(),
		CPU:       51.75,
		RPS:       1020.5,
	}

	history, sequence, err := c.AppendHistory(
		ctx, metric, 50,
	)
	if err != nil {
		t.Fatal(err)
	}

	if sequence != 1001 {
		t.Fatalf("unexpected sequence: %d", sequence)
	}

	if len(history) != 50 {
		t.Fatalf("unexpected history size: %d", len(history))
	}

	for _, item := range history {
		if item.CPU != 50.25 || item.RPS != 1001.5 {
			t.Fatalf("legacy data corrupted: %+v", item)
		}
	}

	t.Log("Legacy JSON decoding: OK")

	items, err := client.LRange(
		ctx, HistoryKey, 0, -1,
	).Result()
	if err != nil {
		t.Fatal(err)
	}

	if len(items) != 50 {
		t.Fatalf("unexpected Redis list size: %d", len(items))
	}

	last := items[len(items)-1]

	if last != "51.75,1020.5" {
		t.Fatalf("unexpected compact format: %q", last)
	}

	t.Log("Mixed JSON and compact history: OK")

	for i := 0; i < 49; i++ {
		_, sequence, err = c.AppendHistory(
			ctx, metric, 50,
		)
		if err != nil {
			t.Fatal(err)
		}
	}

	items, err = client.LRange(
		ctx, HistoryKey, 0, -1,
	).Result()
	if err != nil {
		t.Fatal(err)
	}

	if len(items) != 50 {
		t.Fatalf("unexpected final window: %d", len(items))
	}

	for _, item := range items {
		if strings.HasPrefix(item, "{") {
			t.Fatal("legacy JSON record remains")
		}

		if item != "51.75,1020.5" {
			t.Fatalf("unexpected record: %q", item)
		}
	}

	if sequence != 1050 {
		t.Fatalf("unexpected final sequence: %d", sequence)
	}

	t.Log("Compact history: 50 records")
	t.Logf("Final sequence: %d", sequence)
	t.Log("History migration: OK")
}
