package cache

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestRejectStaleResult(t *testing.T) {
	address := os.Getenv("REDIS_TEST_ADDR")

	if address == "" {
		t.Skip("REDIS_TEST_ADDR is not configured")
	}

	ctx, cancel := context.WithTimeout(
		context.Background(),
		10*time.Second,
	)
	defer cancel()

	client := redis.NewClient(&redis.Options{
		Addr: address,
	})
	defer client.Close()

	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}

	resultKey := "smart-metrics:test:latest"
	sequenceKey := "smart-metrics:test:sequence"

	keys := []string{
		resultKey,
		sequenceKey,
	}

	if err := client.Del(ctx, keys...).Err(); err != nil {
		t.Fatal(err)
	}

	defer client.Del(context.Background(), keys...)

	newResult := `{"sequence":258,"cpu":50}`
	oldResult := `{"sequence":257,"cpu":95}`

	saved, err := setLatestScript.Run(
		ctx,
		client,
		keys,
		258,
		newResult,
		300000,
	).Int()

	if err != nil {
		t.Fatal(err)
	}

	if saved != 1 {
		t.Fatal("new result was not saved")
	}

	rejected, err := setLatestScript.Run(
		ctx,
		client,
		keys,
		257,
		oldResult,
		300000,
	).Int()

	if err != nil {
		t.Fatal(err)
	}

	if rejected != 0 {
		t.Fatal("stale result was not rejected")
	}

	stored, err := client.Get(ctx, resultKey).Result()

	if err != nil {
		t.Fatal(err)
	}

	if stored != newResult {
		t.Fatal("latest result was overwritten")
	}

	sequence, err := client.Get(
		ctx,
		sequenceKey,
	).Int64()

	if err != nil {
		t.Fatal(err)
	}

	if sequence != 258 {
		t.Fatalf("expected 258, got %d", sequence)
	}

	t.Log("New sequence 258: accepted")
	t.Log("Old sequence 257: rejected")
	t.Logf("Stored sequence: %d", sequence)
	t.Log("Stale write protection: OK")
}
