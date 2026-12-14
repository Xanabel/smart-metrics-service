package cache

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"

	"smart-metrics-service/models"
)

const LatestAnalysisKey = "smart-metrics:analysis:latest"
const LatestSequenceKey = "smart-metrics:analysis:sequence"

var ErrCacheMiss = errors.New("analysis not found in cache")

var setLatestScript = redis.NewScript(`
local current = redis.call('GET', KEYS[2])
local incoming = tonumber(ARGV[1])

if current and tonumber(current) >= incoming then
    return 0
end

redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
redis.call('SET', KEYS[2], ARGV[1])

return 1
`)

type RedisCache struct {
	client *redis.Client
	ttl    time.Duration
}

func NewRedisCache(
	address string,
	password string,
	ttl time.Duration,
) *RedisCache {
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}

	client := redis.NewClient(&redis.Options{
		Addr:         address,
		Password:     password,
		DB:           0,
		PoolSize:     20,
		MinIdleConns: 2,
		DialTimeout:  3 * time.Second,
		ReadTimeout:  2 * time.Second,
		WriteTimeout: 2 * time.Second,
	})

	return &RedisCache{
		client: client,
		ttl:    ttl,
	}
}

func (c *RedisCache) Ping(ctx context.Context) error {
	return c.client.Ping(ctx).Err()
}

func (c *RedisCache) SetLatest(
	ctx context.Context,
	result models.AnalysisResult,
) error {
	data, err := json.Marshal(result)
	if err != nil {
		return err
	}

	if result.Sequence <= 0 {
		return errors.New("invalid analysis sequence")
	}

	return setLatestScript.Run(
		ctx,
		c.client,
		[]string{
			LatestAnalysisKey,
			LatestSequenceKey,
		},
		result.Sequence,
		string(data),
		c.ttl.Milliseconds(),
	).Err()
}

func (c *RedisCache) GetLatest(
	ctx context.Context,
) (models.AnalysisResult, error) {
	data, err := c.client.Get(
		ctx,
		LatestAnalysisKey,
	).Bytes()

	if errors.Is(err, redis.Nil) {
		return models.AnalysisResult{}, ErrCacheMiss
	}

	if err != nil {
		return models.AnalysisResult{}, err
	}

	var result models.AnalysisResult

	if err := json.Unmarshal(data, &result); err != nil {
		return models.AnalysisResult{}, err
	}

	return result, nil
}

func (c *RedisCache) DeleteLatest(
	ctx context.Context,
) error {
	return c.client.Del(ctx, LatestAnalysisKey).Err()
}

func (c *RedisCache) Close() error {
	return c.client.Close()
}
