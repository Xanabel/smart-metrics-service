package cache

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/redis/go-redis/v9"

	"smart-metrics-service/models"
)

const LatestSnapshotKey = "smart-metrics:analysis:snapshot"

var ErrSnapshotMiss = errors.New("analysis snapshot not found")

var setLatestWithSnapshotScript = redis.NewScript(`
local current = redis.call('GET', KEYS[2])
local incoming = tonumber(ARGV[1])

if current and tonumber(current) >= incoming then
    return 0
end

redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
redis.call('SET', KEYS[2], ARGV[1])
redis.call('SET', KEYS[3], ARGV[4])

return 1
`)

func (c *RedisCache) SetLatestWithSnapshot(
	ctx context.Context,
	result models.AnalysisResult,
	snapshot models.AnalysisSnapshot,
) error {
	if result.Sequence <= 0 {
		return errors.New("invalid analysis sequence")
	}

	if snapshot.Sequence != result.Sequence {
		return errors.New("snapshot sequence mismatch")
	}

	if err := snapshot.Metric.Validate(); err != nil {
		return err
	}

	if snapshot.WindowSize < 2 ||
		len(snapshot.History) > snapshot.WindowSize {
		return errors.New("invalid snapshot window")
	}

	resultData, err := json.Marshal(result)
	if err != nil {
		return err
	}

	snapshotData, err := json.Marshal(snapshot)
	if err != nil {
		return err
	}

	return setLatestWithSnapshotScript.Run(
		ctx,
		c.client,
		[]string{
			LatestAnalysisKey,
			LatestSequenceKey,
			LatestSnapshotKey,
		},
		result.Sequence,
		string(resultData),
		c.ttl.Milliseconds(),
		string(snapshotData),
	).Err()
}

func (c *RedisCache) GetLatestSnapshot(
	ctx context.Context,
) (models.AnalysisSnapshot, error) {
	data, err := c.client.Get(
		ctx,
		LatestSnapshotKey,
	).Bytes()

	if errors.Is(err, redis.Nil) {
		return models.AnalysisSnapshot{}, ErrSnapshotMiss
	}

	if err != nil {
		return models.AnalysisSnapshot{}, err
	}

	var snapshot models.AnalysisSnapshot

	if err := json.Unmarshal(
		data, &snapshot,
	); err != nil {
		return models.AnalysisSnapshot{}, err
	}

	return snapshot, nil
}
