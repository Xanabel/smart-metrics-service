package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/redis/go-redis/v9"
	"smart-metrics-service/models"
)

const HistoryKey = "smart-metrics:history"
const SequenceKey = "smart-metrics:sequence"

var appendHistoryScript = redis.NewScript(`
local history = redis.call('LRANGE', KEYS[1], 0, -1)
local sequence = redis.call('INCR', KEYS[2])
redis.call('RPUSH', KEYS[1], ARGV[1])
redis.call('LTRIM', KEYS[1], -tonumber(ARGV[2]), -1)
return {sequence, history}
`)

func encodeHistoryMetric(metric models.Metric) string {
	return strconv.FormatFloat(metric.CPU, 'g', -1, 64) + "," +
		strconv.FormatFloat(metric.RPS, 'g', -1, 64)
}

func decodeHistoryMetric(raw string) (models.Metric, error) {
	var item models.Metric
	if strings.HasPrefix(strings.TrimSpace(raw), "{") {
		if err := json.Unmarshal([]byte(raw), &item); err != nil {
			return item, err
		}
	} else {
		cpu, rps, ok := strings.Cut(raw, ",")
		if !ok {
			return item, fmt.Errorf("invalid compact history item")
		}
		var err error
		item.CPU, err = strconv.ParseFloat(cpu, 64)
		if err != nil {
			return item, fmt.Errorf("invalid history CPU: %w", err)
		}
		item.RPS, err = strconv.ParseFloat(rps, 64)
		if err != nil {
			return item, fmt.Errorf("invalid history RPS: %w", err)
		}
	}
	if math.IsNaN(item.CPU) || math.IsInf(item.CPU, 0) || item.CPU < 0 || item.CPU > 100 ||
		math.IsNaN(item.RPS) || math.IsInf(item.RPS, 0) || item.RPS < 0 {
		return item, fmt.Errorf("invalid history metric values")
	}
	return item, nil
}

func (c *RedisCache) AppendHistory(ctx context.Context, metric models.Metric, windowSize int) ([]models.Metric, int64, error) {
	if windowSize < 2 {
		return nil, 0, fmt.Errorf("invalid window size")
	}
	if err := metric.Validate(); err != nil {
		return nil, 0, err
	}
	values, err := appendHistoryScript.Run(ctx, c.client,
		[]string{HistoryKey, SequenceKey}, encodeHistoryMetric(metric), windowSize).Slice()
	if err != nil {
		return nil, 0, err
	}
	if len(values) != 2 {
		return nil, 0, fmt.Errorf("invalid Redis response")
	}
	sequence, ok := values[0].(int64)
	if !ok {
		return nil, 0, fmt.Errorf("invalid sequence")
	}
	items, ok := values[1].([]interface{})
	if !ok {
		return nil, 0, fmt.Errorf("invalid history")
	}
	history := make([]models.Metric, len(items))
	for i, value := range items {
		raw, ok := value.(string)
		if !ok {
			return nil, 0, fmt.Errorf("invalid history item")
		}
		history[i], err = decodeHistoryMetric(raw)
		if err != nil {
			return nil, 0, fmt.Errorf("history item %d: %w", i, err)
		}
	}
	return history, sequence, nil
}
