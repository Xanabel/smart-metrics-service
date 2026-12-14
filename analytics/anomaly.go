package analytics

import "math"

const DefaultAnomalyThreshold = 2.0

func ZScore(value float64, history []float64) float64 {
	if len(history) < 2 {
		return 0
	}

	mean := Mean(history)
	stddev := StandardDeviation(history)

	if stddev == 0 {
		return 0
	}

	return (value - mean) / stddev
}

func DetectAnomaly(
	value float64,
	history []float64,
	threshold float64,
) (float64, bool) {
	if len(history) < 2 || threshold <= 0 {
		return 0, false
	}

	mean := Mean(history)
	stddev := StandardDeviation(history)

	if stddev == 0 {
		return 0, value != mean
	}

	score := ZScore(value, history)

	return score, math.Abs(score) > threshold
}
