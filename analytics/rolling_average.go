package analytics

import "math"

const DefaultWindowSize = 50

func Mean(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}

	var sum float64

	for _, value := range values {
		sum += value
	}

	return sum / float64(len(values))
}

func StandardDeviation(values []float64) float64 {
	if len(values) < 2 {
		return 0
	}

	mean := Mean(values)
	var variance float64

	for _, value := range values {
		diff := value - mean
		variance += diff * diff
	}

	variance /= float64(len(values))

	return math.Sqrt(variance)
}

func RollingAverage(values []float64, windowSize int) float64 {
	if windowSize <= 0 || len(values) == 0 {
		return 0
	}

	if len(values) > windowSize {
		values = values[len(values)-windowSize:]
	}

	return Mean(values)
}

func PredictNext(values []float64, windowSize int) float64 {
	return RollingAverage(values, windowSize)
}
