package analytics

import (
	"context"
	"fmt"

	"smart-metrics-service/models"
)

func Recompute(
	ctx context.Context,
	metric models.Metric,
	history []models.Metric,
	sequence int64,
	windowSize int,
	threshold float64,
) (models.AnalysisResult, error) {
	if err := ctx.Err(); err != nil {
		return models.AnalysisResult{}, err
	}

	if err := metric.Validate(); err != nil {
		return models.AnalysisResult{}, err
	}

	if sequence <= 0 {
		return models.AnalysisResult{},
			fmt.Errorf("invalid analysis sequence")
	}

	if windowSize < 2 {
		return models.AnalysisResult{},
			fmt.Errorf("invalid window size")
	}

	if threshold <= 0 {
		return models.AnalysisResult{},
			fmt.Errorf("invalid anomaly threshold")
	}

	if len(history) > windowSize {
		return models.AnalysisResult{},
			fmt.Errorf("history exceeds window size")
	}

	engine := &Engine{
		windowSize: windowSize,
		threshold:  threshold,
		cpuHistory: make([]float64, 0, windowSize),
		rpsHistory: make([]float64, 0, windowSize),
	}

	for _, item := range history {
		engine.cpuHistory = append(
			engine.cpuHistory,
			item.CPU,
		)

		engine.rpsHistory = append(
			engine.rpsHistory,
			item.RPS,
		)
	}

	result, err := engine.calculate(ctx, metric)
	if err != nil {
		return models.AnalysisResult{}, err
	}

	result.Sequence = sequence

	return result, nil
}
