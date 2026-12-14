package analytics

import (
	"context"
	"errors"

	"smart-metrics-service/models"
)

type HistoryStore interface {
	AppendHistory(
		ctx context.Context,
		metric models.Metric,
		windowSize int,
	) ([]models.Metric, int64, error)
}

type analysisResponse struct {
	result   models.AnalysisResult
	snapshot models.AnalysisSnapshot
	err      error
}

type analysisRequest struct {
	ctx          context.Context
	metric       models.Metric
	withSnapshot bool
	result       chan analysisResponse
}

type Engine struct {
	windowSize int
	threshold  float64
	cpuHistory []float64
	rpsHistory []float64
	store      HistoryStore
	requests   chan analysisRequest
	done       chan struct{}
}

func NewEngine(windowSize int, threshold float64) *Engine {
	if windowSize < 2 {
		windowSize = DefaultWindowSize
	}

	if threshold <= 0 {
		threshold = DefaultAnomalyThreshold
	}

	return &Engine{
		windowSize: windowSize,
		threshold:  threshold,
		cpuHistory: make([]float64, 0, windowSize),
		rpsHistory: make([]float64, 0, windowSize),
		requests:   make(chan analysisRequest, 4096),
		done:       make(chan struct{}),
	}
}

func (e *Engine) SetHistoryStore(store HistoryStore) {
	e.store = store
}

func (e *Engine) Start(ctx context.Context) {
	go func() {
		defer close(e.done)

		for {
			select {
			case <-ctx.Done():
				return

			case request := <-e.requests:
				if err := request.ctx.Err(); err != nil {
					request.result <- analysisResponse{
						err: err,
					}
					continue
				}

				result, snapshot, err := e.calculateInternal(
					request.ctx,
					request.metric,
					request.withSnapshot,
				)

				request.result <- analysisResponse{
					result:   result,
					snapshot: snapshot,
					err:      err,
				}
			}
		}
	}()
}

func (e *Engine) Analyze(
	ctx context.Context,
	metric models.Metric,
) (models.AnalysisResult, error) {
	response := e.submit(ctx, metric, false)
	return response.result, response.err
}

func (e *Engine) AnalyzeWithSnapshot(
	ctx context.Context,
	metric models.Metric,
) (
	models.AnalysisResult,
	models.AnalysisSnapshot,
	error,
) {
	response := e.submit(ctx, metric, true)

	return response.result,
		response.snapshot,
		response.err
}

func (e *Engine) submit(
	ctx context.Context,
	metric models.Metric,
	withSnapshot bool,
) analysisResponse {
	if err := metric.Validate(); err != nil {
		return analysisResponse{err: err}
	}

	request := analysisRequest{
		ctx:          ctx,
		metric:       metric,
		withSnapshot: withSnapshot,
		result:       make(chan analysisResponse, 1),
	}

	select {
	case e.requests <- request:
	case <-ctx.Done():
		return analysisResponse{err: ctx.Err()}
	case <-e.done:
		return analysisResponse{
			err: errors.New("analytics engine stopped"),
		}
	}

	select {
	case response := <-request.result:
		return response
	case <-ctx.Done():
		return analysisResponse{err: ctx.Err()}
	case <-e.done:
		return analysisResponse{
			err: errors.New("analytics engine stopped"),
		}
	}
}

func (e *Engine) calculate(
	ctx context.Context,
	metric models.Metric,
) (models.AnalysisResult, error) {
	result, _, err := e.calculateInternal(
		ctx, metric, false,
	)

	return result, err
}

func (e *Engine) calculateInternal(
	ctx context.Context,
	metric models.Metric,
	withSnapshot bool,
) (
	models.AnalysisResult,
	models.AnalysisSnapshot,
	error,
) {
	var sequence int64
	var snapshot models.AnalysisSnapshot

	if e.store != nil {
		history, seq, err := e.store.AppendHistory(
			ctx,
			metric,
			e.windowSize,
		)

		if err != nil {
			return models.AnalysisResult{},
				models.AnalysisSnapshot{}, err
		}

		sequence = seq

		e.cpuHistory = e.cpuHistory[:0]
		e.rpsHistory = e.rpsHistory[:0]

		for _, item := range history {
			e.cpuHistory = append(
				e.cpuHistory, item.CPU,
			)

			e.rpsHistory = append(
				e.rpsHistory, item.RPS,
			)
		}

		if withSnapshot {
			snapshot.History = history
		}
	} else if withSnapshot {
		snapshot.History = make(
			[]models.Metric,
			len(e.cpuHistory),
		)

		for i := range e.cpuHistory {
			snapshot.History[i] = models.Metric{
				CPU: e.cpuHistory[i],
				RPS: e.rpsHistory[i],
			}
		}
	}

	if withSnapshot {
		snapshot.Sequence = sequence
		snapshot.Metric = metric
		snapshot.WindowSize = e.windowSize
		snapshot.Threshold = e.threshold
	}

	ready := len(e.cpuHistory) >= e.windowSize

	var cpuZScore, rpsZScore float64
	var cpuAnomaly, rpsAnomaly bool

	if ready {
		cpuZScore, cpuAnomaly = DetectAnomaly(
			metric.CPU,
			e.cpuHistory,
			e.threshold,
		)

		rpsZScore, rpsAnomaly = DetectAnomaly(
			metric.RPS,
			e.rpsHistory,
			e.threshold,
		)
	}

	e.cpuHistory = appendWindow(
		e.cpuHistory,
		metric.CPU,
		e.windowSize,
	)

	e.rpsHistory = appendWindow(
		e.rpsHistory,
		metric.RPS,
		e.windowSize,
	)

	averageCPU := RollingAverage(
		e.cpuHistory,
		e.windowSize,
	)

	averageRPS := RollingAverage(
		e.rpsHistory,
		e.windowSize,
	)

	result := models.AnalysisResult{
		Sequence:     sequence,
		Timestamp:    metric.Timestamp,
		CPU:          metric.CPU,
		RPS:          metric.RPS,
		AverageCPU:   averageCPU,
		AverageRPS:   averageRPS,
		PredictedCPU: averageCPU,
		PredictedRPS: averageRPS,
		CPUZScore:    cpuZScore,
		RPSZScore:    rpsZScore,
		CPUAnomaly:   cpuAnomaly,
		RPSAnomaly:   rpsAnomaly,
		IsAnomaly:    cpuAnomaly || rpsAnomaly,
		WindowSize:   len(e.cpuHistory),
		WindowReady:  ready,
	}

	return result, snapshot, nil
}

func appendWindow(
	history []float64,
	value float64,
	windowSize int,
) []float64 {
	if len(history) < windowSize {
		return append(history, value)
	}

	copy(history, history[1:])
	history[len(history)-1] = value

	return history
}
