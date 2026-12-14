package models

import (
	"errors"
	"math"
	"time"
)

type Metric struct {
	Timestamp time.Time `json:"timestamp"`
	CPU       float64   `json:"cpu"`
	RPS       float64   `json:"rps"`
}

type AnalysisResult struct {
	Sequence     int64     `json:"sequence"`
	Timestamp    time.Time `json:"timestamp"`
	CPU          float64   `json:"cpu"`
	RPS          float64   `json:"rps"`
	AverageCPU   float64   `json:"average_cpu"`
	AverageRPS   float64   `json:"average_rps"`
	PredictedCPU float64   `json:"predicted_cpu"`
	PredictedRPS float64   `json:"predicted_rps"`
	CPUZScore    float64   `json:"cpu_z_score"`
	RPSZScore    float64   `json:"rps_z_score"`
	CPUAnomaly   bool      `json:"cpu_anomaly"`
	RPSAnomaly   bool      `json:"rps_anomaly"`
	IsAnomaly    bool      `json:"is_anomaly"`
	WindowSize   int       `json:"window_size"`
	WindowReady  bool      `json:"window_ready"`
}

func (m Metric) Validate() error {
	if m.Timestamp.IsZero() {
		return errors.New("timestamp is required")
	}

	if math.IsNaN(m.CPU) || math.IsInf(m.CPU, 0) {
		return errors.New("CPU must be a finite number")
	}

	if m.CPU < 0 || m.CPU > 100 {
		return errors.New("CPU must be between 0 and 100")
	}

	if math.IsNaN(m.RPS) || math.IsInf(m.RPS, 0) {
		return errors.New("RPS must be a finite number")
	}

	if m.RPS < 0 {
		return errors.New("RPS cannot be negative")
	}

	return nil
}
