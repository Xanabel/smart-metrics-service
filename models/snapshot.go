package models

type AnalysisSnapshot struct {
	Sequence   int64    `json:"sequence"`
	Metric     Metric   `json:"metric"`
	History    []Metric `json:"history"`
	WindowSize int      `json:"window_size"`
	Threshold  float64  `json:"threshold"`
}
