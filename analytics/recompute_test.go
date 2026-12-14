package analytics

import (
	"context"
	"reflect"
	"testing"
	"time"

	"smart-metrics-service/models"
)

func TestRecomputeEquivalent(t *testing.T) {
	cases := []struct {
		name        string
		historySize int
		cpu         float64
		rps         float64
	}{
		{"EmptyWindow", 0, 50, 1000},
		{"PartialWindow", 25, 50, 1000},
		{"NormalMetric", 50, 50, 1000},
		{"AnomalousMetric", 50, 95, 3000},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()

			engine := NewEngine(50, 2.0)

			history := make(
				[]models.Metric, 0, tc.historySize,
			)

			for i := 0; i < tc.historySize; i++ {
				metric := models.Metric{
					Timestamp: time.Date(
						2026, 12, 11, 12, 0, 0, 0,
						time.UTC,
					).Add(time.Duration(i) * time.Second),
					CPU: float64(48 + i%5),
					RPS: float64(980 + i%41),
				}

				history = append(history, metric)

				if _, err := engine.calculate(
					ctx, metric,
				); err != nil {
					t.Fatal(err)
				}
			}

			current := models.Metric{
				Timestamp: time.Date(
					2026, 12, 11, 12, 1, 0, 0,
					time.UTC,
				),
				CPU: tc.cpu,
				RPS: tc.rps,
			}

			sequence := int64(tc.historySize + 1)

			expected, err := engine.calculate(
				ctx, current,
			)
			if err != nil {
				t.Fatal(err)
			}

			expected.Sequence = sequence

			actual, err := Recompute(
				ctx,
				current,
				history,
				sequence,
				50,
				2.0,
			)
			if err != nil {
				t.Fatal(err)
			}

			if !reflect.DeepEqual(expected, actual) {
				t.Fatalf(
					"Results differ:\nexpected: %+v\nactual: %+v",
					expected,
					actual,
				)
			}

			t.Logf(
				"Equivalent result: sequence=%d, window=%d, anomaly=%t",
				actual.Sequence,
				actual.WindowSize,
				actual.IsAnomaly,
			)
		})
	}
}

func TestRecomputeDoesNotModifyHistory(t *testing.T) {
	ctx := context.Background()

	history := []models.Metric{
		{CPU: 49, RPS: 990},
		{CPU: 50, RPS: 1000},
		{CPU: 51, RPS: 1010},
	}

	original := append(
		[]models.Metric(nil), history...,
	)

	current := models.Metric{
		Timestamp: time.Now().UTC(),
		CPU:       52,
		RPS:       1020,
	}

	first, err := Recompute(
		ctx, current, history, 4, 50, 2.0,
	)
	if err != nil {
		t.Fatal(err)
	}

	second, err := Recompute(
		ctx, current, history, 4, 50, 2.0,
	)
	if err != nil {
		t.Fatal(err)
	}

	if !reflect.DeepEqual(history, original) {
		t.Fatal("Original history was modified")
	}

	if !reflect.DeepEqual(first, second) {
		t.Fatal("Repeated computations differ")
	}

	t.Log("Original history unchanged")
	t.Log("Repeated computations are identical")
}
