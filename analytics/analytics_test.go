package analytics

import (
	"context"
	"math"
	"math/rand"
	"testing"
	"time"

	"smart-metrics-service/models"
)

func TestMean(t *testing.T) {
	values := []float64{10, 20, 30, 40, 50}

	result := Mean(values)

	if result != 30 {
		t.Fatalf("expected 30, got %.2f", result)
	}
}

func TestStandardDeviation(t *testing.T) {
	values := []float64{2, 4, 4, 4, 5, 5, 7, 9}

	result := StandardDeviation(values)

	if math.Abs(result-2.0) > 0.0001 {
		t.Fatalf("expected 2.0, got %.4f", result)
	}
}

func TestRollingAverage(t *testing.T) {
	values := []float64{10, 20, 30, 40, 50}

	result := RollingAverage(values, 3)

	if result != 40 {
		t.Fatalf("expected 40, got %.2f", result)
	}
}

func TestDetectAnomaly(t *testing.T) {
	history := []float64{48, 49, 50, 51, 52}

	score, anomaly := DetectAnomaly(90, history, 2.0)

	if !anomaly {
		t.Fatal("expected anomaly")
	}

	t.Logf("Anomaly detected: z-score=%.2f", score)
}

func TestNormalValue(t *testing.T) {
	history := []float64{48, 49, 50, 51, 52}

	_, anomaly := DetectAnomaly(50, history, 2.0)

	if anomaly {
		t.Fatal("normal value classified as anomaly")
	}
}

func TestZeroStandardDeviation(t *testing.T) {
	history := []float64{50, 50, 50, 50, 50}

	_, normal := DetectAnomaly(50, history, 2.0)
	_, anomaly := DetectAnomaly(90, history, 2.0)

	if normal || !anomaly {
		t.Fatal("incorrect zero-variance handling")
	}
}

func TestEngineWindow(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	engine := NewEngine(50, 2.0)
	engine.Start(ctx)

	for i := 0; i < 100; i++ {
		result, err := engine.Analyze(ctx, models.Metric{
			Timestamp: time.Now(),
			CPU:       50,
			RPS:       1000,
		})

		if err != nil {
			t.Fatal(err)
		}

		if result.WindowSize > 50 {
			t.Fatal("window exceeded 50 events")
		}

		if i >= 50 && !result.WindowReady {
			t.Fatal("window should be ready")
		}
	}

	t.Log("Sliding window: 50 events confirmed")
}

func TestForecastAccuracy(t *testing.T) {
	rng := rand.New(rand.NewSource(42))

	history := make([]float64, 0, 1000)

	var relativeError float64
	var predictions int

	for i := 0; i < 1000; i++ {
		actual := 50 +
			5*math.Sin(float64(i)/100) +
			rng.NormFloat64()*2

		if len(history) >= 50 {
			predicted := PredictNext(history, 50)

			relativeError += math.Abs(
				(actual - predicted) / actual,
			)

			predictions++
		}

		history = append(history, actual)
	}

	mape := relativeError / float64(predictions) * 100
	accuracy := 100 - mape

	t.Logf("Predictions evaluated: %d", predictions)
	t.Logf("MAPE: %.2f%%", mape)
	t.Logf("Forecast accuracy: %.2f%%", accuracy)

	if accuracy <= 70 {
		t.Fatalf("forecast accuracy must exceed 70%%")
	}
}

func TestAnomalyDetectionQuality(t *testing.T) {
	rng := rand.New(rand.NewSource(42))

	history := make([]float64, 50)

	for i := range history {
		history[i] = 50 + rng.NormFloat64()*2
	}

	var tp, tn, fp, fn int

	for i := 0; i < 1000; i++ {
		actualAnomaly := i%20 == 0

		value := 50 + rng.NormFloat64()*2

		if actualAnomaly {
			value += 25
		}

		_, detected := DetectAnomaly(value, history, 2.0)

		switch {
		case actualAnomaly && detected:
			tp++
		case actualAnomaly && !detected:
			fn++
		case !actualAnomaly && detected:
			fp++
		default:
			tn++
		}

		history = appendWindow(history, value, 50)
	}

	accuracy := float64(tp+tn) /
		float64(tp+tn+fp+fn) * 100

	falsePositiveRate := float64(fp) /
		float64(fp+tn) * 100

	recall := float64(tp) /
		float64(tp+fn) * 100

	t.Logf("True positives: %d", tp)
	t.Logf("True negatives: %d", tn)
	t.Logf("False positives: %d", fp)
	t.Logf("False negatives: %d", fn)

	t.Logf("Detection accuracy: %.2f%%", accuracy)
	t.Logf("False positive rate: %.2f%%", falsePositiveRate)
	t.Logf("Anomaly recall: %.2f%%", recall)

	if accuracy <= 70 {
		t.Fatal("detection accuracy must exceed 70%")
	}

	if falsePositiveRate >= 10 {
		t.Fatal("false positive rate must be below 10%")
	}

	if recall <= 70 {
		t.Fatal("anomaly recall must exceed 70%")
	}
}
