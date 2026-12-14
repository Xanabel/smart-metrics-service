package cache

import (
	"testing"

	"smart-metrics-service/models"
)

func TestCompactHistoryRoundTrip(t *testing.T) {
	metrics := []models.Metric{
		{CPU: 0, RPS: 0},
		{CPU: 100, RPS: 3000},
		{CPU: 49.1234567890123, RPS: 1000.987654321},
		{CPU: 1e-12, RPS: 1e100},
	}

	for _, m := range metrics {
		encoded := encodeHistoryMetric(m)
		got, err := decodeHistoryMetric(encoded)

		if err != nil {
			t.Fatalf("decode failed: %v", err)
		}

		if got.CPU != m.CPU || got.RPS != m.RPS {
			t.Fatalf(
				"round trip %+v: got %+v",
				m,
				got,
			)
		}
	}
}

func TestLegacyHistoryDecode(t *testing.T) {
	raw := `{"timestamp":"2026-12-10T12:00:00Z","cpu":50.25,"rps":1001.5}`

	got, err := decodeHistoryMetric(raw)

	if err != nil {
		t.Fatalf("legacy decode failed: %v", err)
	}

	if got.CPU != 50.25 ||
		got.RPS != 1001.5 ||
		got.Timestamp.IsZero() {
		t.Fatalf("unexpected legacy metric: %+v", got)
	}
}

func TestInvalidCompactHistory(t *testing.T) {
	invalidValues := []string{
		"",
		"50",
		"50,1000,1",
		"NaN,1000",
		"101,1000",
		"50,-1",
		"50,+Inf",
		"x,1000",
	}

	for _, raw := range invalidValues {
		if _, err := decodeHistoryMetric(raw); err == nil {
			t.Errorf("expected error for %q", raw)
		}
	}
}
