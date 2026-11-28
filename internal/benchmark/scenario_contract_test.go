package benchmark

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestScenarioScalarContractAtBothBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name, warmup, duration, invalid string
		thresholds                      *Thresholds
	}{
		{"minimum", "0s", "1s", "", nil},
		{"maximum", "5m", "5m", "", nil},
		{"equivalent units", "300s", "300s", "", nil},
		{"missing warmup", "", "1s", "warmup", nil},
		{"negative warmup", "-1s", "1s", "warmup", nil},
		{"fractional warmup", "1500ms", "1s", "warmup", nil},
		{"excess warmup", "301s", "1s", "warmup", nil},
		{"missing duration", "0s", "", "duration", nil},
		{"zero duration", "0s", "0s", "duration", nil},
		{"fractional duration", "0s", "1500ms", "duration", nil},
		{"excess duration", "0s", "301s", "duration", nil},
		{"invalid duration", "0s", "later", "duration", nil},
		{"invalid warmup before duration", "-1s", "later", "warmup", nil},
		{"zero latency", "0s", "1s", "thresholds", &Thresholds{MaxP95MS: 0}},
		{"negative latency", "0s", "1s", "thresholds", &Thresholds{MaxP95MS: -1}},
		{"negative error rate", "0s", "1s", "thresholds", &Thresholds{MaxP95MS: 100, MaxErrorRate: -0.1}},
		{"excess error rate", "0s", "1s", "thresholds", &Thresholds{MaxP95MS: 100, MaxErrorRate: 1.1}},
		{"negative throughput", "0s", "1s", "thresholds", &Thresholds{MaxP95MS: 100, MinTPS: -1}},
		{"zero error and throughput", "0s", "1s", "", &Thresholds{MaxP95MS: 100}},
		{"maximum error rate", "0s", "1s", "", &Thresholds{MaxP95MS: 100, MaxErrorRate: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			thresholds := Thresholds{MaxP95MS: 100, MaxErrorRate: 0.01, MinTPS: 10}
			if tc.thresholds != nil {
				thresholds = *tc.thresholds
			}
			scenario := strings.NewReplacer(
				"warmup: 1s", "warmup: "+tc.warmup,
				"duration: 2s", "duration: "+tc.duration,
				"max_p95_ms: 100", fmt.Sprintf("max_p95_ms: %g", thresholds.MaxP95MS),
				"max_error_rate: 0.01", fmt.Sprintf("max_error_rate: %g", thresholds.MaxErrorRate),
				"min_tps: 10", fmt.Sprintf("min_tps: %g", thresholds.MinTPS),
			).Replace(validScenario)
			plan, freshErr := LoadScenario(scenarioFixture(t, scenario))
			result := comparisonFixture(t)
			result.Scenario.Warmup, result.Scenario.Duration = tc.warmup, tc.duration
			result.Scenario.Thresholds = thresholds
			warmup, _ := time.ParseDuration(tc.warmup)
			if warmup > 0 {
				for index := range result.Steps {
					result.Steps[index].Warmup = &Phase{Status: "completed"}
				}
			}
			saved, savedErr := ReadResult(saveComparisonFixture(t, result))
			if tc.invalid == "" {
				if freshErr != nil || savedErr != nil {
					t.Fatalf("valid controls rejected: input=%v saved=%v", freshErr, savedErr)
				}
				if plan.Scenario.Warmup != tc.warmup || plan.Scenario.Duration != tc.duration || saved.Scenario.Warmup != tc.warmup || saved.Scenario.Duration != tc.duration {
					t.Fatal("validation changed persisted duration strings")
				}
				return
			}
			freshMessage := map[string]string{
				"warmup":     "warmup must be explicitly set to whole seconds between 0s and 5m",
				"duration":   "duration must be whole seconds between 1s and 5m",
				"thresholds": "thresholds require positive max_p95_ms, max_error_rate between 0 and 1, and nonnegative min_tps",
			}[tc.invalid]
			savedMessage := "saved result has invalid phase durations"
			if tc.invalid == "thresholds" {
				savedMessage = "saved result has invalid thresholds"
			}
			if freshErr == nil || freshErr.Error() != freshMessage || savedErr == nil || savedErr.Error() != savedMessage {
				t.Fatalf("wrong rejection: input=%v saved=%v", freshErr, savedErr)
			}
		})
	}
}
