package benchmark

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/peekknuf/Gengo/internal/postgres"
)

func TestSubtractCounters(t *testing.T) {
	delta, reset := subtractCounters(
		DatabaseCounters{XactCommit: 10, BlksHit: 100, TempBytes: 5},
		DatabaseCounters{XactCommit: 4, BlksHit: 150, TempBytes: 9},
	)
	if !reset || delta.XactCommit != -6 || delta.BlksHit != 50 || delta.TempBytes != 4 {
		t.Fatalf("unexpected database delta: %+v, reset=%t", delta, reset)
	}
	statementDelta, statementReset := subtractCounters(
		StatementCounters{Calls: 1, TotalExecTimeMS: 2.5},
		StatementCounters{Calls: 3, TotalExecTimeMS: 7.5},
	)
	if statementReset || statementDelta.Calls != 2 || statementDelta.TotalExecTimeMS != 5 {
		t.Fatalf("unexpected statement delta: %+v, reset=%t", statementDelta, statementReset)
	}
	walDelta, walReset := subtractCounters(WalCounters{WalRecords: 2, WalBytes: 512}, WalCounters{WalRecords: 5, WalBytes: 2048})
	if walReset || walDelta.WalRecords != 3 || walDelta.WalBytes != 1536 {
		t.Fatalf("unexpected WAL delta: %+v, reset=%t", walDelta, walReset)
	}
}

func TestPostgresTelemetrySamplesPhases(t *testing.T) {
	installClientHelpers(t)
	t.Setenv("GENGO_BENCH_HELPER", "success")
	client, err := postgres.NewClient("direct", "")
	if err != nil {
		t.Fatal(err)
	}
	output := t.TempDir()
	collector, stop := startPostgresTelemetry(t.Context(), Scenario{Targets: []string{"direct"}}, map[string]*postgres.Client{"direct": client}, "gengo_test", output)
	sample := PostgresSample{Target: "direct", Clients: 2}
	collector.start(t.Context(), client, sample, "warmup")
	collector.end(t.Context(), client, sample, "warmup")
	summary := stop()
	if summary.Status != "available" || summary.Samples != 2 || summary.Errors != 0 || summary.File != postgresTelemetryFile {
		t.Fatalf("unexpected telemetry summary: %+v", summary)
	}
	contents, err := os.ReadFile(filepath.Join(output, postgresTelemetryFile))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(contents)), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected two samples, got %d", len(lines))
	}
	var end PostgresSample
	if err := json.Unmarshal([]byte(lines[1]), &end); err != nil {
		t.Fatal(err)
	}
	if end.Phase != "warmup-end" || end.DatabaseDelta == nil || end.StatementsDelta == nil || end.WalDelta == nil || len(end.Activity) == 0 {
		t.Fatalf("unexpected end sample: %+v", end)
	}
}

func TestPostgresTelemetryDisabled(t *testing.T) {
	collector, stop := startPostgresTelemetry(t.Context(), Scenario{Targets: []string{"direct"}, PostgresTelemetry: "off"}, nil, "gengo_test", t.TempDir())
	_ = collector
	summary := stop()
	if summary.Status != "disabled" {
		t.Fatalf("expected disabled telemetry, got %+v", summary)
	}
}
