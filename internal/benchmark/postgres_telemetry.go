package benchmark

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"time"

	"github.com/peekknuf/Gengo/internal/postgres"
)

const postgresTelemetryFile = "postgres-telemetry.jsonl"
const postgresTelemetryTimeout = 10 * time.Second

// PostgresTelemetry summarizes boundary samples of server-side counters.
// Samples are database-wide observations, not per-query timings.
type PostgresTelemetry struct {
	Status  string `json:"status"`
	Reason  string `json:"reason,omitempty"`
	File    string `json:"file,omitempty"`
	Samples int    `json:"samples"`
	Errors  int    `json:"errors,omitempty"`
}

type ActivityCount struct {
	State         string `json:"state"`
	WaitEventType string `json:"wait_event_type"`
	WaitEvent     string `json:"wait_event"`
	Connections   int64  `json:"connections"`
}

type DatabaseCounters struct {
	XactCommit   int64 `json:"xact_commit"`
	XactRollback int64 `json:"xact_rollback"`
	BlksRead     int64 `json:"blks_read"`
	BlksHit      int64 `json:"blks_hit"`
	TupReturned  int64 `json:"tup_returned"`
	TupFetched   int64 `json:"tup_fetched"`
	TupInserted  int64 `json:"tup_inserted"`
	TupUpdated   int64 `json:"tup_updated"`
	TupDeleted   int64 `json:"tup_deleted"`
	Conflicts    int64 `json:"conflicts"`
	TempFiles    int64 `json:"temp_files"`
	TempBytes    int64 `json:"temp_bytes"`
	Deadlocks    int64 `json:"deadlocks"`
}

type StatementCounters struct {
	Calls           int64   `json:"calls"`
	TotalExecTimeMS float64 `json:"total_exec_time_ms"`
	Rows            int64   `json:"rows"`
	Statements      int64   `json:"statements"`
}

// WalCounters are cluster-wide write-ahead-log counters from pg_stat_wal.
type WalCounters struct {
	WalRecords     int64 `json:"wal_records"`
	WalFPI         int64 `json:"wal_fpi"`
	WalBytes       int64 `json:"wal_bytes"`
	WalBuffersFull int64 `json:"wal_buffers_full"`
}

type PostgresSample struct {
	At              time.Time          `json:"at"`
	Round           int                `json:"round,omitempty"`
	Repetition      int                `json:"repetition,omitempty"`
	Target          string             `json:"target"`
	Clients         int                `json:"clients"`
	ArrivalRate     float64            `json:"arrival_rate,omitempty"`
	Phase           string             `json:"phase"`
	Measured        bool               `json:"measured"`
	Activity        []ActivityCount    `json:"activity,omitempty"`
	Database        *DatabaseCounters  `json:"database,omitempty"`
	Statements      *StatementCounters `json:"statements,omitempty"`
	Wal             *WalCounters       `json:"wal,omitempty"`
	DatabaseDelta   *DatabaseCounters  `json:"database_delta,omitempty"`
	StatementsDelta *StatementCounters `json:"statements_delta,omitempty"`
	WalDelta        *WalCounters       `json:"wal_delta,omitempty"`
	CounterReset    bool               `json:"counter_reset,omitempty"`
	Error           string             `json:"error,omitempty"`
}

type postgresTelemetryCollector struct {
	file       *os.File
	encoder    *json.Encoder
	summary    PostgresTelemetry
	schema     string
	statements string
	starts     map[string]*PostgresSample
	closed     bool
}

func startPostgresTelemetry(ctx context.Context, scenario Scenario, clients map[string]*postgres.Client, schema, output string) (*postgresTelemetryCollector, func() *PostgresTelemetry) {
	collector := &postgresTelemetryCollector{summary: PostgresTelemetry{Status: "unavailable"}, schema: schema, starts: map[string]*PostgresSample{}}
	if scenario.PostgresTelemetry == "off" {
		collector.summary = PostgresTelemetry{Status: "disabled", Reason: "disabled by scenario"}
		return collector, collector.stop
	}
	file, err := os.OpenFile(filepath.Join(output, postgresTelemetryFile), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		collector.summary.Reason = "cannot create PostgreSQL telemetry file"
		return collector, collector.stop
	}
	collector.file, collector.encoder = file, json.NewEncoder(file)
	collector.summary.File = postgresTelemetryFile

	client := clients[scenario.Targets[0]]
	queryContext, cancel := context.WithTimeout(ctx, postgresTelemetryTimeout)
	defer cancel()
	var stdout, stderr bytes.Buffer
	if err := client.Run(queryContext, []string{"-At", "--command", "SELECT extnamespace::regnamespace FROM pg_extension WHERE extname = 'pg_stat_statements';"}, &stdout, &stderr); err == nil {
		extensionSchema := strings.TrimSpace(stdout.String())
		if regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_$]*$`).MatchString(extensionSchema) {
			collector.statements = quoteIdentifier(extensionSchema) + ".pg_stat_statements"
		}
	}
	return collector, collector.stop
}

func quoteIdentifier(value string) string {
	return `"` + strings.ReplaceAll(value, `"`, `""`) + `"`
}

func (collector *postgresTelemetryCollector) query(schema string) string {
	statementBlock := ""
	if collector.statements != "" {
		statementBlock = fmt.Sprintf(`, 'statements', (SELECT row_to_json(s) FROM (
			SELECT coalesce(sum(calls), 0) AS calls,
			       coalesce(sum(total_exec_time), 0) AS total_exec_time_ms,
			       coalesce(sum(rows), 0) AS rows,
			       count(*) AS statements
			FROM %s
			WHERE query ILIKE '%%' || '%s' || '%%') s)`, collector.statements, strings.ReplaceAll(schema, "'", "''"))
	}
	return `SELECT json_build_object(
		'activity', (SELECT coalesce(json_agg(row_to_json(a)), '[]'::json) FROM (
			SELECT coalesce(state, '') AS state,
			       coalesce(wait_event_type, '') AS wait_event_type,
			       coalesce(wait_event, '') AS wait_event,
			       count(*) AS connections
			FROM pg_stat_activity
			WHERE datname = current_database()
			GROUP BY 1, 2, 3
			ORDER BY 1, 2, 3) a),
		'database', (SELECT row_to_json(d) FROM (
			SELECT xact_commit, xact_rollback, blks_read, blks_hit, tup_returned, tup_fetched,
			       tup_inserted, tup_updated, tup_deleted, conflicts, temp_files, temp_bytes, deadlocks
			FROM pg_stat_database
			WHERE datname = current_database()) d),
		'wal', (SELECT row_to_json(w) FROM (
			SELECT wal_records, wal_fpi, wal_bytes::bigint AS wal_bytes, wal_buffers_full
			FROM pg_stat_wal) w)` + statementBlock + `);`
}

func (collector *postgresTelemetryCollector) start(ctx context.Context, client *postgres.Client, sample PostgresSample, phase string) {
	if collector == nil || collector.file == nil {
		return
	}
	sample.Phase = phase + "-start"
	collector.record(ctx, client, sample)
}

func (collector *postgresTelemetryCollector) end(ctx context.Context, client *postgres.Client, sample PostgresSample, phase string) {
	if collector == nil || collector.file == nil {
		return
	}
	sample.Phase = phase + "-end"
	collector.record(ctx, client, sample)
}

func (collector *postgresTelemetryCollector) record(ctx context.Context, client *postgres.Client, sample PostgresSample) {
	sample.At = time.Now().UTC()
	queryContext, cancel := context.WithTimeout(ctx, postgresTelemetryTimeout)
	var stdout, stderr bytes.Buffer
	err := client.Run(queryContext, []string{"-At", "--command", collector.query(collector.schema)}, &stdout, &stderr)
	cancel()
	if err != nil {
		sample.Error = "PostgreSQL statistics query failed"
		collector.summary.Errors++
	} else {
		var decoded struct {
			Activity   []ActivityCount    `json:"activity"`
			Database   *DatabaseCounters  `json:"database"`
			Statements *StatementCounters `json:"statements"`
			Wal        *WalCounters       `json:"wal"`
		}
		if decodeErr := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &decoded); decodeErr != nil {
			sample.Error = "PostgreSQL statistics output is not valid JSON"
			collector.summary.Errors++
		} else {
			sample.Activity, sample.Database, sample.Statements, sample.Wal = decoded.Activity, decoded.Database, decoded.Statements, decoded.Wal
		}
	}
	key := strings.TrimSuffix(strings.TrimSuffix(sample.Phase, "-start"), "-end")
	if strings.HasSuffix(sample.Phase, "-end") {
		if first := collector.starts[key]; first != nil {
			if first.Database != nil && sample.Database != nil {
				delta, reset := subtractCounters(*first.Database, *sample.Database)
				sample.DatabaseDelta, sample.CounterReset = &delta, reset
			}
			if first.Statements != nil && sample.Statements != nil {
				delta, reset := subtractCounters(*first.Statements, *sample.Statements)
				sample.StatementsDelta = &delta
				sample.CounterReset = sample.CounterReset || reset
			}
			if first.Wal != nil && sample.Wal != nil {
				delta, reset := subtractCounters(*first.Wal, *sample.Wal)
				sample.WalDelta = &delta
				sample.CounterReset = sample.CounterReset || reset
			}
		}
		delete(collector.starts, key)
	} else if sample.Error == "" {
		collector.starts[key] = &sample
	}
	collector.summary.Samples++
	_ = collector.encoder.Encode(sample)
}

func (collector *postgresTelemetryCollector) stop() *PostgresTelemetry {
	if collector == nil {
		return &PostgresTelemetry{Status: "unavailable", Reason: "telemetry collector is not configured"}
	}
	if collector.closed {
		return &collector.summary
	}
	collector.closed = true
	if collector.file != nil {
		_ = collector.file.Close()
	}
	switch {
	case collector.summary.Status == "disabled":
	case collector.summary.Samples == 0 && collector.summary.Errors == 0:
		collector.summary.Status, collector.summary.Reason = "unavailable", "no PostgreSQL statistics were collected"
	case collector.summary.Samples > 0 && collector.summary.Errors == 0:
		collector.summary.Status = "available"
	case collector.summary.Samples > 0:
		collector.summary.Status, collector.summary.Reason = "partial", "one or more PostgreSQL statistics queries failed"
	default:
		collector.summary.Status, collector.summary.Reason = "unavailable", "all PostgreSQL statistics queries failed"
	}
	return &collector.summary
}

func subtractCounters[T any](start, end T) (T, bool) {
	var delta T
	startValue, endValue, deltaValue := reflect.ValueOf(start), reflect.ValueOf(end), reflect.ValueOf(&delta).Elem()
	reset := false
	for index := 0; index < startValue.NumField(); index++ {
		switch startValue.Field(index).Kind() {
		case reflect.Int64:
			before, after := startValue.Field(index).Int(), endValue.Field(index).Int()
			if after < before {
				reset = true
			}
			deltaValue.Field(index).SetInt(after - before)
		case reflect.Float64:
			before, after := startValue.Field(index).Float(), endValue.Field(index).Float()
			if after < before {
				reset = true
			}
			deltaValue.Field(index).SetFloat(after - before)
		}
	}
	return delta, reset
}
