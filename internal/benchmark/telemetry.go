package benchmark

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/peekknuf/Gengo/internal/environment"
	"github.com/peekknuf/Gengo/internal/postgres"
)

const metricsInterval = time.Minute
const maxMetricsBytes = 8 << 20

// SupabaseTelemetry contains project-wide observations, not per-target query timings.
type SupabaseTelemetry struct {
	Status          string          `json:"status"`
	Reason          string          `json:"reason,omitempty"`
	ProjectRef      string          `json:"project_ref,omitempty"`
	IntervalSeconds int             `json:"interval_seconds"`
	Scope           string          `json:"scope"`
	Samples         []MetricsSample `json:"samples"`
}

type MetricsSample struct {
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	Status     string    `json:"status"`
	HTTPStatus int       `json:"http_status,omitempty"`
	File       string    `json:"file,omitempty"`
	SHA256     string    `json:"sha256,omitempty"`
	Series     int       `json:"series,omitempty"`
	Error      string    `json:"error,omitempty"`
}

type metricsSource struct {
	endpoint string
	key      string
	client   *http.Client
}

func configureMetrics(scenario Scenario, settings map[string]string) (*SupabaseTelemetry, *metricsSource) {
	telemetry := &SupabaseTelemetry{Status: "disabled", IntervalSeconds: 60, Scope: "project", Samples: []MetricsSample{}}
	if scenario.SupabaseMetrics == "off" {
		telemetry.Reason = "disabled by scenario"
		return telemetry, nil
	}
	key := settings["SUPABASE_API_KEY"]
	if key == "" {
		telemetry.Reason = "SUPABASE_API_KEY is not configured"
		return telemetry, nil
	}
	telemetry.Status = "unavailable"
	// Infer every selected endpoint so one project's key is never sent for another experiment.
	ref := ""
	for _, target := range scenario.Targets {
		variable, _ := postgres.TargetURLVariable(target)
		host, user := settings["PGHOST"], settings["PGUSER"]
		if target != "libpq" {
			parsed, err := url.Parse(settings[variable])
			if err != nil || parsed == nil {
				telemetry.Reason = "cannot identify the metrics project from database targets"
				return telemetry, nil
			}
			host = parsed.Hostname()
			if parsed.User != nil {
				user = parsed.User.Username()
			}
		}
		candidate := ""
		if strings.HasPrefix(host, "db.") && strings.HasSuffix(host, ".supabase.co") {
			candidate = strings.TrimSuffix(strings.TrimPrefix(host, "db."), ".supabase.co")
		} else if strings.HasSuffix(host, ".pooler.supabase.com") {
			_, candidate, _ = strings.Cut(user, ".")
		}
		if !regexp.MustCompile(`^[a-z0-9]{20}$`).MatchString(candidate) || (ref != "" && candidate != ref) {
			telemetry.Reason = "metrics require all database targets to identify the same hosted Supabase project"
			return telemetry, nil
		}
		ref = candidate
	}
	if ref == "" {
		telemetry.Reason = "no Supabase project identified"
		return telemetry, nil
	}
	base := "https://" + ref + ".supabase.co"
	if configured := settings["SUPABASE_URL"]; configured != "" && strings.TrimRight(configured, "/") != base {
		telemetry.Reason = "SUPABASE_URL does not match the benchmark database project"
		return telemetry, nil
	}
	telemetry.ProjectRef = ref
	telemetry.Status = "collecting"
	return telemetry, &metricsSource{endpoint: base + "/customer/v1/privileged/metrics", key: key, client: &http.Client{
		Timeout:       10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

func (source *metricsSource) scrape(ctx context.Context, output string, index int) (sample MetricsSample) {
	sample = MetricsSample{StartedAt: time.Now().UTC(), Status: "unavailable"}
	defer func() { sample.FinishedAt = time.Now().UTC() }()
	// Do not retain transport errors or response bodies on failure; they may echo credentials.
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, source.endpoint, nil)
	if err != nil {
		sample.Error = "cannot create metrics request"
		return
	}
	request.SetBasicAuth("service_role", source.key)
	request.Header.Set("Accept", "text/plain")
	response, err := source.client.Do(request)
	if err != nil {
		sample.Error = "metrics request failed or was canceled"
		return
	}
	sample.HTTPStatus = response.StatusCode
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		sample.Error = fmt.Sprintf("metrics endpoint returned HTTP %d", response.StatusCode)
		return
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, maxMetricsBytes+1))
	if err != nil || len(body) > maxMetricsBytes {
		sample.Error = "cannot read metrics response within the 8 MiB limit"
		return
	}
	contents := strings.ReplaceAll(string(body), source.key, "[REDACTED]")
	contents = strings.ReplaceAll(contents, base64.StdEncoding.EncodeToString([]byte("service_role:"+source.key)), "[REDACTED]")
	series := countMetrics(contents)
	if series == 0 {
		sample.Error = "metrics response contains no valid Prometheus samples"
		return
	}
	name := fmt.Sprintf("supabase-metrics-%06d.prom", index)
	if err := os.WriteFile(filepath.Join(output, name), []byte(contents), 0600); err != nil {
		sample.Error = "cannot save metrics snapshot"
		return
	}
	sample.Status, sample.File, sample.SHA256, sample.Series = "collected", name, sqlHash(contents), series
	return
}

var prometheusSample = regexp.MustCompile(`^[a-zA-Z_:][a-zA-Z0-9_:]*(\{.*\})?\s+([-+]?(?:[0-9]*\.?[0-9]+(?:[eE][-+]?[0-9]+)?|Inf)|NaN)(?:\s+[0-9]+)?\s*$`)

func countMetrics(contents string) int {
	scanner := bufio.NewScanner(strings.NewReader(contents))
	scanner.Buffer(make([]byte, 4096), maxMetricsBytes)
	count := 0
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if !prometheusSample.MatchString(line) {
			return 0
		}
		count++
	}
	if scanner.Err() != nil {
		return 0
	}
	return count
}

// PoolerTelemetry summarizes pool and connection series from the metrics snapshots.
type PoolerTelemetry struct {
	Status  string `json:"status"`
	Reason  string `json:"reason,omitempty"`
	File    string `json:"file,omitempty"`
	Scrapes int    `json:"scrapes"`
	Series  int    `json:"series"`
}

type PoolerScrape struct {
	File      string         `json:"file"`
	StartedAt time.Time      `json:"started_at"`
	Series    []PoolerSeries `json:"series"`
}

type PoolerSeries struct {
	Metric string            `json:"metric"`
	Labels map[string]string `json:"labels,omitempty"`
	Value  float64           `json:"value"`
}

var poolerMetrics = []string{"pgbouncer_", "max_connections_", "connection_stats_", "direct_connection_stats_"}

var prometheusMetric = regexp.MustCompile(`^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{(.*)\})?\s+(\S+)`)
var prometheusLabel = regexp.MustCompile(`([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"`)

func parsePoolerSeries(contents string) []PoolerSeries {
	var series []PoolerSeries
	for _, line := range strings.Split(contents, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		match := prometheusMetric.FindStringSubmatch(line)
		if match == nil {
			continue
		}
		relevant := false
		for _, prefix := range poolerMetrics {
			if strings.HasPrefix(match[1], prefix) {
				relevant = true
				break
			}
		}
		if !relevant {
			continue
		}
		value, err := strconv.ParseFloat(match[3], 64)
		if err != nil || math.IsNaN(value) || math.IsInf(value, 0) {
			continue
		}
		entry := PoolerSeries{Metric: match[1], Value: value}
		for _, label := range prometheusLabel.FindAllStringSubmatch(match[2], -1) {
			if entry.Labels == nil {
				entry.Labels = map[string]string{}
			}
			decoded := strings.ReplaceAll(label[2], `\"`, `"`)
			entry.Labels[label[1]] = strings.ReplaceAll(decoded, `\\`, `\`)
		}
		series = append(series, entry)
	}
	return series
}

func summarizePooler(output string, metrics *SupabaseTelemetry) *PoolerTelemetry {
	if metrics == nil {
		return nil
	}
	var scrapes []PoolerScrape
	failures := 0
	for _, sample := range metrics.Samples {
		if sample.Status != "collected" || sample.File == "" {
			continue
		}
		contents, err := os.ReadFile(filepath.Join(output, sample.File))
		if err != nil {
			failures++
			continue
		}
		scrapes = append(scrapes, PoolerScrape{File: sample.File, StartedAt: sample.StartedAt, Series: parsePoolerSeries(string(contents))})
	}
	if len(scrapes) == 0 {
		return nil
	}
	summary := &PoolerTelemetry{Status: "available", File: "pooler-telemetry.json", Scrapes: len(scrapes)}
	for _, scrape := range scrapes {
		summary.Series += len(scrape.Series)
	}
	if failures > 0 {
		summary.Status, summary.Reason = "partial", "one or more metrics snapshots could not be read"
	}
	encoded, err := json.MarshalIndent(scrapes, "", "  ")
	if err == nil {
		err = os.WriteFile(filepath.Join(output, summary.File), encoded, 0600)
	}
	if err != nil {
		return &PoolerTelemetry{Status: "unavailable", Reason: "cannot save pooler telemetry summary"}
	}
	return summary
}

func startMetrics(ctx context.Context, scenario Scenario, envFile, output string) func() *SupabaseTelemetry {
	settings, err := environment.Load(envFile)
	if err != nil {
		return func() *SupabaseTelemetry {
			return &SupabaseTelemetry{Status: "unavailable", Reason: "cannot read metrics environment file", IntervalSeconds: 60, Scope: "project", Samples: []MetricsSample{}}
		}
	}
	telemetry, source := configureMetrics(scenario, settings)
	if source == nil {
		return func() *SupabaseTelemetry { return telemetry }
	}
	return collectMetrics(ctx, source, telemetry, output, metricsInterval)
}

func collectMetrics(ctx context.Context, source *metricsSource, telemetry *SupabaseTelemetry, output string, interval time.Duration) func() *SupabaseTelemetry {
	ctx, cancel := context.WithCancel(ctx)
	telemetry.Samples = append(telemetry.Samples, source.scrape(ctx, output, 0))
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if ctx.Err() != nil {
					return
				}
				telemetry.Samples = append(telemetry.Samples, source.scrape(ctx, output, len(telemetry.Samples)))
			}
		}
	}()
	return func() *SupabaseTelemetry {
		cancel()
		<-done
		collected := 0
		for _, sample := range telemetry.Samples {
			if sample.Status == "collected" {
				collected++
			}
		}
		telemetry.Status = "available"
		if collected == 0 {
			telemetry.Status, telemetry.Reason = "unavailable", "no metrics snapshots collected"
		} else if collected < len(telemetry.Samples) {
			telemetry.Status, telemetry.Reason = "partial", "one or more metrics scrapes failed"
		}
		return telemetry
	}
}
