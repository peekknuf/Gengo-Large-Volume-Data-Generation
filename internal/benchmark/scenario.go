package benchmark

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/peekknuf/Gengo/internal/dataset"
	"github.com/peekknuf/Gengo/internal/postgres"
	"gopkg.in/yaml.v3"
)

type Thresholds struct {
	MaxP95MS            float64 `yaml:"max_p95_ms" json:"max_p95_ms"`
	MaxErrorRate        float64 `yaml:"max_error_rate" json:"max_error_rate"`
	MinTPS              float64 `yaml:"min_tps" json:"min_tps"`
	MaxSkippedRate      float64 `yaml:"max_skipped_rate,omitempty" json:"max_skipped_rate,omitempty"`
	MinRateAttainment   float64 `yaml:"min_rate_attainment,omitempty" json:"min_rate_attainment,omitempty"`
	MaxConnectionMeanMS float64 `yaml:"max_connection_mean_ms,omitempty" json:"max_connection_mean_ms,omitempty"`
}

type Scenario struct {
	Profile           string        `yaml:"profile,omitempty" json:"profile,omitempty"`
	ProfileVersion    int           `yaml:"-" json:"profile_version,omitempty"`
	Version           int           `yaml:"version" json:"version"`
	Name              string        `yaml:"name" json:"name"`
	Dataset           string        `yaml:"dataset" json:"dataset"`
	Schema            string        `yaml:"schema" json:"schema"`
	Targets           []string      `yaml:"targets" json:"targets"`
	Workload          string        `yaml:"workload" json:"workload"`
	SQLFile           string        `yaml:"sql_file,omitempty" json:"sql_file,omitempty"`
	SQLMix            []SQLMixEntry `yaml:"sql_mix,omitempty" json:"sql_mix,omitempty"`
	AccessMode        string        `yaml:"access_mode,omitempty" json:"access_mode,omitempty"`
	StatePolicy       string        `yaml:"state_policy,omitempty" json:"state_policy,omitempty"`
	SetupFile         string        `yaml:"setup_file,omitempty" json:"setup_file,omitempty"`
	ResetFile         string        `yaml:"reset_file,omitempty" json:"reset_file,omitempty"`
	Seed              *uint64       `yaml:"seed" json:"seed"`
	Protocol          string        `yaml:"protocol" json:"protocol"`
	ConnectionMode    string        `yaml:"connection_mode,omitempty" json:"connection_mode,omitempty"`
	Concurrency       []int         `yaml:"concurrency" json:"concurrency"`
	Jobs              *int          `yaml:"jobs,omitempty" json:"jobs,omitempty"`
	Clients           int           `yaml:"clients,omitempty" json:"clients,omitempty"`
	ArrivalRates      []float64     `yaml:"arrival_rates,omitempty" json:"arrival_rates,omitempty"`
	LatencyLimit      string        `yaml:"latency_limit,omitempty" json:"latency_limit,omitempty"`
	Warmup            string        `yaml:"warmup" json:"warmup"`
	Duration          string        `yaml:"duration" json:"duration"`
	Thresholds        Thresholds    `yaml:"thresholds" json:"thresholds"`
	Repetitions       *int          `yaml:"repetitions,omitempty" json:"repetitions,omitempty"`
	TargetOrder       string        `yaml:"target_order,omitempty" json:"target_order,omitempty"`
	MinPassRate       *float64      `yaml:"min_pass_rate,omitempty" json:"min_pass_rate,omitempty"`
	SupabaseMetrics   string        `yaml:"supabase_metrics,omitempty" json:"supabase_metrics,omitempty"`
	PostgresTelemetry string        `yaml:"postgres_telemetry,omitempty" json:"postgres_telemetry,omitempty"`
	HotSubset         *HotSubset    `yaml:"hot_subset,omitempty" json:"hot_subset,omitempty"`
}

// SQLMixEntry is one weighted action in a custom SQL mix.
type SQLMixEntry struct {
	File   string  `yaml:"file" json:"file"`
	Weight float64 `yaml:"weight" json:"weight"`
}

// HotSubset biases a fraction of lookup iterations toward the lowest customer keys.
type HotSubset struct {
	Fraction float64 `yaml:"fraction" json:"fraction"`
	Weight   float64 `yaml:"weight" json:"weight"`
}

type Plan struct {
	Scenario Scenario
	Dataset  dataset.Manifest
	Warmup   time.Duration
	Duration time.Duration
	SQL      string
	SetupSQL string
	ResetSQL string
	managed  *managedScripts
}

func LoadScenario(path string) (Plan, error) {
	file, err := os.Open(path)
	if err != nil {
		return Plan{}, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || info.Size() > 1<<20 {
		return Plan{}, fmt.Errorf("scenario must be at most 1 MiB")
	}
	contents, err := io.ReadAll(io.LimitReader(file, (1<<20)+1))
	if err != nil || len(contents) > 1<<20 {
		return Plan{}, fmt.Errorf("cannot read scenario within the 1 MiB limit")
	}
	decoder := yaml.NewDecoder(bytes.NewReader(contents))
	decoder.KnownFields(true)
	var scenario Scenario
	if err := decoder.Decode(&scenario); err != nil {
		return Plan{}, fmt.Errorf("invalid scenario YAML; check field names, types, and syntax")
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return Plan{}, fmt.Errorf("scenario must contain one YAML document")
	}
	if scenario.Profile != "" {
		var fields map[string]yaml.Node
		if err := yaml.Unmarshal(contents, &fields); err != nil {
			return Plan{}, fmt.Errorf("cannot read profile overrides")
		}
		if err := resolveProfile(&scenario, fields); err != nil {
			return Plan{}, err
		}
	}
	if scenario.Version != 1 || strings.TrimSpace(scenario.Name) == "" || len(scenario.Name) > 100 {
		return Plan{}, fmt.Errorf("scenario requires version 1 and a name of 1 to 100 characters")
	}
	if scenario.SupabaseMetrics != "" && scenario.SupabaseMetrics != "auto" && scenario.SupabaseMetrics != "off" {
		return Plan{}, fmt.Errorf("supabase_metrics must be auto or off")
	}
	if scenario.PostgresTelemetry != "" && scenario.PostgresTelemetry != "auto" && scenario.PostgresTelemetry != "off" {
		return Plan{}, fmt.Errorf("postgres_telemetry must be auto or off")
	}
	if (scenario.Schema != "" || scenario.Workload != "custom-sql") && !regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,62}$`).MatchString(scenario.Schema) {
		return Plan{}, fmt.Errorf("schema must be an ASCII PostgreSQL identifier of 1 to 63 characters")
	}
	if scenario.Workload != "customer-lookup" && scenario.Workload != "custom-sql" && scenario.Workload != balanceWorkload {
		return Plan{}, fmt.Errorf("version 1 supports workloads customer-lookup, customer-balance, and custom-sql")
	}
	if err := validateHotSubset(scenario); err != nil {
		return Plan{}, err
	}
	if err := validateConnection(scenario); err != nil {
		return Plan{}, err
	}
	var sql string
	if err := validateStatePolicy(scenario); err != nil {
		return Plan{}, err
	}
	var setupSQL, resetSQL string
	for _, script := range []struct {
		path *string
		sql  *string
	}{
		{&scenario.SetupFile, &setupSQL},
		{&scenario.ResetFile, &resetSQL},
	} {
		if *script.path != "" {
			*script.path, *script.sql, err = loadSQLFile(path, *script.path)
			if err != nil {
				return Plan{}, err
			}
		}
	}
	if scenario.Workload == "custom-sql" {
		if (scenario.SQLFile == "") == (len(scenario.SQLMix) == 0) {
			return Plan{}, fmt.Errorf("custom-sql requires exactly one of sql_file or sql_mix")
		}
		if scenario.SQLFile != "" {
			var contents string
			scenario.SQLFile, contents, err = loadSQLFile(path, scenario.SQLFile)
			if err != nil {
				return Plan{}, err
			}
			sql = "BEGIN READ ONLY;\n" + contents + "\nCOMMIT;\n"
			if scenario.AccessMode == "read-write" {
				sql = "BEGIN READ WRITE;\n" + contents + "\nCOMMIT;\n"
			}
		} else if sql, err = loadSQLMix(path, &scenario); err != nil {
			return Plan{}, err
		}
	} else if scenario.SQLFile != "" || len(scenario.SQLMix) != 0 {
		return Plan{}, fmt.Errorf("sql_file and sql_mix are only supported for custom-sql")
	}
	if scenario.Seed == nil || *scenario.Seed > math.MaxInt64 {
		return Plan{}, fmt.Errorf("seed must be explicitly set between 0 and 9223372036854775807")
	}
	seen := map[string]bool{}
	for _, target := range scenario.Targets {
		_, supported := postgres.TargetURLVariable(target)
		if !supported || seen[target] {
			return Plan{}, fmt.Errorf("targets must be distinct direct, shared, dedicated, or libpq entries")
		}
		seen[target] = true
	}
	if len(scenario.Targets) == 0 {
		return Plan{}, fmt.Errorf("at least one target is required")
	}
	if err := validateLoad(scenario); err != nil {
		return Plan{}, err
	}
	if err := validateRepetitions(scenario); err != nil {
		return Plan{}, err
	}
	warmup, duration, err := parsePhaseDurations(scenario.Warmup, scenario.Duration)
	if err != nil {
		return Plan{}, err
	}
	if err := validateBaseThresholds(scenario.Thresholds); err != nil {
		return Plan{}, err
	}
	if scenario.Dataset == "" {
		if scenario.Workload == "custom-sql" {
			return Plan{Scenario: scenario, Warmup: warmup, Duration: duration, SQL: sql, SetupSQL: setupSQL, ResetSQL: resetSQL}, nil
		}
		return Plan{}, fmt.Errorf("dataset directory is required")
	}
	if !filepath.IsAbs(scenario.Dataset) {
		scenario.Dataset = filepath.Join(filepath.Dir(path), scenario.Dataset)
	}
	scenario.Dataset, err = filepath.Abs(scenario.Dataset)
	if err != nil {
		return Plan{}, err
	}
	manifestFile, err := os.Open(filepath.Join(scenario.Dataset, "manifest.json"))
	if err != nil {
		return Plan{}, fmt.Errorf("read dataset manifest: %w", err)
	}
	defer manifestFile.Close()
	manifestInfo, err := manifestFile.Stat()
	if err != nil || manifestInfo.Size() > 4<<20 {
		return Plan{}, fmt.Errorf("manifest must be at most 4 MiB")
	}
	var manifest dataset.Manifest
	manifestDecoder := json.NewDecoder(io.LimitReader(manifestFile, 4<<20))
	if err := manifestDecoder.Decode(&manifest); err != nil {
		return Plan{}, fmt.Errorf("invalid dataset manifest")
	}
	if err := manifestDecoder.Decode(&extra); err != io.EOF {
		return Plan{}, fmt.Errorf("manifest must contain one JSON object")
	}
	id, err := manifest.Identity.ID()
	if err != nil {
		return Plan{}, err
	}
	if manifest.Version != dataset.ManifestVersion || !manifest.Complete || manifest.Identity.SchemaVersion != dataset.SchemaVersion || manifest.Identity.Model != "ecommerce" || manifest.Identity.Counts["dim_customers"] < 1 || manifest.DatasetID != id {
		return Plan{}, fmt.Errorf("expected a completed ecommerce manifest with valid identity and positive customer count")
	}
	plan := Plan{Scenario: scenario, Dataset: manifest, Warmup: warmup, Duration: duration, SQL: sql, SetupSQL: setupSQL, ResetSQL: resetSQL}
	if scenario.Workload == balanceWorkload {
		scripts := customerBalanceScripts(scenario.Schema, "__gengo_managed__", manifest.Identity.Counts["dim_customers"])
		plan.managed = &scripts
	}
	return plan, nil
}

// loadSQLMix builds one pgbench script that selects a weighted action per iteration.
func loadSQLMix(scenarioPath string, scenario *Scenario) (string, error) {
	if len(scenario.SQLMix) < 2 || len(scenario.SQLMix) > 16 {
		return "", fmt.Errorf("sql_mix requires 2 to 16 weighted SQL files")
	}
	contents := make([]string, len(scenario.SQLMix))
	seen := map[string]bool{}
	total := 0.0
	for index := range scenario.SQLMix {
		entry := &scenario.SQLMix[index]
		if !finite(entry.Weight) || entry.Weight <= 0 {
			return "", fmt.Errorf("sql_mix weights must be finite and greater than zero")
		}
		absolute, text, err := loadSQLFile(scenarioPath, entry.File)
		if err != nil {
			return "", err
		}
		if seen[absolute] {
			return "", fmt.Errorf("sql_mix contains the same SQL file more than once")
		}
		seen[absolute] = true
		entry.File, contents[index] = absolute, text
		total += entry.Weight
	}
	const basis = 1_000_000
	for _, entry := range scenario.SQLMix {
		if entry.Weight/total*basis < 1 {
			return "", fmt.Errorf("sql_mix weight for %s is too small to select", entry.File)
		}
	}
	begin := "BEGIN READ ONLY;"
	if scenario.AccessMode == "read-write" {
		begin = "BEGIN READ WRITE;"
	}
	var script strings.Builder
	fmt.Fprintf(&script, "\\set mix_roll random(1, %d)\n", basis)
	cumulative := 0.0
	threshold := 0
	for index, entry := range scenario.SQLMix {
		cumulative += entry.Weight
		if index == len(scenario.SQLMix)-1 {
			script.WriteString("\\else\n")
		} else {
			next := int(cumulative/total*basis + 0.5)
			if next <= threshold {
				return "", fmt.Errorf("sql_mix weight for %s is too small to select", entry.File)
			}
			threshold = next
			if index == 0 {
				fmt.Fprintf(&script, "\\if :mix_roll <= %d\n", threshold)
			} else {
				fmt.Fprintf(&script, "\\elif :mix_roll <= %d\n", threshold)
			}
		}
		script.WriteString(begin + "\n" + contents[index] + "\nCOMMIT;\n")
	}
	script.WriteString("\\endif\n")
	return script.String(), nil
}

func loadSQLFile(scenarioPath, sqlPath string) (string, string, error) {
	if !filepath.IsAbs(sqlPath) {
		sqlPath = filepath.Join(filepath.Dir(scenarioPath), sqlPath)
	}
	path, err := filepath.Abs(sqlPath)
	if err != nil {
		return "", "", err
	}
	sql, err := readSQL(path)
	return path, sql, err
}

func readSQL(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("read sql_file: %w", err)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > 1<<20 {
		return "", fmt.Errorf("sql_file must be a regular file of at most 1 MiB")
	}
	contents, err := io.ReadAll(io.LimitReader(file, (1<<20)+1))
	if err != nil || len(contents) > 1<<20 || strings.TrimSpace(string(contents)) == "" || bytes.IndexByte(contents, 0) >= 0 {
		return "", fmt.Errorf("sql_file must contain nonempty SQL without NUL bytes, at most 1 MiB")
	}
	return string(contents), nil
}

func finite(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0)
}

func parsePhaseDurations(warmupText, durationText string) (time.Duration, time.Duration, error) {
	warmup, err := time.ParseDuration(warmupText)
	if err != nil || warmup < 0 || warmup > 5*time.Minute || warmup%time.Second != 0 {
		return 0, 0, fmt.Errorf("warmup must be explicitly set to whole seconds between 0s and 5m")
	}
	duration, err := time.ParseDuration(durationText)
	if err != nil || duration < time.Second || duration > 5*time.Minute || duration%time.Second != 0 {
		return 0, 0, fmt.Errorf("duration must be whole seconds between 1s and 5m")
	}
	return warmup, duration, nil
}

func validateHotSubset(scenario Scenario) error {
	hot := scenario.HotSubset
	if hot == nil {
		return nil
	}
	if scenario.Workload != "customer-lookup" {
		return fmt.Errorf("hot_subset is only supported for customer-lookup")
	}
	if !finite(hot.Fraction) || hot.Fraction <= 0 || hot.Fraction > 1 {
		return fmt.Errorf("hot_subset.fraction must be greater than 0 and at most 1")
	}
	if !finite(hot.Weight) || hot.Weight <= 0 || hot.Weight > 1 {
		return fmt.Errorf("hot_subset.weight must be greater than 0 and at most 1")
	}
	return nil
}

func validateBaseThresholds(limits Thresholds) error {
	if !finite(limits.MaxP95MS) || limits.MaxP95MS <= 0 || !finite(limits.MaxErrorRate) || limits.MaxErrorRate < 0 || limits.MaxErrorRate > 1 || !finite(limits.MinTPS) || limits.MinTPS < 0 {
		return fmt.Errorf("thresholds require positive max_p95_ms, max_error_rate between 0 and 1, and nonnegative min_tps")
	}
	return nil
}
