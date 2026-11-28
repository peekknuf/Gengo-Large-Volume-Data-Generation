package core

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/peekknuf/Gengo/internal/dataset"
	"github.com/peekknuf/Gengo/internal/generation"
)

type RunPlan struct {
	Model  string
	Rows   any
	Format string
	Config generation.Config
}

func (p RunPlan) identity() dataset.Identity {
	counts := map[string]int64{}
	rows := reflect.ValueOf(p.Rows)
	for i := 0; i < rows.NumField(); i++ {
		field := rowFieldName(rows.Type().Field(i).Name)
		table := "dim_" + field
		switch field {
		case "order_headers":
			table = "fact_orders_header"
		case "order_items", "daily_stock_prices", "appointments", "store_sales", "catalog_sales", "web_sales":
			table = "fact_" + field
		case "store_returns", "catalog_returns", "web_returns", "inventory":
			continue
		}
		counts[table] = rows.Field(i).Int()
	}
	if p.Model == "ecommerce-ds" {
		first := time.Date(p.Config.AsOf.Year()-6, 1, 1, 0, 0, 0, 0, time.UTC)
		last := time.Date(p.Config.AsOf.Year(), 1, 1, 0, 0, 0, 0, time.UTC)
		counts["dim_date"] = int64(last.Sub(first).Hours() / 24)
		counts["dim_time"] = 86400
	}
	return dataset.Identity{SchemaVersion: dataset.SchemaVersion, Algorithm: generation.AlgorithmVersion, Model: p.Model, Seed: p.Config.Seed, AsOf: p.Config.AsOf.Format(time.DateOnly), RowsPerFile: p.Config.RowsPerFile, Counts: counts}
}

func rowFieldName(field string) string {
	var name strings.Builder
	for i, r := range field {
		if i > 0 && r >= 'A' && r <= 'Z' {
			name.WriteByte('_')
		}
		name.WriteRune(r)
	}
	return strings.ToLower(name.String())
}

func writeManifest(p RunPlan, dir string, generationElapsed time.Duration) error {
	start := time.Now()
	identity := p.identity()
	id, err := identity.ID()
	if err != nil {
		return err
	}
	m := dataset.Manifest{Version: dataset.ManifestVersion, DatasetID: id, Identity: identity, Format: p.Format, Complete: true, Workers: p.Config.Workers, GenerationMillis: generationElapsed.Milliseconds(), Files: []dataset.OutputFile{}}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	actual := map[string]int64{}
	for _, entry := range entries {
		if entry.IsDir() {
			return fmt.Errorf("unexpected directory %s in generated data", entry.Name())
		}
		table := strings.TrimSuffix(entry.Name(), "."+p.Format)
		for {
			prefix, suffix, ok := cutLast(table, "_")
			if !ok {
				break
			}
			if _, err := strconv.Atoi(suffix); err != nil {
				break
			}
			table = prefix
		}
		if _, ok := identity.Counts[table]; !ok {
			return fmt.Errorf("unexpected generated file %s", entry.Name())
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		recorded, ok := p.Config.Output.File(entry.Name())
		if !ok {
			return fmt.Errorf("output file %s has no completed writer", entry.Name())
		}
		rows, first, last := recorded.Rows, recorded.FirstKey, recorded.LastKey
		actual[table] += rows
		m.Files = append(m.Files, dataset.OutputFile{Name: entry.Name(), Table: table, Rows: rows, Bytes: info.Size(), FirstKey: first, LastKey: last})
	}
	for table, want := range identity.Counts {
		if actual[table] != want {
			return fmt.Errorf("%s generated %d rows, planned %d", table, actual[table], want)
		}
	}
	m.ValidationMillis = time.Since(start).Milliseconds()
	encoded, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "manifest.json"), append(encoded, '\n'), 0644)
}

func cutLast(s, sep string) (string, string, bool) {
	i := strings.LastIndex(s, sep)
	if i < 0 {
		return s, "", false
	}
	return s[:i], s[i+len(sep):], true
}
