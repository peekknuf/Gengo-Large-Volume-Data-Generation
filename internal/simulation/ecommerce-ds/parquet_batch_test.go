package ecommerceds

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/peekknuf/Gengo/internal/generation"
)

func TestParquetBatchBoundary(t *testing.T) {
	const count = 65537
	seed := uint64(0)
	cfg, err := generation.Resolve(&seed, "2026-11-21", count, 2)
	if err != nil {
		t.Fatal(err)
	}
	ids := []int64{1}
	dims := SaleDimensions{Dates: ids, Times: ids, Customers: []CustomerKeys{{ID: 1, Demographics: 1, Household: 1, Address: 1}}}
	for _, tc := range []struct {
		name, key string
		run       func(context.Context, string, generation.Config) error
	}{
		{"store", "ss_ticket_number", func(ctx context.Context, dir string, cfg generation.Config) error {
			return GenerateStoreSalesOptimized(ctx, count, dims, ids, ids, ids, dir, "parquet", cfg)
		}},
		{"catalog", "cs_order_number", func(ctx context.Context, dir string, cfg generation.Config) error {
			return GenerateCatalogSalesOptimized(ctx, count, dims, ids, ids, ids, ids, ids, ids, dir, "parquet", cfg)
		}},
		{"web", "ws_order_number", func(ctx context.Context, dir string, cfg generation.Config) error {
			return GenerateWebSalesOptimized(ctx, count, dims, ids, ids, ids, ids, ids, ids, dir, "parquet", cfg)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			cfg.Output = generation.NewInventory()
			if err := tc.run(t.Context(), dir, cfg); err != nil {
				t.Fatal(err)
			}
			name := "fact_" + tc.name + "_sales_0.parquet"
			if recorded, ok := cfg.Output.File(name); !ok || recorded.Rows != count {
				t.Fatalf("completed-writer entry = %+v, present=%t", recorded, ok)
			}
			file, err := os.Open(filepath.Join(dir, name))
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			table, err := pqarrow.ReadTable(t.Context(), file, nil, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
			if err != nil {
				t.Fatal(err)
			}
			defer table.Release()
			if table.NumRows() != count {
				t.Fatalf("read %d rows, want %d", table.NumRows(), count)
			}
			indices := table.Schema().FieldIndices(tc.key)
			if len(indices) != 1 {
				t.Fatalf("missing unique key column %q", tc.key)
			}
			reader := array.NewTableReader(table, 1024)
			defer reader.Release()
			nextID := int64(1)
			for reader.Next() {
				keys := reader.Record().Column(indices[0])
				for i := 0; i < keys.Len(); i++ {
					id, err := strconv.ParseInt(keys.ValueStr(i), 10, 64)
					if err != nil || id != nextID {
						t.Fatalf("read key %q, want %d", keys.ValueStr(i), nextID)
					}
					nextID++
				}
			}
			if err := reader.Err(); err != nil {
				t.Fatal(err)
			}
			if nextID != count+1 {
				t.Fatalf("read %d keys, want %d", nextID-1, count)
			}
		})
	}
}
