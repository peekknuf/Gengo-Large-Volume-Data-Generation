package ecommerceds

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/peekknuf/Gengo/internal/formats"
	"github.com/peekknuf/Gengo/internal/generation"
)

func TestShardCreationFailure(t *testing.T) {
	seed := uint64(0)
	cfg, err := generation.Resolve(&seed, "2026-11-21", 4, 2)
	if err != nil {
		t.Fatal(err)
	}
	ids := []int64{1}
	dims := SaleDimensions{Dates: ids, Times: ids, Customers: []CustomerKeys{{ID: 1, Demographics: 1, Household: 1, Address: 1}}}
	for _, channel := range []struct {
		name string
		run  func(context.Context, string, string, generation.Config) error
	}{
		{"store", func(ctx context.Context, dir, format string, cfg generation.Config) error {
			return GenerateStoreSalesOptimized(ctx, 3, dims, ids, ids, ids, dir, format, cfg)
		}},
		{"catalog", func(ctx context.Context, dir, format string, cfg generation.Config) error {
			return GenerateCatalogSalesOptimized(ctx, 3, dims, ids, ids, ids, ids, ids, ids, dir, format, cfg)
		}},
		{"web", func(ctx context.Context, dir, format string, cfg generation.Config) error {
			return GenerateWebSalesOptimized(ctx, 3, dims, ids, ids, ids, ids, ids, ids, dir, format, cfg)
		}},
	} {
		for _, format := range []string{"csv", "parquet"} {
			t.Run(channel.name+"/"+format, func(t *testing.T) {
				dir := t.TempDir()
				filename := fmt.Sprintf("%s/fact_%s_sales_0.%s", dir, channel.name, format)
				if err := os.Mkdir(filename, 0755); err != nil {
					t.Fatal(err)
				}
				cfg.Output = generation.NewInventory()
				err := channel.run(t.Context(), dir, format, cfg)
				if err == nil {
					t.Fatal("swallowed shard creation failure")
				}
				if format == "csv" && !strings.HasPrefix(err.Error(), "failed to create file "+filename+": ") {
					t.Fatalf("CSV creation error changed: %v", err)
				}
				if _, recorded := cfg.Output.File(filepath.Base(filename)); recorded {
					t.Fatal("failed shard entered the completed-writer inventory")
				}
			})
			t.Run(channel.name+"/"+format+"/cancelled", func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				dir := t.TempDir()
				cfg.Output = generation.NewInventory()
				if err := channel.run(ctx, dir, format, cfg); !errors.Is(err, context.Canceled) {
					t.Fatalf("expected cancellation, got %v", err)
				}
				if _, recorded := cfg.Output.File("fact_" + channel.name + "_sales_0." + format); recorded {
					t.Fatal("cancelled shard entered the completed-writer inventory")
				}
			})
		}
	}
}

type closeFailureCSV struct {
	bytes.Buffer
	err error
}

func (output *closeFailureCSV) Close() error { return output.err }

func TestShardCloseFailureDoesNotRegisterOutput(t *testing.T) {
	seed := uint64(0)
	cfg, err := generation.Resolve(&seed, "2026-11-21", 4, 2)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Output = generation.NewInventory()
	want := errors.New("close failure")
	output := &closeFailureCSV{err: want}
	err = writeSaleShards(t.Context(), 1, t.TempDir(), "store", "csv", func(_ context.Context, _ int, _ int64, _ string, _ *rand.Rand) error {
		return formats.WriteOwnedCSV(output, 16, func(writer *bufio.Writer) error {
			_, err := writer.WriteString("row\n")
			return err
		})
	}, cfg)
	if !errors.Is(err, want) || output.String() != "row\n" {
		t.Fatalf("close failure: data=%q error=%v", output.String(), err)
	}
	if _, recorded := cfg.Output.File("fact_store_sales_0.csv"); recorded {
		t.Fatal("shard with failed close entered the completed-writer inventory")
	}
}
