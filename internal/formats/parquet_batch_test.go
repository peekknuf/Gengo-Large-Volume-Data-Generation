package formats

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/peekknuf/Gengo/internal/models/ecommerce"
)

func TestTypedParquetBatchBoundary(t *testing.T) {
	const count = 65537
	headers := make([]ecommerce.OrderHeader, count)
	items := make([]ecommerce.OrderItem, count)
	for i := range count {
		headers[i] = ecommerce.OrderHeader{OrderID: i + 1}
		items[i] = ecommerce.OrderItem{OrderItemID: i + 1}
	}
	for _, tc := range []struct {
		name  string
		write func(string) error
	}{
		{"headers", func(path string) error { return WriteOrderHeadersToParquetTyped(headers, path) }},
		{"items", func(path string) error { return WriteOrderItemsToParquetTyped(items, path) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "fact.parquet")
			if err := tc.write(path); err != nil {
				t.Fatal(err)
			}
			file, err := os.Open(path)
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
			reader := array.NewTableReader(table, 1024)
			defer reader.Release()
			nextID := int32(1)
			for reader.Next() {
				ids := reader.Record().Column(0).(*array.Int32)
				for _, id := range ids.Int32Values() {
					if id != nextID {
						t.Fatalf("read ID %d, want %d", id, nextID)
					}
					nextID++
				}
			}
			if err := reader.Err(); err != nil {
				t.Fatal(err)
			}
			if nextID != count+1 {
				t.Fatalf("read %d IDs, want %d", nextID-1, count)
			}
		})
	}
}
