package formats

import (
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/peekknuf/Gengo/internal/models/ecommerce"
)

func TestECommerceParquetContract(t *testing.T) {
	headers := []ecommerce.OrderHeader{{OrderID: 11, CustomerID: 13, ShippingAddressID: 17, BillingAddressID: 19, OrderTimestamp: time.Date(2026, 11, 21, 12, 34, 56, 123456000, time.UTC), OrderStatus: "paid"}}
	items := []ecommerce.OrderItem{{OrderItemID: 23, OrderID: 11, ProductID: 29, Quantity: 3, UnitPrice: 123.5, Discount: 0.25}}
	for _, tc := range []struct {
		name   string
		rows   any
		typed  func(string) error
		fields []arrow.Field
		values []string
	}{
		{"headers", headers, func(path string) error { return WriteOrderHeadersToParquetTyped(headers, path) }, []arrow.Field{
			{Name: "order_id", Type: arrow.PrimitiveTypes.Int32},
			{Name: "customer_id", Type: arrow.PrimitiveTypes.Int32},
			{Name: "shipping_address_id", Type: arrow.PrimitiveTypes.Int32},
			{Name: "billing_address_id", Type: arrow.PrimitiveTypes.Int32},
			{Name: "order_timestamp", Type: arrow.FixedWidthTypes.Timestamp_us},
			{Name: "order_status", Type: arrow.BinaryTypes.String},
		}, []string{"11", "13", "17", "19", "1795264496123456", "paid"}},
		{"items", items, func(path string) error { return WriteOrderItemsToParquetTyped(items, path) }, []arrow.Field{
			{Name: "order_item_id", Type: arrow.PrimitiveTypes.Int32},
			{Name: "order_id", Type: arrow.PrimitiveTypes.Int32},
			{Name: "product_id", Type: arrow.PrimitiveTypes.Int32},
			{Name: "quantity", Type: arrow.PrimitiveTypes.Int32},
			{Name: "unit_price", Type: arrow.PrimitiveTypes.Float64},
			{Name: "discount", Type: arrow.PrimitiveTypes.Float64},
		}, []string{"23", "11", "29", "3", "123.5", "0.25"}},
	} {
		for _, mode := range []string{"typed", "generic"} {
			t.Run(tc.name+"/"+mode, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "fact.parquet")
				var err error
				if mode == "typed" {
					err = tc.typed(path)
				} else {
					err = WriteSliceToParquet(tc.rows, path)
				}
				if err != nil {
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
				if table.NumRows() != 1 || table.NumCols() != 6 {
					t.Fatalf("read %d rows and %d columns, want 1 and 6", table.NumRows(), table.NumCols())
				}
				for index, field := range table.Schema().Fields() {
					want := tc.fields[index]
					if field.Name != want.Name || !arrow.TypeEqual(field.Type, want.Type) || field.Nullable != (mode == "generic") {
						t.Fatalf("field %d = %v, want %s %s nullable=%t", index, field, want.Name, want.Type, mode == "generic")
					}
				}
				reader := array.NewTableReader(table, 1)
				defer reader.Release()
				if !reader.Next() {
					t.Fatalf("missing expected fact row: %v", reader.Err())
				}
				row := make([]string, 6)
				for index := range row {
					column := reader.Record().Column(index)
					if timestamp, ok := column.(*array.Timestamp); ok {
						row[index] = strconv.FormatInt(int64(timestamp.Value(0)), 10)
					} else {
						row[index] = column.ValueStr(0)
					}
				}
				if !slices.Equal(row, tc.values) {
					t.Fatalf("fact row = %v, want %v", row, tc.values)
				}
			})
		}
	}
}
