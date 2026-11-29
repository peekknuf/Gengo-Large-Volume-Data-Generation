package formats

import (
	"fmt"
	"io"
	"os"
	"reflect"

	ecommercemodels "github.com/peekknuf/Gengo/internal/models/ecommerce"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

const typedWriteBatchSize = 65536

// WriteTypedParquet owns the file and Arrow resources until write returns and cleanup finishes.
// The callback borrows the builder and batch function and must not retain or release them.
func WriteTypedParquet(targetFilename string, schema *arrow.Schema, write func(*array.RecordBuilder, func() error) error) error {
	file, err := os.Create(targetFilename)
	if err != nil {
		return fmt.Errorf("failed to create parquet file %s: %w", targetFilename, err)
	}
	return writeTypedParquetStream(file, targetFilename, schema, write)
}

func writeTypedParquetStream(output io.WriteCloser, targetFilename string, schema *arrow.Schema, write func(*array.RecordBuilder, func() error) error) (err error) {
	pool := memory.NewGoAllocator()
	props := parquet.NewWriterProperties(parquet.WithDictionaryDefault(false), parquet.WithCompression(compress.Codecs.Snappy))
	arrowProps := pqarrow.NewArrowWriterProperties()
	writer, err := pqarrow.NewFileWriter(schema, output, props, arrowProps)
	if err != nil {
		_ = output.Close()
		return fmt.Errorf("failed to create parquet writer for %s: %w", targetFilename, err)
	}

	builder := array.NewRecordBuilder(pool, schema)
	defer func() {
		if err != nil {
			_ = output.Close()
		}
	}()
	defer func() {
		if closeErr := writer.Close(); closeErr != nil && err == nil {
			err = fmt.Errorf("error closing parquet writer for %s: %w", targetFilename, closeErr)
		}
	}()
	defer builder.Release()
	return write(builder, func() error { return writeParquetBatch(writer, builder, targetFilename) })
}

// NewRecord resets the builders for reuse by the next batch.
func writeParquetBatch(writer *pqarrow.FileWriter, builder *array.RecordBuilder, targetFilename string) error {
	record := builder.NewRecord()
	defer record.Release()
	if err := writer.Write(record); err != nil {
		return fmt.Errorf("error writing batch to parquet file %s: %w", targetFilename, err)
	}
	return nil
}

func WriteOrderHeadersToParquetTyped(headers []ecommercemodels.OrderHeader, targetFilename string) error {
	if len(headers) == 0 {
		return nil
	}

	schema, err := buildArrowSchema(reflect.TypeOf(ecommercemodels.OrderHeader{}), false)
	if err != nil {
		return fmt.Errorf("failed to build schema for OrderHeader: %w", err)
	}

	return WriteTypedParquet(targetFilename, schema, func(builder *array.RecordBuilder, writeBatch func() error) error {
		b0 := builder.Field(0).(*array.Int32Builder)
		b1 := builder.Field(1).(*array.Int32Builder)
		b2 := builder.Field(2).(*array.Int32Builder)
		b3 := builder.Field(3).(*array.Int32Builder)
		b4 := builder.Field(4).(*array.TimestampBuilder)
		b5 := builder.Field(5).(*array.StringBuilder)

		fmt.Printf("Writing %d records to %s (Parquet)...\n", len(headers), targetFilename)

		for i, h := range headers {
			b0.Append(int32(h.OrderID))
			b1.Append(int32(h.CustomerID))
			b2.Append(int32(h.ShippingAddressID))
			b3.Append(int32(h.BillingAddressID))
			b4.Append(arrow.Timestamp(h.OrderTimestamp.UnixMicro()))
			b5.Append(h.OrderStatus)

			if (i+1)%typedWriteBatchSize == 0 {
				if err := writeBatch(); err != nil {
					return err
				}
			}
		}

		if len(headers)%typedWriteBatchSize != 0 {
			if err := writeBatch(); err != nil {
				return err
			}
		}

		fmt.Printf("Successfully finished writing to %s\n", targetFilename)
		return nil
	})
}

func WriteOrderItemsToParquetTyped(items []ecommercemodels.OrderItem, targetFilename string) error {
	if len(items) == 0 {
		return nil
	}

	schema, err := buildArrowSchema(reflect.TypeOf(ecommercemodels.OrderItem{}), false)
	if err != nil {
		return fmt.Errorf("failed to build schema for OrderItem: %w", err)
	}

	return WriteTypedParquet(targetFilename, schema, func(builder *array.RecordBuilder, writeBatch func() error) error {
		b0 := builder.Field(0).(*array.Int32Builder)
		b1 := builder.Field(1).(*array.Int32Builder)
		b2 := builder.Field(2).(*array.Int32Builder)
		b3 := builder.Field(3).(*array.Int32Builder)
		b4 := builder.Field(4).(*array.Float64Builder)
		b5 := builder.Field(5).(*array.Float64Builder)

		fmt.Printf("Writing %d records to %s (Parquet)...\n", len(items), targetFilename)

		for i, item := range items {
			b0.Append(int32(item.OrderItemID))
			b1.Append(int32(item.OrderID))
			b2.Append(int32(item.ProductID))
			b3.Append(int32(item.Quantity))
			b4.Append(item.UnitPrice)
			b5.Append(item.Discount)

			if (i+1)%typedWriteBatchSize == 0 {
				if err := writeBatch(); err != nil {
					return err
				}
			}
		}

		if len(items)%typedWriteBatchSize != 0 {
			if err := writeBatch(); err != nil {
				return err
			}
		}

		fmt.Printf("Successfully finished writing to %s\n", targetFilename)
		return nil
	})
}
