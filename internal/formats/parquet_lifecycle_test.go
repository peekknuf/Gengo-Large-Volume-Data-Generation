package formats

import (
	"bytes"
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

type parquetOutput struct {
	bytes.Buffer
	writeErr, closeErr error
	closes             int
	onClose            func()
}

func (output *parquetOutput) Write(data []byte) (int, error) {
	if output.writeErr != nil {
		return 0, output.writeErr
	}
	return output.Buffer.Write(data)
}

func (output *parquetOutput) Close() error {
	output.closes++
	if output.onClose != nil {
		output.onClose()
	}
	return output.closeErr
}

func TestTypedParquetLifecycle(t *testing.T) {
	bodyErr := errors.New("body failed")
	closeErr := errors.New("close failed")
	schema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int32}}, nil)
	for _, tc := range []struct {
		name              string
		bodyErr, closeErr error
		panicValue        any
		closes            int
	}{
		{"success", nil, nil, nil, 1},
		{"body error", bodyErr, nil, nil, 2},
		{"cancellation", context.Canceled, nil, nil, 2},
		{"close error", nil, closeErr, nil, 2},
		{"body and close errors", bodyErr, closeErr, nil, 2},
		{"panic", nil, nil, "body panic", 1},
		{"panic and close error", nil, closeErr, "body panic", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			output := &parquetOutput{closeErr: tc.closeErr}
			var builder *array.RecordBuilder
			output.onClose = func() {
				if builder == nil || len(builder.Fields()) != 0 {
					t.Error("output closed before record builder release")
				}
			}
			var gotPanic any
			var err error
			func() {
				defer func() { gotPanic = recover() }()
				err = writeTypedParquetStream(output, "fact.parquet", schema, func(b *array.RecordBuilder, writeBatch func() error) error {
					builder = b
					b.Field(0).(*array.Int32Builder).Append(17)
					if tc.panicValue != nil {
						panic(tc.panicValue)
					}
					if tc.bodyErr != nil {
						return tc.bodyErr
					}
					return writeBatch()
				})
			}()
			if gotPanic != tc.panicValue {
				t.Fatalf("panic = %v, want %v", gotPanic, tc.panicValue)
			}
			if tc.panicValue == nil {
				if tc.bodyErr != nil {
					if err != tc.bodyErr {
						t.Fatalf("body error identity changed: %v", err)
					}
				} else if tc.closeErr != nil {
					if !errors.Is(err, closeErr) || err.Error() != "error closing parquet writer for fact.parquet: close failed" {
						t.Fatalf("close error changed: %v", err)
					}
				} else if err != nil {
					t.Fatal(err)
				}
			}
			if output.closes != tc.closes || builder == nil || len(builder.Fields()) != 0 {
				t.Fatalf("closes = %d, want %d; builder = %v", output.closes, tc.closes, builder)
			}
			if tc.name == "success" {
				table, err := pqarrow.ReadTable(t.Context(), bytes.NewReader(output.Bytes()), nil, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
				if err != nil {
					t.Fatal(err)
				}
				defer table.Release()
				if table.NumRows() != 1 || table.Column(0).Data().Chunk(0).(*array.Int32).Value(0) != 17 {
					t.Fatal("missing written row")
				}
			}
		})
	}
}

func TestTypedParquetBatchWriteFailure(t *testing.T) {
	want := errors.New("write failed")
	output := &parquetOutput{}
	schema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int32}}, nil)
	err := writeTypedParquetStream(output, "fact.parquet", schema, func(builder *array.RecordBuilder, writeBatch func() error) error {
		builder.Field(0).(*array.Int32Builder).Append(17)
		output.writeErr = want
		return writeBatch()
	})
	if !errors.Is(err, want) || !strings.HasPrefix(err.Error(), "error writing batch to parquet file fact.parquet: ") {
		t.Fatalf("batch write error changed: %v", err)
	}
	if output.closes == 0 {
		t.Fatal("write failure left output open")
	}
}

func TestTypedParquetConstructionFailure(t *testing.T) {
	output := &parquetOutput{closeErr: errors.New("ignored close failure")}
	schema := arrow.NewSchema([]arrow.Field{{Name: "unsupported", Type: arrow.FixedWidthTypes.MonthInterval}}, nil)
	err := writeTypedParquetStream(output, "fact.parquet", schema, func(*array.RecordBuilder, func() error) error {
		t.Fatal("called body after construction failure")
		return nil
	})
	if !errors.Is(err, arrow.ErrNotImplemented) || !strings.HasPrefix(err.Error(), "failed to create parquet writer for fact.parquet: ") || output.closes != 1 {
		t.Fatalf("construction failure: error=%v closes=%d", err, output.closes)
	}
}

func TestTypedParquetCreationFailure(t *testing.T) {
	path := t.TempDir()
	schema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int32}}, nil)
	err := WriteTypedParquet(path, schema, func(*array.RecordBuilder, func() error) error {
		t.Fatal("called body after creation failure")
		return nil
	})
	var pathErr *os.PathError
	if !errors.As(err, &pathErr) || !strings.HasPrefix(err.Error(), "failed to create parquet file "+path+": ") {
		t.Fatalf("creation error changed: %v", err)
	}
}
