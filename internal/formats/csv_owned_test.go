package formats

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

type csvDestination struct {
	bytes.Buffer
	writeErr, closeErr error
	events             []string
	closes             int
}

func TestCSVFileKeepsCreationError(t *testing.T) {
	filename := filepath.Join(t.TempDir(), "missing", "rows.csv")
	called := false
	err := WriteCSVFile(filename, func(_ *bufio.Writer) error {
		called = true
		return nil
	})
	if err == nil || !errors.Is(err, os.ErrNotExist) || !strings.HasPrefix(err.Error(), "create "+filename+": ") || called {
		t.Fatalf("creation failure: error=%v callback=%t", err, called)
	}
}

func (d *csvDestination) Write(data []byte) (int, error) {
	d.events = append(d.events, "write")
	if d.writeErr != nil {
		return 0, d.writeErr
	}
	return d.Buffer.Write(data)
}

func (d *csvDestination) Close() error {
	d.events = append(d.events, "close")
	d.closes++
	return d.closeErr
}

func TestOwnedCSVFinalization(t *testing.T) {
	callbackErr := errors.New("callback failure")
	flushErr := errors.New("flush failure")
	closeErr := errors.New("close failure")
	for _, tc := range []struct {
		name                   string
		callback, flush, close error
		wantError, wantData    string
	}{
		{"success", nil, nil, nil, "", "row\n"},
		{"callback", callbackErr, nil, nil, "callback failure", "row\n"},
		{"flush", nil, flushErr, nil, "flush failure", ""},
		{"close", nil, nil, closeErr, "close failure", "row\n"},
		{"all failures", callbackErr, flushErr, closeErr, "callback failure\nflush failure\nclose failure", ""},
		{"cancellation and close", context.Canceled, nil, closeErr, "context canceled\nclose failure", "row\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			destination := &csvDestination{writeErr: tc.flush, closeErr: tc.close}
			err := WriteOwnedCSV(destination, 16, func(writer *bufio.Writer) error {
				if _, err := writer.WriteString("row\n"); err != nil {
					return err
				}
				return tc.callback
			})
			if tc.wantError == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || err.Error() != tc.wantError {
				t.Fatalf("error = %v, want %q", err, tc.wantError)
			}
			for _, want := range []error{tc.callback, tc.flush, tc.close} {
				if want != nil && !errors.Is(err, want) {
					t.Fatalf("lost %v in %v", want, err)
				}
			}
			if destination.String() != tc.wantData || destination.closes != 1 || !slices.Equal(destination.events, []string{"write", "close"}) {
				t.Fatalf("data=%q closes=%d events=%v", destination.String(), destination.closes, destination.events)
			}
		})
	}
}

func TestOwnedCSVBufferPolicies(t *testing.T) {
	err := WriteCSVFile(filepath.Join(t.TempDir(), "generic.csv"), func(writer *bufio.Writer) error {
		if writer.Size() != 1<<20 {
			t.Fatalf("generic CSV buffer = %d, want 1 MiB", writer.Size())
		}
		_, err := writer.WriteString("row\n")
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	destination := &csvDestination{}
	err = WriteOwnedCSV(destination, 64<<20, func(writer *bufio.Writer) error {
		if writer.Size() != 64<<20 {
			t.Fatalf("retail CSV buffer = %d, want 64 MiB", writer.Size())
		}
		_, err := writer.WriteString("row\n")
		return err
	})
	if err != nil || destination.String() != "row\n" || destination.closes != 1 {
		t.Fatalf("retail write: data=%q closes=%d error=%v", destination.String(), destination.closes, err)
	}
}

func TestOwnedCSVFinalizesDuringPanic(t *testing.T) {
	destination := &csvDestination{}
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_ = WriteOwnedCSV(destination, 16, func(writer *bufio.Writer) error {
			if _, err := writer.WriteString("row\n"); err != nil {
				t.Fatal(err)
			}
			panic("callback panic")
		})
	}()
	if recovered != "callback panic" || destination.String() != "row\n" || destination.closes != 1 || !slices.Equal(destination.events, []string{"write", "close"}) {
		t.Fatalf("panic=%v data=%q closes=%d events=%v", recovered, destination.String(), destination.closes, destination.events)
	}
}
