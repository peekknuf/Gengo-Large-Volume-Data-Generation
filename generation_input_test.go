package main

import (
	"bytes"
	"reflect"
	"strings"
	"testing"

	"github.com/peekknuf/Gengo/internal/core"
)

func TestGenerationInputUsesBorrowedStreams(t *testing.T) {
	var output bytes.Buffer
	model, rows, format, directory, err := readGenerationInput(strings.NewReader("m\n0.00001\nCSV\n"), &output, "", 0, "", " output-dir ")
	if err != nil {
		t.Fatal(err)
	}
	if model != "medical" || format != "csv" || directory != "output-dir" || !reflect.DeepEqual(rows, core.MedicalRowCounts{Patients: 11, Doctors: 1, Clinics: 1, Appointments: 54}) {
		t.Fatalf("model=%q rows=%#v format=%q directory=%q", model, rows, format, directory)
	}
	text := output.String()
	modelPrompt := strings.Index(text, "Enter the data model")
	sizePrompt := strings.Index(text, "Enter the approximate target size")
	formatPrompt := strings.Index(text, "Enter the desired output format")
	summary := strings.Index(text, "--- Resolved Medical Row Counts ---")
	if modelPrompt < 0 || sizePrompt <= modelPrompt || formatPrompt <= sizePrompt || summary <= formatPrompt {
		t.Fatalf("wrong prompt order: %q", text)
	}
}

func TestGenerationInputRejectsBeforeLaterPrompts(t *testing.T) {
	for _, tc := range []struct {
		model, want string
		size        float64
	}{
		{"unknown", "unsupported model type: unknown. Please choose ecommerce, ecommerce-ds, financial, or medical", 0},
		{"medical", "target size must be finite and positive", -1},
	} {
		var output bytes.Buffer
		_, _, _, _, err := readGenerationInput(strings.NewReader(""), &output, tc.model, tc.size, "", "output")
		if err == nil || err.Error() != tc.want || output.Len() != 0 {
			t.Fatalf("error=%v output=%q", err, output.String())
		}
	}
}

func TestGenerationInputPrintsCountsBeforeDirectoryPrompt(t *testing.T) {
	var output bytes.Buffer
	_, _, _, _, err := readGenerationInput(strings.NewReader(""), &output, "medical", 0.00001, "csv", "")
	text := output.String()
	summary := strings.Index(text, "--- Resolved Medical Row Counts ---")
	directoryPrompt := strings.Index(text, "Enter the output directory name")
	if err == nil || err.Error() != "error reading output directory name: EOF" || summary < 0 || directoryPrompt <= summary {
		t.Fatalf("error=%v output=%q", err, text)
	}
}
