package core

import (
	"math"
	"reflect"
	"strings"
	"testing"
)

func TestInputRejectsInvalidSize(t *testing.T) {
	for _, size := range []float64{-1, math.NaN(), math.Inf(1), math.Inf(-1)} {
		if _, _, _, err := ResolveRowPlan("medical", size, "csv"); err == nil {
			t.Errorf("accepted invalid size %v", size)
		}
	}
}

func TestResolveRowPlanCanonicalMetadataAndOverrides(t *testing.T) {
	model, rows, format, err := ResolveRowPlan("  MED  ", 0.00001, " CSV ", "appointments=17")
	if err != nil {
		t.Fatal(err)
	}
	if model != "medical" || format != "csv" || !reflect.DeepEqual(rows, MedicalRowCounts{Patients: 11, Doctors: 1, Clinics: 1, Appointments: 17}) {
		t.Fatalf("resolved model=%q format=%q rows=%#v", model, format, rows)
	}
	if _, _, _, err := ResolveRowPlan("medical", 0.00001, "csv", "patients=0"); err == nil || err.Error() != "appointments require patients, doctors and clinics" {
		t.Fatalf("lost relationship validation: %v", err)
	}
	if _, _, _, err := ResolveRowPlan("medical", 0.00001, "csv", "patients=oops"); err == nil || !strings.HasPrefix(err.Error(), "invalid row count for patients:") {
		t.Fatalf("lost override validation: %v", err)
	}
}

func TestResolveRowPlanModelAliases(t *testing.T) {
	for canonical, aliases := range map[string][]string{
		"ecommerce":    {"ecommerce", "ecom", "e-commerce", "e"},
		"ecommerce-ds": {"ecommerce-ds", "ecom-ds", "e-commerce-ds", "eds"},
		"financial":    {"financial", "fin", "f"},
		"medical":      {"medical", "med", "m"},
	} {
		for _, alias := range aliases {
			model, rows, format, err := ResolveRowPlan(" "+strings.ToUpper(alias)+" ", 0.00001, " PARQUET ")
			if err != nil || model != canonical || rows == nil || format != "parquet" {
				t.Fatalf("alias %q: model=%q rows=%#v format=%q error=%v", alias, model, rows, format, err)
			}
		}
	}
}

func TestInputRejectsUnsupportedJSON(t *testing.T) {
	if _, _, _, err := ResolveRowPlan("financial", 0.01, "json"); err == nil {
		t.Fatal("accepted unsupported JSON output")
	}
}

func TestInputRejectsUnrepresentableRows(t *testing.T) {
	for _, model := range []string{"ecommerce", "ecommerce-ds", "medical", "financial"} {
		if _, _, _, err := ResolveRowPlan(model, math.MaxFloat64, "csv"); err == nil {
			t.Errorf("%s accepted overflow", model)
		}
	}
}
