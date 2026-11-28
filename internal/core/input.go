package core

import (
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
)

// ResolveRowPlan returns canonical model/format names and a concrete row-count value.
func ResolveRowPlan(modelInput string, targetGB float64, formatInput string, rowOverrides ...string) (modelType string, counts any, format string, err error) {
	modelType, err = NormalizeModel(modelInput)
	if err != nil {
		return
	}
	if err = ValidateTargetSize(targetGB); err != nil {
		return
	}
	format, err = NormalizeFormat(formatInput)
	if err != nil {
		return
	}
	switch modelType {
	case "ecommerce":
		var ecommerceCounts ECommerceRowCounts
		ecommerceCounts, err = CalculateECommerceRowCounts(targetGB)
		if err != nil {
			err = fmt.Errorf("error calculating e-commerce row counts: %w", err)
			return
		}
		if err = applyRowOverrides(&ecommerceCounts, rowOverrides); err != nil {
			return
		}
		if err = validateRowPlan(modelType, ecommerceCounts); err != nil {
			return
		}
		counts = ecommerceCounts
	case "ecommerce-ds":
		var ecommerceDSCounts ECommerceDSRowCounts
		ecommerceDSCounts, err = CalculateECommerceDSRowCounts(targetGB, format)
		if err != nil {
			err = fmt.Errorf("error calculating e-commerce-ds row counts: %w", err)
			return
		}
		if err = applyRowOverrides(&ecommerceDSCounts, rowOverrides); err != nil {
			return
		}
		if err = validateRowPlan(modelType, ecommerceDSCounts); err != nil {
			return
		}
		counts = ecommerceDSCounts
	case "financial":
		var financialCounts FinancialRowCounts
		financialCounts, err = CalculateFinancialRowCounts(targetGB)
		if err != nil {
			err = fmt.Errorf("error calculating financial row counts: %w", err)
			return
		}
		if err = applyRowOverrides(&financialCounts, rowOverrides); err != nil {
			return
		}
		if err = validateRowPlan(modelType, financialCounts); err != nil {
			return
		}
		counts = financialCounts
	case "medical":
		var medicalCounts MedicalRowCounts
		medicalCounts, err = CalculateMedicalRowCounts(targetGB)
		if err != nil {
			err = fmt.Errorf("error calculating medical row counts: %w", err)
			return
		}
		if err = applyRowOverrides(&medicalCounts, rowOverrides); err != nil {
			return
		}
		if err = validateRowPlan(modelType, medicalCounts); err != nil {
			return
		}
		counts = medicalCounts
	}
	return modelType, counts, format, nil
}

func ValidateTargetSize(targetGB float64) error {
	if targetGB <= 0 || math.IsNaN(targetGB) || math.IsInf(targetGB, 0) {
		return fmt.Errorf("target size must be finite and positive")
	}
	return nil
}

func NormalizeFormat(input string) (string, error) {
	format := strings.ToLower(strings.TrimSpace(input))
	if format != "csv" && format != "parquet" {
		return "", fmt.Errorf("unsupported output format: %s (choose csv or parquet)", format)
	}
	return format, nil
}

// Overrides use the snake_case name of a row-plan field, e.g. daily_stock_prices.
func applyRowOverrides(counts any, overrides []string) error {
	if len(overrides) == 0 {
		return nil
	}
	plan := reflect.ValueOf(counts).Elem()
	fields := make(map[string]int, plan.NumField())
	for i := 0; i < plan.NumField(); i++ {
		fields[rowFieldName(plan.Type().Field(i).Name)] = i
	}
	for _, override := range overrides {
		key, raw, ok := strings.Cut(override, "=")
		field, known := fields[key]
		if !ok || !known {
			return fmt.Errorf("invalid row override %q: expected a known table=count", override)
		}
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 {
			return fmt.Errorf("invalid row count for %s: %q", key, raw)
		}
		plan.Field(field).SetInt(int64(n))
	}
	return nil
}

func NormalizeModel(input string) (string, error) {
	input = strings.ToLower(strings.TrimSpace(input))
	switch input {
	case "ecommerce", "ecom", "e-commerce", "e":
		return "ecommerce", nil
	case "ecommerce-ds", "ecom-ds", "e-commerce-ds", "eds":
		return "ecommerce-ds", nil
	case "financial", "fin", "f":
		return "financial", nil
	case "medical", "med", "m":
		return "medical", nil
	default:
		return "", fmt.Errorf("unsupported model type: %s. Please choose ecommerce, ecommerce-ds, financial, or medical", input)
	}
}
