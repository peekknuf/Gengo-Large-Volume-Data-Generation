package main

import (
	"bufio"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/peekknuf/Gengo/internal/core"
	"github.com/peekknuf/Gengo/internal/utils"
)

func readGenerationInput(in io.Reader, out io.Writer, modelTypeFlag string, targetGBFlag float64, formatFlag, outputDirFlag string, rowOverrides ...string) (modelType string, counts any, format string, outputDir string, err error) {
	reader := bufio.NewReader(in)
	modelType = modelTypeFlag
	if modelType == "" {
		fmt.Fprint(out, "Enter the data model to generate (ecommerce/ecommerce-ds/financial/medical): ")
		if _, scanErr := fmt.Fscanln(reader, &modelType); scanErr != nil {
			err = fmt.Errorf("error reading model type: %w", scanErr)
			return
		}
	}
	modelType, err = core.NormalizeModel(modelType)
	if err != nil {
		return
	}

	targetGB := targetGBFlag
	if targetGB == 0 {
		var targetGBStr string
		fmt.Fprint(out, "Enter the approximate target size in GB (e.g., 0.5, 10): ")
		if _, scanErr := fmt.Fscanln(reader, &targetGBStr); scanErr != nil {
			err = fmt.Errorf("error reading target size: %w", scanErr)
			return
		}
		targetGB, err = strconv.ParseFloat(strings.TrimSpace(targetGBStr), 64)
		if err != nil {
			err = fmt.Errorf("invalid number format for GB: %w", err)
			return
		}
	}
	if err = core.ValidateTargetSize(targetGB); err != nil {
		return
	}

	format = formatFlag
	if format == "" {
		fmt.Fprint(out, "Enter the desired output format (csv/parquet): ")
		if _, scanErr := fmt.Fscanln(reader, &format); scanErr != nil {
			err = fmt.Errorf("error reading output format: %w", scanErr)
			return
		}
	}
	format, err = core.NormalizeFormat(format)
	if err != nil {
		return
	}

	modelType, counts, format, err = core.ResolveRowPlan(modelType, targetGB, format, rowOverrides...)
	if err != nil {
		return
	}
	printRowCounts(out, counts)

	outputDir = outputDirFlag
	if outputDir == "" {
		fmt.Fprint(out, "Enter the output directory name (will be created if it doesn't exist): ")
		if _, scanErr := fmt.Fscanln(reader, &outputDir); scanErr != nil {
			err = fmt.Errorf("error reading output directory name: %w", scanErr)
			return
		}
	}
	outputDir = strings.TrimSpace(outputDir)
	if outputDir == "" {
		err = fmt.Errorf("output directory name cannot be empty")
		return
	}

	return modelType, counts, format, outputDir, nil
}

func printRowCounts(out io.Writer, counts any) {
	switch value := counts.(type) {
	case core.ECommerceRowCounts:
		fmt.Fprintln(out, "\n--- Resolved E-commerce Row Counts ---")
		fmt.Fprintf(out, "Customers:         %s\n", utils.AddUnderscores(value.Customers))
		fmt.Fprintf(out, "Customer Addresses: %s\n", utils.AddUnderscores(value.CustomerAddresses))
		fmt.Fprintf(out, "Suppliers:         %s\n", utils.AddUnderscores(value.Suppliers))
		fmt.Fprintf(out, "Products:          %s\n", utils.AddUnderscores(value.Products))
		fmt.Fprintf(out, "Product Categories: %s\n", utils.AddUnderscores(value.ProductCategories))
		fmt.Fprintf(out, "Order Headers:     %s\n", utils.AddUnderscores(value.OrderHeaders))
		fmt.Fprintf(out, "Order Items:       %s\n", utils.AddUnderscores(value.OrderItems))
	case core.ECommerceDSRowCounts:
		fmt.Fprintln(out, "\n--- Resolved E-commerce DS (TPC-DS) Row Counts ---")
		fmt.Fprintln(out, "\n?? FACT TABLES:")
		fmt.Fprintf(out, "Store Sales:       %s\n", utils.AddUnderscores(value.StoreSales))
		fmt.Fprintf(out, "Web Sales:         %s\n", utils.AddUnderscores(value.WebSales))
		fmt.Fprintf(out, "Catalog Sales:     %s\n", utils.AddUnderscores(value.CatalogSales))
		fmt.Fprintln(out, "Returns and inventory generation are not implemented.")

		fmt.Fprintln(out, "\n?? CORE DIMENSIONS:")
		fmt.Fprintf(out, "Customers:         %s\n", utils.AddUnderscores(value.Customers))
		fmt.Fprintf(out, "Items:             %s\n", utils.AddUnderscores(value.Items))
		fmt.Fprintf(out, "Customer Addresses: %s\n", utils.AddUnderscores(value.CustomerAddresses))
		fmt.Fprintf(out, "Promotions:        %s\n", utils.AddUnderscores(value.Promotions))
		fmt.Fprintf(out, "Web Pages:         %s\n", utils.AddUnderscores(value.WebPages))

		fmt.Fprintln(out, "\n?? BUSINESS DIMENSIONS:")
		fmt.Fprintf(out, "Stores:            %s\n", utils.AddUnderscores(value.Stores))
		fmt.Fprintf(out, "Warehouses:        %s\n", utils.AddUnderscores(value.Warehouses))
		fmt.Fprintf(out, "Call Centers:      %s\n", utils.AddUnderscores(value.CallCenters))
		fmt.Fprintf(out, "Web Sites:         %s\n", utils.AddUnderscores(value.WebSites))
		fmt.Fprintf(out, "Catalog Pages:     %s\n", utils.AddUnderscores(value.CatalogPages))

		fmt.Fprintln(out, "\n?? DEMOGRAPHIC DIMENSIONS:")
		fmt.Fprintf(out, "Customer Demographics: %s\n", utils.AddUnderscores(value.CustomerDemographics))
		fmt.Fprintf(out, "Household Demographics: %s\n", utils.AddUnderscores(value.HouseholdDemographics))
		fmt.Fprintf(out, "Income Bands:      %s\n", utils.AddUnderscores(value.IncomeBands))

		fmt.Fprintln(out, "\n?? OPERATIONAL DIMENSIONS:")
		fmt.Fprintf(out, "Reasons:           %s\n", utils.AddUnderscores(value.Reasons))
		fmt.Fprintf(out, "Ship Modes:        %s\n", utils.AddUnderscores(value.ShipModes))

		totalSales := value.StoreSales + value.WebSales + value.CatalogSales
		avgOrdersPerCustomer := float64(totalSales) / float64(max(1, value.Customers))

		fmt.Fprintln(out, "\n?? BUSINESS METRICS:")
		fmt.Fprintf(out, "Total Sales:       %s\n", utils.AddUnderscores(totalSales))
		fmt.Fprintf(out, "Orders/Customer:   %.1f\n", avgOrdersPerCustomer)
		fmt.Fprintf(out, "Sales Distribution: Store %.0f%%, Web %.0f%%, Catalog %.0f%%\n",
			float64(value.StoreSales)/float64(max(1, totalSales))*100,
			float64(value.WebSales)/float64(max(1, totalSales))*100,
			float64(value.CatalogSales)/float64(max(1, totalSales))*100)
	case core.FinancialRowCounts:
		fmt.Fprintln(out, "\n--- Resolved Financial Row Counts ---")
		fmt.Fprintf(out, "Companies:             %s\n", utils.AddUnderscores(value.Companies))
		fmt.Fprintf(out, "Exchanges:             %s\n", utils.AddUnderscores(value.Exchanges))
		fmt.Fprintf(out, "Daily Stock Prices:    %s\n", utils.AddUnderscores(value.DailyStockPrices))
	case core.MedicalRowCounts:
		fmt.Fprintln(out, "\n--- Resolved Medical Row Counts ---")
		fmt.Fprintf(out, "Patients:      %s\n", utils.AddUnderscores(value.Patients))
		fmt.Fprintf(out, "Doctors:       %s\n", utils.AddUnderscores(value.Doctors))
		fmt.Fprintf(out, "Clinics:       %s\n", utils.AddUnderscores(value.Clinics))
		fmt.Fprintf(out, "Appointments:  %s\n", utils.AddUnderscores(value.Appointments))
	}

	fmt.Fprintln(out, "----------------------------------------")
	fmt.Fprintf(out, "Note: Final output size may vary due to data generation specifics and compression.\n\n")
}
