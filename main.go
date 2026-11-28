package main

import (
	"fmt"
	"os"
	"runtime"

	"github.com/peekknuf/Gengo/internal/core"
	"github.com/peekknuf/Gengo/internal/generation"
	"github.com/peekknuf/Gengo/internal/utils"
	"github.com/spf13/cobra"
)

func newRootCommand() *cobra.Command {
	root := &cobra.Command{
		Use:          "gengo",
		Short:        "Large-scale synthetic relational data generator",
		SilenceUsage: true,
		Run: func(cmd *cobra.Command, args []string) {
			cmd.Help()
		},
	}
	root.AddCommand(newBenchmarkCommand(), newDatabaseCommand(), newLoadCommand(), newGenerateCommand())
	return root
}

func newGenerateCommand() *cobra.Command {
	var (
		modelType    string
		targetGB     float64
		format       string
		outputDir    string
		dryRun       bool
		workers      int
		rowOverrides []string
		seed         uint64
		asOf         string
		rowsPerFile  int
	)
	command := &cobra.Command{
		Use:   "gen",
		Short: "Generate a synthetic relational dataset",
		Long: `Generates normalized (3NF) synthetic datasets across four domains:
  ecommerce, ecommerce-ds (TPC-DS), financial, and medical.

Supports CSV and Apache Parquet output formats.

Example:
  gengo gen --model ecommerce-ds --size 10 --format parquet --output my-data`,
		RunE: func(cmd *cobra.Command, args []string) error {
			if workers < 1 {
				return fmt.Errorf("workers must be at least 1")
			}
			var seedOption *uint64
			if cmd.Flags().Changed("seed") {
				seedOption = &seed
			}
			cfg, err := generation.Resolve(seedOption, asOf, rowsPerFile, workers)
			if err != nil {
				return err
			}
			fmt.Println("Starting data model generation process...")

			dirFlag := outputDir
			if dryRun && dirFlag == "" {
				dirFlag = "data"
			}
			model, counts, outputFormat, dir, err := readGenerationInput(cmd.InOrStdin(), cmd.OutOrStdout(), modelType, targetGB, format, dirFlag, rowOverrides...)
			if err != nil {
				return err
			}

			fmt.Printf("\nConfiguration:\n Target Format: %s\n Output Directory: %s\n", outputFormat, dir)
			fmt.Printf(" Workers per fact table: %d\n Seed: %d\n As of: %s\n Rows per file: %d\n", workers, cfg.Seed, cfg.AsOf.Format("2006-01-02"), cfg.RowsPerFile)
			if dryRun {
				fmt.Println("\nDry run complete. No files were created.")
				return nil
			}

			fmt.Println("\nStarting generation (this might take a while)...")

			err = core.GenerateRun(core.RunPlan{Model: model, Rows: counts, Format: outputFormat, Config: cfg}, dir)
			if err != nil {
				return err
			}

			fmt.Println("\nProcess completed successfully.")
			return nil
		},
	}
	command.Flags().StringVarP(&modelType, "model", "m", "", "Data model to generate (ecommerce, ecommerce-ds, financial, medical)")
	command.Flags().Float64VarP(&targetGB, "size", "s", 0, "Approximate target size in GB (e.g., 0.5, 10)")
	command.Flags().StringVarP(&format, "format", "f", "", "Output format (csv, parquet)")
	command.Flags().StringVarP(&outputDir, "output", "o", "", "Output directory name")
	command.Flags().Uint64Var(&seed, "seed", 0, "Dataset seed (including zero); omitted seeds are generated and reported")
	command.Flags().StringVar(&asOf, "as-of", "", "Reference date in YYYY-MM-DD (defaults to today in UTC)")
	command.Flags().IntVar(&rowsPerFile, "rows-per-file", generation.DefaultRowsPerFile, "Maximum fact rows per file (e-commerce uses orders; financial groups whole companies)")
	command.Flags().StringArrayVar(&rowOverrides, "rows", nil, "Override a planned table count (repeatable, e.g. --rows daily_stock_prices=17)")
	command.Flags().BoolVar(&dryRun, "dry-run", false, "Show estimated row counts without generating files")
	command.Flags().IntVarP(&workers, "workers", "w", runtime.GOMAXPROCS(0), "Maximum workers per fact table")
	return command
}

func main() {
	fmt.Println(utils.Logo())
	if err := newRootCommand().Execute(); err != nil {
		os.Exit(1)
	}
}
