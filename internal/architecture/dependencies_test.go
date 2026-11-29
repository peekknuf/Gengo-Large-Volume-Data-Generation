package architecture

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

const module = "github.com/peekknuf/Gengo/internal/"

func TestPackageBoundaries(t *testing.T) {
	allowed := map[string][]string{
		"benchmark":               {"dataset", "environment", "postgres"},
		"core":                    {"dataset", "formats", "generation", "models/ecommerce", "models/ecommerce-ds", "models/financial", "models/medical", "schema", "simulation/ecommerce", "simulation/ecommerce-ds", "simulation/financial", "simulation/medical"},
		"dataset":                 {},
		"environment":             {},
		"formats":                 {"models/ecommerce"},
		"generation":              {},
		"models/ecommerce":        {},
		"models/ecommerce-ds":     {},
		"models/financial":        {},
		"models/medical":          {},
		"postgres":                {"environment"},
		"schema":                  {"models/ecommerce"},
		"simulation/ecommerce":    {"formats", "generation", "models/ecommerce"},
		"simulation/ecommerce-ds": {"formats", "generation", "models/ecommerce-ds"},
		"simulation/financial":    {"formats", "generation", "models/financial"},
		"simulation/medical":      {"formats", "generation", "models/medical"},
		"utils":                   {},
	}
	edges := map[string][]string{}
	err := filepath.WalkDir("..", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		relative, err := filepath.Rel("..", filepath.Dir(path))
		if err != nil {
			return err
		}
		owner := filepath.ToSlash(relative)
		imports, known := allowed[owner]
		if !known {
			t.Errorf("%s needs an explicit package ownership and dependency decision", owner)
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if err != nil {
			return err
		}
		if _, ok := edges[owner]; !ok {
			edges[owner] = nil
		}
		arrowPackage := ""
		arrowArrayPackage := ""
		parquetArrowPackage := ""
		bufferPackage := ""
		formatPackage := ""
		for _, spec := range file.Imports {
			dependency, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				return err
			}
			if dependency == "github.com/apache/arrow-go/v18/arrow" {
				arrowPackage = "arrow"
				if spec.Name != nil {
					arrowPackage = spec.Name.Name
				}
			}
			if dependency == "github.com/apache/arrow-go/v18/arrow/array" {
				arrowArrayPackage = "array"
				if spec.Name != nil {
					arrowArrayPackage = spec.Name.Name
				}
			}
			if dependency == "github.com/apache/arrow-go/v18/parquet/pqarrow" {
				parquetArrowPackage = "pqarrow"
				if spec.Name != nil {
					parquetArrowPackage = spec.Name.Name
				}
			}
			if dependency == "bufio" {
				bufferPackage = "bufio"
				if spec.Name != nil {
					bufferPackage = spec.Name.Name
				}
			}
			if dependency == "fmt" {
				formatPackage = "fmt"
				if spec.Name != nil {
					formatPackage = spec.Name.Name
				}
			}
			if owner == "dataset" && strings.Contains(strings.Split(dependency, "/")[0], ".") {
				t.Errorf("dataset must depend only on the standard library: %s", dependency)
			}
			if dependency == "github.com/joho/godotenv" && owner != "environment" {
				t.Errorf("dotenv decoding belongs to environment, imported by %s", owner)
			}
			if !strings.HasPrefix(dependency, module) {
				continue
			}
			dependency = strings.TrimPrefix(dependency, module)
			if owner == "core" && slices.Contains([]string{"input.go", "sizing.go", "validation.go", "row_counts.go"}, filepath.Base(path)) && strings.HasPrefix(dependency, "simulation/") {
				t.Errorf("core/%s must not import %s", filepath.Base(path), dependency)
			}
			if !slices.Contains(imports, dependency) {
				t.Errorf("%s must not import %s", owner, dependency)
			}
			if !slices.Contains(edges[owner], dependency) {
				edges[owner] = append(edges[owner], dependency)
			}
		}
		ast.Inspect(file, func(node ast.Node) bool {
			if function, ok := node.(*ast.FuncDecl); ok {
				typedProducer := owner == "formats" && slices.Contains([]string{"WriteOrderHeadersToParquetTyped", "WriteOrderItemsToParquetTyped"}, function.Name.Name) || owner == "simulation/ecommerce-ds" && slices.Contains([]string{"generateStoreSalesWorkerParquet", "generateCatalogSalesWorkerParquet", "generateWebSalesWorkerParquet"}, function.Name.Name)
				if typedProducer {
					ast.Inspect(function.Body, func(child ast.Node) bool {
						if call, ok := child.(*ast.CallExpr); ok {
							if selector, ok := call.Fun.(*ast.SelectorExpr); ok && (selector.Sel.Name == "Close" || selector.Sel.Name == "Release") {
								t.Errorf("typed Parquet cleanup belongs to WriteTypedParquet, found in %s", function.Name.Name)
							}
						}
						return true
					})
				}
			}
			if call, ok := node.(*ast.CallExpr); ok && !(owner == "formats" && slices.Contains([]string{"parquet.go", "parquet_typed.go"}, filepath.Base(path))) {
				if selector, ok := call.Fun.(*ast.SelectorExpr); ok {
					if name, ok := selector.X.(*ast.Ident); ok && (name.Name == parquetArrowPackage && selector.Sel.Name == "NewFileWriter" || name.Name == arrowArrayPackage && selector.Sel.Name == "NewRecordBuilder") {
						t.Errorf("Parquet resource construction belongs to formats, found in %s", path)
					}
				}
			}
			if call, ok := node.(*ast.CallExpr); ok && owner == "core" && slices.Contains([]string{"input.go", "sizing.go", "validation.go", "row_counts.go"}, filepath.Base(path)) {
				if selector, ok := call.Fun.(*ast.SelectorExpr); ok {
					if name, ok := selector.X.(*ast.Ident); ok && name.Name == formatPackage && (strings.HasPrefix(selector.Sel.Name, "Print") || strings.HasPrefix(selector.Sel.Name, "Scan") || strings.HasPrefix(selector.Sel.Name, "Fprint") || strings.HasPrefix(selector.Sel.Name, "Fscan")) {
						t.Errorf("terminal I/O belongs to the CLI, found in core/%s", filepath.Base(path))
					}
				}
			}
			if call, ok := node.(*ast.CallExpr); ok && (owner == "formats" || strings.HasPrefix(owner, "simulation/")) && !(owner == "formats" && filepath.Base(path) == "csv.go") {
				if selector, ok := call.Fun.(*ast.SelectorExpr); ok && (selector.Sel.Name == "NewWriterSize" || selector.Sel.Name == "NewWriter") {
					if name, ok := selector.X.(*ast.Ident); ok && name.Name == bufferPackage {
						t.Errorf("CSV buffering belongs to formats/csv.go, found in %s", path)
					}
				}
			}
			if call, ok := node.(*ast.CallExpr); ok && owner == "formats" && filepath.Base(path) != "parquet.go" {
				if selector, ok := call.Fun.(*ast.SelectorExpr); ok && selector.Sel.Name == "NewSchema" {
					if name, ok := selector.X.(*ast.Ident); ok && name.Name == arrowPackage {
						t.Errorf("Arrow schema construction belongs to parquet.go, found in %s", path)
					}
				}
			}
			literal, ok := node.(*ast.BasicLit)
			if !ok || literal.Kind != token.STRING {
				return true
			}
			value, err := strconv.Unquote(literal.Value)
			if err == nil && owner != "postgres" && strings.HasPrefix(value, "GENGO_") && strings.HasSuffix(value, "_DATABASE_URL") {
				t.Errorf("target environment variables belong to postgres, found in %s: %s", owner, value)
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	owners := make([]string, 0, len(edges))
	for owner := range edges {
		owners = append(owners, owner)
	}
	slices.Sort(owners)
	for _, owner := range owners {
		slices.Sort(edges[owner])
		t.Logf("%s -> %v", owner, edges[owner])
	}
}

func TestBenchmarkDependencyClosure(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, "go", "list", "-deps", "../benchmark").CombinedOutput()
	if err != nil {
		t.Fatalf("list compiled benchmark dependencies: %v\n%s", err, output)
	}
	dependencies := strings.Fields(string(output))
	if !slices.Contains(dependencies, module+"benchmark") || !slices.Contains(dependencies, module+"dataset") {
		t.Fatalf("missing benchmark or dataset from dependency graph: %s", output)
	}
	for _, dependency := range dependencies {
		for _, forbidden := range []string{"core", "generation", "formats", "simulation", "models"} {
			if dependency == module+forbidden || strings.HasPrefix(dependency, module+forbidden+"/") {
				t.Errorf("benchmark depends on generation package %s", dependency)
			}
		}
		if strings.HasPrefix(dependency, "github.com/apache/arrow-go/") {
			t.Errorf("benchmark depends on Arrow: %s", dependency)
		}
	}
}
