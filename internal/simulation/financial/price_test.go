package financial

import (
	"encoding/csv"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/peekknuf/Gengo/internal/generation"
	"github.com/peekknuf/Gengo/internal/models/financial"
)

func TestPriceDistribution(t *testing.T) {
	seed := uint64(0)
	cfg, err := generation.Resolve(&seed, "2026-11-21", 100000, 2)
	if err != nil {
		t.Fatal(err)
	}
	companies := []financial.Company{{CompanyID: 1}, {CompanyID: 2}, {CompanyID: 3}}
	exchanges := []financial.Exchange{{ExchangeID: 1}}
	for _, count := range []int{0, 2, 3, 17, 30001} {
		dir := t.TempDir()
		err := GenerateDailyStockPrices(count, companies, exchanges, "csv", dir, cfg)
		if err != nil {
			t.Fatal(err)
		}
		if count == 0 {
			continue
		}

		files, err := filepath.Glob(filepath.Join(dir, "fact_daily_stock_prices_*.csv"))
		if err != nil {
			t.Fatal(err)
		}
		var rows [][]string
		for _, path := range files {
			f, err := os.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			shard, err := csv.NewReader(f).ReadAll()
			f.Close()
			if err != nil {
				t.Fatal(err)
			}
			rows = append(rows, shard[1:]...)
		}

		if len(rows) != count {
			t.Fatalf("requested %d prices, got %d", count, len(rows))
		}
		seen := map[int]bool{}
		for _, r := range rows {
			id, err := strconv.Atoi(r[0])
			if err != nil || id < 1 || id > count || seen[id] {
				t.Fatalf("invalid price ID %s", r[0])
			}
			seen[id] = true
			var prices [4]float64
			for i := range prices {
				price, err := strconv.ParseFloat(r[4+i], 64)
				if err != nil || math.IsNaN(price) || math.IsInf(price, 0) {
					t.Fatalf("invalid price %q in row %v", r[4+i], r)
				}
				prices[i] = price
			}
			open, high, low, close := prices[0], prices[1], prices[2], prices[3]
			if !(low > 0 && low <= open && open <= high && low <= close && close <= high) {
				t.Fatalf("invalid price range in row %v", r)
			}
		}
	}
	if err := GenerateDailyStockPrices(1, nil, exchanges, "csv", t.TempDir(), cfg); err == nil {
		t.Fatal("accepted prices without companies")
	}
}
