// Command gen refreshes iata.csv from OurAirports
// (https://github.com/davidmegginson/ourairports-data, released under the
// Unlicense): every airport with an IATA code, with its city, name,
// province or state, and country.
//
//	go generate ./internal/iata
package main

import (
	"encoding/csv"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
)

const base = "https://davidmegginson.github.io/ourairports-data/"

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run() error {
	countries, err := names("countries.csv", "code", "name")
	if err != nil {
		return err
	}
	subdivisions, err := names("regions.csv", "code", "name")
	if err != nil {
		return err
	}
	airports, err := fetch("airports.csv")
	if err != nil {
		return err
	}

	var rows [][]string
	for _, a := range airports {
		code := a["iata_code"]
		if code == "" {
			continue
		}
		sub := subdivisions[a["iso_region"]]
		if sub == "(unassigned)" {
			sub = ""
		}
		rows = append(rows, []string{code, a["municipality"], a["name"], sub, countries[a["iso_country"]], a["iso_country"]})
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i][0] < rows[j][0] })

	f, err := os.Create("iata.csv")
	if err != nil {
		return err
	}
	w := csv.NewWriter(f)
	_ = w.Write([]string{"code", "city", "airport", "subdivision", "country", "country_code"})
	_ = w.WriteAll(rows)
	if err := w.Error(); err != nil {
		return err
	}
	fmt.Printf("wrote %d airports\n", len(rows))
	return f.Close()
}

// names maps one column of an OurAirports file to another.
func names(file, key, value string) (map[string]string, error) {
	records, err := fetch(file)
	if err != nil {
		return nil, err
	}
	m := make(map[string]string, len(records))
	for _, r := range records {
		m[r[key]] = r[value]
	}
	return m, nil
}

// fetch downloads an OurAirports CSV as one map per row, keyed by header.
func fetch(file string) ([]map[string]string, error) {
	resp, err := http.Get(base + file)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%s: %s", file, resp.Status)
	}
	r := csv.NewReader(resp.Body)
	header, err := r.Read()
	if err != nil {
		return nil, err
	}
	var out []map[string]string
	for {
		rec, err := r.Read()
		if err == io.EOF {
			return out, nil
		}
		if err != nil {
			return nil, fmt.Errorf("%s: %w", file, err)
		}
		row := make(map[string]string, len(header))
		for i, h := range header {
			if i < len(rec) {
				row[h] = rec[i]
			}
		}
		out = append(out, row)
	}
}
