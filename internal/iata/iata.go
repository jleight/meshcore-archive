// Package iata names regions: MeshCore observers use an airport's IATA code
// (BUF, YYZ) as their region. The names come from OurAirports, embedded as
// iata.csv; refresh it with go generate.
package iata

//go:generate go run ./gen

import (
	"bytes"
	_ "embed"
	"encoding/csv"
	"sync"
)

//go:embed iata.csv
var data []byte

// Place is what an IATA code stands for.
type Place struct {
	City        string `json:"city,omitempty"`
	Airport     string `json:"airport,omitempty"`
	Subdivision string `json:"subdivision,omitempty"` // province, state, ...
	Country     string `json:"country,omitempty"`
	CountryCode string `json:"countryCode,omitempty"`
}

var (
	once   sync.Once
	places map[string]Place
)

// Lookup returns the place an IATA code stands for.
func Lookup(code string) (Place, bool) {
	once.Do(load)
	p, ok := places[code]
	return p, ok
}

func load() {
	rows, _ := csv.NewReader(bytes.NewReader(data)).ReadAll()
	places = make(map[string]Place, len(rows))
	for i, r := range rows {
		if i == 0 || len(r) < 6 {
			continue // header
		}
		places[r[0]] = Place{City: r[1], Airport: r[2], Subdivision: r[3], Country: r[4], CountryCode: r[5]}
	}
}
