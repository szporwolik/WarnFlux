// Package boundaries is the runtime catalogue of the Polish TERYT
// administrative outlines embedded in the binary: voivodeships, poviats
// and the local gminas, generated from the GUGiK PRG WFS by cmd/geoteryt.
//
// The public map matches an active hazard's `teryt:<code>` areas against
// this catalogue. The data travels inside the binary, so the warning-areas
// layer works in offline mode with no request to GUGiK at runtime.
package boundaries

import (
	"compress/gzip"
	"embed"
	"encoding/json"
	"fmt"
	"io/fs"
	"path"
	"strings"
	"sync"

	"github.com/szporwolik/WarnFlux/internal/geo/terytdata"
)

//go:embed data/*.json.gz
var dataFS embed.FS

// Info describes the embedded dataset as a whole.
type Info struct {
	Source      string
	Attribution string
	GeneratedAt string
}

type catalogue struct {
	units map[string]terytdata.Unit
	meta  Info
}

var (
	once sync.Once
	cat  catalogue
)

// load merges every embedded boundary file into one code index. A broken
// embedded file is a build error, not a runtime condition: fail loudly.
func load() {
	entries, err := fs.ReadDir(dataFS, "data")
	if err != nil {
		panic(fmt.Sprintf("boundaries: read embedded data: %v", err))
	}
	units := make(map[string]terytdata.Unit)
	var meta Info
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json.gz") {
			continue
		}
		p := path.Join("data", e.Name())
		f, err := dataFS.Open(p)
		if err != nil {
			panic(fmt.Sprintf("boundaries: open %s: %v", p, err))
		}
		zr, err := gzip.NewReader(f)
		if err != nil {
			f.Close()
			panic(fmt.Sprintf("boundaries: gunzip %s: %v", p, err))
		}
		var c terytdata.Catalog
		err = json.NewDecoder(zr).Decode(&c)
		zr.Close()
		f.Close()
		if err != nil {
			panic(fmt.Sprintf("boundaries: decode %s: %v", p, err))
		}
		if c.Schema != terytdata.Schema {
			panic(fmt.Sprintf("boundaries: %s schema %d, want %d", p, c.Schema, terytdata.Schema))
		}
		for code, u := range c.Units {
			if !terytdata.IsCode(code) {
				panic(fmt.Sprintf("boundaries: %s carries an implausible code %q", p, code))
			}
			if _, dup := units[code]; dup {
				panic(fmt.Sprintf("boundaries: duplicate unit %s in %s", code, p))
			}
			units[code] = u
		}
		if meta.Source == "" {
			meta.Source = c.Source
		}
		if meta.Attribution == "" {
			meta.Attribution = c.Attribution
		}
		if c.GeneratedAt > meta.GeneratedAt {
			meta.GeneratedAt = c.GeneratedAt
		}
	}
	if len(units) == 0 {
		panic("boundaries: embedded dataset is empty")
	}
	cat = catalogue{units: units, meta: meta}
}

func ready() catalogue {
	once.Do(load)
	return cat
}

// Lookup returns the unit carrying exactly this TERYT code.
func Lookup(code string) (terytdata.Unit, bool) {
	u, ok := ready().units[code]
	return u, ok
}

// Meta returns the provenance of the embedded dataset.
func Meta() Info {
	return ready().meta
}

// Count reports how many units are embedded (diagnostics and tests).
func Count() int {
	return len(ready().units)
}

func (c catalogue) has(code string) bool {
	_, ok := c.units[code]
	return ok
}

// Resolve maps an area token's TERYT code to the code of a boundary the
// catalogue carries. Exact codes win; seven-digit JST codes from the
// configuration resolve to their parent unit:
//
//   - a voivodeship padded to seven digits ("1200000") → "12"
//   - a powiat padded to seven digits ("1219000") → "1219"
//   - a city inside a miejsko-wiejska gmina ("miasto:wieliczka" carries
//     1219054) → its gmina (…3) when carried
//   - a gmina without an embedded outline (another voivodeship) → its
//     powiat (first four digits)
func Resolve(code string) (string, bool) {
	c := ready()
	if c.has(code) {
		return code, true
	}
	if !terytdata.IsCode(code) || len(code) != 7 {
		return "", false
	}
	if strings.HasSuffix(code, "00000") && c.has(code[:2]) {
		return code[:2], true
	}
	if strings.HasSuffix(code, "000") && c.has(code[:4]) {
		return code[:4], true
	}
	if (code[6] == '4' || code[6] == '5') && c.has(code[:6]+"3") {
		return code[:6] + "3", true
	}
	if c.has(code[:4]) {
		return code[:4], true
	}
	return "", false
}
