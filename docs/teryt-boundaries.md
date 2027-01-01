# TERYT boundaries (warning areas on the public map)

The public map draws warnings that name territorial units — IMGW meteo
warnings carry `teryt:<code>` poviats, the configured RSO places carry
`gmina:`/`miasto:`/`powiat:` slugs — as light polygons: one fill per unit
in the worst severity among its warnings, a label pill per warning at its
anchor unit, and a unit popup listing every active warning that covers it.

## Where the data comes from

Official **GUGiK PRG** (Państwowy Rejestr Granic, administrative
boundaries) through the public WFS service:

```text
https://mapy.geoportal.gov.pl/wss/service/PZGIK/PRG/WFS/AdministrativeBoundaries
```

| Layer | TERYT code | Bundled |
|---|---|---|
| `ms:A01_Granice_wojewodztw` | 2 digits | all 16 voivodeships |
| `ms:A02_Granice_powiatow` | 4 digits | all 380 poviats (cities with powiat rights included, e.g. `1261` Kraków) |
| `ms:A03_Granice_gmin` | 7 digits | the Małopolska gminas (`12…`), the local detail |

`JPT_KOD_JE` is the TERYT code (it matches `teryt:<code>` from IMGW 1:1),
`JPT_NAZWA_` the display name. The service returns GML in EPSG:4326 with
the axis order *latitude longitude* (the generator checks Polish bounds so
a flipped order fails loudly) and takes a single request per layer (the
poviat layer is ~45 MB GML; paging an unordered result set duplicated
features in practice).

## Regenerating the dataset

`cmd/geoteryt` is a developer tool (not wired into the runtime):

```sh
go run ./cmd/geoteryt
go run ./cmd/geoteryt -gmina-voivodeships 12,18   # more local detail
```

It simplifies every ring with Douglas–Peucker (poviats 0.0005° ≈ 55 m,
the local gminas 0.0003° ≈ 33 m, voivodeships 0.0008° ≈ 90 m), quantizes
the coordinates to 4 decimals (~11 m), computes the approximate area and
a label anchor (a point inside the outline, holes excluded — the centroid
when it fits, otherwise the grid point farthest from the boundary) and
writes gzip JSON catalogs into `internal/geo/boundaries/data/`:

| File | Units | Raw JSON | Gzip |
|---|---|---|---|
| `wojewodztwa.json.gz` | 16 | ~410 KB | ~123 KB |
| `powiaty.json.gz` | 380 | ~2.7 MB | ~753 KB |
| `gminy-12.json.gz` | 183 | ~620 KB | ~151 KB |

Commit the regenerated files; the binary embeds them
(`internal/geo/boundaries`, `go:embed data/*.json.gz`). A broken or
schema-mismatched embedded file panics at startup — the data is a build
artifact, not an operator input.

## File format

```json
{
  "schema": 1,
  "source": "GUGiK — Państwowy Rejestr Granic (WFS)",
  "attribution": "GUGiK PRG",
  "layer": "A02_Granice_powiatow",
  "generated_at": "2027-01-01T18:44:57Z",
  "units": {
    "1209": {
      "name": "powiat myślenicki",
      "level": "powiat",
      "center": {"lat": 49.806, "lon": 19.97415},
      "area": 672220000,
      "polygons": [[[[19.9, 49.7]]]]
    }
  }
}
```

- `polygons` is a MultiPolygon: polygons → rings → points, each point
  `[lon, lat]` in GeoJSON order (the first ring is the exterior, the rest
  are holes).
- `center` is an explicit `{lat, lon}` label anchor placed inside the
  outline.
- `area` is approximate square metres (used to pick the largest unit for
  the label anchor).

## Runtime API

- `GET /api/events` adds `teryt: ["1209", …]` to a hazard when its areas
  resolve to a boundary: `teryt:<code>` directly; `powiat:`/`gmina:`/
  `miasto:`/`wojewodztwo:<slug>` through the `geo` table. Resolution
  (`internal/geo/boundaries.Resolve`) handles the seven-digit JST codes:
  a padded voivodeship (`1200000` → `12`), a padded powiat (`1219000` →
  `1219`), a city inside a miejsko-wiejska gmina (`miasto:wieliczka`
  `1219054` → gmina `1219053`) and a gmina without an embedded outline
  (→ its powiat). Unknown codes are dropped.
- `GET /api/geo/teryt?codes=1209,1219` returns the requested units
  (gzip when accepted); the map asks only for missing codes and caches
  them (an unknown code caches as "absent").

## Limits

- Outlines are simplified for display, not for legal or surveying use;
  neighbouring rings are simplified independently, so shared borders can
  differ by a few dozen metres (invisible at the low fill opacity).
- PRG updates: rerun `cmd/geoteryt` and commit.
- The local gmina layer covers the configured voivodeships only; other
  gminas resolve to their powiat (level 4) and still draw.
