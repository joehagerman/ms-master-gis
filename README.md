# Mississippi Master GIS Dataset (`ms-master-gis`)

A consolidated, provenance-tracked geospatial and energy-infrastructure repository for Mississippi, built with **GeoPackage (`EPSG:4326`)**, **DuckDB Spatial**, and **ZSTD GeoParquet**.

## CRS & Geometry Standards
- **Storage CRS:** `EPSG:4326` (WGS 84) across all GeoPackage, GeoParquet, and GeoJSON layers.
- **Metric Calculations:** `area_m2_3814` and `length_m_3814` computed in **`EPSG:3814` (NAD83 / Mississippi Transverse Mercator)**.
- **Geometry Validity:** All vector geometries repaired with `shapely.make_valid` prior to export.

## Grounding Tiers
- `authoritative_primary`: Primary agency/infrastructure datasets (HIFLD, EIA, MDEQ, MS Oil & Gas Board, DOE/NRC NLIC, US Census 2020).
- `referenced_secondary`: Secondary/subset or supporting reference datasets (OIM benchmarks, PSC docket index, MDA/SEMP reference tables).
- `derived_calculated`: Enriched or modeled outputs (data center proximity, site suitability buffers, Winter Storm Fern timelines).

## Quickstart (DuckDB & QGIS)
```sql
INSTALL spatial; LOAD spatial;
SELECT * FROM read_parquet('layers/geoparquet/infra_substations.parquet') LIMIT 10;
SELECT * FROM read_csv_auto('metadata/v_provenance_summary.csv');
```
In QGIS, open `dist/master_gis.gpkg` or drag-and-drop any `.geojson` / `.parquet` file from `layers/`.
