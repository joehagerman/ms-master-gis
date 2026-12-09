# Mississippi Master GIS Dataset (`ms-master-gis`)

A consolidated, provenance-tracked Cloud-Native Geospatial (CNG) repository for Mississippi, built with **GeoParquet 1.1 (Hilbert-sorted, `covering.bbox`, ZSTD)**, **GeoPackage (`EPSG:4326`)**, **DuckDB Spatial**, and **Static STAC 1.0.0**.

## CRS & Geometry Standards
- **Storage CRS:** `EPSG:4326` (WGS 84) across all GeoParquet 1.1, GeoPackage, and GeoJSON layers.
- **Metric Calculations:** `area_m2_3814` and `length_m_3814` computed in **`EPSG:3814` (NAD83 / Mississippi Transverse Mercator)**.
- **Geometry Validity:** All vector geometries repaired with `shapely.make_valid` prior to export.

## Cloud-Native Geospatial (CNG) & `leafmap` Quickstart
```python
import pandas as pd
import duckdb

# 1. Inspect catalog
df = pd.read_csv("catalog/datasets.tsv", sep="\t")

# 2. Query GeoParquet 1.1 with DuckDB Spatial (uses covering.bbox)
con = duckdb.connect()
con.execute("INSTALL spatial; LOAD spatial;")
print(con.execute("SELECT COUNT(*) FROM read_parquet('layers/geoparquet/geology_wells.parquet')").fetchone())
```
See `examples/inspect_with_leafmap.py` for full `leafmap.maplibregl` (`add_geojson`, `add_parquet`, `add_pmtiles`) usage.

## Public vs. Private Separation
Tables in `catalog_provenance` are tagged with `visibility` (`public_ok` vs. `private_internal`). Run:
```bash
python scripts/export_bundle.py --export-public-subset dist/public_opengeos_mirror
```
to generate a self-contained `public_ok`-only mirror.
