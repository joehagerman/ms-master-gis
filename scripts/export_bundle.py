#!/usr/bin/env python3
"""Export ZSTD GeoParquet, GeoJSON (<10 MB), and metadata CSVs from master_gis.duckdb."""
import os
import json
import duckdb
import geopandas as gpd

OUT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DUCKDB_PATH = os.path.join(OUT, "dist", "master_gis.duckdb")
GPKG_PATH = os.path.join(OUT, "dist", "master_gis.gpkg")
PQ_DIR = os.path.join(OUT, "layers", "geoparquet")
GJ_DIR = os.path.join(OUT, "layers", "geojson")
META_DIR = os.path.join(OUT, "metadata")


def main():
    os.makedirs(PQ_DIR, exist_ok=True)
    os.makedirs(GJ_DIR, exist_ok=True)
    os.makedirs(META_DIR, exist_ok=True)

    con = duckdb.connect(DUCKDB_PATH, read_only=True)
    con.execute("INSTALL spatial; LOAD spatial;")
    con.execute("SELECT * FROM catalog_provenance").df().to_csv(
        os.path.join(META_DIR, "catalog_provenance.csv"), index=False
    )
    con.execute("SELECT * FROM v_provenance_summary").df().to_csv(
        os.path.join(META_DIR, "v_provenance_summary.csv"), index=False
    )
    tables = [r[0] for r in con.execute("SELECT table_name FROM catalog_provenance").fetchall()]
    for t in tables:
        pq_path = os.path.join(PQ_DIR, f"{t}.parquet")
        con.execute(f"COPY (SELECT * FROM {t}) TO '{pq_path}' (FORMAT PARQUET, COMPRESSION ZSTD);")

    vec_tables = [
        r[0] for r in con.execute("SELECT table_name FROM catalog_provenance WHERE table_type='vector'").fetchall()
    ]
    for vt in vec_tables:
        gj_path = os.path.join(GJ_DIR, f"{vt}.geojson")
        gdf = gpd.read_file(GPKG_PATH, layer=vt)
        gdf.to_file(gj_path, driver="GeoJSON")
        if os.path.getsize(gj_path) > 10 * 1024 * 1024:
            os.remove(gj_path)
    con.close()


if __name__ == "__main__":
    main()
