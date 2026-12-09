#!/usr/bin/env python3
"""Quickstart example: inspect ms-master-gis with pandas, DuckDB Spatial, and leafmap."""
import duckdb
import pandas as pd


def main():
    # 1. Read opengeos-style catalog
    df = pd.read_csv("catalog/datasets.tsv", sep="\t")
    print(df[["id", "category", "format", "feature_count", "visibility"]].to_string(index=False))

    # 2. Local DuckDB Spatial bounding-box query against GeoParquet 1.1
    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial;")
    cnt = con.execute(
        """
        SELECT COUNT(*) FROM read_parquet('layers/geoparquet/geology_wells.parquet')
        WHERE bbox.xmin >= -90.5 AND bbox.xmax <= -89.5
          AND bbox.ymin >= 31.5 AND bbox.ymax <= 32.5
        """
    ).fetchone()[0]
    print(f"Wells in central MS bbox: {cnt}")

    # 3. Render in leafmap.maplibregl (optional: pip install leafmap)
    try:
        import leafmap.maplibregl as leafmap
        m = leafmap.Map(center=[-89.8, 32.6], zoom=6)
        m.add_geojson("layers/geojson/infra_substations.geojson", name="Substations")
        m.add_parquet("layers/geoparquet/geology_wells.parquet", name="Wells")
        # For hosted PMTiles:
        # m.add_pmtiles("https://example.org/ms-master-gis/dist/pmtiles/geology_wells.pmtiles", name="Wells PMTiles")
        m.to_html("ms_master_gis_preview.html")
        print("Saved ms_master_gis_preview.html")
    except ImportError:
        print("Install leafmap (`pip install leafmap`) to render interactive MapLibre maps.")


if __name__ == "__main__":
    main()
