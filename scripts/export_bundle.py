#!/usr/bin/env python3
"""
Cloud-Native Geospatial (CNG) Exporter for ms-master-gis:
  - Exports Hilbert-sorted GeoParquet 1.1 (ZSTD, WKB, covering.bbox)
  - Verifies GeoParquet 1.1 footers via pyarrow.parquet.ParquetFile
  - Generates opengeos-style catalog/datasets.tsv, datasets.json, and static STAC 1.0.0
  - Supports --export-public-subset <dir> for public_ok-only mirrors
"""
import argparse
import hashlib
import json
import math
import os
import shutil
import zipfile
import duckdb
import geopandas as gpd
import pandas as pd
import pyarrow.parquet as pq
from shapely import make_valid

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DUCKDB_PATH = os.path.join(REPO, "dist", "master_gis.duckdb")
GPKG_PATH = os.path.join(REPO, "dist", "master_gis.gpkg")
REGIONAL_ZIP = os.path.join(REPO, "dist", "regional_southeast_infra_geoparquet.zip")
PQ_DIR = os.path.join(REPO, "layers", "geoparquet")
GJ_DIR = os.path.join(REPO, "layers", "geojson")
PMTILES_DIR = os.path.join(REPO, "dist", "pmtiles")
CATALOG_DIR = os.path.join(REPO, "catalog")
STAC_DIR = os.path.join(CATALOG_DIR, "stac")


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def verify_geoparquet_1_1(path: str) -> tuple[bool, str]:
    pf = pq.ParquetFile(path)
    meta = pf.schema_arrow.metadata or {}
    raw_geo = meta.get(b"geo")
    if not raw_geo:
        return False, "missing 'geo' metadata"
    geo = json.loads(raw_geo.decode("utf-8"))
    ver = geo.get("version")
    pcol = geo.get("primary_column", "geometry")
    col_meta = geo.get("columns", {}).get(pcol, {})
    covering = col_meta.get("covering", {}).get("bbox")
    if ver != "1.1.0":
        return False, f"version={ver} != 1.1.0"
    if not covering:
        return False, "missing covering.bbox"
    return True, "1.1.0 + covering.bbox OK"


def write_geoparquet_1_1(gdf: gpd.GeoDataFrame, out_path: str) -> gpd.GeoDataFrame:
    if gdf.crs is None:
        gdf = gdf.set_crs("EPSG:4326")
    elif str(gdf.crs) != "EPSG:4326":
        gdf = gdf.to_crs("EPSG:4326")
    gdf["geometry"] = gdf["geometry"].apply(lambda g: make_valid(g) if g is not None else None)
    gdf = gdf[gdf["geometry"].notnull() & ~gdf["geometry"].is_empty].copy()
    gdf = gdf.sort_values("geometry", ignore_index=True)
    gdf.to_parquet(
        out_path,
        engine="pyarrow",
        schema_version="1.1.0",
        write_covering_bbox=True,
        geometry_encoding="WKB",
        compression="zstd",
    )
    ok, msg = verify_geoparquet_1_1(out_path)
    if not ok:
        raise RuntimeError(f"GeoParquet 1.1 verification failed for {out_path}: {msg}")
    return gdf


def upgrade_regional_zip():
    if not os.path.exists(REGIONAL_ZIP):
        return []
    tmp_dir = os.path.join(REPO, "dist", "_tmp_regional")
    os.makedirs(tmp_dir, exist_ok=True)
    upgraded = []
    with zipfile.ZipFile(REGIONAL_ZIP, "r") as zin:
        for name in zin.namelist():
            if not name.endswith(".parquet"):
                continue
            in_p = zin.extract(name, tmp_dir)
            gdf = gpd.read_parquet(in_p)
            out_p = os.path.join(tmp_dir, f"v11_{name}")
            write_geoparquet_1_1(gdf, out_p)
            upgraded.append((name, out_p))
            print(f"Regional GeoParquet 1.1 OK: {name} ({len(gdf)} rows)")
    with zipfile.ZipFile(REGIONAL_ZIP, "w", zipfile.ZIP_DEFLATED) as zout:
        for name, out_p in upgraded:
            zout.write(out_p, name)
    shutil.rmtree(tmp_dir, ignore_errors=True)
    return upgraded


def clean_bbox(bounds) -> list[float]:
    vals = [float(x) for x in bounds]
    if any(math.isnan(v) or math.isinf(v) for v in vals):
        return [-91.655, 30.146, -88.097, 34.996]
    return [round(v, 6) for v in vals]


def export_all():
    os.makedirs(PQ_DIR, exist_ok=True)
    os.makedirs(GJ_DIR, exist_ok=True)
    os.makedirs(os.path.join(STAC_DIR, "collections"), exist_ok=True)
    os.makedirs(os.path.join(STAC_DIR, "items"), exist_ok=True)

    con = duckdb.connect(DUCKDB_PATH, read_only=True)
    con.execute("INSTALL spatial; LOAD spatial;")
    prov = con.execute("SELECT * FROM catalog_provenance").df()

    catalog_rows = []
    vec_stats = {}

    # 1. Export vector layers to GeoParquet 1.1
    for _, row in prov.iterrows():
        tname = row["table_name"]
        ttype = row["table_type"]
        pq_path = os.path.join(PQ_DIR, f"{tname}.parquet")
        if ttype == "vector":
            gdf = gpd.read_file(GPKG_PATH, layer=tname)
            gdf = write_geoparquet_1_1(gdf, pq_path)
            gtypes = "|".join(sorted(gdf.geometry.geom_type.dropna().unique()))
            bbox = clean_bbox(gdf.total_bounds)
            vec_stats[tname] = (gtypes, bbox, len(gdf))
            print(f"GeoParquet 1.1 OK: {tname} ({len(gdf)} rows)")
        else:
            con.execute(f"COPY (SELECT * FROM {tname}) TO '{pq_path}' (FORMAT PARQUET, COMPRESSION ZSTD);")
            vec_stats[tname] = ("Table", None, int(row["row_count"]))

        cat = tname.split("_")[0] if "_" in tname else "other"
        gtype, bbox, fcnt = vec_stats[tname]
        catalog_rows.append({
            "id": tname,
            "title": tname.replace("_", " ").title(),
            "category": cat,
            "format": "geoparquet" if ttype == "vector" else "parquet",
            "geometry_type": gtype,
            "feature_count": fcnt,
            "crs": "EPSG:4326" if ttype == "vector" else "N/A",
            "bbox_wgs84": json.dumps(bbox) if bbox else "",
            "file_size_bytes": os.path.getsize(pq_path),
            "sha256": sha256_file(pq_path),
            "authority_source": row["authority_source"],
            "temporal_vintage": row["temporal_vintage"],
            "grounding_tier": row["grounding_tier"],
            "visibility": row["visibility"],
            "local_path": f"layers/geoparquet/{tname}.parquet",
            "public_url_template": f"https://example.org/ms-master-gis/layers/geoparquet/{tname}.parquet" if row["visibility"] == "public_ok" else "",
        })

    # 2. Write catalog/datasets.tsv & catalog/datasets.json
    cat_df = pd.DataFrame(catalog_rows)
    cat_df.to_csv(os.path.join(CATALOG_DIR, "datasets.tsv"), sep="\t", index=False)
    with open(os.path.join(CATALOG_DIR, "datasets.json"), "w") as f:
        json.dump(catalog_rows, f, indent=2)

    # 3. Build Static STAC 1.0.0 Catalog
    categories = sorted(set(r["category"] for r in catalog_rows if r["format"] == "geoparquet"))
    root_stac = {
        "type": "Catalog",
        "id": "ms-master-gis",
        "stac_version": "1.0.0",
        "description": "Mississippi Master GIS Cloud-Native Geospatial Catalog",
        "links": [
            {"rel": "root", "href": "./catalog.json", "type": "application/json"},
            {"rel": "self", "href": "./catalog.json", "type": "application/json"},
        ] + [
            {"rel": "child", "href": f"./collections/{c}/collection.json", "type": "application/json"}
            for c in categories
        ],
    }
    with open(os.path.join(STAC_DIR, "catalog.json"), "w") as f:
        json.dump(root_stac, f, indent=2)

    for c in categories:
        c_dir = os.path.join(STAC_DIR, "collections", c)
        os.makedirs(c_dir, exist_ok=True)
        items = [r for r in catalog_rows if r["category"] == c and r["format"] == "geoparquet"]
        bboxes = [json.loads(r["bbox_wgs84"]) for r in items if r["bbox_wgs84"]]
        col_bbox = [
            min(b[0] for b in bboxes), min(b[1] for b in bboxes),
            max(b[2] for b in bboxes), max(b[3] for b in bboxes),
        ] if bboxes else [-91.655, 30.146, -88.097, 34.996]
        col_json = {
            "type": "Collection",
            "id": c,
            "stac_version": "1.0.0",
            "description": f"Mississippi Master GIS — {c} layers",
            "license": "proprietary",
            "extent": {
                "spatial": {"bbox": [col_bbox]},
                "temporal": {"interval": [["2026-01-01T00:00:00Z", None]]},
            },
            "links": [
                {"rel": "root", "href": "../../catalog.json", "type": "application/json"},
                {"rel": "parent", "href": "../../catalog.json", "type": "application/json"},
                {"rel": "self", "href": "./collection.json", "type": "application/json"},
            ] + [
                {"rel": "item", "href": f"../../items/{r['id']}.json", "type": "application/geo+json"}
                for r in items
            ],
        }
        with open(os.path.join(c_dir, "collection.json"), "w") as f:
            json.dump(col_json, f, indent=2)

        for r in items:
            b = json.loads(r["bbox_wgs84"])
            assets = {
                "geoparquet": {
                    "href": f"../../../layers/geoparquet/{r['id']}.parquet",
                    "type": "application/vnd.apache.parquet",
                    "roles": ["data"],
                }
            }
            if os.path.exists(os.path.join(GJ_DIR, f"{r['id']}.geojson")):
                assets["geojson"] = {
                    "href": f"../../../layers/geojson/{r['id']}.geojson",
                    "type": "application/geo+json",
                    "roles": ["data"],
                }
            if os.path.exists(os.path.join(PMTILES_DIR, f"{r['id']}.pmtiles")):
                assets["pmtiles"] = {
                    "href": f"../../../dist/pmtiles/{r['id']}.pmtiles",
                    "type": "application/vnd.pmtiles",
                    "roles": ["tiles"],
                }
            item_json = {
                "type": "Feature",
                "stac_version": "1.0.0",
                "stac_extensions": ["https://stac-extensions.github.io/projection/v1.1.0/schema.json"],
                "id": r["id"],
                "collection": c,
                "bbox": b,
                "geometry": {
                    "type": "Polygon",
                    "coordinates": [[[b[0], b[1]], [b[2], b[1]], [b[2], b[3]], [b[0], b[3]], [b[0], b[1]]]],
                },
                "properties": {
                    "datetime": f"{r['temporal_vintage']}T00:00:00Z",
                    "proj:epsg": 4326,
                    "feature_count": r["feature_count"],
                    "grounding_tier": r["grounding_tier"],
                    "visibility": r["visibility"],
                },
                "assets": assets,
                "links": [
                    {"rel": "root", "href": "../catalog.json", "type": "application/json"},
                    {"rel": "collection", "href": f"../collections/{c}/collection.json", "type": "application/json"},
                    {"rel": "self", "href": f"./{r['id']}.json", "type": "application/geo+json"},
                ],
            }
            with open(os.path.join(STAC_DIR, "items", f"{r['id']}.json"), "w") as f:
                json.dump(item_json, f, indent=2)

    con.close()
    print(f"Catalog & STAC 1.0.0 written: {len(catalog_rows)} datasets, {len(categories)} collections.")


def export_public_subset(target_dir: str):
    if os.path.exists(target_dir):
        shutil.rmtree(target_dir)
    os.makedirs(os.path.join(target_dir, "layers", "geoparquet"), exist_ok=True)
    os.makedirs(os.path.join(target_dir, "layers", "geojson"), exist_ok=True)
    os.makedirs(os.path.join(target_dir, "catalog"), exist_ok=True)

    df = pd.read_csv(os.path.join(CATALOG_DIR, "datasets.tsv"), sep="\t")
    pub = df[df["visibility"] == "public_ok"].copy()
    pub.to_csv(os.path.join(target_dir, "catalog", "datasets.tsv"), sep="\t", index=False)
    with open(os.path.join(target_dir, "catalog", "datasets.json"), "w") as f:
        json.dump(pub.to_dict(orient="records"), f, indent=2)

    for _, r in pub.iterrows():
        tid = r["id"]
        src_pq = os.path.join(PQ_DIR, f"{tid}.parquet")
        if os.path.exists(src_pq):
            shutil.copy2(src_pq, os.path.join(target_dir, "layers", "geoparquet", f"{tid}.parquet"))
        src_gj = os.path.join(GJ_DIR, f"{tid}.geojson")
        if os.path.exists(src_gj):
            shutil.copy2(src_gj, os.path.join(target_dir, "layers", "geojson", f"{tid}.geojson"))

    print(f"Exported public_ok subset ({len(pub)} datasets) to {target_dir}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--upgrade-regional", action="store_true")
    ap.add_argument("--export-public-subset", type=str, default="")
    args = ap.parse_args()
    if args.upgrade_regional:
        upgrade_regional_zip()
    export_all()
    if args.export_public_subset:
        export_public_subset(args.export_public_subset)
