#!/usr/bin/env python3
"""
Reproducible Master GIS Dataset Builder (v1.0.0 - Cleaned & Provenance-Tagged)
"""
import os
import re
import json
import csv
import io
import zipfile
import hashlib
import datetime
import tempfile
import pandas as pd
import geopandas as gpd
import pyogrio
from shapely.geometry import Point
from shapely import make_valid
import duckdb

OUT_DIR = os.environ.get("MASTER_GIS_DIR", os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
STAGING_DIR = os.environ.get("RAW_STAGING_DIR", os.path.join(OUT_DIR, "raw_staging"))
ARCHIVE_DIR = os.environ.get("ARCHIVE_DIR", os.path.join(OUT_DIR, "archive"))
GPKG_PATH = os.path.join(OUT_DIR, "master_gis.gpkg")
DUCKDB_PATH = os.path.join(OUT_DIR, "master_gis.duckdb")
BENCH_DIR = os.path.join(OUT_DIR, "comparison_benchmarks")
WWW_DIR = os.environ.get("EC2_WWW_DIR", os.path.join(OUT_DIR, "projects"))
INGESTED_AT = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def logical_path(path: str) -> str:
    return (
        path.replace(STAGING_DIR + "/", "local:").replace(WWW_DIR + "/", "ec2:")
    )


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def file_mtime(path: str) -> str:
    return datetime.datetime.fromtimestamp(
        os.path.getmtime(path), tz=datetime.timezone.utc
    ).strftime("%Y-%m-%d")


def normalize_gdf(gdf: gpd.GeoDataFrame, meta: dict) -> gpd.GeoDataFrame:
    orig_crs = str(gdf.crs) if gdf.crs else "EPSG:4326"
    if gdf.crs is None:
        gdf = gdf.set_crs("EPSG:4326")
    elif str(gdf.crs) != "EPSG:4326":
        gdf = gdf.to_crs("EPSG:4326")

    gdf["geometry"] = gdf["geometry"].apply(lambda g: make_valid(g) if g is not None else None)
    gdf = gdf[gdf["geometry"].notnull() & ~gdf["geometry"].is_empty].copy()

    gdf_3814 = gdf.to_crs("EPSG:3814")
    gdf["area_m2_3814"] = gdf_3814.geometry.area.round(2)
    gdf["length_m_3814"] = gdf_3814.geometry.length.round(2)

    for k, v in meta.items():
        gdf[k] = v
    gdf["crs_original"] = orig_crs
    gdf["ingested_at"] = INGESTED_AT
    return gdf


def load_json_points(path: str, lat_keys, lon_keys) -> gpd.GeoDataFrame:
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)
    if isinstance(data, dict):
        for v in data.values():
            if isinstance(v, list):
                data = v
                break
    rows, geoms = [], []
    for rec in data:
        if not isinstance(rec, dict):
            continue
        lat = next((rec.get(k) for k in lat_keys if rec.get(k) is not None), None)
        lon = next((rec.get(k) for k in lon_keys if rec.get(k) is not None), None)
        if lat is None or lon is None:
            continue
        try:
            pt = Point(float(lon), float(lat))
        except Exception:
            continue
        rows.append({k: (json.dumps(v) if isinstance(v, (dict, list)) else v) for k, v in rec.items()})
        geoms.append(pt)
    return gpd.GeoDataFrame(rows, geometry=geoms, crs="EPSG:4326")


def load_all_kml_layers(path: str) -> gpd.GeoDataFrame:
    tmp_kml = None
    read_path = path
    if path.lower().endswith(".kmz"):
        with zipfile.ZipFile(path, "r") as z:
            kml_name = next((n for n in z.namelist() if n.lower().endswith(".kml")), None)
            if not kml_name:
                return gpd.GeoDataFrame()
            fd, tmp_kml = tempfile.mkstemp(suffix=".kml")
            with os.fdopen(fd, "wb") as out:
                out.write(z.read(kml_name))
            read_path = tmp_kml

    frames = []
    try:
        layers = pyogrio.list_layers(read_path)
        for lyr_name, _ in layers:
            try:
                g = gpd.read_file(read_path, layer=lyr_name, driver="KML")
                if not g.empty:
                    g["kml_layer"] = lyr_name
                    frames.append(g)
            except Exception:
                pass
    finally:
        if tmp_kml and os.path.exists(tmp_kml):
            os.remove(tmp_kml)

    if not frames:
        return gpd.GeoDataFrame()
    return pd.concat(frames, ignore_index=True)


def unnest_semp_json(path: str) -> pd.DataFrame:
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        data = json.load(f)
    records = []

    def walk(obj, prefix=""):
        if isinstance(obj, list):
            for idx, item in enumerate(obj):
                if isinstance(item, dict):
                    flat = {"_section": prefix or "root"}
                    for k, v in item.items():
                        flat[k] = json.dumps(v) if isinstance(v, (dict, list)) else v
                    records.append(flat)
                else:
                    records.append({"_section": prefix or "root", "value": str(item)})
        elif isinstance(obj, dict):
            # Check if dict of dicts (e.g. agency_totals)
            if obj and all(isinstance(v, dict) for v in obj.values()) and not any(isinstance(vv, (list, dict)) for v in obj.values() for vv in v.values()):
                for k, v in obj.items():
                    flat = {"_section": prefix or "root", "_key": k}
                    for kk, vv in v.items():
                        flat[kk] = json.dumps(vv) if isinstance(vv, (dict, list)) else vv
                    records.append(flat)
            else:
                for k, v in obj.items():
                    if k == "metadata":
                        continue
                    walk(v, f"{prefix}.{k}" if prefix else k)

    walk(data)
    return pd.DataFrame(records) if records else pd.DataFrame([{"raw": "empty"}])


def load_json_df(path: str) -> pd.DataFrame:
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        data = json.load(f)
    if isinstance(data, dict):
        for v in data.values():
            if isinstance(v, list) and v and isinstance(v[0], dict):
                data = v
                break
        else:
            data = [data]
    if not isinstance(data, list):
        data = [data]
    flat = [{k: (json.dumps(v) if isinstance(v, (dict, list)) else v) for k, v in r.items()} for r in data if isinstance(r, dict)]
    return pd.DataFrame(flat)


def build_psc_dockets_index() -> pd.DataFrame:
    base = os.path.join(WWW_DIR, "jurisvolt/data/markdowns")
    rows = []
    if os.path.exists(base):
        for yr in sorted(os.listdir(base)):
            tdir = os.path.join(base, yr, "tables")
            if not os.path.isdir(tdir):
                continue
            for doc_dir in sorted(os.listdir(tdir)):
                dp = os.path.join(tdir, doc_dir)
                if not os.path.isdir(dp):
                    continue
                m = re.search(r"(\d{4}-[A-Z]+-\d+-\d+|\d{4}-[A-Z]+-\d+)", doc_dir)
                docket_id = m.group(1) if m else doc_dir
                tcount = len([f for f in os.listdir(dp) if f.endswith(".csv")])
                rows.append({
                    "docket_id": docket_id,
                    "year": yr,
                    "document_folder": doc_dir,
                    "table_count": tcount,
                    "logical_source_path": f"ec2:jurisvolt/data/markdowns/{yr}/tables/{doc_dir}",
                })
    return pd.DataFrame(rows)


def parse_ms_county_pop_md(path: str) -> pd.DataFrame:
    rows = []
    pat = re.compile(r"^([A-Za-z.\s]+?)\s+County,\s+Mississippi\s+([\d,]+)\s+(Eligible|Ineligible)", re.I)
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        for line in f:
            m = pat.match(line.strip())
            if m:
                rows.append({
                    "county_name": m.group(1).strip(),
                    "population_2020": int(m.group(2).replace(",", "")),
                    "eligibility": m.group(3).strip(),
                })
    return pd.DataFrame(rows)


def get_visibility(tname: str) -> str:
    if tname in ("energy_datacenters", "ref_environmental_dossiers") or tname.startswith("ref_semp_"):
        return "private_internal"
    return "public_ok"


def main():
    os.makedirs(BENCH_DIR, exist_ok=True)
    for p in (GPKG_PATH, DUCKDB_PATH):
        if os.path.exists(p):
            os.remove(p)

    provenance_rows = []
    vector_layers = []

    vector_specs = [
        ("infra_transmission_lines", os.path.join(WWW_DIR, "ms-datacenter-tracker/data/grid_transmission_ms.geojson"), "ms-datacenter-tracker", "HIFLD / MS Grid", "authoritative_primary", "geojson", None),
        ("infra_substations", os.path.join(WWW_DIR, "ms-datacenter-tracker/data/grid_substations_ms.geojson"), "ms-datacenter-tracker", "HIFLD / OSM MS Substations", "authoritative_primary", "geojson", None),
        ("infra_gas_pipelines", os.path.join(WWW_DIR, "ms-datacenter-tracker/data/ms_gas_pipelines.geojson"), "ms-datacenter-tracker", "EIA / MS Gas Pipelines", "authoritative_primary", "geojson", None),
        ("energy_datacenters", os.path.join(WWW_DIR, "ms-datacenter-tracker/data/datacenter_infrastructure_proximity.json"), "ms-datacenter-tracker", "MS Data Center Tracker (Enriched)", "derived_calculated", "json_points", (("lat", "latitude"), ("lng", "lon", "longitude"))),
        ("geology_salt_domes", os.path.join(WWW_DIR, "ms-salt-dome-atlas/ms_salt_domes_construction_models.json"), "ms-salt-dome-atlas", "MDEQ / MS Salt Dome Atlas", "authoritative_primary", "json_points", (("latitude", "lat"), ("longitude", "lng", "lon"))),
        ("energy_nuclear_facilities", os.path.join(WWW_DIR, "nlic/static/data/nuclear_facilities.json"), "nlic", "DOE / NRC NLIC Observatory", "authoritative_primary", "json_points", (("lat", "latitude"), ("lng", "lon", "longitude"))),
        ("geology_exploration_fields", os.path.join(STAGING_DIR, "20260912_Exp_Fld_Shps/Exp_Fld_Shps.shp"), "local_mac", "MS Oil & Gas Board (2026-09-12)", "authoritative_primary", "shp", None),
        # wells_otherfields.shp is a strict superset of wells.shp (adds FieldName, CountyName, Descript, PermitDate, TD)
        ("geology_wells", os.path.join(STAGING_DIR, "20260912_wells_otherfields/wells_otherfields.shp"), "local_mac", "MS Oil & Gas Board (2026-09-12)", "authoritative_primary", "shp", None),
        ("geology_claiborne_wells_kml", os.path.join(STAGING_DIR, "20260803205156_DynamicKML.kml"), "local_mac", "MS Oil & Gas Board Claiborne KML", "authoritative_primary", "kml", None),
        ("energy_ms_renewables", os.path.join(STAGING_DIR, "Renewables in Mississippi.kmz"), "local_mac", "Renewables in Mississippi KMZ", "referenced_secondary", "kml", None),
        ("infra_port_claiborne", os.path.join(STAGING_DIR, "Port_of_Claiborne_County.kmz"), "local_mac", "Port of Claiborne County KMZ", "referenced_secondary", "kml", None),
        ("weather_fern_states_counties", os.path.join(STAGING_DIR, "states_and_counties.geojson"), "fern_local", "Winter Storm Fern Counties", "referenced_secondary", "geojson", None),
        ("weather_fern_mapped", os.path.join(STAGING_DIR, "mapped.geojson"), "fern_local", "Winter Storm Fern Mapped Events", "derived_calculated", "geojson", None),
        ("weather_fern_outages_kml", os.path.join(STAGING_DIR, "winter_storm_fern_outages.kml"), "fern_local", "Winter Storm Fern Outages KML", "derived_calculated", "kml", None),
        ("weather_fern_outage_timeline", os.path.join(STAGING_DIR, "fern_outage_timeline.geojson"), "fern_local", "Winter Storm Fern Outage Timeline", "derived_calculated", "geojson", None),
        ("benchmark_oim_substations", os.path.join(STAGING_DIR, "OIMSubstationsAll.geojson"), "salt_domes_local", "OpenInfraMap Substations Benchmark", "referenced_secondary", "geojson", None),
        ("benchmark_oim_transmission_lines", os.path.join(STAGING_DIR, "Open_Infrastructure_Map_Transmission_Lines-2.geojson"), "salt_domes_local", "OpenInfraMap Transmission Benchmark", "referenced_secondary", "geojson", None),
    ]

    for layer, path, proj, auth, tier, ftype, pts_keys in vector_specs:
        if not os.path.exists(path):
            print(f"SKIP missing: {path}")
            continue
        meta = {
            "source_project": proj,
            "source_path": logical_path(path),
            "sha256": sha256_file(path),
            "authority_source": auth,
            "temporal_vintage": file_mtime(path),
            "grounding_tier": tier,
        }
        try:
            if ftype in ("geojson", "shp"):
                gdf = gpd.read_file(path)
            elif ftype == "kml":
                gdf = load_all_kml_layers(path)
            elif ftype == "json_points":
                gdf = load_json_points(path, pts_keys[0], pts_keys[1])
            if gdf.empty:
                print(f"SKIP empty: {layer}")
                continue
            gdf = normalize_gdf(gdf, meta)
            gdf.to_file(GPKG_PATH, layer=layer, driver="GPKG")
            vector_layers.append(layer)
            provenance_rows.append({
                "table_name": layer,
                "table_type": "vector",
                "row_count": len(gdf),
                "crs_original": gdf["crs_original"].iloc[0] if len(gdf) else "EPSG:4326",
                **meta,
                "visibility": get_visibility(layer),
                "ingested_at": INGESTED_AT,
            })
            print(f"GPKG wrote {layer}: {len(gdf)} features")
        except Exception as e:
            print(f"ERR {layer}: {e}")

    # Reference tables
    ref_tables = {}
    ref_specs = [
        ("ref_environmental_dossiers", os.path.join(WWW_DIR, "ms-datacenter-tracker/data/environmental_dossiers.json"), "ms-datacenter-tracker", "MS Data Center Tracker", "referenced_secondary", "json"),
        ("ref_site_suitability_buffers", os.path.join(WWW_DIR, "ms-datacenter-tracker/data/site_suitability_buffers.json"), "ms-datacenter-tracker", "MS Data Center Tracker", "derived_calculated", "json"),
        ("ref_nlic_counties", os.path.join(WWW_DIR, "nlic/static/data/nlic_counties.json"), "nlic", "DOE NLIC Observatory", "authoritative_primary", "json"),
        ("ref_us_states", os.path.join(WWW_DIR, "nlic/static/data/us_states.json"), "nlic", "DOE NLIC Observatory", "authoritative_primary", "json"),
        ("ref_nlic_proposals", os.path.join(WWW_DIR, "nlic/static/data/proposals_index.json"), "nlic", "DOE NLIC Observatory", "referenced_secondary", "json"),
        ("ref_semp_data", os.path.join(WWW_DIR, "semp-dashboard/semp_data.json"), "semp-dashboard", "SEMP Energy Intelligence", "authoritative_primary", "semp"),
        ("ref_semp_setup_report", os.path.join(WWW_DIR, "semp-dashboard/setup_report.json"), "semp-dashboard", "SEMP Energy Intelligence", "referenced_secondary", "semp"),
        ("ref_semp_peer_groups", os.path.join(WWW_DIR, "semp-dashboard/peer_groups.json"), "semp-dashboard", "SEMP Energy Intelligence", "derived_calculated", "semp"),
        ("ref_mda_acronyms", os.path.join(WWW_DIR, "mda-assistant/optimized_MD/acronyms_and_abbreviations.csv"), "mda-assistant", "MDA Assistant", "referenced_secondary", "csv"),
        ("ref_mda_document_dates", os.path.join(WWW_DIR, "mda-assistant/optimized_MD/document_dates_record.csv"), "mda-assistant", "MDA Assistant", "referenced_secondary", "csv"),
        ("ref_ms_county_populations_2020", os.path.join(WWW_DIR, "mda-assistant/optimized_MD/mississippi.org/wp-content/uploads/2020-Census-MS-County-Populations.md"), "mda-assistant", "US Census 2020 / MDA", "authoritative_primary", "md"),
    ]
    for tname, path, proj, auth, tier, ftype in ref_specs:
        if not os.path.exists(path):
            print(f"SKIP ref missing: {path}")
            continue
        if ftype == "json":
            df = load_json_df(path)
        elif ftype == "semp":
            df = unnest_semp_json(path)
        elif ftype == "csv":
            df = pd.read_csv(path, dtype=str)
        elif ftype == "md":
            df = parse_ms_county_pop_md(path)
        if df.empty:
            continue
        meta = {
            "source_project": proj,
            "source_path": logical_path(path),
            "sha256": sha256_file(path),
            "crs_original": "N/A",
            "authority_source": auth,
            "temporal_vintage": file_mtime(path),
            "grounding_tier": tier,
            "ingested_at": INGESTED_AT,
        }
        for k, v in meta.items():
            df[k] = v
        ref_tables[tname] = df
        provenance_rows.append({"table_name": tname, "table_type": "reference", "row_count": len(df), **meta, "visibility": get_visibility(tname)})
        print(f"Ref {tname}: {len(df)} rows")

    psc_df = build_psc_dockets_index()
    if not psc_df.empty:
        meta = {
            "source_project": "jurisvolt",
            "source_path": "ec2:jurisvolt/data/markdowns",
            "sha256": hashlib.sha256(psc_df.to_csv(index=False).encode()).hexdigest(),
            "crs_original": "N/A",
            "authority_source": "MS PSC Dockets (JurisVolt Index)",
            "temporal_vintage": "2026-11-20",
            "grounding_tier": "referenced_secondary",
            "ingested_at": INGESTED_AT,
        }
        for k, v in meta.items():
            psc_df[k] = v
        ref_tables["ref_psc_dockets_index"] = psc_df
        provenance_rows.append({"table_name": "ref_psc_dockets_index", "table_type": "reference", "row_count": len(psc_df), **meta, "visibility": "public_ok"})
        print(f"Ref ref_psc_dockets_index: {len(psc_df)} rows")

    # Archive tables
    arc_targets = [
        ("Fern_V2__Migrated_1788722385.zip", "fern_v2", "master_schema_data/timeline_events.json", "archive_fern_v2_timeline"),
        ("Fern_V4_1790513250.zip", "fern_v4", "webapp v4/MS_weather_timeline.json", "archive_fern_v4_ms_weather"),
        ("Mississippi__Migrated_1788722280.zip", "mississippi", "dashboard/data/results.json", "archive_mississippi_results"),
    ]
    for zname, proj, inner, tname in arc_targets:
        zp = os.path.join(ARCHIVE_DIR, zname)
        if not os.path.exists(zp):
            continue
        try:
            with zipfile.ZipFile(zp, "r") as z:
                zi = z.getinfo(inner)
                raw = z.read(inner)
                sha = hashlib.sha256(raw).hexdigest()
                vintage = f"{zi.date_time[0]:04d}-{zi.date_time[1]:02d}-{zi.date_time[2]:02d}"
                data = json.loads(raw.decode("utf-8", errors="replace"))
                if isinstance(data, dict):
                    for v in data.values():
                        if isinstance(v, list):
                            data = v
                            break
                if isinstance(data, list) and data and isinstance(data[0], dict):
                    flat = [{k: (json.dumps(val) if isinstance(val, (dict, list)) else val) for k, val in r.items()} for r in data if isinstance(r, dict)]
                    df = pd.DataFrame(flat)
                    meta = {
                        "source_project": proj,
                        "source_path": f"ec2:archive/{zname}::{inner}",
                        "sha256": sha,
                        "crs_original": "N/A",
                        "authority_source": "Archive Zip",
                        "temporal_vintage": vintage,
                        "grounding_tier": "unverified",
                        "ingested_at": INGESTED_AT,
                    }
                    for k, v in meta.items():
                        df[k] = v
                    ref_tables[tname] = df
                    provenance_rows.append({"table_name": tname, "table_type": "archive_reference", "row_count": len(df), **meta, "visibility": "public_ok"})
                    print(f"Archive {tname}: {len(df)} rows")
        except Exception as e:
            print(f"Skip archive {tname}: {e}")

    # Build DuckDB
    con = duckdb.connect(DUCKDB_PATH)
    con.execute("INSTALL spatial; LOAD spatial;")
    for lyr in vector_layers:
        con.execute(f"CREATE TABLE {lyr} AS SELECT * FROM ST_Read('{GPKG_PATH}', layer='{lyr}');")
    for tname, df in ref_tables.items():
        con.register("tmp_df", df)
        con.execute(f"CREATE TABLE {tname} AS SELECT * FROM tmp_df;")
        con.unregister("tmp_df")

    prov_df = pd.DataFrame(provenance_rows)
    con.register("tmp_prov", prov_df)
    con.execute("CREATE TABLE catalog_provenance AS SELECT * FROM tmp_prov;")
    con.unregister("tmp_prov")

    with open(os.path.join(BENCH_DIR, "benchmark_views.sql"), "w") as f:
        f.write(
            "CREATE OR REPLACE VIEW v_provenance_summary AS\n"
            "SELECT table_name, table_type, row_count, grounding_tier, visibility, temporal_vintage, source_project\n"
            "FROM catalog_provenance ORDER BY table_type, table_name;\n"
        )
    con.execute(open(os.path.join(BENCH_DIR, "benchmark_views.sql")).read())
    con.close()
    print("Master GIS v1.0.0 cleaned build complete.")


if __name__ == "__main__":
    main()
