import argparse
import gzip
import json
import os
import time
import traceback
from datetime import datetime, timezone
from urllib.parse import urlencode

import requests
from requests.adapters import HTTPAdapter

APP_DIR = os.path.abspath(os.environ.get("APP_DIR", os.path.dirname(os.path.abspath(__file__))))
TMP_DIR = os.path.abspath(os.environ.get("TMP_DIR", "/tmp"))
BASE_DIR = APP_DIR
OUTPUT_DIR = os.path.join(TMP_DIR, "public", "data", "wfs")
METADATA_PATH = os.path.join(OUTPUT_DIR, "metadata.json")
WFS_BASE_URL = "https://portal.csdi.gov.hk/server/services/common/td_rcd_1638928986276_39755/MapServer/WFSServer"

# Approximate full Hong Kong extent in EPSG:4326
HONG_KONG_BBOX = "22.13,113.82,22.58,114.52,urn:ogc:def:crs:EPSG::4326"

REQUEST_CONNECT_TIMEOUT = float(os.environ.get("WFS_CONNECT_TIMEOUT", "15"))
REQUEST_READ_TIMEOUT = float(os.environ.get("WFS_READ_TIMEOUT", "120"))
REQUEST_TIMEOUT = (REQUEST_CONNECT_TIMEOUT, REQUEST_READ_TIMEOUT)
DEFAULT_PAGE_SIZE = max(100, int(os.environ.get("WFS_PAGE_SIZE", "10000")))
PLATE_PAGE_SIZE = max(50, int(os.environ.get("WFS_PLATE_PAGE_SIZE", "250")))
MAX_ATTEMPTS = 5
RETRY_BASE_SECONDS = 1.0

LAYERS = [
    "csdi:DTAD_PS_ANNO",
    "csdi:DTAD_TS_ABV_ANNO",
    "csdi:DTAD_RD_MARK_ANNO",
    "csdi:DTAD_DS_POLE_PT",
    "csdi:DTAD_PS_POLE_PT",
    "csdi:DTAD_TRAFFIC_LIGHT_PT",
    "csdi:DTAD_RD_MARK_SYM_PT",
    "csdi:DTAD_TS_ABV_PT",
    "csdi:DTAD_TS_POLE_PT",
    "csdi:DTAD_GIPOLE_PT",
    "csdi:DTAD_MISC_PT",
    "csdi:DTAD_CYC_PT",
    "csdi:UNKNOWN_LINE",
    "csdi:DTAD_DS_POLE_LINE",
    "csdi:DTAD_LV38_LINE",
    "csdi:DTAD_DS_PLATE_LINE",
    "csdi:DTAD_DS_MISC_LINE",
    "csdi:DTAD_DS_POLE_LINE_C",
    "csdi:DTAD_PS_POLE_LINE",
    "csdi:DTAD_LV30_LINE",
    "csdi:DTAD_PS_PLATE_LINE",
    "csdi:DTAD_PS_MISC_LINE",
    "csdi:DTAD_LV24_LINE",
    "csdi:DTAD_RST_ZONE_LINE",
    "csdi:DTAD_LV23_LINE",
    "csdi:DTAD_TRAFFIC_LIGHT_LINE",
    "csdi:DTAD_LV22_LINE",
    "csdi:DTAD_RD_MARK_SYM_LINE",
    "csdi:DTAD_RD_MARK_LINE_C",
    "csdi:DTAD_RD_MARK_LINE",
    "csdi:DTAD_CROSSING_LINE",
    "csdi:DTAD_YL_BOX_LINE",
    "csdi:DTAD_RAILING_LINE",
    "csdi:DTAD_TG_PATH_LINE",
    "csdi:DTAD_TS_PLATE_LINE",
    "csdi:DTAD_TS_MISC_LINE",
    "csdi:DTAD_TS_ABV_LINE",
    "csdi:DTAD_TS_POLE_LINE",
    "csdi:DTAD_TW_STRIP_LINE",
    "csdi:DTAD_TY_BAR_LINE",
    "csdi:DTAD_LV21_LINE",
    "csdi:DTAD_PED_REFUGE_LINE",
    "csdi:DTAD_RUN_IN_OUT_LINE",
    "csdi:DTAD_DROP_KERB_LINE",
    "csdi:DTAD_RD_AL_LINE",
    "csdi:DTAD_DS_FILLED",
    "csdi:DTAD_PS_FILLED",
    "csdi:DTAD_TRAFFIC_LIGHT_FILLED",
    "csdi:DTAD_LV22_FILLED",
    "csdi:DTAD_YL_BOX_POLY",
    "csdi:DTAD_TS_FILLED",
]


def utc_now_iso():
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def ensure_output_dir():
    os.makedirs(OUTPUT_DIR, exist_ok=True)


def layer_dirname(layer_name):
    return layer_name.replace(":", "_")


def create_session(pool_maxsize=8):
    session = requests.Session()
    adapter = HTTPAdapter(pool_connections=pool_maxsize, pool_maxsize=pool_maxsize)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update({"Accept-Encoding": "gzip, deflate"})
    return session


def stream_layer_to_ndjson(layer_name, ndjson_path, session=None):
    """Fetch a WFS layer page-by-page and stream features directly to NDJSON(.gz).

    Avoids holding the full layer's Python object graph in RAM, writes gzip level-1
    NDJSON when `ndjson_path` ends with `.gz` (~80% less Cloud Run /tmp RAM), and
    avoids writing unused z16 GeoJSON tile copies.
    """
    owns_session = session is None
    if owns_session:
        session = create_session()

    page_size = PLATE_PAGE_SIZE if "PLATE" in layer_name else DEFAULT_PAGE_SIZE
    start_index = 0
    total_features = 0
    consecutive_failures = 0
    part_path = f"{ndjson_path}.part"
    use_gzip = ndjson_path.endswith(".gz")

    def open_output():
        if use_gzip:
            return gzip.open(part_path, "wt", encoding="utf-8", compresslevel=1)
        return open(part_path, "w", encoding="utf-8", buffering=256 * 1024)

    try:
        with open_output() as out_file:
            while True:
                current_page_size = page_size
                chunk_success = False
                features_fetched_count = 0

                for attempt in range(1, MAX_ATTEMPTS + 1):
                    if attempt == 3:
                        print("    - Downsizing page size to 10% for this chunk...", flush=True)
                        current_page_size = max(1, int(page_size * 0.1))

                    params = {
                        "service": "WFS",
                        "version": "2.0.0",
                        "request": "GetFeature",
                        "typeNames": layer_name,
                        "outputFormat": "GEOJSON",
                        "bbox": HONG_KONG_BBOX,
                        "count": current_page_size,
                        "startIndex": start_index,
                    }

                    if attempt in (1, 3):
                        print(
                            f"  - Requesting startIndex={start_index}, count={current_page_size} "
                            f"-> {WFS_BASE_URL}?{urlencode(params)}",
                            flush=True,
                        )

                    # Force a fresh connection on retries in case a pooled socket was dropped by CSDI.
                    req_headers = {"Connection": "close"} if attempt >= 2 else None

                    try:
                        with session.get(
                            WFS_BASE_URL,
                            params=params,
                            headers=req_headers,
                            timeout=REQUEST_TIMEOUT,
                        ) as response:
                            response.raise_for_status()
                            payload = response.json()

                        features = payload.get("features") or []
                        features_fetched_count = len(features)

                        for feature in features:
                            out_file.write(json.dumps(feature, ensure_ascii=False, separators=(",", ":")))
                            out_file.write("\n")

                        total_features += features_fetched_count
                        del payload, features

                        consecutive_failures = 0
                        chunk_success = True
                        break
                    except Exception as err:
                        print(
                            f"    - Attempt {attempt}/{MAX_ATTEMPTS} failed for startIndex={start_index}. "
                            f"Error: {err}",
                            flush=True,
                        )
                        if attempt < MAX_ATTEMPTS:
                            delay = min(16.0, RETRY_BASE_SECONDS * (2 ** (attempt - 1)))
                            time.sleep(delay)

                if chunk_success:
                    if features_fetched_count < current_page_size:
                        break
                else:
                    print(
                        f"  - WARNING: All {MAX_ATTEMPTS} attempts failed for startIndex={start_index}. "
                        f"Skipping chunk.",
                        flush=True,
                    )
                    consecutive_failures += 1
                    if consecutive_failures >= 5:
                        print(
                            f"  - WARNING: Aborting layer pagination due to {consecutive_failures} "
                            f"consecutive skipping failures.",
                            flush=True,
                        )
                        break

                start_index += current_page_size

        os.replace(part_path, ndjson_path)
    except Exception:
        if os.path.exists(part_path):
            try:
                os.remove(part_path)
            except OSError:
                pass
        raise
    finally:
        if owns_session:
            session.close()

    return total_features


def download_layer(layer_name, session=None):
    print(f"Syncing {layer_name}...", flush=True)
    ensure_output_dir()

    layer_dir = os.path.join(OUTPUT_DIR, layer_dirname(layer_name))
    os.makedirs(layer_dir, exist_ok=True)

    ndjson_path = os.path.join(layer_dir, "raw.ndjson.gz")
    total_seen = stream_layer_to_ndjson(layer_name, ndjson_path, session=session)
    size_kib = os.path.getsize(ndjson_path) / 1024 if os.path.exists(ndjson_path) else 0.0
    print(f"  - Downloaded {total_seen} features ({size_kib:.1f} KiB gzipped)", flush=True)

    return {
        "layer": layer_name,
        "layerDirName": layer_dirname(layer_name),
        "featureCount": total_seen,
        "rawPath": ndjson_path,
        "dir": os.path.relpath(layer_dir, BASE_DIR).replace("\\", "/"),
    }


def main():
    parser = argparse.ArgumentParser(description="Download CSDI WFS layers to compact NDJSON.")
    parser.add_argument("--layer", help="Sync only a single WFS layer (e.g. csdi:DTAD_PS_ANNO)")
    args = parser.parse_args()

    ensure_output_dir()
    started_at = utc_now_iso()
    print(f"WFS sync started at {started_at}", flush=True)

    target_layers = [args.layer] if args.layer else LAYERS
    successful_layers = 0
    layer_results = []
    failures = []

    with create_session() as session:
        for layer_name in target_layers:
            try:
                result = download_layer(layer_name, session=session)
                layer_results.append(result)
                successful_layers += 1
            except Exception as err:
                print(f"\n[!] ERROR in {layer_name} [!]", flush=True)
                traceback.print_exc()
                failures.append({"layer": layer_name, "error": str(err)})

    finished_at = utc_now_iso()
    if not args.layer:
        metadata = {
            "generatedAt": finished_at,
            "source": WFS_BASE_URL,
            "bbox": HONG_KONG_BBOX,
            "layers": layer_results,
            "failures": failures,
        }
        with open(METADATA_PATH, "w", encoding="utf-8") as meta_file:
            json.dump(metadata, meta_file, ensure_ascii=False, indent=2)
            meta_file.write("\n")

    print(f"WFS sync finished at {finished_at}", flush=True)
    print(f"Layers succeeded: {successful_layers}", flush=True)
    print(f"Layers failed: {len(failures)}", flush=True)

    if failures:
        print("\n--- FAILED LAYERS SUMMARY ---", flush=True)
        for failure in failures:
            print(f"- {failure['layer']}: {failure['error']}", flush=True)
        print("-----------------------------\n", flush=True)
        raise SystemExit(1)


if __name__ == "__main__":
    main()
