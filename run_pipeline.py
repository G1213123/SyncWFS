import concurrent.futures
import json
import mimetypes
import os
import posixpath
import re
import shutil
import subprocess
import traceback
from datetime import datetime, timezone
from pathlib import Path

from google.api_core.exceptions import NotFound
from google.cloud import storage
from google.cloud.storage import transfer_manager
from requests.adapters import HTTPAdapter

import sync_wfs_layers

APP_DIR = Path(os.environ.get("APP_DIR", Path(__file__).resolve().parent)).resolve()
TMP_DIR = Path(os.environ.get("TMP_DIR", "/tmp")).resolve()
WFS_DIR = TMP_DIR / "public" / "data" / "wfs"
MVT_DIR = TMP_DIR / "public" / "data" / "mvt"
MANIFEST_PATH = MVT_DIR / "manifest.json"

BUCKET_NAME = os.environ.get("GCS_BUCKET", "road-sign-factory-asset")
OBJECT_NAME = os.environ.get("GCS_OBJECT", "public/data/mvt/manifest.json")
MVT_GCS_PREFIX = (
    os.environ.get("GCS_MVT_PREFIX")
    or posixpath.dirname(OBJECT_NAME)
    or "public/data/mvt"
).strip("/")

MIN_ZOOM = int(os.environ.get("MVT_MIN_ZOOM", "12"))
MAX_ZOOM = int(os.environ.get("MVT_MAX_ZOOM", "18"))
BUILD_MVT_MEM = max(256, int(os.environ.get("BUILD_MVT_MEM", "768")))
GCS_UPLOAD_WORKERS = max(1, int(os.environ.get("GCS_UPLOAD_WORKERS", "32")))
GCS_UPLOAD_BATCH_SIZE = max(100, int(os.environ.get("GCS_UPLOAD_BATCH_SIZE", "2000")))
GCS_DELETE_BATCH_SIZE = 100
GCS_DELETE_WORKERS = max(1, int(os.environ.get("GCS_DELETE_WORKERS", "8")))
GCS_RETAIN_BUILDS = max(0, int(os.environ.get("GCS_RETAIN_BUILDS", "2")))
GCS_GZIP_TILES = os.environ.get("GCS_GZIP_TILES", "1") != "0"
GCS_TILE_CACHE_CONTROL = os.environ.get(
    "GCS_TILE_CACHE_CONTROL", "public, max-age=31536000, immutable"
)
GCS_MANIFEST_CACHE_CONTROL = os.environ.get(
    "GCS_MANIFEST_CACHE_CONTROL", "public, max-age=300"
)
PIPELINE_PREFETCH = os.environ.get("PIPELINE_PREFETCH", "1") != "0"
DRY_RUN_GCS = os.environ.get("DRY_RUN_GCS", "0") == "1"

BUILD_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def utc_now_iso():
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def create_gcs_client():
    client = storage.Client()
    pool_size = max(GCS_UPLOAD_WORKERS, GCS_DELETE_WORKERS, 16) + 8
    http_session = getattr(client, "_http", None)
    if http_session is not None and hasattr(http_session, "mount"):
        adapter = HTTPAdapter(pool_connections=pool_size, pool_maxsize=pool_size)
        http_session.mount("https://", adapter)
        http_session.mount("http://", adapter)
    return client


def is_gzipped_file(path):
    try:
        with open(path, "rb") as file_obj:
            return file_obj.read(2) == b"\x1f\x8b"
    except OSError:
        return False


def upload_file(bucket, local_path, object_name, content_type=None, cache_control=None, content_encoding=None):
    blob = bucket.blob(object_name)
    if cache_control:
        blob.cache_control = cache_control
    if content_encoding:
        blob.content_encoding = content_encoding
    resolved_content_type = content_type or mimetypes.guess_type(local_path.name)[0] or "application/octet-stream"
    blob.upload_from_filename(str(local_path), content_type=resolved_content_type)
    print(f"Uploaded {local_path.name} to gs://{bucket.name}/{object_name}", flush=True)


def upload_layer_tiles(bucket, layer_mvt_dir, build_date, layer_dir_name):
    pbf_files = sorted(
        path.relative_to(layer_mvt_dir).as_posix()
        for path in layer_mvt_dir.rglob("*.pbf")
        if path.is_file()
    )
    if not pbf_files:
        return 0

    if DRY_RUN_GCS:
        print(
            f"  - [DRY_RUN_GCS] Would upload {len(pbf_files)} tiles for {layer_dir_name}",
            flush=True,
        )
        return len(pbf_files)

    first_file = layer_mvt_dir / pbf_files[0]
    gzip_encoded = GCS_GZIP_TILES and is_gzipped_file(first_file)
    blob_attrs = {"cache_control": GCS_TILE_CACHE_CONTROL}
    if gzip_encoded:
        blob_attrs["content_encoding"] = "gzip"

    blob_prefix = f"{MVT_GCS_PREFIX}/{build_date}/{layer_dir_name}/"
    upload_kwargs = {"content_type": "application/vnd.mapbox-vector-tile"}

    for start in range(0, len(pbf_files), GCS_UPLOAD_BATCH_SIZE):
        batch = pbf_files[start : start + GCS_UPLOAD_BATCH_SIZE]
        results = transfer_manager.upload_many_from_filenames(
            bucket,
            batch,
            source_directory=str(layer_mvt_dir),
            blob_name_prefix=blob_prefix,
            upload_kwargs=upload_kwargs,
            additional_blob_attributes=blob_attrs,
            worker_type=transfer_manager.THREAD,
            max_workers=GCS_UPLOAD_WORKERS,
            raise_exception=False,
        )
        errors = [
            (name, res) for name, res in zip(batch, results) if isinstance(res, Exception)
        ]
        if errors:
            sample_name, sample_err = errors[0]
            raise RuntimeError(
                f"Failed to upload {len(errors)} tile(s) for {layer_dir_name} "
                f"(first failure: {sample_name}: {sample_err})"
            ) from sample_err

    encoding_note = "gzip" if gzip_encoded else "uncompressed"
    print(
        f"  - Uploaded {len(pbf_files)} {encoding_note} tiles to gs://{bucket.name}/{blob_prefix}",
        flush=True,
    )
    return len(pbf_files)


def build_layer_mvt(layer_dir_name, build_date):
    result_file = MVT_DIR / build_date / f".result_{layer_dir_name}.json"
    command = [
        os.environ.get("NODE_BIN", "node"),
        f"--max-old-space-size={BUILD_MVT_MEM}",
        str(APP_DIR / "build_vector_tiles.js"),
        "--single",
        layer_dir_name,
        "--build-date",
        build_date,
        "--result-file",
        str(result_file),
    ]
    env = os.environ.copy()
    env["MVT_BUILD_DATE"] = build_date
    env["GCS_GZIP_TILES"] = "1" if GCS_GZIP_TILES else "0"
    env["MVT_DELETE_INPUT_AFTER_READ"] = "1"

    subprocess.run(command, cwd=APP_DIR, env=env, check=True)

    result = {"skipped": False, "layerDirName": layer_dir_name}
    if result_file.is_file():
        try:
            with result_file.open("r", encoding="utf-8") as fp:
                result = json.load(fp)
        finally:
            try:
                result_file.unlink()
            except OSError:
                pass
    return result


def read_existing_manifest(bucket):
    if DRY_RUN_GCS or bucket is None:
        return {}
    blob = bucket.blob(OBJECT_NAME)
    try:
        return json.loads(blob.download_as_bytes().decode("utf-8"))
    except NotFound:
        return {}
    except Exception as err:
        print(f"Warning: could not read existing manifest from gs://{bucket.name}/{OBJECT_NAME}: {err}", flush=True)
        return {}


def delete_blob_batch(client, bucket, blob_names):
    if not blob_names:
        return 0
    try:
        with client.batch():
            for name in blob_names:
                bucket.blob(name).delete()
        return len(blob_names)
    except NotFound:
        # One or more blobs were already deleted; fall back safely for this chunk.
        bucket.delete_blobs(blob_names, on_error=lambda _: None)
        return len(blob_names)


def prune_old_gcs_builds(client, bucket, current_build_date):
    if DRY_RUN_GCS or bucket is None or GCS_RETAIN_BUILDS <= 0:
        return

    prefix = f"{MVT_GCS_PREFIX}/"
    iterator = bucket.list_blobs(prefix=prefix, delimiter="/")
    # Consuming the iterator populates `iterator.prefixes` using only top-level listing.
    for _ in iterator:
        pass

    found_dates = []
    for sub_prefix in iterator.prefixes:
        folder = sub_prefix[len(prefix) :].strip("/")
        if BUILD_DATE_RE.match(folder):
            found_dates.append(folder)

    all_dates = sorted(set(found_dates) | {current_build_date}, reverse=True)
    keep_dates = set(all_dates[:GCS_RETAIN_BUILDS])
    stale_dates = sorted(date for date in found_dates if date not in keep_dates)

    if not stale_dates:
        print(
            f"GCS retention check: keeping {sorted(keep_dates, reverse=True)}, no stale builds to prune.",
            flush=True,
        )
        return

    print(
        f"Pruning {len(stale_dates)} stale GCS build(s) older than top {GCS_RETAIN_BUILDS}: {stale_dates}",
        flush=True,
    )

    for stale_date in stale_dates:
        stale_prefix = f"{MVT_GCS_PREFIX}/{stale_date}/"
        deleted_count = 0
        pending_chunks = []

        blob_iter = bucket.list_blobs(prefix=stale_prefix, fields="items(name),nextPageToken")
        chunk = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=GCS_DELETE_WORKERS) as executor:
            for blob in blob_iter:
                chunk.append(blob.name)
                if len(chunk) >= GCS_DELETE_BATCH_SIZE:
                    pending_chunks.append(executor.submit(delete_blob_batch, client, bucket, chunk))
                    chunk = []
                    if len(pending_chunks) >= GCS_DELETE_WORKERS * 2:
                        deleted_count += pending_chunks.pop(0).result()
            if chunk:
                pending_chunks.append(executor.submit(delete_blob_batch, client, bucket, chunk))
            for future in pending_chunks:
                deleted_count += future.result()

        print(f"  - Pruned {deleted_count} objects under gs://{bucket.name}/{stale_prefix}", flush=True)


def publish_metadata_and_manifest(client, bucket, build_date, started_at, layer_results):
    generated_at = utc_now_iso()
    build_root_dir = MVT_DIR / build_date
    build_root_dir.mkdir(parents=True, exist_ok=True)

    metadata = {
        "generatedAt": generated_at,
        "startedAt": started_at,
        "buildDate": build_date,
        "minZoom": MIN_ZOOM,
        "maxZoom": MAX_ZOOM,
        "sourceRoot": os.path.relpath(WFS_DIR, APP_DIR).replace("\\", "/"),
        "outputRoot": os.path.relpath(build_root_dir, APP_DIR).replace("\\", "/"),
        "layers": layer_results,
    }

    build_metadata_path = build_root_dir / "metadata.json"
    with build_metadata_path.open("w", encoding="utf-8") as fp:
        json.dump(metadata, fp, ensure_ascii=False, indent=2)
        fp.write("\n")

    existing_manifest = read_existing_manifest(bucket)
    existing_builds = existing_manifest.get("builds") if isinstance(existing_manifest, dict) else []
    if not isinstance(existing_builds, list):
        existing_builds = []

    builds = [entry for entry in existing_builds if isinstance(entry, dict) and entry.get("buildDate") != build_date]
    builds.append(
        {
            "buildDate": build_date,
            "generatedAt": generated_at,
            "outputRoot": metadata["outputRoot"],
            "layers": layer_results,
        }
    )

    builds.sort(key=lambda entry: entry.get("buildDate", ""))
    history_limit = GCS_RETAIN_BUILDS if GCS_RETAIN_BUILDS > 0 else 10
    if len(builds) > history_limit:
        builds = builds[-history_limit:]

    manifest = {
        "generatedAt": generated_at,
        "latestBuildDate": build_date,
        "latestData": metadata,
        "builds": builds,
    }

    MANIFEST_PATH.parent.mkdir(parents=True, exist_ok=True)
    with MANIFEST_PATH.open("w", encoding="utf-8") as fp:
        json.dump(manifest, fp, ensure_ascii=False, indent=2)
        fp.write("\n")

    if DRY_RUN_GCS:
        print(f"[DRY_RUN_GCS] Metadata written to {build_metadata_path}", flush=True)
        print(f"[DRY_RUN_GCS] Manifest written to {MANIFEST_PATH}", flush=True)
        return

    upload_file(
        bucket,
        build_metadata_path,
        f"{MVT_GCS_PREFIX}/{build_date}/metadata.json",
        content_type="application/json",
        cache_control=GCS_TILE_CACHE_CONTROL,
    )
    upload_file(
        bucket,
        MANIFEST_PATH,
        OBJECT_NAME,
        content_type="application/json",
        cache_control=GCS_MANIFEST_CACHE_CONTROL,
    )
    prune_old_gcs_builds(client, bucket, build_date)


def main():
    started_at = utc_now_iso()
    build_date = os.environ.get("MVT_BUILD_DATE") or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    if not BUILD_DATE_RE.match(build_date):
        raise ValueError(f"Invalid MVT_BUILD_DATE (expected YYYY-MM-DD): {build_date}")

    layers_env = os.environ.get("WFS_LAYERS", "").strip()
    target_layers = [item.strip() for item in layers_env.split(",") if item.strip()] if layers_env else sync_wfs_layers.LAYERS

    print(
        f"Starting pipelined WFS -> MVT -> GCS job for {len(target_layers)} layer(s) "
        f"(build_date={build_date}, gzip={GCS_GZIP_TILES}, retain_builds={GCS_RETAIN_BUILDS}, "
        f"upload_workers={GCS_UPLOAD_WORKERS}, prefetch={PIPELINE_PREFETCH})",
        flush=True,
    )

    client = None if DRY_RUN_GCS else create_gcs_client()
    bucket = None if DRY_RUN_GCS else client.bucket(BUCKET_NAME)

    layer_results = []
    failures = []
    total_tiles_uploaded = 0

    with sync_wfs_layers.create_session() as wfs_session, concurrent.futures.ThreadPoolExecutor(
        max_workers=1
    ) as prefetch_executor:
        next_future = None
        if PIPELINE_PREFETCH and target_layers:
            next_future = prefetch_executor.submit(
                sync_wfs_layers.download_layer, target_layers[0], wfs_session
            )

        for idx, layer_name in enumerate(target_layers):
            layer_dir_name = sync_wfs_layers.layer_dirname(layer_name)
            layer_wfs_dir = WFS_DIR / layer_dir_name
            layer_mvt_dir = MVT_DIR / build_date / layer_dir_name

            try:
                if next_future is not None:
                    current_future = next_future
                    next_future = None
                    download_result = current_future.result()
                else:
                    download_result = sync_wfs_layers.download_layer(layer_name, session=wfs_session)

                # Start downloading the next layer while this layer builds & uploads,
                # keeping /tmp bounded to at most 2 layers while overlapping network and CPU.
                if PIPELINE_PREFETCH and idx + 1 < len(target_layers):
                    next_future = prefetch_executor.submit(
                        sync_wfs_layers.download_layer, target_layers[idx + 1], wfs_session
                    )

                if download_result.get("featureCount", 0) == 0:
                    print(f"  - Skipping MVT build for empty layer {layer_name}", flush=True)
                    layer_results.append(
                        {"skipped": True, "reason": "empty features", "layerDirName": layer_dir_name}
                    )
                    continue

                mvt_result = build_layer_mvt(layer_dir_name, build_date)

                # Delete raw WFS NDJSON immediately after tiling to free /tmp (in-memory tmpfs)
                shutil.rmtree(layer_wfs_dir, ignore_errors=True)

                if not mvt_result.get("skipped") and layer_mvt_dir.is_dir():
                    uploaded = upload_layer_tiles(bucket, layer_mvt_dir, build_date, layer_dir_name)
                    total_tiles_uploaded += uploaded

                layer_results.append(mvt_result)
            except Exception as err:
                print(f"\n[!] ERROR processing {layer_name}: {err} [!]", flush=True)
                traceback.print_exc()
                failures.append({"layer": layer_name, "error": str(err)})
                layer_results.append(
                    {"skipped": True, "layerDirName": layer_dir_name, "reason": str(err)}
                )
            finally:
                # Always remove this layer's temporary files from /tmp before moving on
                shutil.rmtree(layer_wfs_dir, ignore_errors=True)
                shutil.rmtree(layer_mvt_dir, ignore_errors=True)

    print(
        f"Layer processing finished: {len(target_layers) - len(failures)}/{len(target_layers)} succeeded, "
        f"{total_tiles_uploaded} tiles uploaded.",
        flush=True,
    )

    if failures:
        print("\n--- FAILED LAYERS SUMMARY ---", flush=True)
        for failure in failures:
            print(f"- {failure['layer']}: {failure['error']}", flush=True)
        print("-----------------------------\n", flush=True)
        raise SystemExit(1)

    publish_metadata_and_manifest(client, bucket, build_date, started_at, layer_results)

    if not DRY_RUN_GCS:
        shutil.rmtree(MVT_DIR / build_date, ignore_errors=True)
        shutil.rmtree(WFS_DIR, ignore_errors=True)

    print(f"Pipeline completed successfully at {utc_now_iso()}", flush=True)


if __name__ == "__main__":
    main()