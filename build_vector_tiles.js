/* eslint-disable no-console */
const fs = require('fs/promises');
const fsSync = require('fs');
const path = require('path');
const readline = require('readline');
const zlib = require('zlib');
const { spawn } = require('child_process');
const geojsonvtModule = require('geojson-vt');
const vtpbfModule = require('vt-pbf');

const geojsonvt = typeof geojsonvtModule === 'function'
  ? geojsonvtModule
  : geojsonvtModule.default;
const vtpbf = vtpbfModule && typeof vtpbfModule.fromGeojsonVt === 'function'
  ? vtpbfModule
  : vtpbfModule.default;

// Optional streaming JSON parser fallback for legacy raw.json files
let parserStream = null;
let streamArray = null;
let pickFilter = null;
try {
  ({ parser: parserStream } = require('stream-json'));
  ({ streamArray } = require('stream-json/streamers/StreamArray'));
  ({ pick: pickFilter } = require('stream-json/filters/Pick'));
} catch (e) {
  parserStream = null;
  streamArray = null;
  pickFilter = null;
}

const BASE_DIR = path.resolve(process.env.APP_DIR || __dirname);
const TMP_DIR = path.resolve(process.env.TMP_DIR || '/tmp');
const WFS_DIR = path.join(TMP_DIR, 'public', 'data', 'wfs');
const MVT_DIR = path.join(TMP_DIR, 'public', 'data', 'mvt');
const GCS_BUCKET = process.env.GCS_BUCKET || 'road-sign-factory-asset';
const GCS_OBJECT = process.env.GCS_OBJECT || 'public/data/mvt/manifest.json';
const MVT_MANIFEST_PATH = path.join(MVT_DIR, 'manifest.json');
const MVT_MANIFEST_GCS_URI = `gs://${GCS_BUCKET}/${GCS_OBJECT}`;

const MIN_ZOOM = Number.parseInt(process.env.MVT_MIN_ZOOM || '12', 10);
const MAX_ZOOM = Number.parseInt(process.env.MVT_MAX_ZOOM || '18', 10);
const TARGET_ZOOM = Number.parseInt(process.env.MVT_TARGET_ZOOM || '18', 10);
const GZIP_TILES = process.env.GCS_GZIP_TILES !== '0';

// Bounded memory budgets so the builder fits comfortably in a 1-2 GiB Cloud Run container
const IN_MEMORY_LIMIT_BYTES = Math.max(4, Number(process.env.MVT_IN_MEMORY_LIMIT_MB) || 32) * 1024 * 1024;
const SPILL_FLUSH_BYTES = Math.max(2, Number(process.env.MVT_SPILL_FLUSH_MB) || 8) * 1024 * 1024;

// Minimal simplification for high zooms (preserve line detail).
// indexMaxZoom: 0 + indexMaxPoints: 0 makes geojson-vt drill down lazily along
// only the requested (z, x, y) tile path instead of pre-indexing all sibling quadrants.
const HIGH_DETAIL_INDEX_OPTIONS = {
  tolerance: 0.1,
  extent: 4096,
  buffer: 64,
  lineMetrics: false,
  generateId: false,
  maxZoom: TARGET_ZOOM,
  indexMaxZoom: 0,
  indexMaxPoints: 0,
};

let storageClient = null;
function getStorageClient() {
  if (!storageClient) {
    const { Storage } = require('@google-cloud/storage');
    storageClient = new Storage();
  }
  return storageClient;
}

function assertZoomRange(minZoom, maxZoom) {
  if (!Number.isFinite(minZoom) || !Number.isFinite(maxZoom)) {
    throw new Error('MVT zoom values must be numbers.');
  }
  if (minZoom < 0 || maxZoom > 22 || minZoom > maxZoom) {
    throw new Error(`Invalid zoom range: min=${minZoom}, max=${maxZoom}`);
  }
}

function toTileX(lon, z) {
  const n = Math.pow(2, z);
  return Math.floor(((lon + 180) / 360) * n);
}

function toTileY(lat, z) {
  const latClamped = Math.max(-85.05112878, Math.min(85.05112878, lat));
  const latRad = (latClamped * Math.PI) / 180;
  const n = Math.pow(2, z);
  return Math.floor(
    ((1 - Math.log(Math.tan(latRad) + 1 / Math.cos(latRad)) / Math.PI) / 2) * n
  );
}

function collectBoundsFromCoords(coords, bounds) {
  if (!Array.isArray(coords) || coords.length === 0) return;
  if (typeof coords[0] === 'number' && typeof coords[1] === 'number') {
    const lon = coords[0];
    const lat = coords[1];
    if (lon < bounds.minLon) bounds.minLon = lon;
    if (lon > bounds.maxLon) bounds.maxLon = lon;
    if (lat < bounds.minLat) bounds.minLat = lat;
    if (lat > bounds.maxLat) bounds.maxLat = lat;
    return;
  }
  for (let i = 0; i < coords.length; i += 1) {
    collectBoundsFromCoords(coords[i], bounds);
  }
}

function getFeatureBounds(feature) {
  const geom = feature && feature.geometry;
  if (!geom || !geom.coordinates) return null;
  const bounds = {
    minLon: Number.POSITIVE_INFINITY,
    minLat: Number.POSITIVE_INFINITY,
    maxLon: Number.NEGATIVE_INFINITY,
    maxLat: Number.NEGATIVE_INFINITY,
  };
  collectBoundsFromCoords(geom.coordinates, bounds);
  if (!Number.isFinite(bounds.minLon) || !Number.isFinite(bounds.minLat)) {
    return null;
  }
  return bounds;
}

async function ensureDir(dirPath) {
  await fs.mkdir(dirPath, { recursive: true });
}

async function fileExists(filePath) {
  try {
    await fs.access(filePath);
    return true;
  } catch {
    return false;
  }
}

function normalizeMvtLayerName(typeName) {
  return typeName.replace(/[^A-Za-z0-9_]/g, '_');
}

function formatBuildDate(date = new Date()) {
  return date.toISOString().slice(0, 10);
}

async function readGcsJson(uri) {
  const match = /^gs:\/\/([^/]+)\/(.+)$/.exec(uri);
  if (!match) throw new Error(`Invalid Google Cloud Storage URI: ${uri}`);
  const [contents] = await getStorageClient().bucket(match[1]).file(match[2]).download();
  return JSON.parse(contents.toString('utf8'));
}

function typeNameFromDirName(dirName) {
  const sep = dirName.indexOf('_');
  if (sep === -1) return dirName;
  return `${dirName.slice(0, sep)}:${dirName.slice(sep + 1)}`;
}

async function listLayerDirs() {
  const entries = await fs.readdir(WFS_DIR, { withFileTypes: true });
  return entries
    .filter((d) => d.isDirectory() && d.name.startsWith('csdi_'))
    .map((d) => d.name)
    .sort();
}

async function removeDirContents(dirPath) {
  const exists = await fileExists(dirPath);
  if (!exists) return;
  await fs.rm(dirPath, { recursive: true, force: true });
}

async function resolveInputFile(layerWfsDir) {
  for (const name of ['raw.ndjson.gz', 'raw.ndjson', 'raw.json']) {
    const candidate = path.join(layerWfsDir, name);
    if (await fileExists(candidate)) {
      return candidate;
    }
  }
  return null;
}

async function* iterateInputFeatures(inputPath) {
  if (inputPath.endsWith('.ndjson.gz') || inputPath.endsWith('.ndjson')) {
    const isGzipped = inputPath.endsWith('.gz');
    const rs = fsSync.createReadStream(inputPath, { highWaterMark: 256 * 1024 });
    const lineStream = isGzipped ? zlib.createGunzip() : rs;
    if (isGzipped) {
      rs.on('error', (err) => lineStream.destroy(err));
      rs.pipe(lineStream);
    } else {
      rs.setEncoding('utf8');
    }
    const rl = readline.createInterface({ input: lineStream, crlfDelay: Infinity });
    try {
      for await (const line of rl) {
        if (!line) continue;
        let feature;
        try {
          feature = JSON.parse(line);
        } catch {
          continue;
        }
        yield { feature, rawLine: line };
      }
    } finally {
      rl.close();
      if (isGzipped) {
        lineStream.destroy();
      }
      rs.destroy();
    }
    return;
  }

  const rawJsonPath = inputPath;
  if (!(await fileExists(rawJsonPath))) {
    return;
  }

  const rawStat = await fs.stat(rawJsonPath);
  const useStream = parserStream && streamArray && pickFilter && rawStat.size > IN_MEMORY_LIMIT_BYTES;

  if (useStream) {
    const rs = fsSync.createReadStream(rawJsonPath, { encoding: 'utf8', highWaterMark: 256 * 1024 });
    const pipeline = rs
      .pipe(parserStream())
      .pipe(pickFilter({ filter: 'features' }))
      .pipe(streamArray());

    // `for await` applies proper stream backpressure (unlike `pipeline.on('data', async ...)`).
    for await (const { value } of pipeline) {
      if (value) {
        yield { feature: value, rawLine: null };
      }
    }
    return;
  }

  let rawText = await fs.readFile(rawJsonPath, 'utf8');
  let featureCollection = JSON.parse(rawText);
  rawText = null;
  const features = Array.isArray(featureCollection && featureCollection.features)
    ? featureCollection.features
    : [];
  featureCollection = null;

  for (let i = 0; i < features.length; i += 1) {
    const feature = features[i];
    features[i] = null;
    if (feature) {
      yield { feature, rawLine: null };
    }
  }
}

async function flushPendingWrites(pendingWrites, tmpLayerDir) {
  if (pendingWrites.size === 0) return;
  await ensureDir(tmpLayerDir);
  for (const [tileKey, lines] of pendingWrites.entries()) {
    const filePath = path.join(tmpLayerDir, `${tileKey}.ndjson`);
    await fs.appendFile(filePath, `${lines.join('\n')}\n`, 'utf8');
  }
  pendingWrites.clear();
}

async function writeTilePbf({
  tileFeatures,
  mvtLayerName,
  zTarget,
  x,
  y,
  outLayerDir,
  createdDirs,
}) {
  const smallCollection = { type: 'FeatureCollection', features: tileFeatures };
  const smallIndex = geojsonvt(smallCollection, HIGH_DETAIL_INDEX_OPTIONS);
  const tile = smallIndex.getTile(zTarget, x, y);
  if (!tile || !tile.features || tile.features.length === 0) {
    return null;
  }

  const rawBuffer = Buffer.from(vtpbf.fromGeojsonVt({ [mvtLayerName]: tile }));
  const outputBuffer = GZIP_TILES ? zlib.gzipSync(rawBuffer, { level: 6 }) : rawBuffer;
  const tileDir = path.join(outLayerDir, String(zTarget), String(x));
  if (!createdDirs.has(tileDir)) {
    await ensureDir(tileDir);
    createdDirs.add(tileDir);
  }
  const tilePath = path.join(tileDir, `${y}.pbf`);
  await fs.writeFile(tilePath, outputBuffer);

  return {
    rawBytes: rawBuffer.length,
    writtenBytes: outputBuffer.length,
  };
}

async function buildLayerTiles(layerDirName, minZoom, maxZoom, buildDateOverride) {
  const layerWfsDir = path.join(WFS_DIR, layerDirName);
  const inputPath = await resolveInputFile(layerWfsDir);
  if (!inputPath) {
    return { skipped: true, reason: 'missing raw.ndjson.gz/raw.ndjson/raw.json', layerDirName };
  }

  const typeName = typeNameFromDirName(layerDirName);
  const mvtLayerName = normalizeMvtLayerName(typeName);
  const buildDate = buildDateOverride || process.env.MVT_BUILD_DATE || formatBuildDate();
  const buildRootDir = path.join(MVT_DIR, buildDate);
  const outLayerDir = path.join(buildRootDir, layerDirName);
  const zTarget = TARGET_ZOOM;
  const tmpRootDir = path.join(outLayerDir, 'tmp');
  const tmpLayerDir = path.join(tmpRootDir, String(zTarget));

  await removeDirContents(outLayerDir);

  const stats = { featureCount: 0, featureTypes: {} };
  const layerBounds = {
    minLon: Number.POSITIVE_INFINITY,
    minLat: Number.POSITIVE_INFINITY,
    maxLon: Number.NEGATIVE_INFINITY,
    maxLat: Number.NEGATIVE_INFINITY,
  };

  // Hybrid strategy:
  // - Layers under IN_MEMORY_LIMIT_BYTES keep tile buckets directly in memory
  //   (zero temp .ndjson files, zero JSON re-serialization/re-parsing).
  // - Larger layers spill cleanly into batched per-tile .ndjson files with bounded RAM.
  let spilled = false;
  let estimatedInMemoryBytes = 0;
  const inMemoryBuckets = new Map();
  const pendingWrites = new Map();
  let pendingWriteBytes = 0;

  async function spillInMemoryToDisk() {
    await ensureDir(tmpLayerDir);
    for (const [tileKey, features] of inMemoryBuckets.entries()) {
      const lines = new Array(features.length);
      for (let i = 0; i < features.length; i += 1) {
        lines[i] = JSON.stringify(features[i]);
      }
      const filePath = path.join(tmpLayerDir, `${tileKey}.ndjson`);
      await fs.appendFile(filePath, `${lines.join('\n')}\n`, 'utf8');
    }
    inMemoryBuckets.clear();
    estimatedInMemoryBytes = 0;
    spilled = true;
  }

  for await (const { feature, rawLine } of iterateInputFeatures(inputPath)) {
    stats.featureCount += 1;
    const geomType = feature && feature.geometry && feature.geometry.type
      ? feature.geometry.type
      : 'unknown';
    stats.featureTypes[geomType] = (stats.featureTypes[geomType] || 0) + 1;

    const fb = getFeatureBounds(feature);
    if (!fb) continue;

    if (fb.minLon < layerBounds.minLon) layerBounds.minLon = fb.minLon;
    if (fb.maxLon > layerBounds.maxLon) layerBounds.maxLon = fb.maxLon;
    if (fb.minLat < layerBounds.minLat) layerBounds.minLat = fb.minLat;
    if (fb.maxLat > layerBounds.maxLat) layerBounds.maxLat = fb.maxLat;

    const minX = toTileX(fb.minLon, zTarget);
    const maxX = toTileX(fb.maxLon, zTarget);
    const minY = toTileY(fb.maxLat, zTarget);
    const maxY = toTileY(fb.minLat, zTarget);
    const tileSpanCount = (maxX - minX + 1) * (maxY - minY + 1);

    if (!spilled) {
      const approxBytes = rawLine ? Buffer.byteLength(rawLine, 'utf8') : 256;
      estimatedInMemoryBytes += approxBytes + tileSpanCount * 64;
      if (estimatedInMemoryBytes > IN_MEMORY_LIMIT_BYTES) {
        await spillInMemoryToDisk();
      }
    }

    if (!spilled) {
      for (let x = minX; x <= maxX; x += 1) {
        for (let y = minY; y <= maxY; y += 1) {
          const tileKey = `${x}_${y}`;
          let bucket = inMemoryBuckets.get(tileKey);
          if (!bucket) {
            bucket = [];
            inMemoryBuckets.set(tileKey, bucket);
          }
          bucket.push(feature);
        }
      }
    } else {
      const serialized = rawLine || JSON.stringify(feature);
      const lineBytes = Buffer.byteLength(serialized, 'utf8') + 1;
      for (let x = minX; x <= maxX; x += 1) {
        for (let y = minY; y <= maxY; y += 1) {
          const tileKey = `${x}_${y}`;
          let lines = pendingWrites.get(tileKey);
          if (!lines) {
            lines = [];
            pendingWrites.set(tileKey, lines);
          }
          lines.push(serialized);
          pendingWriteBytes += lineBytes;
        }
      }
      if (pendingWriteBytes >= SPILL_FLUSH_BYTES) {
        await flushPendingWrites(pendingWrites, tmpLayerDir);
        pendingWriteBytes = 0;
      }
    }
  }

  if (spilled && pendingWrites.size > 0) {
    await flushPendingWrites(pendingWrites, tmpLayerDir);
    pendingWriteBytes = 0;
  }

  // Free raw input file from /tmp (tmpfs RAM) before writing .pbf tiles.
  if (process.env.MVT_DELETE_INPUT_AFTER_READ === '1') {
    await fs.unlink(inputPath).catch(() => {});
  }

  if (stats.featureCount === 0) {
    await removeDirContents(outLayerDir);
    return { skipped: true, reason: 'empty features', layerDirName };
  }

  const bounds = Number.isFinite(layerBounds.minLon) ? layerBounds : null;
  console.log(`  Feature types: ${JSON.stringify(stats.featureTypes)}`);
  if (!bounds) {
    console.log(`  ERROR: No valid geometry bounds found for ${layerDirName}. Feature details:`, stats.featureTypes);
    await removeDirContents(outLayerDir);
    return { skipped: true, reason: 'no valid geometry bounds', layerDirName };
  }

  const nByZoom = {};
  let tilesWritten = 0;
  let totalRawBytes = 0;
  let totalWrittenBytes = 0;
  const createdDirs = new Set();

  if (!spilled) {
    for (const [tileKey, tileFeatures] of inMemoryBuckets.entries()) {
      inMemoryBuckets.delete(tileKey);
      if (tileFeatures.length === 0) continue;
      const sep = tileKey.indexOf('_');
      const x = Number(tileKey.slice(0, sep));
      const y = Number(tileKey.slice(sep + 1));
      const written = await writeTilePbf({
        tileFeatures,
        mvtLayerName,
        zTarget,
        x,
        y,
        outLayerDir,
        createdDirs,
      });
      if (written) {
        tilesWritten += 1;
        totalRawBytes += written.rawBytes;
        totalWrittenBytes += written.writtenBytes;
        nByZoom[zTarget] = (nByZoom[zTarget] || 0) + 1;
      }
    }
  } else {
    const tmpFiles = await fs.readdir(tmpLayerDir).catch(() => []);
    for (const fname of tmpFiles) {
      if (!fname.endsWith('.ndjson')) continue;
      const base = fname.slice(0, -'.ndjson'.length);
      const sep = base.indexOf('_');
      const x = Number(base.slice(0, sep));
      const y = Number(base.slice(sep + 1));
      const filePath = path.join(tmpLayerDir, fname);

      const fileText = await fs.readFile(filePath, 'utf8').catch(() => '');
      // Delete spilled file immediately after reading to free /tmp RAM
      await fs.unlink(filePath).catch(() => {});

      const lines = fileText.split('\n');
      const tileFeatures = [];
      for (let i = 0; i < lines.length; i += 1) {
        if (!lines[i]) continue;
        try {
          tileFeatures.push(JSON.parse(lines[i]));
        } catch {
          // ignore malformed line
        }
      }

      if (tileFeatures.length === 0) continue;

      const written = await writeTilePbf({
        tileFeatures,
        mvtLayerName,
        zTarget,
        x,
        y,
        outLayerDir,
        createdDirs,
      });
      if (written) {
        tilesWritten += 1;
        totalRawBytes += written.rawBytes;
        totalWrittenBytes += written.writtenBytes;
        nByZoom[zTarget] = (nByZoom[zTarget] || 0) + 1;
      }
    }
    await removeDirContents(tmpRootDir);
  }

  const compressionInfo = GZIP_TILES && totalRawBytes > 0
    ? ` (${Math.round((1 - totalWrittenBytes / totalRawBytes) * 100)}% gzip savings, ${(totalWrittenBytes / 1024).toFixed(1)} KiB)`
    : '';
  console.log(
    `  Zoom ${zTarget}: wrote ${nByZoom[zTarget] || 0} tiles from ${stats.featureCount} features`
    + `${spilled ? ' [spilled]' : ' [in-memory]'}${compressionInfo}`
  );

  return {
    skipped: false,
    layerDirName,
    typeName,
    mvtLayerName,
    buildDate,
    featureCount: stats.featureCount,
    featureTypes: stats.featureTypes,
    bounds,
    minZoom,
    maxZoom,
    tilesWritten,
    tilesByZoom: nByZoom,
    gzipped: GZIP_TILES,
    rawBytes: totalRawBytes,
    writtenBytes: totalWrittenBytes,
    outputDir: path.relative(BASE_DIR, outLayerDir).replace(/\\/g, '/'),
  };
}

function getArgValue(flag) {
  const idx = process.argv.indexOf(flag);
  if (idx !== -1 && process.argv.length > idx + 1) {
    return process.argv[idx + 1];
  }
  return null;
}

async function main() {
  assertZoomRange(MIN_ZOOM, MAX_ZOOM);
  await ensureDir(MVT_DIR);

  const singleLayer = getArgValue('--single');
  const buildDateArg = getArgValue('--build-date');
  const resultFileArg = getArgValue('--result-file');

  if (singleLayer) {
    console.log(`Running single-layer build for ${singleLayer}`);
    const res = await buildLayerTiles(singleLayer, MIN_ZOOM, MAX_ZOOM, buildDateArg);
    if (resultFileArg) {
      await ensureDir(path.dirname(resultFileArg));
      await fs.writeFile(resultFileArg, `${JSON.stringify(res)}\n`, 'utf8');
    }
    console.log(
      res.skipped
        ? `skipped: ${res.reason}`
        : `wrote ${res.tilesWritten} tiles from ${res.featureCount} features`
    );
    return;
  }

  const startedAt = new Date().toISOString();
  const buildDate = buildDateArg || process.env.MVT_BUILD_DATE || formatBuildDate(new Date(startedAt));
  const buildRootDir = path.join(MVT_DIR, buildDate);
  await ensureDir(buildRootDir);
  const layerDirs = await listLayerDirs();
  console.log(`Building vector tiles for ${layerDirs.length} layer directories...`);
  console.log(`Zoom range: ${MIN_ZOOM}-${MAX_ZOOM} (target z${TARGET_ZOOM})`);
  console.log(`Build date: ${buildDate}`);

  const results = [];
  const childMaxOldSpaceMb = Math.max(256, Number(process.env.BUILD_MVT_MEM) || 768);

  // Process each layer in a fresh Node process so V8 releases all OS memory between layers
  for (const layerDirName of layerDirs) {
    console.log(`- ${layerDirName}`);
    const resultFilePath = path.join(buildRootDir, `.result_${layerDirName}.json`);
    const args = [
      `--max-old-space-size=${childMaxOldSpaceMb}`,
      path.join(__dirname, 'build_vector_tiles.js'),
      '--single',
      layerDirName,
      '--build-date',
      buildDate,
      '--result-file',
      resultFilePath,
    ];

    const node = process.execPath;
    await new Promise((resolve) => {
      const child = spawn(node, args, {
        cwd: BASE_DIR,
        stdio: 'inherit',
        env: { ...process.env, MVT_BUILD_DATE: buildDate },
      });
      child.on('close', async (code) => {
        if (code !== 0) {
          console.error(`  child process for ${layerDirName} exited with ${code}`);
          results.push({ skipped: true, layerDirName, reason: `child exit ${code}` });
        } else {
          try {
            const rawRes = await fs.readFile(resultFilePath, 'utf8');
            results.push(JSON.parse(rawRes));
          } catch {
            results.push({ skipped: false, layerDirName });
          }
        }
        await fs.unlink(resultFilePath).catch(() => {});
        resolve();
      });
    });
  }

  const metadata = {
    generatedAt: new Date().toISOString(),
    startedAt,
    buildDate,
    minZoom: MIN_ZOOM,
    maxZoom: MAX_ZOOM,
    sourceRoot: path.relative(BASE_DIR, WFS_DIR).replace(/\\/g, '/'),
    outputRoot: path.relative(BASE_DIR, buildRootDir).replace(/\\/g, '/'),
    layers: results,
  };

  const buildMetadataPath = path.join(buildRootDir, 'metadata.json');
  await fs.writeFile(buildMetadataPath, `${JSON.stringify(metadata, null, 2)}\n`, 'utf8');

  let manifest = {
    generatedAt: metadata.generatedAt,
    latestBuildDate: buildDate,
    latestData: metadata,
    builds: [],
  };

  try {
    const existingManifest = await readGcsJson(MVT_MANIFEST_GCS_URI);
    if (Array.isArray(existingManifest.builds)) {
      manifest.builds = existingManifest.builds.filter((b) => b && b.buildDate !== buildDate);
    }
  } catch (e) {
    // Manifest doesn't exist or is invalid, start with empty builds list
  }

  manifest.builds.push({
    buildDate,
    generatedAt: metadata.generatedAt,
    outputRoot: metadata.outputRoot,
    layers: metadata.layers,
  });

  const retainBuilds = Number.parseInt(process.env.GCS_RETAIN_BUILDS || '2', 10);
  const historyLimit = Number.isFinite(retainBuilds) && retainBuilds > 0 ? retainBuilds : 10;
  if (manifest.builds.length > historyLimit) {
    manifest.builds = manifest.builds.slice(-historyLimit);
  }

  await fs.writeFile(MVT_MANIFEST_PATH, `${JSON.stringify(manifest, null, 2)}\n`, 'utf8');
  console.log(`Metadata written: ${path.relative(BASE_DIR, buildMetadataPath)}`);
  console.log(`Manifest written: ${path.relative(BASE_DIR, MVT_MANIFEST_PATH)}`);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
