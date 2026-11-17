# BigStitcher-Spark — Project Notes

## Overview

BigStitcher-Spark is the Apache Spark distributed-processing front end for SPIM / light-sheet multi-view datasets. It wraps the algorithms from **multiview-reconstruction (mvr)** and exposes them as CLI tools that scale across local cores, clusters, or cloud.

See `README.md` for usage. This file contains technical / co-dev notes.

## Co-development with mvr

This project pins to `multiview-reconstruction 10.0.2-SNAPSHOT` on `main` (mvr `master`, since 2026-11-15 for the embeddings as one table per array; the released 10.0.0 before that, 10.0.0-SNAPSHOT of branch `scalespace-pr108` until 2026-11-09) and to `11.0.0-SNAPSHOT` on branch `shear-aniso_xy` (mvr's branch of the same name, 2026-11-15: unequal pixel sizes in x and y; the version tells the branch build apart from mvr `master` in `~/.m2`) and imports ~30+ mvr packages directly. SNAPSHOT is **not** in Maven Central — every mvr change must be installed locally before BigStitcher-Spark sees it:

```bash
cd /path/to/multiview-reconstruction
mvn clean install -DskipTests
```

### Key mvr packages used here
- `process.fusion.blk.*` — `BlkAffineFusion`, `BlkThinPlateSplineFusion` (fusion entry points)
- `process.fusion.intensity.*` — `IntensityCorrection`, `Coefficients`, `ViewPairCoefficientMatchesIO`
- `process.fusion.transformed.*` — `TransformVirtual`
- `process.export.{ExportN5Api, RetryTracker}`
- `process.n5api.N5ApiTools` (+ `MultiResolutionLevelInfo`, `setupBdvDatasetsN5/HDF5/OMEZARR_ResaveRaw`, `setupMultiResolutionPyramid`, `assembleJobs`, `resaveS0Block`, `writeDownsampledBlock`, `writeDownsampledBlock5dOMEZARR`)
- `process.splitting.*` — `SplitOctTree`, `SplitView`, `SplitResult`, `ConsensusSetCriterion`, `CrossViewCorrespondenceCriterion`, `OctTreeSplitCriterion`, `SplitDistributeEvenly`, `SplittingTools`
- `process.interestpointregistration.{global.*, pairwise.constellation.*, TransformationTools}`
- `process.interestpointdetection.{NoiseFloor, InterestPointTools, OverlappingRegions, methods.dog.DoGImgLib2, methods.scalespace.{DoGScaleSpace, ScaleSpaceParameters}}` — detection per block, the overlapping regions and their combine (`--overlappingOnly`), the noise-floor threshold, the cross-block duplicate merge of the scale space
- `process.downsampling.DownsampleTools` (`openAndDownsampleDetailed` + `Opened`, `openDownsampled2`) and `process.validregion.{ValidRegion, BinaryMask, BlockValidity}` — how the detection opens a view and where its pixels may be used (sheared views), the level the fusion opens (prefetch)
- `process.fusion.blk.ShearedViews` + `fiji.spimdata.{shear.*, ViewExtent, imgloaders.shear.*}` — sheared (stage-scanned) views: refusals and warnings of the fusion, the shear of a view setup, the extent of a view, the loader of the canvas
- `fiji.spimdata.masks.{ViewMasks, MaskTools, MaskStore, MaskBox, StoredMask}` + `fiji.plugin.Import_Masks` + `process.fusion.blk.MaskedViews` + `process.validregion.ViewMaskRegion` — per-view masks: the masks of a dataset, what `import-masks` does, which fusion types masks allow, the mask of a view on the pixels of a level (coverage masks)
- `process.fusion.intensity.{IntensityCorrectionPipeline, IntensityThresholds}` — the steps `match-intensities` / `solve-intensities` run (pairs, bleachers, `matchPair`, `solve`) and the record of the matching
- `fiji.plugin.Filter_Detections` + `fiji.spimdata.interestpoints.{InterestPointFilter, VirtualFilteredInterestPoints}` — filtered labels (`filter-interestpoints`, `clear-interestpoints`, `split-images`)
- `fiji.spimdata.{SpimData2, XmlIoSpimData2, imgloaders.AllenOMEZarrLoader, imgloaders.splitting.*, interestpoints.*}`
- `util.URITools` — used everywhere for URI parsing and `instantiateN5Writer`

### Co-dev risks
- mvr API changes ripple here on the **same day**. Recent splitting-API churn in mvr (`SplitOctTree`, `SplitView`, single-dim adaptive splitting, scoring statistics) hits `SplitDatasets.java` and `createSplitView()` directly.
- Tests are integration-style and depend on shared mvr test utilities (`SimulateUtil`, `TestInterestPointDetection`, `TestRegistration`, `TestBoundingBox`) — good for catching breakage automatically.

## Project Structure

```
src/main/java/net/preibisch/bigstitcher/spark/
├── abstractcmdline/                      # Shared CLI base classes
│   ├── AbstractBasic.java                # SpimData2 loading, friendly XML errors
│   ├── AbstractInfrastructure.java       # Spark/threading/maxPartitions, --max*Log knobs
│   ├── AbstractRegistration.java         # Registration-specific args
│   └── AbstractSelectableViews.java      # View-selection args
├── cloud/                                # Cloud test/loader
├── detection/
│   └── LazyBackgroundNormalize.java
├── fusion/
│   ├── GenerateComputeBlockMasks.java
│   ├── OverlappingBlocks.java
│   └── OverlappingViews.java
├── render/                               # headless BigDataViewer rendering (screenshot command)
│   ├── Camera.java                       # planes, viewer transform, screen-z range, MIP step rule (pure maths)
│   ├── HeadlessBdvRenderer.java          # sources/converters, BasicViewerState, MultiResolutionRenderer, MIP target, PNG
│   └── ScreenshotManifest.java           # --json manifest and BDVFlyThrough-style transform files (Gson)
├── util/                                 # Spark/N5/IO helpers
│   ├── DataTypeUtil.java
│   ├── Downsampling.java
│   ├── Import.java
│   ├── N5Util.java
│   ├── RetryTrackerSpark.java
│   ├── SetupIDMapper.java
│   ├── Spark.java
│   ├── SpimData2Util.java
│   └── ViewUtil.java
├── ApplyTransformation.java              # 'Apply Transformations' as a command (rotate/translate/scale/mirror/affine/centerOnView)
├── ClearInterestPoints.java
├── ClearRegistrations.java
├── CreateFusionContainer.java            # Phase 1: container metadata setup
├── DefineDataset.java                    # 'Define Multi-View Dataset' for one image file per view (virtual Bio-Formats loader, filemap2)
├── FilterInterestPoints.java             # filtered labels of interest points (driver-only)
├── ImportMasks.java                      # per-view masks: import, boxes, remove (driver-only, mvr's MaskTools)
├── SparkInterestPointEmbedding.java      # embeddings of interest points (pcmatch's ONNX model in Java), one task per view
├── Filter_Views.java                     # New: filter SpimData2 XML by attributes
├── IntensitySolver.java
├── Solver.java                           # Global optimization
├── SparkDownsample.java
├── SparkFusion.java                      # Phase 2: distributed fusion
├── SparkGeometricDescriptorMatching.java
├── SparkInterestPointDetection.java
├── SparkIntensityMatching.java
├── SparkPairwiseStitching.java
├── Screenshot.java                       # headless BDV screenshots of pairs / overview / single views (driver-only)
├── SparkResaveN5.java
├── SplitDatasets.java                    # Adaptive image splitting
└── TransformPoints.java
```

The `install` script runs `mvn install`, then generates per-command shell wrappers (`fusion`, `resave`, `affine-fusion`, `clear-interestpoints`, …) with the right classpath.

## Core Dependencies

Parent: `pom-scijava` `44.0.0` (matches mvr; provides Java 21 defaults and the managed `imglib2` / `spim_data` base versions, so those are **no longer pinned here** — inherited from the parent to stay in lock-step with mvr).

Currently pinned (top of `pom.xml`):
- `multiview-reconstruction.version` = `10.0.2-SNAPSHOT` (mvr `master` after the release 10.0.0, which has the Zarr interest point store, one `InterestPoint` class with response/sigma/intensity, filtered labels and the scale space; the snapshot adds the embeddings as one table per array, mvr commit a6d3bf9f5 of 2026-11-14; install it locally before building with `mvn install -DskipTests`, which also builds the `tests` jar this project's tests need)
- `imglib2-cache.version` = `1.0.0-beta-20`
- `imglib2-algorithm.version` = `0.18.3` (provides `algorithm.blocks.dfield.PositionFieldFunction`, required by mvr's `SplitImgLoaderThinPlateSplineFusion`)
- `imglib2-realtransform.version` = `4.0.5`
- `bigdataviewer-core.version` = `10.6.11` (plain upstream — the `-bsspark` Java-8 fork was dropped when the project moved to Java 21)
- `bigdataviewer-n5.version` = `1.0.3` (plain upstream — fork dropped)
- `n5.version` = `4.0.1`
- `n5-hdf5.version` = `3.0.0`
- `n5-imglib2.version` = `8.0.0`
- `n5-universe.version` = `3.0.2`
- `n5-zarr.version` = `2.0.1`
- `n5-zstandard.version` = `2.0.0`
- `n5-blosc.version` = `2.0.0`
- `n5-aws-s3` = `5.0.1` (hardcoded in the dependency, not a property)
- Apache **Spark 4.1.2 (Scala 2.13.17)** — requires **Java 17 or 21** (Spark 4 dropped JDK 8/11). Note: mvr 9.0.1 / BigStitcher 3.0.0 artifacts are Java 21 bytecode, so the cluster must run Java 21. Build/run with `JAVA_HOME` on Java 21.
- `jackson-databind` = `2.21.2` (matches Spark 4.1.2; Scala is sensitive to the fasterxml version)
- `netty-all` = `4.2.7.Final` (matches Spark 4.1.2's netty; note Spark 4.1 moved to the netty 4.2.x line)
- BigStitcher 3.0.0 (released)

These imglib2/n5 versions must stay in lock-step with mvr's `pom.xml`. A divergence produces silent `NoSuchMethodError`/`NoClassDefFoundError` at runtime (the parallel-save path in mvr's `XmlIoSpimData2` is particularly prone to swallowing the cause).

### Java 21 / Spark 4 migration notes
- The project moved off Java 8 specifically to drop the `-bsspark` bdv forks (plain upstream `bigdataviewer-core:10.6.11` is Java 11 bytecode, which a Java 8 target can't read). Java 21 ⇒ Spark 4.0 ⇒ Scala 2.13 — there is no Scala-2.12 / Java-21 Spark build.
- **Operational:** the fatjar now runs only on Spark 4.1 (Scala 2.13) clusters/cloud on Java 21; it will not run on a Spark 3.3.2 cluster.
- The generated local-mode wrappers (`install`) include Spark 4's `--add-opens` module flags; without them Java 17/21 throws `InaccessibleObjectException` at startup.

## Two-Phase Container Workflow

1. **CreateFusionContainer** (driver-only, plain Java) — creates the empty output container with all metadata stored as N5/Zarr attributes (sharding flags, shard size, block size, multires info, data type, intensity range, fusion format).
2. **SparkFusion** (distributed) — reads the metadata, builds the grid of compute blocks, and parallelizes via Spark RDD; each worker fuses its blocks.

This split keeps cluster/cloud submissions stateless: the container itself carries the configuration.

## Storage Formats

```java
enum StorageFormat { N5, ZARR, ZARR2, HDF5 }
```

`ZARR` = Zarr v3 (sharding-capable). `ZARR2` = Zarr v2 (no sharding). **Every format check must include both ZARR and ZARR2** wherever the operation is format-agnostic; only sharding-specific code paths exclude ZARR2:

```java
// Format-agnostic
if (storageType == StorageFormat.ZARR || storageType == StorageFormat.ZARR2) ...

// Sharding-only (v3)
if (useSharding && storageType != StorageFormat.ZARR) /* error */
```

## Zarr v3 Sharding

Sharding groups multiple inner chunks (e.g., 32³) into larger shards (e.g., 256³) stored as one file — drastically fewer files for cloud.

### The one rule that matters
**When sharding is enabled, write granularity must equal shard size.** N5 doesn't buffer, so we have to hand it complete shard-sized chunks ourselves.

```java
// Sharding ON
computeBlockSize = shardSize;

// Sharding OFF
computeBlockSize = blockSize * blocksPerJob;   // multiple of inner chunk
```

### `Grid.create(dimensions, computeBlockSize, blockSize)`
`computeBlockSize` is write granularity (can equal shard size). `blockSize` is the inner chunk size (metadata). Returns `List<long[3][n]>`:
- `gridBlock[0]` = pixel offset (world coords)
- `gridBlock[1]` = block size in pixels (cropped at edges)
- `gridBlock[2]` = `gridOffset` in **inner-block** coordinates (the N5 sharding codec maps blocks → shards internally; this is correct, don't change)

### Multi-resolution: shard size is constant across levels
s0, s1, s2, … all use the **same** `computeBlockSize`. Don't scale shardSize with downsampling factors. Lesson learned: passing `blockSize` instead of `shardSize` for s1+ causes data to land at wrong positions inside shards (symptom: top-left quadrant for z<64, bottom-right for z≥64).

### Auto-detect default
`useSharding == null` → on for `ZARR`, off otherwise. Validation prevents enabling sharding for non-ZARR.

### `--blockScale` vs sharding (SparkFusion / SparkResaveN5)
- **SparkFusion**: `--blockScale` is the compute-block multiplier (default `2,2,1`). With sharding ON, `blockScale` is **rejected** — shard size determines compute size. Default is `null` so we can detect explicit user input.
- **SparkResaveN5**: `--blockScale` is dual-purpose:
  - sharding OFF → compute-block multiplier
  - sharding ON → shard-size factor (default `16,16,1`)

### Resave: preloaded compute blocks, existing datasets (2026-11-05)
- Each s0 task hands its compute block to `N5ApiTools.resaveS0Block( ..., preload )` (MVR 2026-11-04): the block is copied into memory
  once, because the virtual Bio-Formats file-list loader caches one plane and `N5Utils.saveBlock` traverses the planes once per N5
  block (streaming re-read every plane hundreds of times). Memory: one compute block per concurrent task (512 MB at 16 bit with the
  defaults 128,128,64 x 16,16,1); the driver prints the exact need. `--no-preloadComputeBlocks` streams.
- Datasets of the views that already exist in the container (a second run, an interrupted one) stop the run with a message naming
  them before anything is written; `--overwriteExistingDatasets` deletes only those views' groups (`N5ApiTools.existsBDVView` /
  `removeBDVView`), a dry run says what it would delete. Test `TestSparkResaveLocal` (local Spark on the simulated beads).
- **picocli negatable options (4.7.7, measured 2026-11-05):** `--no-X` sets the field to its *default*, `--X` to the opposite. A
  `boolean` that defaults to true must therefore be declared as `names = "--no-X"`, `negatable = true` (then `--no-X` = false,
  `--X` = true, as `--no-preloadComputeBlocks`); declared as `--X` with default true, `--no-X` does nothing and `--X` turns it
  off. A `Boolean` field left null (not given) is fine either way: `--X` = true, `--no-X` = false (`--finestLevel`).

### Resave memory per Spark task scales with the shard volume (2026-11-09)

Measured on the Shroff Optic lobe stacks (three Bio-Formats TIFFs of 5724 x 2498 x 201, 4706 x 2341 x 201 and
2048 x 2048 x 121 uint16, `define-dataset` project, Zarr v3): with the default `--blockScale 16,16,1` (shards of
2048 x 2048 x 64 = 512 MB uncompressed) and `local[4]` the s0 pass needed more than 8 GB of heap and the first
downsampling level more than 16 GB (`AbstractDownsample.getSourceBuffer` allocates the 2 x 2 x 1 source region of a
whole shard, i.e. four shard volumes, per task; OOM in `MemoryStore.putIterator` because the RDD is cached). With
`--blockScale 8,8,1` (1024 x 1024 x 64 shards, 128 MB) the same resave ran with 8 GB and 4 tasks: s0 116 s, the five
pyramid levels 20 s, 3.2 GB of Zarr (1.3 / 1.4 / 0.55 GB per view). Rule of thumb: about five shard volumes of heap per
concurrent task for the downsampling levels, plus Bio-Formats plane buffers for s0.

## Container Metadata (root attributes under `Bigstitcher-Spark/`)

`StorageType`, `DataType`, `UseSharding`, `ShardSize`, `ShardSizeFactor`, `MultiResolutionInfos`, `BlockSize`, `Compression`, `MinIntensity`, `MaxIntensity`, `NumChannels`, `NumTimepoints`, `FusionFormat`.

## CLI Class Hierarchy

`AbstractBasic` (SpimData2 loading, friendly XML errors)
  → `AbstractInfrastructure` (Spark / threads / `--maxPartitions`, shared `--max*Log` knobs, transformation summary)
    → `AbstractRegistration` (registration-specific knobs)
  → `AbstractSelectableViews` (view-selection knobs)

When adding a new CLI flag, decide which level it belongs at — flags shared across multiple commands belong in `AbstractInfrastructure`, registration-only flags in `AbstractRegistration`.

## Sheared (stage-scanned) stacks (2026-11-17)

mvr 11.0.0-SNAPSHOT (branch `shear-aniso_xy`, design in mvr's `shearing-masks-design.md`, section 12.1 lists this project's part)
loads sheared stacks through a wrapping loader (`imgloaders.shear.ShearViewerImgLoader`): the container holds the RAW stacks, the
image of a view is the "canvas" (every plane shifted by whole pixels, zero padded), the nominal shear and the raw size are a view
setup attribute (`spimdata.shear.Shear`, read with `Shear.of( setup )`), the leftover shear is in the "calibration" entry
(`ViewCalibration`), and a view's extent for planning is its footprint, never the canvas box (`spimdata.ViewExtent`).

- **`resave` takes the shear** (`SparkResaveN5`): `--shearX` / `--shearY` (raw pixels per plane) and `--planeSpacing` (new z voxel
  size) are repeatable `List<String>` options without a picocli `split`, each value `<view setups>=<value>` with ids and ranges
  (`0-3,8=13.52`; just a value = all view setups; several values may also be joined by `;`), plus `--dropExistingContent`. This is
  what mvr's `ActionToSparkCli` renders for a GUI resave with a shear; parsed by `ShearResave.parsePerSetup` (`SparkResaveN5.perSetup`,
  which also refuses a view setup that is not resaved; mvr ignores those). Everything is checked before the container is
  touched: `ShearResave.validate`, `newShears`, `existingContent` (refused without `--dropExistingContent`), and the levels
  (`ShearPyramid.proposeMipmaps` without `-ds`, `ShearPyramid.check` on a given `-ds`, refused with its message).
  With sheared view setups (new ones, or a dataset that is sheared already) the dataset that is written is what mvr's
  `Resave_N5Api.resaveN5` makes, from the same public code: `SpimData2Tools.reduceSpimData2` of the resaved views,
  `ShearResave.shearedDataset` for new shears (shear attribute, canvas size, plane spacing, calibration rebuilt, content of those
  views dropped), the base loader wrapped in a `ShearViewerImgLoader`, the base path of the output XML, and the same `resave`
  record in the action history (`Resave_N5Api.recordShear`; the only case in which `resave` records anything). The images are
  written by the unchanged tasks: `N5ApiTools.assembleDimensions` and `resaveS0Block` take raw sizes and the loader below the
  wrapper, so a second resave of a sheared dataset writes raw stacks again and keeps wrapper and attribute.
  Without sheared view setups the command is what it was (the loaded dataset with the new loader, nothing reduced or recorded).
  Two details: with sheared view setups the N5 loader is created from a `File` as in mvr (the XML then says `name.n5/`, with a URI
  `name.n5`), and `AllenOMEZarrLoader` now gets `storageFormat` instead of a hard-coded `ZARR` (found on the way: `resave -s ZARR2`
  threw at the very end, after writing all images, because a v3 reader was opened on the v2 container, and wrote no XML).
  mvr has no public helper that creates the base loader for a container (inline in `resaveN5`), and `Resave_N5Api.readsFrom`
  (refuses to delete the container the views are read from) is package-private: `--overwriteExistingDatasets` into the input
  container is not guarded here.
  Tests `TestSparkResaveShear` (fixture `ShearTestData`: small raw N5 datasets, as mvr's non-public `TestShearResave` fixture):
  the XML without its action history is text-identical to mvr's and every pixel of every level of raw stacks and canvases equal,
  for N5, OME-Zarr v3 and v2, with the arguments rendered by `ActionToSparkCli` from mvr's record; second resave; refusals.
- **Shaded jars** merge `META-INF/json/mpicbg.spim.data.generic.base.ViewSetupAttributeIo` (an `AppendingTransformer` next to the
  one for `ImgLoaderIo`): spim_data's jar lists channel/angle/illumination/tile there, mvr's jar the shear; with first-wins one copy
  is lost (`Shear.checkAttributeRegistry` repairs a missing shear entry and refuses missing spim_data entries). Verified with
  `mvn -DskipTests package -Pfatjar`: 5 entries in the merged file, and `java -cp <cluster jar> ...ClearRegistrations --dryRun`
  read a sheared XML. The `install` shims use the plain class path (every jar keeps its own index), nothing to do there.
- **`split-images`** refuses a dataset with a sheared view setup before anything is computed ("Splitting sheared views is not
  supported yet"); with it `fusion -fm THIN_PLATE_SPLINE` is not available for sheared data.
- **Extent instead of image box** (`ViewUtil.getExtent`): `ViewUtil.getTransformedBoundingBox` (box around the extent) and
  `ViewUtil.extentOverlaps` (for a sheared view the exact `ParallelepipedOverlap.intersects` of footprint and block; the box
  around a footprint is the canvas box again when the registration is axis-aligned, so the box alone tells nothing) decide the
  views of a fusion block in `OverlappingViews`; `GenerateComputeBlockMasks`; the solver's map-back
  (`TransformationTools.computeMapBackModel( ViewExtent, ... )`); `Screenshot.registeredBox` (was already mvr's extent box, the
  fallback for a view setup without a size too now) and `HeadlessBdvRenderer.estimateDisplayRange` (samples of a sheared view only
  inside its extent; the padding gave a lower percentile of 0); `ApplyTransformation.transformedCenter`. Through mvr without a
  change here: pair selection (`SimpleBoundingBoxOverlap`, exact), weak links, the fused bounding box. For ordinary views every
  one of these computes what it did. The prefetch, the detection and the fusion's refusals came with the second package (below);
  `SparkFusion`'s split/TPS code still takes the sizes of the view setups (the canvas), which never meets a sheared view because
  the thin-plate-spline fusion refuses them.
- **`detect-interestpoints` on the valid region** (second package, 2026-11-17; design 8 and 12.1). The driver's own copy of
  `openAndDownsample` is gone: `SparkInterestPointDetection.openAndDownsample` checks for a missing (setup) image loader (the
  one thing the copy did that mvr's method does not: a message instead of a NullPointerException) and returns mvr's
  `DownsampleTools.openAndDownsampleDetailed` (`Opened`: image, mipmap transform, the level that was read, the halvings on the
  fly), so the level choice and the skew limit (`defaultMaxDetectionSkew` 20 degrees: a level of a sheared view that is skewed
  more is replaced by the next finer one, halved on the fly) are the library's. Every task builds `ValidRegion.of( vd, opened )`
  and hands `ValidRegion.detectionMask( valid )` to `DoGImgLib2.computeDoG` / `DoGScaleSpace.computeDoGScaleSpace`, as mvr's
  `DoG` / `ScaleSpace` do: null for an ordinary view (the code path without a mask: the 22 option sets of the before/after dump,
  6,228 points, are bit-identical, and `testOrdinaryViewsAreDetectedWithoutMask` pins it), the footprint of the raw stack for a
  sheared one (masked blur, no peak next to the padding, intensities from valid pixels). The intensity range is always the
  user's (`-i0` / `-i1` are required), so nothing is computed per view. `--noiseFactor`: `NoiseFloor.estimate( image, valid, ... )`
  with the defaults, i.e. the floor inside the valid region (the same number as mvr's `NoiseFloor.estimate` for views).
  **Planning on the driver without opening images:** a metadata task returns an `OpenedView` (interval, level, level factors, level
  size, halvings: `Opened` without the image), from which the driver rebuilds the valid region (`OpenedView.validRegion( setup )`:
  `ValidRegion.of` with a constant image of that interval, since mvr has no `ValidRegion.of` without an opened image). Grid
  blocks with `valid.validity( block ) == ALL_INVALID` get no task (logged per region and in the "Total number of jobs" line;
  exact: a peak needs a valid pixel, in every octave); `regionSize( valid, region )` counts the valid pixels of a region (through
  `valid.cover( 16 )` and `BinaryMask.tiles`, only tiles the border crosses are read; mvr has no count) and is what
  `--maxSpotsPerOverlap` shares `--maxSpots` by (sent to the per-view task with the region, `ViewUtil.size` for ordinary views).
  `--overlappingOnly`: the regions are mvr's `OverlappingRegions.intersection`, for a sheared view the box around the partner's
  footprint in its canvas (for neighbours along the sheared axis from the partner's first column to the end of the canvas);
  every block of that box with a valid pixel is detected, so the points cover the part of the view's own footprint inside the
  box, which is more than the true overlap. `--medianFilter` is refused when a selected view is sheared (design 8.2 "to define":
  the median would be taken over padding). Parameter strings and action history are unchanged. mvr logs the skew-limit
  decision in every `openAndDownsampleDetailed` call, i.e. once per block task here. Measured (`TestSparkShearDetection`: two
  sheared tiles of beads, shear 3.3 px/plane, canvas 165 px of which 58% data, and an ordinary tile): DoG in one block per view =
  the points of mvr's `DoG` driver (79 / 80 points, positions within 6e-6 px, the float of the store; response, sigma and
  intensity identical); DoG in 32x32x8 blocks: 73 / 64 points, all of them points of the driver, the missing ones on the faces
  between blocks (as for ordinary views: `findPeaks` skips the outermost pixel of a block); scale space in 64x64x8 blocks = the
  84 points of mvr's `ScaleSpace` driver; 8 of 36 (1 of 9) blocks per view dropped; the pooled noise floor equals mvr's to the
  last bit; `-dsxy 2` reads level (2,2,1) with its own integer shear and gives the driver's points; a skewed level (4,4,1) is
  replaced by (2,2,1) halved on the fly.
- **Prefetch** (`ViewUtil.findOverlappingBlocks`, used by `detect-interestpoints --prefetch` and `fusion --prefetch`). For a sheared
  view the image of a level is the canvas, a cell image of the wrapping loader (cells 256x256x1) whose cells are copied from the
  raw level below it (a cell of padding reads nothing). The prefetch now asks for the cells of the RAW image of the level
  (`ShearViewerSetupImgLoader.getUnderlyingSetupImgLoader().getImage( tp, getUnderlyingLevel( level ) )`, the base container's
  blocks, which share the base loader's cache with the canvas loader): a raw cell is needed if one of its planes, shifted by
  `ShearGeometry.Level.planeOffset`, reaches the block (`shearedCellOverlaps`: the box around all planes first, then plane by
  plane; a cell of k planes is `|n| (k - 1)` wider in the canvas than its data). Nothing is requested for padding. The level: the
  detection passes `Opened.level` (new parameter `level`; before, the level was guessed from the inverse mipmap transform) and
  expands by the halo in pixels of that level (`prefetchExpansion`: with halvings `(halo + 1) << halvings`, before it under-fetched
  when the image was halved on the fly); the fusion (`level < 0`) asks mvr's `DownsampleTools.openDownsampled2`, the method
  `BlkAffineFusion` opens views with, instead of `ImgAndMipmapTransform`'s own copy of that logic, which looked at the whole level
  transform (wrong for the sheared level transforms) and in float (for ordinary views it prefetched level 1 where the fusion
  reads level 0 at a scale of exactly 0.51: 21 of the 480 cases of a before/after dump, the other 459 are identical). `PrefetchPixel.image()` / `position()`
  are for tests.
- **`fusion` of sheared views** (second package). mvr's `BlkAffineFusion` does the work per block (valid raw box, `ShearedViews`);
  here: `-f DEEPEST_INSIDE_WINS` (the enum constant of `FusionType`, documented in the option text), and
  `SparkFusion.shearedViewsCheck` on the driver before the Spark context exists: `ShearedViews.refusal( type )` (content-based
  types: printed, nothing computed), `ShearedViews.warnOnce( closestPixelWinsWarning )`, after `ShearedViews.resetWarnings()`: once per
  run on the driver, and since `warnOnce` is per JVM the blocks of a local run stay silent (on a cluster every executor logs
  it once in its own log). Intensity coefficients (`--intensityN5Path`) of sheared views are applied by mvr's fusion (over the
  raw stack, since its commit a28a74952 of 2026-11-17), nothing is said about them here. `-fm THIN_PLATE_SPLINE` with a sheared
  view setup (also of the dataset a split dataset was made from): `shearedViewsRefuseThinPlateSpline`, before the "not a split
  dataset" message. Planning sites: the block grid and the pyramid come from the container's bounding box (mvr's maximal
  bounding box = extents); `OverlappingViews` and `GenerateComputeBlockMasks` use the extent; `OverlappingBlocks` the extent box
  and then the raw cells; 2D is decided inside mvr (`BlkAffineFusion.is2d`, the number of planes, the same for canvas and raw
  stack); the split/TPS code (`getViewSetup().getSize()` of underlying views, `checkDfieldSourceCompatibility`) the canvas, never
  reached for sheared data. Measured (`TestSparkShearFusion`: two sheared tiles, the second brighter by 400, FLOAT32, 16 blocks):
  AVG, LOWEST_VIEWID_WINS, DEEPEST_INSIDE_WINS, CLOSEST_PIXEL_WINS: 0 of 958,160 pixels differ from `BlkAffineFusion` on the whole
  bounding box (bitwise), no pixel between 0 and the ground truth's minimum (= no interpolated padding), four different volumes.
  The AVG run gets coefficients (x 2) and is compared with mvr's fusion with the same coefficients; that it equals the fusion
  without coefficients exactly when the library has the warning is asserted too.
- **Other commands** (second package). One helper for "not yet": `ViewUtil.shearedViewsNotSupported( data, views, what, why )`
  (message or null; to enable a command remove its call): `stitching` (BigStitcher's phase correlation, design 12.2),
  `detect-interestpoints --medianFilter` (until the third package also `match-intensities` and `solve-intensities`). Checked and fine without a change: `create-fusion-container`
  (bounding box and anisotropy from mvr), `match-interestpoints` (pairs and the overlap filter of the points in mvr, by extent),
  `filter-interestpoints`, `clear-interestpoints` (points only), `filter-views` (keeps the view setups with their shear and the
  loader; test), `define-dataset` (new datasets are never sheared), `downsample` and `overlay-landmarks` (fused volumes),
  `embed-interestpoints` (the Spark side has no sizes or pixels; whether cubes at the slanted faces see padding is mvr's
  `PatchExtractor`). `transform-points` takes points in the pixels of the view as loaded, the canvas, and says so for a sheared view.
  (`match-intensities` / `solve-intensities` no longer refuse sheared views, and the crash of `match-intensities` without an
  overlapping pair is fixed: third package, "Per-view masks" below.)
- **Block size for sheared views**: a block of k planes covers `|n| (k - 1)` more of the canvas than the raw stack is wide, so
  with the default 512,512,128 few blocks are pure padding (worked out for View_A's geometry, 13.5 px/plane, not run: about a
  quarter of the blocks dropped, of a canvas that is 58% padding); flat blocks (512,512,16) drop about half. The padding inside
  a kept block costs little: mvr's lazy Gaussians skip cells without a valid pixel.
- **Test time**: `TestSparkShearDetection` about 30 s (9 Spark runs), `TestSparkShearFusion` about 5 s within the suite (17 s on
  its own); a Spark command of a test costs 1 to 5 s of context start, the scale space on the 165x64x24 canvas 4 s per view. The
  suite takes about 3 min 40 s (77 tests; 2 min before the two packages on sheared views).
- **`fusion --coverageMasks` / `--coverageMaskOffset`** are the former `--masks` / `--maskOffset` (no alias: "masks" is kept for
  per-view input masks) and paint the extent of the views, since the third package where the mask of a view is valid.
- **`apply-transformation`** refuses a transform that mirrors (`mirrors()`: negative determinant, so `--mirror`, but also such a
  `--scale` or `--affine`) together with `--applyFirst` when a selected view is sheared: at the pixel end of the list it would
  mirror the leftover shear as well. **`clear-registrations`** needed no change for the calibration with the leftover (it never
  looked into the matrices); it prints mvr's `ViewCalibration.leftoverWarning` when the first applied transformation of a
  sheared view is removed. Tests `TestShearedViews` (a sheared and an ordinary view, the canvas more than two thirds padding).
- **The installed mvr snapshot can be older than mvr's working tree** (other work lands there in parallel): on 2026-11-17 the
  jar in `~/.m2` was of commit f17e4424e while the tree already had `LazyFusionTools.viewExtent` / `boxCorners` of the next
  commits. Check an mvr method against the installed jar (`javap -cp ~/.m2/.../multiview-reconstruction-11.0.0-SNAPSHOT.jar`)
  or `git show <installed commit>:<file>` before using it. To try this project on a newer mvr WITHOUT installing it (second
  package: the jar was of dc42e84df, mvr's head went on to a28a74952, which removed a constant used here): `git archive HEAD |
  tar -x` of mvr into a folder under `target/`, `mvn -o -q -DskipTests test-compile` there, and run the test classes with the
  JUnit platform launcher (`~/.m2/.../junit-platform-launcher`) on a class path that has that copy's `target/classes` and
  `target/test-classes` before this project's classes and its dependencies (`mvn dependency:build-classpath`). All 77 tests
  passed that way on a28a74952 as well.

## Per-view masks, intensities of sheared views (third package, 2026-11-17)

mvr 11.0.0-SNAPSHOT of commit 403c00289 has per-view masks (design 7.3, 9.1, 16.6 of mvr's `shearing-masks-design.md`:
`SpimData2.getViewMasks()`, never null; box sets in the XML section `<ViewMasks>`, stored masks in `masks.zarr` next to the XML;
`ValidRegion.of( vd, opened, masks )`; `BlkAffineFusion.init( ..., ViewMasks, ... )`; `MaskedViews`) and intensity matching for
sheared views (its commit a28a74952). This project's part (design 12.1):

- **How tasks find the masks.** Nothing is passed. Every task loads the dataset from its XML (`Spark.getSparkJobSpimData2`), the
  XML has the definitions and assignments, and `XmlIoSpimData2` sets the location of the stored masks to the directory of the XML
  (`ViewMasks.getLocation()`; `MaskStore.get( dir )` is one instance per JVM and directory and keeps opened masks). So a mask
  has to be saved with the XML before a Spark command runs (`import-masks` saves), and `masks.zarr` must be readable where the XML
  is, also from the executors. Cloud URIs go through `URITools.getKeyValueAccess` in mvr; not tried (mvr says the same). One gap in
  mvr: `URITools.saveSpimData` for `s3://` / `gs://` does not set the base path to the new XML's directory, so saving an XML to
  another cloud directory does not copy the stored masks (for files it does, `MaskTools.save`).
  `ViewUtil.missingMaskData( data, views )` (only metadata is read) is asked once on the driver by `fusion`,
  `detect-interestpoints` and `match-intensities` before anything is computed: a mask whose data is gone would otherwise fail in
  every task (and the fusion's retry loop would end in `System.exit( 1 )`). mvr's `MaskStore` looks whether an opened mask still
  exists at most every `existenceCheckMillis` (2 s), so tests that delete a `masks.zarr` set it to 0.
- **`fusion`**: `BlkAffineFusion.init( ..., dataLocal.getViewMasks(), ... )` instead of `initWithIntensityCoefficients` (the same
  result without masks, bit for bit). **Default or asked for:** the field `fusionType` is `null` until picocli sets it
  (`-f`), `call()` remembers `fusionTypeRequested = fusionType != null` and then puts `defaultFusionType` (`AVG_BLEND`) in (the
  pattern of `blockScaleString`). `maskedViewsFusionType( data, views, type, requested )` on the driver, after the views are
  known and before the Spark context: no fused view has a mask = the type as it is; `MaskedViews.refusal( type )` null = the type;
  otherwise requested = the refusal is printed and nothing is computed, default = `MaskedViews.fallback` (AVG) with
  `MaskedViews.fallbackMessage`. **One type per run** (design: not stated): the views of all volumes of the run decide, so a
  channel without masks is averaged too when another channel of the same run has masks; fuse it on its own (`-c` / `-t`) to
  blend it. Not asked in `--coverageMasks` mode. `-fm THIN_PLATE_SPLINE`: `SplitImgLoaderThinPlateSplineFusion` takes no
  masks, so `maskedViewsRefuseThinPlateSpline( data )` refuses a dataset in which any view has a mask, before the "please split
  the dataset" message (splitting refuses masks as well). Views per block (`OverlappingViews`) and prefetch still go by the
  extent: a block that only masked pixels of a view reach opens the view and fuses nothing from it.
  Measured (`TestSparkMaskedFusion`: two tiles of 64x40x16 with 20 px of overlap, masked pixels hold 60000, 8 blocks): AVG,
  LOWEST_VIEWID_WINS, CLOSEST_PIXEL_WINS, DEEPEST_INSIDE_WINS, for boxes and for stored masks (one at a downsampling of (2,2,1)):
  0 of 69,120 pixels differ from `BlkAffineFusion` with the masks on the whole bounding box (bitwise), maximum 1099 (the same
  fusion without masks: 60000, 10,000 to 16,000 pixels differ). Sheared views with masks (`TestImportMasks`: the two tiles after
  `resave --shearX 2`, stored masks, a box and a world box): 0 of 88,320 pixels differ, 20,985 from the fusion without masks.
- **`fusion --coverageMasks`** (`GenerateComputeBlockMasks.ViewMask`): a view with a mask covers a pixel where its extent does
  (as before) and all pixels of the view that the n-linear interpolation at that position reads are valid: the 2 x 2 x 2 cell from
  `floor( position )` on, beyond the image the border pixel (the rule of mvr's `TransformedMask`, which is package-private; the
  mask is `ViewMaskRegion.onLevel` at full resolution, for a sheared view on the canvas, read once per block and view for the
  bounding box of the block in the view, unless `validity()` says all or nothing). Positions are computed in double here and in
  float steps by the fusion, so on positions within rounding of a pixel the two can differ. Measured: equal to the definition for
  every pixel, and every pixel with fused data is covered; the converse does not hold on the last pixel layer of a view (x, y or
  z = size - 1), where the coverage (extent) is set and mvr's fusion has no data, with or without masks (6,525 of 69,120 pixels
  without masks in the fixture; nothing new).
- **`detect-interestpoints`**: `ValidRegion.of( vd, opened, data.getViewMasks() )` in the block tasks and in the noise-floor
  tasks, and on the driver `OpenedView.validRegion( setup, masks, view )` (the one-argument version is the footprint only), so
  everything that was built for footprints holds for masks: masked blur and no peak next to an invalid pixel (in mvr), blocks
  with `ALL_INVALID` get no task, `regionSize` counts valid pixels (`--maxSpotsPerOverlap`). The driver reads stored masks for
  that (what the blocks need). The log lines keep their text for sheared views without masks (tests pin them) and say "outside
  the valid regions of N view(s), M of them with a mask" otherwise. `--medianFilter` is refused for views with masks (design:
  not stated; the median would be taken over masked pixels, as over padding for sheared views). Masks are not recorded in the
  parameters string of a label (mvr's decision). Measured (`TestSparkMaskedDetection`, two tiles of beads, masks as boxes and
  as stored masks, the second tile with a box that excludes two of its eight blocks): DoG in one block per view = the points of
  mvr's `DoG` driver with `masks` (13 / 19 and 14 / 23 points; positions within 1e-4, the float of the store; response, sigma
  and intensity identical); DoG in 32x32x8 blocks: all points are points of the driver, 3 / 0 lost at faces between blocks;
  scale space in 64x64x8 blocks = the points of mvr's `ScaleSpace` driver (14 / 23); no point on or next to a masked pixel
  while the driver without masks has 4 to 7 points on masked pixels per view; 2 of 16 blocks dropped; the pooled noise floor
  equals mvr's `NoiseFloor.estimate( ..., masks, ... )` to the last bit; a view without a mask has the same points before and
  after the dataset got masks, bit for bit (28 points).
- **`import-masks`** (`ImportMasks`, driver-only; shims, `BigStitcherSpark.COMMANDS`, `install`, `install-release`, `.gitignore`,
  `TestBigStitcherSpark`). Options: the view selection of `AbstractSelectableViews`; `-m/--mask <path or pattern>` with
  `--assign ALL|PER_CHANNEL|PER_VIEW` (default: by the placeholders of the path, `ImportMasks.assignment`; checked with mvr's
  `Import_Masks.checkPath`), `--maskPlane AUTO|XYZ|XY|XZ|YZ`, `--maskDownsampling x,y,z`; `--addBox` / `--subtractBox`
  (`minX,minY,minZ,maxX,maxY,maxZ`, `-inf` / `inf` / `*` = open; pixels of the stored image of each view), `--addWorldBox` /
  `--subtractWorldBox` (six values, or the name of a bounding box of the project; `MaskTools.addWorldBox` freezes it with each
  view's registration), all four repeatable; `--remove`, `--removeBoxes`; `--dryRun`. Order in one call: remove, import, boxes;
  nothing given = list (`MaskTools.describe`). It calls `MaskTools.importMasks` / `addBox` / `addWorldBox` / `removeMasks` /
  `removeBoxes` and saves the XML over the input (no `-xo`). Decisions the design did not state: a failed import throws
  (non-zero exit) and leaves the XML as it was, but masks of a pattern that were copied before the failing one stay in
  `masks.zarr`, unused (mvr never deletes implicitly); `--dryRun` resolves the pattern per view and copies nothing; a split
  dataset is refused for adding masks (masks on split views are "to define"; `--remove` is allowed); no action history record
  (mvr has none for masks). The copy runs on the driver (`MaskStore.write`), it is not distributed.
  `TestImportMasks`: after one mask for all / per channel at (2,2,1) / per view from groups of one container / a 2D XZ mask, the
  dataset equals the one mvr's own import makes of a twin dataset: definitions, assignments, the `<ViewMasks>` text of the XML,
  the names and levels in `masks.zarr`, and the valid pixels of every view (`ViewMaskRegion.onLevel`); boxes equal mvr's
  definition; a world box stays on its pixels when the view is moved with `apply-transformation`; on a sheared dataset a box
  in the pixels of a view is a box of its raw stack and a world box is slanted in it (checked on the canvas pixel by pixel).
  Seen in mvr: `MaskTools.importMask` with a container URI that ends in `/` (`Path.toUri()` of an existing directory) names the
  mask `mask` instead of after the container (`MaskTools.defaultName`); `importMasks` (strings) does not.
- **Dataset copies.** `filter-views` builds its dataset by hand (`Filter_Views.buildFiltered`, not `reduceSpimData2`) and dropped
  the masks: it now sets `src.getViewMasks().copy()` with `retain( kept views )`, as `reduceSpimData2` does. (It still drops the
  action history and the display settings, as before; not part of this.) With `-xo` in another directory the save copies the
  stored masks the kept views use (`MaskTools.save`, because `URITools.saveSpimData` moves the base path): tested, also that the
  copy is read after the original `masks.zarr` is deleted. `resave`: carries masks in all three paths (dataset as loaded,
  `reduceSpimData2`, `ShearResave.shearedDataset`), copies `masks.zarr` when the XML goes elsewhere, and after a resave with a
  new shear the valid region of the canvas is the mask of the raw stack re-indexed (tested pixel by pixel); no code change.
  `split-images`: `SplittingTools.refusal( data )` next to the refusal for sheared views. `define-dataset`: `new SpimData2` has
  an empty `ViewMasks`, nothing to do. Every command that loads and saves the XML keeps the section.
- **`match-intensities` / `solve-intensities`** no longer refuse sheared views and run the steps of mvr's
  `IntensityCorrectionPipeline` (which is written for it) instead of calling `IntensityCorrection` and looping themselves:
  `bounds` + `footprints` + `overlappingPairs( views, bounds, footprints )` (exact pairs) and `bleachers` on the driver, one task
  per pair with `matchPair( dataLocal, a, b, null, bleachers, p )`, `IntensityThresholds.writeDone( uri, p.toString() )` at the
  end (`matching-done.txt`), and `IntensityCorrectionPipeline.solve( matches, null, null, p )` in the solver, with the bleach
  factor and rule parsed from that record (`Parameters.bleachFactor( text )` / `maskedBleaching( text )`), which the pipeline's
  solve stores with the coefficients (`Coefficients.withBleachFactor / withMaskedBleaching`; attributes `bleachFactor`,
  `maskedBleaching` of the datasets) and `fusion --intensityN5Path` reads back through `IntensityCorrection.readCoefficients`
  (mvr's fusion then counts with `Bleaching.of`, among the views of the block). New options: `--bleachFactor` (this branch had
  no bleaching at all, and the rule is meaningless without a factor) and `--maskedBleaching`. `parameters()` of both commands
  build the pipeline's `Parameters`; **unchanged for existing datasets**: the matching fits a plain affine model
  (`TransformationModel.AFFINE`, both regularizations `NONE`, which is `new AffineModel1D()` of the calls it made before), the
  solve uses the pipeline's default (affine regularized by translation and identity at 0.01 = the earlier
  `regularizedAffineModel1D( 0.01, 0.01 )`), fixed threshold. Because the two models differ, the reference of the tests is the
  pipeline's steps with these two parameter sets, not `IntensityCorrectionPipeline.compute` (one model for both). Not added:
  per-view thresholds (LI / OTSU, `thresholds.txt`, `--minSignal`, `--backgroundWeight`), `MEDIAN`, model options; the branch
  `origin/zarrv3-intensity-updates` has them on the same pipeline calls (and makes a missing `matching-done.txt` an error;
  here matches without it are solved without a bleach factor, with a note). No pair: the pairs are computed before the Spark
  context is created, an empty list prints a message, writes the record and returns (it failed in `sc.parallelize( .., 0 )`
  and left the context open); `sc.close()` is in a `finally`. `p.validate()` runs on the driver. Masks: the tasks hand the
  dataset they loaded to mvr, which takes the masks from it; in mvr 403c00289 the matching does not look at masks yet (being
  added there), so until then `--maskedBleaching` changes nothing numerically and masked pixels are matched.
  Measured (`TestSparkIntensity`, two sheared tiles, 36 px of overlap, the second with a gain of 1.3, 2x2x1 coefficients at
  render scale 0.5): the match files are text-identical to those the pipeline's `matchPair` gives (HISTOGRAM, also with
  `--bleachFactor 0.1` with and without `--maskedBleaching`; RANSAC: identical in this test as well, though its samples come from
  one random generator of the JVM); coefficients within 3e-10 of the pipeline's solve, which is the solver's own run-to-run
  noise (tests allow 1e-6); the fusion with the stored coefficients (bleach factor 0.1) differs in 0 of 958,160 pixels from
  mvr's fusion with them and in 114,840 from the same coefficients without the factor; ordinary views: matches identical to
  `IntensityCorrection.matchHistograms` as called before, coefficients within 4e-11 of `IntensityCorrection.solve`.
  Not accessible in mvr (only tests needed it): the type of `ViewPairCoefficientMatches.coefficientMatches()`,
  `IntensityMatcher.CoefficientMatch`, is a public class nested in the package-private `IntensityMatcher`, so its getters cannot
  be called from outside the package (the tests compare the text files of `ViewPairCoefficientMatchesIO`); `Coefficients` has
  no public access to its values (the tests read the datasets).
- **Other commands and masks.** `stitching` (still refuses sheared views) and `embed-interestpoints` print
  `ViewUtil.masksNotUsed`: BigStitcher's phase correlation and mvr's `PatchExtractor` (which knows the footprint of a sheared
  view, `Pyramid.of` takes no masks) use all pixels. `screenshot` shows the views as BigDataViewer does and estimates `--auto`
  ranges from all pixels inside the extent, masked ones included (no warning). `match-interestpoints`, `solver`,
  `filter-interestpoints`, `clear-interestpoints`, `transform-points` work on points, `downsample` and `overlay-landmarks` on
  fused volumes, `create-fusion-container` on extents (a masked border does not shrink the bounding box), `clear-registrations`
  and `apply-transformation` on registrations (a world box is frozen, it stays on the data): nothing to do.
- **Tests**: `MaskTestData` (two tiles on mvr's `MaskTestTools.dataset`, masks as boxes or stored, poisoned pixels, beads),
  `TestSparkMaskedFusion` (4 s within the suite), `TestSparkMaskedDetection` (9 s), `TestImportMasks` (12 s),
  `TestSparkIntensity` (10 s): 14 tests, the suite has 91. Two existing expectations changed, both by intent:
  `TestShearedViews.stitchingRefusesShearedViews` lost its two intensity refusals, `TestBigStitcherSpark` counts 22 commands.

## Recent Themes (November 2026): dataset definition and transformations from the command line

- `nonrigid-fusion` (`SparkNonRigidFusion`) was removed on 2026-11-17 without a replacement command, because mvr removes
  the old non-rigid fusion it was built on (`NonRigidTools`). The non-rigid route is `fusion -fm THIN_PLATE_SPLINE` on a
  split dataset (`split-images`). Removed with it, since nothing else used them: `util.BDVSparkInstantiateViewSetup`,
  `N5Util.saveNonEmptyBlock` (mvr's `N5ApiTools.saveNonEmptyBlock` is the same) and `Import.validateInputParameters(
  DataTypeFusion, min, max )`. `.gitignore` keeps `/nonrigid-fusion` for the shims of earlier installs, as `/affine-fusion`.
- `screenshot` (`Screenshot` + `render/`, driver-only, 2026-11-08; Stephan's hand-off for the judge-alignment skill): renders
  what BDV shows for the selected views under their current registrations into PNGs with no window (`java.awt.headless` set
  in `main()`/`call()`). Recipe: `WrapBasicImgLoader.wrapImgLoaderIfNecessary` (non-BDV loaders such as the simulated one),
  `BigDataViewer.initSetups` (one `SourceAndConverter` + `RealARGBColorConverterSetup` per setup, i-th = `getViewSetupsOrdered().get(i)`),
  a `BasicViewerState` (`setNumTimepoints` before `setCurrentTimepoint(index)`, FUSED, NLINEAR), `MultiResolutionRenderer(target,
  () -> {}, {1}, 0, threads, null, false, CacheControl.Dummy)` with `requestRepaint(); paint(state)` per frame (non-volatile =
  complete frame); a MIP steps the viewer transform along screen z and keeps the per-channel max (as `RecordMaxProjectionDialog`).
  Colours need alpha 255; PNGs are written opaque (`TYPE_INT_RGB`, no-data = black). Camera: right-handed plane rotations (xy, xz:
  screen z = -y, yz: screen z = +x), box fitted with a margin and a magnification cap (`--maxScale` 4: a thin overlap strip is
  drawn into a small image, not blown up to 1024 x 4096 with 257 frames of 4 Mpx, which made ds1 take 5 min instead of 26 s),
  MIP step = max(one voxel of the shown views along the viewing axis (`Camera.voxelExtentAlongScreenZ`, ds1's z voxel is 3.2
  global px), 1 screen px, depth/256). `--auto` ranges of a PAIR are percentiles inside the pair's overlap box (a tile with
  one bright blob otherwise renders its ordinary structure dim next to the partner). Pairs use
  `SimpleBoundingBoxOverlap` (the registration's OVERLAPPING_ONLY rule) and the intersection of `getBoundingBoxReal` boxes;
  overview colours `ColorStream.get(start+i)` / a fixed cycle / an explicit list. Gson is now a direct dependency. No shear-free
  overlays yet (`--label`, `--boxes` are a second iteration; `Frame` keeps the viewer transform for them). Test gotchas: the
  simulated views are ONE bead cloud rotated 0/45/90 degrees about x (`SimulateMultiViewDataset.axisRotation`; register the
  inverse to align them) and UnsignedShort with peaks about 1000; the pair test measures the red/green cross-correlation peak and
  reads the scale from the manifest of the SAME run, since a shifted view changes the intersection box and the scale. A
  full-resolution MIP of the 127 px fixture is 127 frames (about 1.5 s per source), so the tests render slices or MIPs with
  a coarse `--step` (8 for the pair test, 32 for the manifest test); the whole class takes under 4 s.
- `define-dataset` (`DefineDataset`, driver-only, 2026-11-08): one `-i` image per view (every channel of a file is a view; series 0
  only), sizes through mvr's `FileListDatasetDefinitionUtil.detectDimensionsInFile` (Bio-Formats), voxel sizes from `--voxelSize`
  (per image or one for all) or the file metadata, attributes `--angle`/`--tile`/`--illumination` (per image or one for all; default
  angle = image index), the virtual `FileMapImgLoaderLOCI2` loader (`spimreconstruction.filemap2`, planes on demand; the legacy `FileMapImgLoaderLOCI` loads whole stacks and ran out of heap in `resave`, 2026-11-09), calibration via
  `DatasetCreationUtils.createViewRegistrations` (voxel / min voxel), base path = the XML's directory so the file paths come out
  relative. Refuses an existing XML without `--overwrite` and duplicate attribute combinations. Test `TestDefineDataset` writes
  ImageJ TIFFs (incl. a 2-channel hyperstack) with `ij.io.FileSaver` and reads the pixels back through the loader.
- `apply-transformation` (`ApplyTransformation`, driver-only, 2026-11-08): the GUI's "Apply Transformations" for the selected
  views; exactly one of `--rotate AXIS,DEG` (explicit matrices in the vecmath convention of `Apply_Transformation`, about y
  `x' = cos x + sin z`, pinned by `TestApplyTransformation` to the numbers BigStitcher wrote for +33 degrees), `--translate`,
  `--scale`, `--mirror`, `--affine` (12 values) or `--centerOnView TP,SETUP` (translation of the transformed
  image centre `(size-1)/2` onto the reference's); `preconcatenateTransform` (applied last) by default, `concatenateTransform`
  with `--applyFirst`. No `--shear` for now (Stephan, 2026-11-08: BDV's interpolation of a sheared view breaks down and the
  images are not shown properly; future work). Motivation: the Shroff diSPIM import (see `~/workspace/shroff-shearing/CLAUDE.md`): deskewed stacks get
  calibration, mirror z (View_B), the arm rotation and a centred start translation before detection and registration.
- `clear-registrations` (2026-11-08) removes by `--index` (order of application, 0 = first applied, the chain is printed with
  indices) and by `--name PATTERN` (`*`/`?` globs, `ClearRegistrations.globToPattern`) besides `--keep`/`--remove`; exactly one
  mode, nothing is saved when nothing matched. Test `TestClearRegistrations` (transforms planted with `apply-transformation`).

## Recent Themes (October 2026): interest points of multiview-reconstruction 10

- `detect-interestpoints` stores response, sigma and intensity with every detection (`--storeIntensities` is gone), has `--method SCALE_SPACE` (+ `--steps`, `--octaves`, `--no-finestLevel`), `--anisotropy` and `--noiseFactor` (threshold = factor x the pooled noise floor, one Spark job per view, resolved on the driver before the detection jobs). The temporary per-block results are written with `InterestPointsN5.saveInterestPointsStatic( writer, path, points )` into `interestpoints.n5/spark_tmp_*` and read with `loadInterestPointsStatic`, so the attributes travel with the points; the combined result of a view goes to a staging file of the dataset's interest point store (`InterestPointsZarr.stagePoints`, one file per view task), which the driver's XML save commits after `InterestPointTools.addInterestPointEntries` registered the entries (nothing is loaded on the driver). The scale space merges duplicates across blocks per view with `DoGScaleSpace.mergeDuplicates( points, scale, sigmaMin, combineDistance )`. `--maxSpots` is `InterestPointFilter.limit( .., INTENSITY, HIGHEST, n )`. The legacy DoG path is unchanged otherwise (no block expansion). `--overlappingOnly` (2026-10-27) uses mvr's `OverlappingRegions` like the GUI: `overlapping( data, view, candidates )` for the partners (all other selected views, or `otherVolumes` = another tile or angle of the same timepoint with `--onlyCompareOverlapTiles`, which before compared timepoint and channel), `intersection( data, view, partner, image, mipmap )` for the region of a partner in the downsampled pixels of the view (the metadata job), `combine( lists, OverlappingRegions.combineDistance )` for the per-view merge of the regions' points (0.5 px full resolution), `dropContained` on the driver for regions inside another of the same view (2026-10-28, a diagonal neighbour's corner lies in the side strips; `otherVolumes` also gives one partner per neighbour volume, the same channel preferred, so a neighbour tile is one strip and not one per channel); BSS's own `OverlappingViews.findAllOverlappingViewsFor` and KD-tree loop are gone. `TestSparkInterestPointDetection.testOverlappingOnly` runs it on the simulated dataset with shifted registrations.
- Interest point storage (2026-10-23, branch `scalespace-pr108` of both repos): multiview-reconstruction keeps all interest points of a dataset in `interestpoints.zarr`, one self-contained group per (label, timepoint) that is replaced whole on change (see MVR `claude.md`, "Interest Point Storage"). Rules for Spark code: executors NEVER commit; a task saves through `InterestPointsZarr.saveStaged( lists )` or `stagePoints(...)` (one staging file per task, durable, readable by other tasks at once), the driver's `XmlIoSpimData2.save` (or `saveInterestPointsInParallel`) folds and commits. `split-images` phases 2/3 and `detect-interestpoints` do that; `match-interestpoints` stages and commits on the driver; `clear-interestpoints` deletes list entries (`deleteInterestPoints` = the whole entry) and lets the XML save commit, `CLEAR_ALL_CORRESPONDENCES` runs one batch. Old `interestpoints.n5` datasets are read as they are (fallback per label) and converted once with `java -cp <fat jar> net.preibisch.mvrecon.fiji.spimdata.interestpoints.InterestPointsN5ToZarr <dataset.xml>`. The `spark_tmp_*` scratch of the detection stays N5. Never let two JVMs commit the same (label, timepoint) at once (the second one fails loudly and nothing is lost); jobs on different labels or timepoints never collide.
- 2026-10-27 (with mvr e886d74d): `detect-interestpoints` removes the scratch `interestpoints.n5` when it holds nothing else after the run (a Zarr-only dataset keeps no stray legacy container); a label that exists in the selected views has its references dropped on the driver before the tasks run (`InterestPointTools.removeReferences`, what the GUI's re-detection does; before and not after the tasks, since a staging file of the new points shadows the old entry for every read, so the old correspondences could not be found any more); the Spark parameters strings end with the GUI's tail `localization=NONE|QUADRATIC groupTiles=false groupIllums=false thresholdType=fixed|noisefloor [noiseFactor=]` (`DifferenceOfGUI.localizationKey`), which `StoredDetectionParameters.parse` reads for the GUI's "Re-detect interest points with attributes". `TestSparkInterestPointDetection.testRedetectionReplacesLabel` covers the first two.
- `solver` (2026-10-27; Lila Schweinfurth's branch `ip-store-update`, commits 3e3f31c, 4d985e3, c4e2968, ported): `Solver.setupPointMatchesFromInterestPoints` builds the view pairs from the correspondence partners of every (view, label) (`InterestPoints.getCorrespondingViews()`, answered from the store's index without loading points) instead of every pair of the selected views, reads the correspondences of a pair for that partner only (`getCorrespondingInterestPointsCopy( vB, labelB )`, a slice of the store's per-partner grouping) and loads the points of a (view, label) once for all its pairs (`pointMaps`); the pre-load no longer reads whole correspondence lists; pairs without correspondences no longer produce an empty `PairwiseResult`. The pair enumeration goes from n^2 to the connected pairs.
- `match-interestpoints -m EMBEDDINGS` (2026-10-29; mvr `InterestPointArrays` and `pairwise.methods.embeddings`): matches on the per-point array `embedding` (`descriptor` until 2026-10-29) that pcmatch's `embed` writes into `interestpoints.zarr` (`<label>/tp<T>/arrays/<name>/setup<S>/{id, values}`, a pair of tables per view, which Java reads but does not write; a `loc` table, written until 2026-10-29, is ignored) or that Java writes (`embed-interestpoints`, the GUI; since mvr 10.0.2-SNAPSHOT of 2026-11-14 one table per array for all views, `arrays/<name>/gK/{values, id, entries}`, see the next entry). `--searchRadius` is optional (no limit without it, as for PRECISE_TRANSLATION; the registration's uncertainty in global px is the right value), `--descriptorRatio` (0.85) is the ratio test in similarity space, `--minSimilarity` (0.3) the least cosine similarity of a candidate, `--arrayName` picks the array only when the labels have several (`InterestPointArrays.names`; otherwise the one they have); `-r`/`-s`, grouped views and `--candidatesPath` are refused. The matcher is mvr's `EmbeddingsPairwise` (`createMatcherInstance` passes `data.getViewInterestPoints()`: the vectors are joined to the stored points by id through the labels' handles and the array must have exactly one row per point of the (base) label, a filtered label reads its base, a re-detected label fails with "run pcmatch embed again", arrays of two models are refused); `LoadCandidatesPairwise` stays the import path for external candidates. Verified against pcmatch's reference (`~/Documents/pcmatch_data/ds1_java_matching`: 1,825 candidates at R 20 and 3,769 at R 300, id for id; the embryo pair 60,341 at R 500). Test `TestEmbeddings` (planted vectors on the simulated beads; without `--searchRadius` the command refuses and changes nothing).
- `embed-interestpoints` (`SparkInterestPointEmbedding`, 2026-10-30; mvr `process.interestpointembedding`): computes the per-point array `embedding` that `match-interestpoints -m EMBEDDINGS` matches on, with pcmatch's ONNX export (`--model x.onnx` + `x.onnx.json` sidecar: fingerprint, `DescriptorConfig`, tensor contract) evaluated in Java by mvr's `OnnxEvaluator` (no ONNX Runtime; it refuses operators it does not implement by name). One task per view: `Spark.getSparkJobSpimData2`, `EmbeddingModel.load`, `InterestPointEmbedding.embedView` (all points of the base label, `PatchExtractor` samples the cubes from the image pyramid exactly as pcmatch: per-point sigma quantised to 2^(1/12) for scale-space labels, read floor at the detection level, trilinear, NaN outside) and `InterestPointEmbedding.write`; the driver prepares the array once before the tasks (`prepareArray`: an array of another model or width is replaced whole) and records the action in the XML afterwards. Since mvr 10.0.2-SNAPSHOT (2026-11-14, Stephan: embeddings are saved the same way as the interest points, sharded across views) an array is one table for all views with generations of its own (`arrays/<name>/gK/{values, id, entries}`, 4,096 rows per inner chunk): `write` in a task is one staging file (`staging/*.rows`, readable at once), and the driver's XML save is the commit that moves the rows of all views into the table (`InterestPointArrays.commit`, called by mvr's `saveInterestPointsInParallel`). No source change was needed here, only the dependency (2026-11-15); a build against mvr 10.0.0 writes a pair of tables per view into `setup<S>` (each at least one inner chunk of 65,536 rows on disk, 16.7 MB for 64-D whatever its rows) and does not see rows in a table that a newer mvr wrote. The rows of a run that fails before the save stay staged and are the rows of their views for every reader; the next save of the dataset moves them. Tasks on different views never collide. `--model` is a path or a Hugging Face Hub model `hf://<namespace>/<name>[@<revision>][/<file>]` (mvr `ModelHub`, 2026-10-30: the driver pins it to its commit and records that URI, every executor downloads the `.onnx` and sidecar once into `--modelCache`, default `~/.bigstitcher/models` or the property `bigstitcher.models`, verified by sha256; the first model is `JaneliaSciComp/bigstitcher-embedding-translation-stack64`, moved from Stephan's account on 2026-10-31; the hub redirects the old name). `--arrayName` (default `embedding`), `--blockSize` (128), `--dryRun`. Verified 2026-10-30 against pcmatch's fixtures (ds1 `beads`, embryo `ss-iso_r0.008` with per-point sigma): identical NaN masks, levels and spacings, vectors within 3e-5 of pcmatch's and 2.5e-4 of its stored GPU rows (TF32), the matcher finds the same 158 candidates / 116 inliers on Java's rows as on pcmatch's. Test `TestInterestPointEmbedding` (tiny ONNX model written by mvr's `TestOnnxModels`; an `hf://` run against mvr's `TestModelHub.FakeHub`).
- `filter-interestpoints` (`FilterInterestPoints`, driver-only) creates filtered labels through `Filter_Detections.create` exactly as the GUI's "Filter/Manage Interest Points"; the option grammar accepts the dialog's `a`/`a-b` and the canonical `a..b` of the action history, so `ActionToSparkCli` renders the GUI's `filter-interestpoints` records as these commands.
- `clear-interestpoints REMOVE_LABEL` removes the filtered labels of the label as well (`InterestPointTools.dependentLabels`), `FIX_INTERESTPOINTS` drops filtered labels whose base is gone; `split-images` re-instantiates split filtered labels as filtered (`SplitDatasets.splitLabelLike`), a plain object over a filtered marker would not load.
- Tests use the constants of mvr's `TestInterestPointDetection` (sigma 1.1, threshold 0.01, intensity 0..1137 of the simulated beads); the previous Spark test constants found zero points without noticing.
- Unequal pixel sizes in x and y, and different downsampling in x and y (2026-11-15, with mvr's "Unequal Pixel Sizes in X and Y"): `detect-interestpoints` has `-dsx/--downsampleX` and `-dsy/--downsampleY`, which override `-dsxy` per axis (the GUI's action history renders different factors this way). The sigma refers to the finer lateral axis of the opened image (mvr `DownsampleTools.referenceAxis`), `--anisotropy` is z voxel / finer lateral voxel, and the lateral ratio always comes from the calibration: `anisotropyOf` calls mvr's `DownsampleTools.anisotropyDoG` (DOG; without `--anisotropy` still null = isotropic in pixels for equal pixels in x and y) or `anisotropy` (SCALE_SPACE), so it cannot drift from mvr's drivers. The stored sigma is in full-resolution pixels of the finer lateral axis (`correctForDownsampling( ips, t, voxelSize )`; the scale-space merge across blocks gets `DownsampleTools.sigmaScale`). The label string keeps `downsampleXY=` for one factor and writes `downsampleX= downsampleY=` otherwise. `split-images` uses `TransformationTools.getAverageVoxelRatios` (all three axes) instead of `{ 1, 1, z / mean(x, y) }`. Nothing changes for equal pixel sizes and one xy factor. Test: `TestSparkInterestPointDetection.testDifferentDownsamplingInXAndY` (the standard dataset with `-dsxy 2 -dsy 1`; voxel-size anisotropy itself is tested in mvr's `TestXYAnisotropy`, its test image loader has no XML reader).

## Recent Themes (April 2026)

### `SplitDatasets` overhaul
Now ~939 LOC; runs Phase 1 splitting on Spark and uses mvr's new `SplitView` interface. Key commits:
- Spark-distributed via new `SplitInterval` API
- Unified to `SplitView` interface with static factory `createSplitView(...)`
- Phase 2/3 perf, per-dim CLI flags
- `--tolerance` / `--toleranceValue` for `ConsensusSetCriterion`
- `--xmlout` defaults to `<input>.split.xml` (no overwrite)

Tightly coupled to mvr's `process.splitting.*` — recent mvr-side work (single-dim adaptive splitting, removed merging in `SplitOctTree`, scoring statistics) needs to be tracked here.

### `Filter_Views` (new)
New CLI tool to filter a SpimData2 XML by attributes. Defaults to overwriting the input XML.

### `ClearInterestPoints` (expanded)
Added modes: `FIX_INTERESTPOINTS`, `ADD_LABEL`, `REMOVE_LABEL`. Cloud-aware. Now extends
`AbstractSelectableViews`: every mode except `FIX_INTERESTPOINTS` honours the view-selection flags, and
correspondences in *unselected* views that point into the selection are pruned too (dataset stays consistent
in one pass). A selection covering all present views (incl. "no flags") takes the legacy dataset-wide paths,
so `CLEAR_EVERYTHING` still wipes the whole interest point store (`interestpoints.zarr`, plus a legacy `interestpoints.n5`). The set+label correspondence filter
(`removeCorrespondencesToViewsWithLabel`) lives here because BSS pins a released mvr; upstream it to
`CorrespondenceTools` when mvr moves past 9.0.13. `ClearRegistrations` now actually applies its selection
(its loop used to iterate every registration).

### Shared CLI plumbing
`--max*Log` knobs and the post-registration transformation summary moved into `AbstractInfrastructure` so all commands share them. Registration-specific args migrated to `AbstractRegistration`.

### Earlier (March 2026)
- TPS fusion entry point (`BlkThinPlateSplineFusion`) wired in; prefetch now applies to TPS when `prefetch==true`
- `--maxPartitions` flag in `AbstractInfrastructure`
- `overlapExpansion` parameter in `findOverlappingViews()` (TODOs left)
- ViewID-fusion bug fix
- Spark local-mode IPv6 hostname resolution fix

## Lessons / Gotchas

### Always use `URITools.instantiateN5Writer`
Direct `new N5ZarrWriter(path)` lacks the proper `GsonBuilder` (incl. `CoordinateTransformationAdapter`), Zarr-compatibility flags, and URI handling.

```java
N5Writer w = URITools.instantiateN5Writer(StorageFormat.ZARR, outPathURI);
```

### `Grid.create` parameter order is (dimensions, computeBlockSize, blockSize)
Easy to flip. Remember: middle = write granularity, last = inner chunk size.

### OME-ZARR access is 5D, zero-min
OME-ZARR containers store data as `[x, y, z, c, t]`. Tests must use 5D access:

```java
img.getAt(64, 32, 64, 0, 0).get();   // OK
img.getAt(64, 32, 64).get();          // AssertionError
```

OME-ZARR containers are zero-min — unlike mvr's translated intervals which can have negative mins.

### SparkFusion does NOT take `-x` or `-d`
XML path and data type are stored in container metadata by `CreateFusionContainer`. Only pass output path and storage format:

```bash
./fusion -o out.zarr -s ZARR2 --localSparkBindAddress
```

### `-s` cannot be auto-detected for `.zarr`
Must explicitly specify `ZARR` (v3) or `ZARR2` (v2). Tests should default to `ZARR2` to avoid sharding setup unless that's the focus.

### Simulated beads aren't at the origin
`SimulateUtil.setUp()` distributes 200 beads through the volume. Test pixel-value assertions at coordinates known to contain data, not at `(0,0,0,0,0)`. To find good coords, scan for non-zero pixels first.

### Friendly XML-load errors
`AbstractBasic` catches `SpimDataException` and prints a one-line message instead of a stack trace. Don't undo this when refactoring.

### Bio-Formats file-list datasets need mvr's Memoizer fix (2026-11-09)

The pom excludes `com.esotericsoftware:kryo` 5 (Bio-Formats' dependency) because it clashes with Spark's `kryo-shaded`
4 (same package; Spark's chill/KryoSerializer need the 4.x API, and maven-shade cannot keep both). Bio-Formats'
`Memoizer` serializes reader state with Kryo 5 (`kryo.util.DefaultInstantiatorStrategy`, a class that Kryo 4 does not
have and cannot be shimmed because the Memoizer casts Kryo's own strategy object to it), and mvr's file-list loaders
(`LegacyFileMapImgLoaderLOCI`, `FileMapImgLoaderLOCI2`) wrap every reader in a Memoizer with a temp memo directory.
Result: any pixel access to a `spimreconstruction.filelist` dataset whose `setId` takes longer than 100 ms (every real
stack; the tiny test files never trigger it) died with `NoClassDefFoundError: com/esotericsoftware/kryo/util/
DefaultInstantiatorStrategy` in `Memoizer.saveMemo`: `resave`, `detect-interestpoints`, `screenshot` etc. on a
`define-dataset` project. `define-dataset` itself only reads headers and worked. Fix in mvr (branch scalespace,
`BioformatsReaderUtils.memoizerDirectory`): the Memoizer gets its directory only when Kryo 5 is on the classpath; with a
null directory and the 3-argument constructor it never saves or loads a memo and never touches Kryo (readers are set up
from scratch each time, the loader prints a one-line notice). The released jars built against mvr 9.1.1 (0.1.3 to 0.1.5)
still have the crash until mvr ships the fix and `main` moves to that release.

### mvr master and mvr scalespace diverged for a while (merged 2026-11-09)

- mvr 9.1.2 (master) replaced `IntensityAdjustments`' `HashMap<ViewId, AffineModel1D>` by per-view `Coefficients` read lazily
  from the project's container (`getCoefficients()`, `put`, constructor from a `Map`); mvr scalespace kept the `AffineModel1D`
  API until the branches were merged on 2026-11-09. `Filter_Views` uses the `Coefficients` API (mvr >= 9.1.2 and 10.0.0-SNAPSHOT).
- `mvn compile` without `clean` after changing a dependency version in the pom reports success on stale classes (nothing in
  `src` changed, so javac is skipped); always `mvn clean compile` after a version bump before trusting it.
- mvr 9.1.3 lacked scalespace's `Arrays.copyOf(..., 3)` for the OME-Zarr mipmap transform (`N5ApiTools`, commit 7ba11e45b): the
  5-D downsampling array trips BDV's `assert resolution.length == 3` under surefire's `-ea` (`TestSparkResaveLocal`), harmless in
  production because the first three entries are x, y, z. Cherry-picked onto mvr master for 9.1.4.

## Testing

```bash
mvn test -Denforcer.skip=true                              # all
mvn test -Dtest=TestSparkFusion -Denforcer.skip=true       # one class
mvn test -Dtest=TestSparkFusion#testFusionWithMultiResPyramid -Denforcer.skip=true
```

Test classes (`TestSparkInterestPointDetection`, `TestSparkFusion`, `TestClearInterestPoints`) reuse mvr's `SimulateUtil` / `TestInterestPointDetection` / `TestRegistration` / `TestBoundingBox` — so mvr changes flow through here automatically.

Known issue: mvr-side `TestN5Zarr` multi-resolution sharding tests hit NPE at `PaddedRawBlockCodec.encode()`. Production GUI export and Spark fusion both work; suspected to be test-setup parameter init.

## Build & Run

```bash
mvn clean compile                # compile only
./install -t 8 -m 64             # build + generate command shims
./install-release -t 8 -m 64     # no build: download the latest release's local jar + generate shims (java -jar based)
mvn -DskipTests clean package -Pfatjar        # target/BigStitcher-Spark-<v>-cluster.jar (Spark not bundled; spark-submit)
mvn -DskipTests package -Pfatjar-local        # target/BigStitcher-Spark-<v>-local.jar   (Spark bundled; java -jar)
```

Generated local scripts wrap `java -Xmx${MEM}g -Dspark.master=local[${THREADS}] -cp $JAR:$(deps) net.preibisch.bigstitcher.spark.<Class>`.

Cluster/cloud: submit the cluster jar via `spark-submit --class net.preibisch.bigstitcher.spark.<Class> ...` (or without
`--class`: the manifest's `Main-Class` is the `BigStitcherSpark` dispatcher, `spark-submit ... jar <command> ...`).

### Fat jars & releases
- One shade execution in `<build>`, gated by properties: `fatjar.skip` (default true), `fatjar.classifier`,
  `spark.scope` (`provided` by default; the `fatjar-local` profile sets `compile`). The thin main artifact is
  never replaced, so `release:perform` deploys are unaffected. Two `mvn` runs are needed for two jars.
- Manifest (`ManifestResourceTransformer`): `Main-Class` = `BigStitcherSpark` (picocli dispatcher, 22 subcommands
  = shim names), `Add-Opens` = the module flags from `install` (honoured only by `java -jar`), `Implementation-Version`.
  `BigStitcherSpark.main` defaults `spark.master=local[*]` and sets the two `-D` props the shims pass.
- Bundling Spark needs `Log4j2PluginCacheFileTransformer` (three jars ship `Log4j2Plugins.dat`) and excluding
  `ch.qos.logback:*` (Bio-Formats pulls logback next to Spark's log4j binding). `log4j.version` pinned to Spark's 2.24.3.
- Releases: scijava `release-version.sh` (clone at `~/workspace/scijava-scripts`) creates the tag
  `BigStitcher-Spark-<v>`; needs `--skip-version-check` (we stay on pom-scijava 44 with mvr) and
  `--skip-license-update` (pom says bsd, headers are GPL) and a tree without untracked files. On the tag,
  `build.yml` deploys to maven.scijava.org and `release.yml` publishes the GitHub Release with
  `BigStitcher-Spark-<v>-{cluster,local}.jar` plus constant-name copies (`releases/latest/download/...`).
  `workflow_dispatch` on `release.yml` is a dry run (artifact only).

## Branches

- `shear-aniso_xy` (2026-11-15) — unequal pixel sizes in x and y and `-dsx` / `-dsy` of `detect-interestpoints`; depends on mvr 11.0.0-SNAPSHOT,
  the branch of the same name in mvr (install it from that branch: `mvn install -DskipTests`).
- `main` — the one branch since 2026-11-09: `scalespace` (and with it `scalespace-pr108`'s work) was merged into it, as mvr's
  `scalespace` was merged into mvr `master`. `main` therefore depended on mvr 10.0.0-SNAPSHOT until mvr 10.0.0 was released (pinned by 7621179). Since 2026-11-15 it depends on
  mvr 10.0.2-SNAPSHOT (the embeddings' table, see `embed-interestpoints` above); the release script refuses SNAPSHOT dependencies,
  so the next BigStitcher-Spark release waits for the next mvr release.
- Releases so far: 0.1.0 to 0.1.6 (0.1.6 of 2026-11-09 is the last one built on the mvr 9.1.x line, with mvr 9.1.4).
- Many feature branches still alive (`TPS`, `intensity`, `blocksupplier`, `OpenDAL`, `keller`, `omezarr`, …) — most look merged-or-stale.
- Remotes: `origin` should point at **JaneliaSciComp/BigStitcher-Spark** (the canonical repo; `PreibischLab/BigStitcher-Spark` is a GitHub redirect), `allen` = AllenNeuralDynamics fork.

## House Rules

- **Never commit without explicit user consent.**
- Branch state: read `git status` / `git log` — don't rely on stale notes here.
- Build: Maven. Java 21 (17 also works; Spark 4 dropped JDK 8/11).
- Spark version: 4.1.2 (Scala 2.13.17).

## References

All PreibischLab repositories moved to the JaneliaSciComp organization; `PreibischLab/...` URLs are GitHub redirects.

- Repo: https://github.com/JaneliaSciComp/BigStitcher-Spark
- Releases (local + cluster jars, `install-release`): https://github.com/JaneliaSciComp/BigStitcher-Spark/releases
- Maven artifacts: https://maven.scijava.org/content/repositories/releases/net/preibisch/BigStitcher-Spark/
- mvr: https://github.com/JaneliaSciComp/multiview-reconstruction
- BigStitcher (GUI): https://github.com/JaneliaSciComp/BigStitcher
- scijava-scripts (`release-version.sh`, `ci-build.sh`): https://github.com/scijava/scijava-scripts
- N5 Zarr v3 blog: https://imglib.github.io/imglib2-blog/posts/2025-12-22-n5-shard-dev/
- Zarr spec: https://zarr-specs.readthedocs.io/
- Apache Spark 4.1.2: https://spark.apache.org/docs/4.1.2/
