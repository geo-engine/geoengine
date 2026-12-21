# Recorded Sentinel-2 files

## Licence

Each fixture holds parts of a Sentinel-2 file, so each is modified Copernicus Sentinel data:

- `B08.jp2.recorded`: contains modified Copernicus Sentinel data 2026.
- `T32UMG_20250718T104619_B04_10m.jp2.recorded`: contains modified Copernicus Sentinel data 2025.
- `B04.tif.recorded`: contains modified Copernicus Sentinel data 2026.
  Its source, Element 84's COG of the Level-2A product, is itself derived (modified) Copernicus Sentinel data.

Copernicus Sentinel data is free and open under the [Legal Notice on the use of Copernicus Sentinel Data and Service Information](https://sentinels.copernicus.eu/documents/247904/690755/Sentinel_Data_Legal_Notice), which asks for these attributions.

## Fixtures

The test `it_reads_recorded_sentinel_2_files_as_gdal_did` (`src/sentinel2.rs`) reads parts of three real Sentinel-2 files natively and compares them with what GDAL read from the whole files.
Each `<file>.recorded` holds only the 64 KiB chunks of its file that the reads of the test need, not the whole file.
The range server serves it as a file of the original size, with zeros where nothing was recorded.

| Fixture                                       | What it is                                                  | Source                                                                                                                                                                                                                                    |
| --------------------------------------------- | ----------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `B08.jp2.recorded`                            | JPEG 2000 with a tile index (TLM), L2A, 30UVD               | `s3://sentinel-s2-l2a/tiles/30/U/VD/2026/11/2/0/R10m/B08.jp2` (requester pays), downloaded 2026-11-03                                                                                                                                     |
| `T32UMG_20250718T104619_B04_10m.jp2.recorded` | JPEG 2000 without a tile index (baseline N0511), L2A, 32UMG | CODE-DE, `s3://eodata/Sentinel-2/MSI/L2A/2025/07/18/S2B_MSIL2A_20250718T104619_N0511_R051_T32UMG_20250718T133221.SAFE/GRANULE/L2A_T32UMG_A043692_20250718T105259/IMG_DATA/R10m/T32UMG_20250718T104619_B04_10m.jp2`, downloaded 2026-11-21 |
| `B04.tif.recorded`                            | COG of Element 84 (`sentinel-2-l2a`, DEFLATE), 30UVD        | `https://sentinel-cogs.s3.us-west-2.amazonaws.com/sentinel-s2-l2a-cogs/30/U/VD/2026/11/S2B_30UVD_20261102_0_L2A/B04.tif`, 2026-11-03                                                                                                      |

## Format

A text header, an empty line, then the recorded chunks, in order:

```text
size <bytes of the original file>
chunk <chunk size, 65536>
chunks <chunk indices and runs a-b>
levels <width>x<height>/<block width>x<block height> per level, as GDAL lists them
hashes <FNV-1a of GDAL's pixels and mask, per read>
```

## Reads

The reads of each file are listed in `FIXTURES` in `src/sentinel2.rs`: the first block at full resolution and the blocks next to it at a coarse level, each read alone and in that order, with a fresh store and the test's default settings.
The tile search of a JPEG 2000 file without a tile index depends on the tiles found before; reads of several tiles search for them at the same time, so which bytes they need would depend on timing.
Read one by one, every run needs the same bytes.

## Re-recording

Re-record after a change of the reads, of what a read fetches (the tile search, `TILE_PART_PREFIX`, the header reads) or of the chunk size; the test then fails with "re-record <file>".
Put the original files, under the names above without `.recorded`, into one directory and run

```bash
GEOENGINE_SENTINEL2_SOURCES=<dir> cargo test -p geoengine-raster-reader --lib -- --ignored record_sentinel_2_files
```

It checks every read against GDAL and writes the fixtures anew.
