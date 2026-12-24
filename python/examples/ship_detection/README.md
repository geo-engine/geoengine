# Ship Detection from Sentinel-2 (YOLO11s)

Jupyter-notebook implementation of the vessel-detection pipeline from

> Mäyrä, J. , Virtanen, E. A., Jokinen, A.-P., Koskikala, J., Väkevä, S., & Attila, J. (2025).
> _Mapping recreational marine traffic from Sentinel-2 imagery using YOLO Object Detection Models._
> Remote Sensing of Environment, 326, 114791. [https://doi.org/10.1016/j.rse.2025.114791](https://doi.org/10.1016/j.rse.2025.114791)

using Geo Engine's `OnnxObjectDetection` operator on Sentinel-2 L1C imagery
(exact-match top-of-atmosphere reflectance, as the model was trained on).

| Notebook                                                     | Purpose                                                                                                                                                                                                                                                                                                           |
| ------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`00_export_yolo_onnx.ipynb`](00_export_yolo_onnx.ipynb)     | Downloads the paper's AGPL-3.0 weights `yolo11s_tci.pt` from HuggingFace and exports them to ONNX with `ultralytics`. No model files are in this repository.                                                                                                                                                      |
| [`01_ship_detection.ipynb`](01_ship_detection.ipynb)         | Runs the model on reflectance bands that are rescaled to look like the true-colour product (TCI) it was trained on, over a 9.6 km window of the Finnish coast (T34VEN, 2022-06-24), and compares with the 34 vessels the paper annotated there. The input is outside the training data, so take it as a baseline. |
| [`02_ship_detection_tci.ipynb`](02_ship_detection_tci.ipynb) | The same with the native 8-bit TCI, the model's training input, and overlapping windows.                                                                                                                                                                                                                          |

## Run

1. Start the inference worker and the server, in two terminals, with the same API key:

   ```bash
   INFERENCE_WORKER__WEB__API_KEY=<key> just backend run-inference-worker
   ```

   ```bash
   GEOENGINE__INFERENCE_WORKER__AUTH_VALUE="Bearer <key>" \
   GEOENGINE__CACHE__ENABLED=true \
   GEOENGINE__CACHE__ENABLE_NEW_RASTER_CACHE=true \
   GEOENGINE__CACHE__DEFAULT_TTL_SECONDS=3600 \
   GEOENGINE__GDAL_PROCESS_POOL__MAX_DATASET_PROCESSES=1 \
   GEOENGINE__GDAL_PROCESS_POOL__WORKER__GDAL_CONFIG_OPTIONS__CPL_VSIL_CURL_CHUNK_SIZE=65536 \
   GEOENGINE__GDAL_PROCESS_POOL__WORKER__GDAL_CONFIG_OPTIONS__GDAL_INGESTED_BYTES_AT_OPEN=1048576 \
   GEOENGINE__GDAL_PROCESS_POOL__WORKER__ENVIRONMENT__LD_LIBRARY_PATH=/opt/openjpeg-plt/lib \
   GEOENGINE__GDAL_PROCESS_POOL__WORKER__ENVIRONMENT__OPJ_TILE_SEARCH=YES \
   just backend run
   ```

   **Do not leave out the cache and GDAL settings.** JPEG 2000 files of 2022 have no index of their tiles, so GDAL
   scans a file from its start to the tile it needs, in every worker process and, without the raster cache, again and
   again. The first true-colour image of notebook 02 alone read 650 MB with the default settings,
   the whole notebook reads 40 MB with these, measured with another Sentinel-2 file without an index, served locally.

   The last two settings load the patched OpenJPEG of `geoengine-container`, here installed in `/opt/openjpeg-plt/lib`,
   into the GDAL workers and let it search for the tiles. Without this library, GDAL scans the files as described above.
   A wrong path gives no error: the workers then use the OpenJPEG of the system. So check after the first query that
   `grep libopenjp2 /proc/<pid of a gdalsource-process>/maps` shows the patched library.
   Set `OPJ_TILE_SEARCH` only for files you trust, see `[gdal_process_pool.worker.environment]` in
   `geoengine/Settings-default.toml`. The same settings can be in `geoengine/Settings.toml`.

2. Create the datasets (existing ones are skipped, `--force` recreates them): `python setup_datasets.py`. They stream
   tiles 34VEN (2022-06-24) and 34WFT (2022-06-27) from the public bucket `sentinel-s2-l1c` without credentials.
3. Run `00_export_yolo_onnx.ipynb` once. It installs `ultralytics` if it is missing and needs `onnxruntime`. The model
   stays in `~/.cache/geoengine_ship_detection/`.
4. Run `01_ship_detection.ipynb` or `02_ship_detection_tci.ipynb`.

The notebooks are stored without outputs, as they need the model and the remote files. CI does not run them.

## Results

Run on the files in the public bucket on 2026-12-25, with a confidence threshold of 0.05 and
the patched OpenJPEG, with these settings in place of
those above: up to 8 GDAL processes per dataset (the default), `min_block_ttl_seconds` = 3600 instead of
`default_ttl_seconds`, `CPL_VSIL_CURL_CACHE_SIZE` = 128 MB and `GDAL_CACHEMAX` = 64 MB.
Notebook 02 ran after 01 on the same server, so bands that both read came from the cache.
A vessel is hit if a detection is within 200 m of its annotation:

| Notebook | Vessels hit | Detections | Time | Download |
| -------- | ----------- | ---------- | ---- | -------- |
| 01       | 16 of 34    | 495        | 52 s | 148 MB   |
| 02       | 33 of 34    | 52         | 93 s | 207 MB   |

With a confidence threshold of 0.01, notebook 02 finds all 34 vessels with 65 detections.

## License & attribution

| Asset                                                           | License                                                                                                                |
| --------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------- |
| Model weights + derived `.onnx`                                 | **AGPL-3.0** — [`mayrajeo/marine-vessel-yolo`](https://huggingface.co/mayrajeo/marine-vessel-yolo) (Mäyrä et al. 2025) |
| Paper                                                           | **CC-BY 4.0** (citation above, required)                                                                               |
| Sentinel-2 imagery                                              | Copernicus open data — **© EU/ESA/Copernicus**                                                                         |
| geoengine                                                       | **Apache-2.0**                                                                                                         |
| `ultralytics` (used only for the one-off `.pt`→ONNX conversion) | **AGPL-3.0**                                                                                                           |

Model files are never committed to this repository: notebook 00 downloads them at
runtime into `~/.cache/geoengine_ship_detection/` (a local `.gitignore` here guards
against accidental commits).

## Known limitations

- The model was trained and validated on the **Finnish coast only**.
- The paper also removes detections on land, rocks, lighthouses and fisheries with vector layers that are not used here.
