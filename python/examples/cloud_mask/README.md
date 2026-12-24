# Cloud mask for Sentinel-2 (KappaMask L2A U-Net)

Runs the public KappaMask U-Net for Sentinel-2 L2A inside Geo Engine with the `Onnx` operator.
The model and its weights are from

> KappaZeta. _km_predict: KappaMask prediction pipeline._
> <https://github.com/kappazeta/km_predict> (Apache-2.0)

Each pixel gets one of the classes 0 UNDEFINED, 1 CLEAR, 2 CLOUD_SHADOW, 3 SEMI_TRANSPARENT_CLOUD, 4 CLOUD, 5 MISSING.

| File                                                               | Purpose                                                                                                                                                                                                                                                                                                               |
| ------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`00_export_kappamask_onnx.ipynb`](00_export_kappamask_onnx.ipynb) | Runs the export script and checks the ONNX file.                                                                                                                                                                                                                                                                      |
| [`export_kappamask_onnx.py`](export_kappamask_onnx.py)             | Downloads the weights, rebuilds the Keras U-Net and exports it to ONNX with its class map as output. A second file has the output cropped from 512×512 to the centre 480×480 pixels, so that `Onnx` reads 16 pixels around each tile. The files stay in `~/.cache/geoengine_kappamask/`, none are in this repository. |
| [`setup_datasets.py`](setup_datasets.py)                           | Creates the datasets from the STAC catalog in `stac_catalog/`: tiles 34VEN (2022-06-24) and 34WFT (2022-06-27), streamed from the public bucket `sentinel-s2-l2a` without credentials.                                                                                                                                |
| [`01_cloud_mask.ipynb`](01_cloud_mask.ipynb)                       | Registers the model, builds the processing graph, computes the mask of a 9.6 km window and, if TensorFlow is installed, compares it with a reference inference.                                                                                                                                                       |
| [`MISSING_FEATURES_KAPPA_MASK.md`](MISSING_FEATURES_KAPPA_MASK.md) | What Geo Engine lacks for this pipeline, and the workarounds.                                                                                                                                                                                                                                                         |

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
   just backend run
   ```

   **Do not leave out the cache and GDAL settings.** JPEG 2000 files of 2022 have no index of their tiles, so GDAL
   scans a file from its start to the tile it needs, in every worker process and, without the raster cache, again and
   again. The one query of the cloud mask read 29.5 GB with the default settings and 0.14 GB
   with these, measured with other Sentinel-2 files without an index, served locally.

2. Create the datasets (existing ones are skipped, `--force` recreates them): `python setup_datasets.py`
3. Run `00_export_kappamask_onnx.ipynb` once. It needs `tensorflow-cpu`, `tf2onnx`, `h5py` and `onnxruntime`, which are
   not dependencies of the `geoengine` library.
4. Run `01_cloud_mask.ipynb`. TensorFlow is optional here.

The notebooks are stored without outputs, as they need the model and the remote files. CI does not run them.

## Results

With an earlier version of the pipeline (2026-10-05), 95.4% of the pixels of the window had the same class as in the
TensorFlow reference. The windows of the two start at different pixels, which flips classes at the edges of clouds.
