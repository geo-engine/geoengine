# What Geo Engine lacks for the KappaMask pipeline

The gaps met while building `01_cloud_mask.ipynb`, and how the notebook works around them.

## 1. Scaling per band

The model needs another slope and offset for each of its 13 bands, in two encodings (see the table below), but
`RasterScaling` has one slope and offset for all bands.
**Workaround:** one chain per band, each with its own `Expression`.

## 2. Resampling in the source

`MultiBandGdalSource` reads bands at the resolution of their files.
**Workaround:** `Interpolation` to 10 m. It offers `biLinear` and `nearestNeighbor`; km_predict uses a sinc filter.
The effect on the classes is small.

## 3. A tile grid that starts at the granule

The tiles of `Onnx` start at the origin of the coordinate system, not at the corner of the granule, and there is no
parameter to move them. km_predict cuts its windows from the corner of the granule. The network then sees another
context for each pixel, which flips classes at the edges of clouds: 4.6% of the pixels differed from the reference in
the measurement of 2026-10-05.

## 4. A clip operator

km_predict clips its input at 0, without an upper limit. Values far above 1 are normal, so clipping at 1 would change
the result (CLOUD 44.8% → 39.6% of the window).
**Workaround:** `max(…, 0.0)` in the `Expression` of each band.

## 5. More than 8 inputs of `RasterStacker`

`RasterStacker` takes at most 8 inputs, the model has 13 bands.
**Workaround:** two stacks of 8 and 5 bands, stacked again.

## 6. No-data values of integer outputs

`Onnx` turns NaN outputs into no-data, which integer outputs do not have. The class 0 (UNDEFINED) therefore stays an
ordinary value.

## 7. Raster to vector

Geo Engine cannot turn the class raster into the polygons that km_predict also writes.

## Normalization

`x = max(DN * slope + offset, 0)`, with `slope = 1e-4 / max_v` and `offset = -1000 * slope` for the spectral bands, and
`slope = 1 / (65535 * max_v)` and no offset for AOT and WVP. `max_v` is from the `#l1c_v67` table of km_predict and is
in `export_kappamask_onnx.py`.
