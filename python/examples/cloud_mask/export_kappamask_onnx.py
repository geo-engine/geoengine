# KappaMask (km_predict) is licensed under the Apache License 2.0,
# Copyright KappaZeta (https://github.com/kappazeta/km_predict).
# The Unet architecture below reproduces km_predict's `Unet.construct`
# (architectures.py) layer-for-layer, including the Keras-2 auto-generated
# layer names, so that the published Keras-2 .hdf5 weights load 1:1.
"""Export a KappaMask Unet (l1c_unet or l2a_unet) to ONNX with a class-map output.

Products (2022-06-16 KappaZeta weights, both a 13-channel 512x512 Unet):

- ``l1c``: 13 BOA bands B01..B12. Model domain
  ``x_b = (DN_b * 1e-4 - min_v_b) / (max_v_b - min_v_b)`` with min_v = 0.
- ``l2a``: features in km_predict order
  ``AOT, B01, B02, B03, B04, B05, B06, B08, B8A, B09, B11, B12, WVP``.
  BOA band domain: ``(DN - 1000) / 65535 / max_v_b`` (BOA bands have an
  offset of 1000 since processing baseline 04.00); AOT/WVP domain:
  ``DN / 65535 / max_v_b``. All max_v values are whole numbers divided by
  65535. km_predict clips the input at 0 (no upper clip).

Input:  (1, 512, 512, 13) float32, bands in the product's feature order,
        normalized into the model domain.
Output: (1, 512, 512, 1) int64 cloud class index
        (0 UNDEFINED, 1 CLEAR, 2 CLOUD_SHADOW, 3 SEMI_TRANSPARENT_CLOUD,
         4 CLOUD, 5 MISSING).

A second file, ``kappamask_*_unet_480.onnx``, holds the same model with its
output cropped to the centre 480x480 pixels. The ``Onnx`` operator reads the
difference between input and output, 16 pixels on every side, as the halo of
each tile.

Usage: ``python export_kappamask_onnx.py [l1c|l2a]`` (default ``l2a``).
Artifacts are cached in ``~/.cache/geoengine_kappamask/`` and kept out of the
repository (like the YOLO export).
"""

from __future__ import annotations

import sys
import urllib.request
from pathlib import Path

import numpy as np
import onnx
from onnx import TensorProto, helper, numpy_helper

try:
    import h5py
    import tensorflow as tf
except ImportError:  # only the export needs them, 01_cloud_mask.ipynb also imports this file without them
    h5py = tf = None

WEIGHTS_URL_BASE = "http://kappamask.s3-website.eu-central-1.amazonaws.com/model_weights/2022-06-16"
CACHE_DIR = Path.home() / ".cache" / "geoengine_kappamask"

# km_predict normalization constants (`#l1c_v67` table): per-band max_v in
# model units. The L2A maxima are whole numbers divided by 65535, e.g. 256 for AOT,
# 18569 for B01 and 4953 for WVP.
L1C_MAX_V = [0.21, 0.326, 0.264, 0.298, 0.245, 0.258, 0.266, 0.364, 0.259, 0.165, 0.055, 0.203, 0.208]
L2A_MAX_V = [
    0.003906309604644775,
    0.2833447754383087,
    0.27905699610710144,
    0.2668497860431671,
    0.2558480203151703,
    0.250980406999588,
    0.24597543478012085,
    0.24182498455047607,
    0.24206912517547607,
    0.2535133957862854,
    0.2232242375612259,
    0.23524834215641022,
    0.07557793706655502,
]

PRODUCTS = {
    "l1c": {
        "weights_url": f"{WEIGHTS_URL_BASE}/l1c_unet.hdf5",
        "weights_path": CACHE_DIR / "l1c_unet.hdf5",
        "onnx_path": CACHE_DIR / "kappamask_l1c_unet.onnx",
        "features": ["B01", "B02", "B03", "B04", "B05", "B06", "B07", "B08", "B8A", "B09", "B10", "B11", "B12"],
        "min_v": [0.0] * 13,
        "max_v": L1C_MAX_V,
        "real_tile_url": (
            "http://kappamask.s3-website.eu-central-1.amazonaws.com/test_data/test_inference_l1c/"
            "T30TWL_20200702T105621_tile_4_21.nc"
        ),
    },
    "l2a": {
        "weights_url": f"{WEIGHTS_URL_BASE}/l2a_unet.hdf5",
        "weights_path": CACHE_DIR / "l2a_unet.hdf5",
        "onnx_path": CACHE_DIR / "kappamask_l2a_unet.onnx",
        "features": ["AOT", "B01", "B02", "B03", "B04", "B05", "B06", "B08", "B8A", "B09", "B11", "B12", "WVP"],
        "min_v": [0.0] * 13,
        "max_v": L2A_MAX_V,
        # km_publish's public test data only covers L1C, so the L2A export is
        # validated on synthetic tiles (which must match 100%).
        "real_tile_url": None,
    },
}

CLASSES = ["UNDEFINED", "CLEAR", "CLOUD_SHADOW", "SEMI_TRANSPARENT_CLOUD", "CLOUD", "MISSING"]

WIDTH = 512
HEIGHT = 512
NUM_CHANNELS = 13
NUM_CATEGORIES = 6
# pixels cut off on every side of the class map, where the model sees the least context
HALO = 16

PRODUCT = "l2a"

# Module-level convenience handles for the active product (rebound by
# set_product); imported by 01_cloud_mask.ipynb.
WEIGHTS_URL = PRODUCTS[PRODUCT]["weights_url"]
WEIGHTS_PATH: Path = PRODUCTS[PRODUCT]["weights_path"]
ONNX_PATH: Path = PRODUCTS[PRODUCT]["onnx_path"]
FEATURES = list(PRODUCTS[PRODUCT]["features"])
MIN_V = list(PRODUCTS[PRODUCT]["min_v"])
MAX_V = list(PRODUCTS[PRODUCT]["max_v"])


def set_product(name: str) -> None:
    """Switch the module-level product handles (weights/ONNX paths, features, min/max)."""
    global PRODUCT, WEIGHTS_URL, WEIGHTS_PATH, ONNX_PATH, FEATURES, MIN_V, MAX_V
    if name not in PRODUCTS:
        raise ValueError(f"unknown product {name!r}; expected one of {sorted(PRODUCTS)}")
    p = PRODUCTS[name]
    PRODUCT = name
    WEIGHTS_URL = p["weights_url"]
    WEIGHTS_PATH = p["weights_path"]
    ONNX_PATH = p["onnx_path"]
    FEATURES = list(p["features"])
    MIN_V = list(p["min_v"])
    MAX_V = list(p["max_v"])


def download_weights() -> None:
    if WEIGHTS_PATH.exists():
        return
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    print(f"downloading {WEIGHTS_URL}")
    urllib.request.urlretrieve(WEIGHTS_URL, WEIGHTS_PATH)
    print(f"saved {WEIGHTS_PATH} ({WEIGHTS_PATH.stat().st_size / 1e6:.1f} MB)")


def conv(filters, kernel, name, activation="relu"):
    return tf.keras.layers.Conv2D(
        filters,
        kernel,
        activation=activation,
        padding="same",
        kernel_initializer="he_normal",
        name=name,
    )


def build_unet(
    width: int = WIDTH, height: int = HEIGHT, num_channels: int = NUM_CHANNELS, num_categories: int = NUM_CATEGORIES
) -> tf.keras.Model:
    inputs = tf.keras.layers.Input((width, height, num_channels), name="input")

    conv1a = conv(64, 3, "conv2d")(inputs)
    conv1b = conv(64, 3, "conv2d_1")(conv1a)
    pool1 = tf.keras.layers.MaxPool2D((2, 2), name="max_pooling2d")(conv1b)

    conv2a = conv(128, 3, "conv2d_2")(pool1)
    conv2b = conv(128, 3, "conv2d_3")(conv2a)
    pool2 = tf.keras.layers.MaxPool2D((2, 2), name="max_pooling2d_1")(conv2b)

    conv3a = conv(256, 3, "conv2d_4")(pool2)
    conv3b = conv(256, 3, "conv2d_5")(conv3a)
    pool3 = tf.keras.layers.MaxPool2D((2, 2), name="max_pooling2d_2")(conv3b)

    conv4a = conv(512, 3, "conv2d_6")(pool3)
    conv4b = conv(512, 3, "conv2d_7")(conv4a)
    drop4 = tf.keras.layers.Dropout(0.5, name="dropout")(conv4b)
    pool4 = tf.keras.layers.MaxPool2D((2, 2), name="max_pooling2d_3")(drop4)

    conv_mid_a = conv(1024, 3, "conv2d_8")(pool4)
    conv_mid_b = conv(1024, 3, "conv2d_9")(conv_mid_a)
    drop_mid = tf.keras.layers.Dropout(0.5, name="dropout_1")(conv_mid_b)

    up8 = conv(512, 2, "conv2d_10")(tf.keras.layers.UpSampling2D((2, 2), name="up_sampling2d")(drop_mid))
    merge8 = tf.keras.layers.Concatenate(axis=3, name="concatenate")([drop4, up8])
    conv8a = conv(512, 3, "conv2d_11")(merge8)
    conv8b = conv(512, 3, "conv2d_12")(conv8a)

    up9 = conv(256, 2, "conv2d_13")(tf.keras.layers.UpSampling2D((2, 2), name="up_sampling2d_1")(conv8b))
    merge9 = tf.keras.layers.Concatenate(axis=3, name="concatenate_1")([conv3b, up9])
    conv9a = conv(256, 3, "conv2d_14")(merge9)
    conv9b = conv(256, 3, "conv2d_15")(conv9a)

    up10 = conv(128, 2, "conv2d_16")(tf.keras.layers.UpSampling2D((2, 2), name="up_sampling2d_2")(conv9b))
    merge10 = tf.keras.layers.Concatenate(axis=3, name="concatenate_2")([conv2b, up10])
    conv10a = conv(128, 3, "conv2d_17")(merge10)
    conv10b = conv(128, 3, "conv2d_18")(conv10a)

    up11 = conv(64, 2, "conv2d_19")(tf.keras.layers.UpSampling2D((2, 2), name="up_sampling2d_3")(conv10b))
    merge11 = tf.keras.layers.Concatenate(axis=3, name="concatenate_3")([conv1a, up11])
    conv11a = conv(64, 3, "conv2d_20")(merge11)
    conv11b = conv(64, 3, "conv2d_21")(conv11a)
    conv11c = conv(2, 3, "conv2d_22")(conv11b)

    head = tf.keras.layers.Conv2D(num_categories, (1, 1), activation="sigmoid", name="conv2d_23")(conv11c)

    return tf.keras.Model(inputs, head)


def load_weights_h5py(model: tf.keras.Model, path: Path) -> None:
    with h5py.File(path, "r") as f:
        model_group = f["model"]
        layer_names = [n.decode() for n in model_group.attrs["layer_names"]]
        for layer_name in layer_names:
            group = model_group[layer_name]
            layer = model.get_layer(layer_name)
            if isinstance(layer, tf.keras.layers.InputLayer):
                continue
            weight_names = [w.decode() for w in group.attrs["weights"]]
            datasets = sorted(k for k in group if k.startswith("data_"))
            if len(datasets) != len(weight_names):
                raise RuntimeError(f"unexpected hdf5 layout for layer {layer_name}: {list(group.keys())}")
            values = [np.asarray(group[d]) for d in datasets]
            layer.set_weights(values)
            print(f"  loaded {layer_name}: {[v.shape for v in values]}")


def load_weights(model: tf.keras.Model, path: Path) -> None:
    print(f"loading weights (keras): {path.name}")
    try:
        model.load_weights(str(path))
        print("weights loaded via keras")
        return
    except Exception as exc:
        print(f"keras load_weights failed ({exc!r}); falling back to raw h5py")
    load_weights_h5py(model, path)


def build_onnx(unet: tf.keras.Model) -> None:
    import tf2onnx

    @tf.function
    def to_class(x: tf.Tensor) -> tf.Tensor:
        logits = unet(x)
        class_map = tf.argmax(logits, axis=-1, output_type=tf.int64)
        return tf.reshape(class_map, (1, HEIGHT, WIDTH, 1))

    spec = (tf.TensorSpec((1, HEIGHT, WIDTH, NUM_CHANNELS), tf.float32, name="input"),)
    ONNX_PATH.parent.mkdir(parents=True, exist_ok=True)
    model_onnx, _ = tf2onnx.convert.from_function(to_class, input_signature=spec, opset=13, output_path=str(ONNX_PATH))
    if model_onnx is None:
        raise RuntimeError("tf2onnx conversion failed")
    print(f"onnx written: {ONNX_PATH} ({ONNX_PATH.stat().st_size / 1e6:.1f} MB)")


def crop_onnx() -> Path:
    """Write the exported model with its class map cropped by `HALO` pixels on every side, and return the file."""
    model = onnx.load(str(ONNX_PATH))
    output = model.graph.output[0]
    cropped = helper.make_tensor_value_info("class_map", TensorProto.INT64, (1, HEIGHT - 2 * HALO, WIDTH - 2 * HALO, 1))
    slice_inputs = {"crop_starts": [HALO, HALO], "crop_ends": [HEIGHT - HALO, WIDTH - HALO], "crop_axes": [1, 2]}
    model.graph.initializer.extend(
        numpy_helper.from_array(np.array(values, dtype=np.int64), name) for name, values in slice_inputs.items()
    )
    model.graph.node.append(helper.make_node("Slice", [output.name, *slice_inputs], [cropped.name]))
    del model.graph.output[:]
    model.graph.output.append(cropped)
    onnx.checker.check_model(model)

    path = ONNX_PATH.with_stem(f"{ONNX_PATH.stem}_{HEIGHT - 2 * HALO}")
    onnx.save(model, str(path))
    print(f"onnx written: {path} ({path.stat().st_size / 1e6:.1f} MB)")
    return path


def make_tiles():
    rng = np.random.default_rng(42)
    uniform = rng.uniform(0.0, 1.0, size=(1, HEIGHT, WIDTH, NUM_CHANNELS)).astype(np.float32)
    maxes = np.asarray(MAX_V, dtype=np.float32)
    realistic = (rng.uniform(0.0, 1.0, size=(1, HEIGHT, WIDTH, NUM_CHANNELS)) * maxes).astype(np.float32)
    return {"uniform": uniform, "realistic": realistic}


def add_real_tile(tiles: dict, url: str) -> None:
    import netCDF4

    local = CACHE_DIR / Path(url).name
    if not local.exists():
        print(f"downloading {url}")
        urllib.request.urlretrieve(url, local)
    with netCDF4.Dataset(local, "r") as ds:
        bands = [np.asarray(ds[f]).astype(np.float32, copy=False) for f in FEATURES]
    raw = np.stack(bands, axis=-1)[np.newaxis]
    mins = np.asarray(MIN_V)[None, None, None, :]
    maxes = np.asarray(MAX_V)[None, None, None, :]
    normalized = np.clip((raw + 0.0 - mins) / (maxes - mins), 0.0, None).astype(np.float32)
    tiles["real"] = normalized
    print(f"real tile: {tuple(raw.shape)}")


def validate(unet: tf.keras.Model) -> None:
    import onnxruntime as ort

    session = ort.InferenceSession(str(ONNX_PATH), providers=["CPUExecutionProvider"])
    onnx_input = session.get_inputs()[0]
    onnx_output = session.get_outputs()[0]
    print(f"onnx input:  {onnx_input.name} {list(onnx_input.shape)} {onnx_input.type}")
    print(f"onnx output: {onnx_output.name} {list(onnx_output.shape)} {onnx_output.type}")

    tiles = make_tiles()
    real_tile_url = PRODUCTS[PRODUCT]["real_tile_url"]
    if real_tile_url:
        add_real_tile(tiles, real_tile_url)

    for name, tile in tiles.items():
        tf_probs = unet(tile, training=False).numpy()
        tf_classes = np.argmax(tf_probs, axis=3).astype(np.int64)
        onnx_classes = session.run(None, {onnx_input.name: tile})[0].astype(np.int64)
        onnx_classes = onnx_classes.reshape(HEIGHT, WIDTH)
        flips = int(np.sum(tf_classes != onnx_classes))
        agreement = float(np.mean(tf_classes == onnx_classes))
        dist = {CLASSES[c]: int((onnx_classes == c).sum()) for c in range(6)}
        print(
            f"[{name}] class-map agreement tf vs onnx: {agreement:.6f} ({flips} flipped pixels); distribution: {dist}"
        )
        # synthetic tiles must match exactly; real tiles may flip a handful of
        # near-tie pixels between TF and onnxruntime float32 arithmetic
        min_agreement = 1.0 if name in ("uniform", "realistic") else 0.999
        if agreement < min_agreement:
            sys.exit(f"validation failed for tile {name}: agreement {agreement:.6f}")


def main(product: str | None = None) -> None:
    if tf is None:
        sys.exit("The export needs `tensorflow-cpu`, `tf2onnx`, `h5py`, `netCDF4` and `onnxruntime`.")
    if product:
        set_product(product)
    print(f"product: {PRODUCT}")
    download_weights()
    unet = build_unet()
    load_weights(unet, WEIGHTS_PATH)
    build_onnx(unet)
    validate(unet)
    crop_onnx()
    print("OK")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else None)
