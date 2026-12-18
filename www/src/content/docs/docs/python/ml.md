---
sidebar_label: ml
title: ml
---

Util functions for machine learning

## MlModelConfig Objects

```python
@dataclass
class MlModelConfig()
```

Configuration for an ml model

#### register\_ml\_model

```python
def register_ml_model(onnx_model: ModelProto,
                      model_config: MlModelConfig,
                      upload_timeout: int = 3600,
                      register_timeout: int = 60) -> MlModelName
```

Uploads an onnx file and registers it as an ml model

#### dims\_to\_list

```python
def dims_to_list(model_dims) -> list[int]
```

The sizes of ONNX dimensions, -1 for dynamic ones

#### model\_dims\_fit

```python
def model_dims_fit(model_dims,
                   shape: MlTensorShape3D,
                   bands_first: bool = False) -> bool
```

Whether the dimensions of an ONNX tensor accept the shape that Geo Engine sends or expects.

A dynamic dimension fits any size, e.g. the height and width of models that run on tiles of any size.
A leading batch dimension is optional; for models of single pixels, it holds the pixels of a tile.
`bands_first` is the order `[bands, y, x]`, instead of `[y, x, bands]`.

#### model\_dim\_to\_tensorshape

```python
def model_dim_to_tensorshape(model_dims)
```

Transform an ONNX dimension into a MlTensorShape3D

#### check\_backend\_constraints

```python
def check_backend_constraints(input_shape: MlTensorShape3D,
                              output_shape: MlTensorShape3D,
                              ge_tile_size=(512, 512))
```

Checks that the shapes match the constraintsof the backend

#### validate\_model\_config

```python
def validate_model_config(onnx_model: ModelProto,
                          *,
                          input_type: RasterDataType,
                          output_type: RasterDataType,
                          input_shape: MlTensorShape3D,
                          out_shape: MlTensorShape3D,
                          bands_first: bool = False)
```

Validates the model config. Raises an exception if the model config is invalid
