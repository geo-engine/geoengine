# RasterStackerParameters

## Properties

Name | Type | Description | Notes
------------ | ------------- | ------------- | -------------
**rename_bands** | [**models::RenameBands**](RenameBands.md) | Strategy for deriving output band names.  - `default`: appends ` (n)` with the smallest `n` that avoids a conflict. - `suffix`: appends one suffix per input. - `rename`: explicitly provides names for all resulting bands. | 
**output_origin** | Option<[**models::Coordinate2D**](Coordinate2D.md)> | Override the origin of the stacked output grid: it is anchored at the pixel edge of the first input nearest to `outputOrigin`. If `None`, the first input's tile origin is used, which for a source is its pixel edge nearest to (0, 0). | [optional]

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)


