# ReTileParameters

## Properties

Name | Type | Description | Notes
------------ | ------------- | ------------- | -------------
**tile_size** | Option<**Vec<i32>**> | Override the output tile size. If `None`, the configured default tile size is used. | [optional]
**origin** | Option<[**models::Coordinate2D**](Coordinate2D.md)> | Override the output tiling origin: the tiles are anchored at the pixel edge of the source nearest to `origin`. If `None`, the input's tile origin is used, which for a source is its pixel edge nearest to (0, 0). | [optional]

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)


