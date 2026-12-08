# TimeStepFootprint

## Properties

Name | Type | Description | Notes
------------ | ------------- | ------------- | -------------
**time** | [**models::TimeInterval**](TimeInterval.md) |  | 
**status** | [**models::TimeStepFootprintStatus**](TimeStepFootprintStatus.md) |  | 
**bounds** | [**Vec<models::SpatialPartition2D>**](SpatialPartition2D.md) | The boxes in which the step may have data. Empty if the status is not `data`, or if only the time steps were asked for (`includeAreas=false`). | 

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)


