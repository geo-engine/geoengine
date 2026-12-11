import {RasterDataType, RasterDataTypes} from '@geoengine/common';

/** A data type that an operator can output */
export interface OutputDataTypeOption {
    dataType: RasterDataType;
    /** Whether it is the data type of the input */
    isLikeInput: boolean;
}

/**
 * All raster data types, marking the one of the input.
 */
export function outputDataTypeOptions(inputDataType: RasterDataType | undefined): Array<OutputDataTypeOption> {
    return RasterDataTypes.ALL_DATATYPES.map((dataType) => ({dataType, isLikeInput: dataType === inputDataType}));
}
