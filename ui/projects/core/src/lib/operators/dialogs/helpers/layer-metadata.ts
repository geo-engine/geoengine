import {resource, ResourceRef} from '@angular/core';
import {
    Layer,
    LayerMetadata,
    RasterLayer,
    RasterLayerMetadata,
    VectorColumnDataType,
    VectorLayer,
    VectorLayerMetadata,
} from '@geoengine/common';

/** Loads the metadata of the layers of the project, like the `ProjectService` */
interface LayerMetadataSource {
    layerMetadata(layer: Layer): Promise<LayerMetadata>;
}

/**
 * The metadata of the layer that `layer` selects, as a resource that follows the selection.
 *
 * It is `undefined` without a layer and if the metadata cannot be loaded, since the layer reports that error already.
 */
export function layerMetadataResource(
    projectService: LayerMetadataSource,
    layer: () => VectorLayer | null | undefined,
): ResourceRef<VectorLayerMetadata | undefined>;
export function layerMetadataResource(
    projectService: LayerMetadataSource,
    layer: () => RasterLayer | null | undefined,
): ResourceRef<RasterLayerMetadata | undefined>;
export function layerMetadataResource(
    projectService: LayerMetadataSource,
    layer: () => Layer | null | undefined,
): ResourceRef<LayerMetadata | undefined>;
export function layerMetadataResource(
    projectService: LayerMetadataSource,
    layer: () => Layer | null | undefined,
): ResourceRef<LayerMetadata | undefined> {
    return resource({
        params: () => layer() ?? undefined,
        loader: async ({params}): Promise<LayerMetadata | undefined> => await projectService.layerMetadata(params).catch(() => undefined),
    });
}

/**
 * The names of the columns of a vector layer, only those of the `dataTypes` if given.
 *
 * It is empty for raster layers and without metadata.
 */
export function vectorColumns(metadata: LayerMetadata | undefined, dataTypes?: Array<VectorColumnDataType>): Array<string> {
    if (!(metadata instanceof VectorLayerMetadata)) {
        return [];
    }
    return metadata.dataTypes
        .filter((dataType) => !dataTypes || dataTypes.includes(dataType))
        .keySeq()
        .toArray();
}
