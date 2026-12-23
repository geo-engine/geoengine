import {Injectable, inject} from '@angular/core';
import {ProcessingGraph} from '@geoengine/api-client';
import {
    ClusteredPointSymbology,
    Dataset,
    DatasetsService,
    Layer,
    LineSymbology,
    PointSymbology,
    PolygonSymbology,
    RandomColorService,
    RasterLayer,
    RasterSymbology,
    VectorDataTypes,
    VectorLayer,
    VectorResultDescriptor,
    VectorSymbology,
    colorToDict,
} from '@geoengine/common';
import {ProjectService} from '../project/project.service';

/**
 * Loads datasets as models of the UI and adds them to the map.
 *
 * The requests themselves are in the `DatasetsService` and the `UploadsService` of common.
 */
@Injectable({
    providedIn: 'root',
})
export class DatasetService {
    protected datasetsService = inject(DatasetsService);
    protected projectService = inject(ProjectService);
    protected randomColorService = inject(RandomColorService);

    async getDatasets(offset = 0, limit = 20): Promise<Array<Dataset>> {
        const listings = await this.datasetsService.getDatasets(offset, limit);
        return listings.map((listing) => Dataset.fromDict(listing));
    }

    async getDataset(name: string): Promise<Dataset> {
        return Dataset.fromDict(await this.datasetsService.getDataset(name));
    }

    async addDatasetToMap(dataset: Dataset): Promise<void> {
        await this.addDatasetToMapWithSourceProcessingGraph(dataset, dataset.createSourceProcessingGraph());
    }

    async addDatasetToMapWithSourceProcessingGraph(dataset: Dataset, processingGraph: ProcessingGraph): Promise<void> {
        const processingGraphId = await this.projectService.registerProcessingGraph(processingGraph);
        await this.projectService.addLayer(this.createLayer(processingGraphId, dataset));
    }

    createLayer(processingGraphId: string, dataset: Dataset): Layer {
        if (dataset.resultDescriptor.getTypeString() === 'Raster') {
            const symbology = dataset.symbology as RasterSymbology;
            return new RasterLayer({
                processingGraphId,
                name: dataset.displayName,
                symbology: symbology
                    ? symbology
                    : RasterSymbology.fromRasterSymbologyDict({
                          type: 'raster',
                          opacity: 1.0,
                          rasterColorizer: {
                              type: 'singleBand',
                              band: 0,
                              bandColorizer: {
                                  type: 'linearGradient',
                                  breakpoints: [
                                      {value: 1, color: [0, 0, 0, 255]},
                                      {value: 255, color: [255, 255, 255, 255]},
                                  ],
                                  overColor: [255, 255, 255, 127],
                                  underColor: [0, 0, 0, 127],
                                  noDataColor: [0, 0, 0, 0],
                              },
                          },
                      }),
                isLegendVisible: false,
                isVisible: true,
            });
        } else {
            const resultDescriptor = dataset.resultDescriptor as VectorResultDescriptor;

            let symbology: VectorSymbology;

            switch (resultDescriptor.dataType) {
                case VectorDataTypes.MultiPoint:
                    symbology = (dataset.symbology as PointSymbology)
                        ? (dataset.symbology as PointSymbology)
                        : ClusteredPointSymbology.fromPointSymbologyDict({
                              type: 'point',
                              radius: {
                                  type: 'static',
                                  value: PointSymbology.DEFAULT_POINT_RADIUS,
                              },
                              stroke: {
                                  width: {
                                      type: 'static',
                                      value: 1,
                                  },
                                  color: {
                                      type: 'static',
                                      color: [0, 0, 0, 255],
                                  },
                              },
                              fillColor: {
                                  type: 'static',
                                  color: colorToDict(this.randomColorService.getRandomColorRgba()),
                              },
                          });
                    break;
                case VectorDataTypes.MultiLineString:
                    symbology = (dataset.symbology as LineSymbology)
                        ? (dataset.symbology as LineSymbology)
                        : LineSymbology.fromLineSymbologyDict({
                              type: 'line',
                              stroke: {
                                  width: {type: 'static', value: 1},
                                  color: {
                                      type: 'static',
                                      color: colorToDict(this.randomColorService.getRandomColorRgba()),
                                  },
                              },
                              autoSimplified: true,
                          });
                    break;
                case VectorDataTypes.MultiPolygon:
                    symbology = (dataset.symbology as PolygonSymbology)
                        ? (dataset.symbology as PolygonSymbology)
                        : PolygonSymbology.fromPolygonSymbologyDict({
                              type: 'polygon',
                              stroke: {
                                  width: {
                                      type: 'static',
                                      value: 1,
                                  },
                                  color: {
                                      type: 'static',
                                      color: [0, 0, 0, 255],
                                  },
                              },
                              fillColor: {
                                  type: 'static',
                                  color: colorToDict(this.randomColorService.getRandomColorRgba()),
                              },
                              autoSimplified: true,
                          });
                    break;
                default:
                    throw Error('unknown symbology type');
            }

            return new VectorLayer({
                processingGraphId: processingGraphId,
                name: dataset.displayName,
                symbology,
                isLegendVisible: false,
                isVisible: true,
            });
        }
    }
}
