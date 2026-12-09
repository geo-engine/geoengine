import {HttpEvent} from '@angular/common/http';
import {Injectable, inject} from '@angular/core';
import {defer, from, Observable} from 'rxjs';
import {map, mergeMap} from 'rxjs/operators';
import {ProcessingGraph} from '@geoengine/api-client';
import {
    ClusteredPointSymbology,
    Dataset,
    Layer,
    LineSymbology,
    PointSymbology,
    PolygonSymbology,
    RandomColorService,
    RasterLayer,
    RasterSymbology,
    UserService,
    VectorDataTypes,
    VectorLayer,
    VectorResultDescriptor,
    VectorSymbology,
    colorToDict,
} from '@geoengine/common';
import {
    AutoCreateDatasetDict,
    DatasetNameResponseDict,
    UploadFileLayersResponseDict,
    UploadFilesResponseDict,
    UploadResponseDict,
    UUID,
} from '../backend/backend.model';
import {BackendService} from '../backend/backend.service';
import {ProjectService} from '../project/project.service';

@Injectable({
    providedIn: 'root',
})
export class DatasetService {
    protected backend = inject(BackendService);
    protected userService = inject(UserService);
    protected projectService = inject(ProjectService);
    protected randomColorService = inject(RandomColorService);

    /** The token of the session for a request, once there is a session */
    private sessionToken(): Observable<UUID> {
        return defer(() => this.userService.getSessionToken());
    }

    getDatasets(offset = 0, limit = 20): Observable<Array<Dataset>> {
        return this.sessionToken().pipe(
            mergeMap((token) => this.backend.getDatasets(token, offset, limit)),
            map((datasetDicts) => datasetDicts.map((dict) => Dataset.fromDict(dict))),
        );
    }

    getDataset(name: string): Observable<Dataset> {
        return this.sessionToken().pipe(
            mergeMap((token) => this.backend.getDataset(token, name)),
            map((dict) => Dataset.fromDict(dict)),
        );
    }
    upload(form: FormData): Observable<HttpEvent<UploadResponseDict>> {
        return this.sessionToken().pipe(mergeMap((token) => this.backend.upload(token, form)));
    }

    getUploadFiles(uploadId: UUID): Observable<UploadFilesResponseDict> {
        return this.sessionToken().pipe(mergeMap((token) => this.backend.getUploadFiles(token, uploadId)));
    }

    getUploadFileLayers(uploadId: UUID, fileName: string): Observable<UploadFileLayersResponseDict> {
        return this.sessionToken().pipe(mergeMap((token) => this.backend.getUploadFileLayers(token, uploadId, fileName)));
    }

    autoCreateDataset(create: AutoCreateDatasetDict): Observable<DatasetNameResponseDict> {
        return this.sessionToken().pipe(mergeMap((token) => this.backend.autoCreateDataset(token, create)));
    }

    addDatasetToMap(dataset: Dataset): Observable<void> {
        const processingGraph = dataset.createSourceProcessingGraph();
        return this.addDatasetToMapWithSourceProcessingGraph(dataset, processingGraph);
    }

    addDatasetToMapWithSourceProcessingGraph(dataset: Dataset, processingGraph: ProcessingGraph): Observable<void> {
        return this.createLayerFromDatasetWithProcessingGraph(dataset, processingGraph).pipe(
            mergeMap((layer) => this.projectService.addLayer(layer)),
            map(() => undefined),
        );
    }

    createLayerFromDataset(dataset: Dataset): Observable<Layer> {
        const processingGraph = dataset.createSourceProcessingGraph();
        return this.createLayerFromDatasetWithProcessingGraph(dataset, processingGraph);
    }

    createLayerFromDatasetWithProcessingGraph(dataset: Dataset, processingGraph: ProcessingGraph): Observable<Layer> {
        return from(this.projectService.registerProcessingGraph(processingGraph)).pipe(
            map((processingGraphId) => this.createLayer(processingGraphId, dataset)),
        );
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
