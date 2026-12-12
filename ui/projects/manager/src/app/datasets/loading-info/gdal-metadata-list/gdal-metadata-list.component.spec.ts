import {TestBed} from '@angular/core/testing';
import {describe, expect, it} from 'vitest';
import {FileNotFoundHandling, GdalMetaDataList, RasterDataType} from '@geoengine/api-client';
import {DatasetsService} from '@geoengine/common';
import {GdalMetadataListComponent} from './gdal-metadata-list.component';

describe('GdalMetadataListComponent', () => {
    function metaData(tileSize: number[]): GdalMetaDataList {
        return {
            type: 'GdalMetaDataList',
            params: [
                {
                    time: {start: 0, end: 1000},
                    cacheTtl: 0,
                    params: {
                        filePath: 'ndvi.tif',
                        rasterbandChannel: 1,
                        geoTransform: {originCoordinate: {x: -180, y: 90}, xPixelSize: 0.1, yPixelSize: -0.1},
                        width: 3600,
                        height: 1800,
                        fileNotFoundHandling: FileNotFoundHandling.NoData,
                        noDataValue: 0,
                        tileSize,
                    },
                },
            ],
            resultDescriptor: {
                bands: [{name: 'ndvi', measurement: {type: 'unitless'}}],
                dataType: RasterDataType.U8,
                spatialReference: 'EPSG:4326',
                spatialGrid: {
                    descriptor: 'source',
                    spatialGrid: {
                        geoTransform: {originCoordinate: {x: -180, y: 90}, xPixelSize: 0.1, yPixelSize: -0.1},
                        gridBounds: {topLeftIdx: {xIdx: 0, yIdx: 0}, bottomRightIdx: {xIdx: 3599, yIdx: 1799}},
                    },
                },
                time: {bounds: null, dimension: {type: 'irregular'}},
            },
        };
    }

    function saved(loaded: GdalMetaDataList): GdalMetaDataList {
        TestBed.configureTestingModule({providers: [{provide: DatasetsService, useValue: {}}]});
        const fixture = TestBed.createComponent(GdalMetadataListComponent);
        fixture.componentRef.setInput('metaData', loaded);
        fixture.detectChanges();
        return fixture.componentInstance.getMetaData() as GdalMetaDataList;
    }

    it('keeps the tile size of the loading info it saves', () => {
        expect(saved(metaData([1024, 2048])).params[0].params?.tileSize).toEqual([1024, 2048]);
    });
});
