import {ComponentFixture, TestBed} from '@angular/core/testing';
import {beforeEach, describe, expect, it} from 'vitest';
import {FileNotFoundHandling, GdalMetaDataList, RasterDataType} from '@geoengine/api-client';
import {DatasetsService} from '@geoengine/common';
import {ErrorSnackBarService} from '../../../util/error-snack-bar.service';
import {GdalMetadataListComponent} from './gdal-metadata-list.component';

describe('GdalMetadataListComponent', () => {
    beforeEach(() => {
        TestBed.configureTestingModule({
            providers: [
                {provide: DatasetsService, useValue: {}},
                {provide: ErrorSnackBarService, useValue: {}},
            ],
        });
    });

    function metaData(tileSize: number[] | null): GdalMetaDataList {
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
            tileSize,
        };
    }

    function render(loaded: GdalMetaDataList): ComponentFixture<GdalMetadataListComponent> {
        const fixture = TestBed.createComponent(GdalMetadataListComponent);
        fixture.componentRef.setInput('metaData', loaded);
        fixture.detectChanges();
        return fixture;
    }

    function rendered(rows: number | null, columns: number | null): {invalid: boolean; errors: string[]} {
        const fixture = render(metaData(null));
        const form = fixture.componentInstance.form;
        form.controls.tileSize.setValue({rows, columns});
        fixture.detectChanges();
        const errors = Array.from((fixture.nativeElement as HTMLElement).querySelectorAll('mat-error')).map(
            (error) => error.textContent?.trim() ?? '',
        );
        return {invalid: form.controls.tileSize.invalid, errors};
    }

    it('keeps the tile size of the meta data it saves', () => {
        const saved = (loaded: GdalMetaDataList): GdalMetaDataList => render(loaded).componentInstance.getMetaData() as GdalMetaDataList;

        expect(saved(metaData([1024, 2048])).tileSize).toEqual([1024, 2048]);
        expect(saved(metaData(null)).tileSize).toBeNull();
    });

    it('shows an error for a tile size with only one axis', () => {
        expect(rendered(1024, null)).toEqual({invalid: true, errors: ['Set both tile rows and columns, or neither.']});
        expect(rendered(null, null)).toEqual({invalid: false, errors: []});
        expect(rendered(1024, 2048)).toEqual({invalid: false, errors: []});
    });

    it('accepts only whole pixels as tile size', () => {
        expect(rendered(1024.5, 1024).invalid).toBe(true);
        expect(rendered(1024, 1024.5).invalid).toBe(true);
        expect(rendered(0, 1024).invalid).toBe(true);
    });
});
