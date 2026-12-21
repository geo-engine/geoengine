import {TestBed} from '@angular/core/testing';
import {beforeEach, describe, expect, it, vi} from 'vitest';
import {BoundingBox2D as BBoxDict, SpatialReferenceSpecification as SpatialReferenceSpecificationDict} from '@geoengine/api-client';
import {SpatialReference, UserService} from '@geoengine/common';
import {CoreConfig, DEFAULT_CORE_CONFIG} from '../config.service';
import {SpatialReferenceService, WEB_MERCATOR, WGS_84} from './spatial-reference.service';

/** The edge of the full disk of Meteosat, as the backend serves it */
const HALF_DISK = 5_570_248.477_339_745;

const GEOS: SpatialReferenceSpecificationDict = {
    name: 'GEOS - GEOstationary Satellite',
    spatialReference: 'SR-ORG:81',
    projString: '+proj=geos +lon_0=0 +h=35785831 +x_0=0 +y_0=0 +ellps=WGS84 +units=m +no_defs +type=crs',
    extent: {
        lowerLeftCoordinate: {x: -HALF_DISK, y: -HALF_DISK},
        upperRightCoordinate: {x: HALF_DISK, y: HALF_DISK},
    },
};

const bbox = (minX: number, minY: number, maxX: number, maxY: number): BBoxDict => ({
    lowerLeftCoordinate: {x: minX, y: minY},
    upperRightCoordinate: {x: maxX, y: maxY},
});

const coordinates = (b: BBoxDict): Array<number> => [
    b.lowerLeftCoordinate.x,
    b.lowerLeftCoordinate.y,
    b.upperRightCoordinate.x,
    b.upperRightCoordinate.y,
];

describe('SpatialReferenceService', () => {
    let service: SpatialReferenceService;
    const geos = new SpatialReference(GEOS.spatialReference);

    beforeEach(async () => {
        const getSpatialReferenceSpecificationHandler = vi.fn().mockResolvedValue(GEOS);
        TestBed.configureTestingModule({
            providers: [
                SpatialReferenceService,
                {provide: CoreConfig, useValue: {...DEFAULT_CORE_CONFIG, SPATIAL_REFERENCES: []}},
                {provide: UserService, useValue: {api: vi.fn().mockResolvedValue({getSpatialReferenceSpecificationHandler})}},
            ],
        });
        service = TestBed.inject(SpatialReferenceService);
        await service.getSpatialReferenceSpecification(GEOS.spatialReference);
    });

    it('reprojects the world into the finite disk of a geostationary satellite view', () => {
        const disk = coordinates(service.reprojectBbox(bbox(-180, -90, 180, 90), WGS_84.spatialReference, geos));

        for (const value of disk) {
            expect(Number.isFinite(value)).toBe(true);
            expect(Math.abs(value)).toBeLessThanOrEqual(HALF_DISK);
        }
        // the Earth fills most of the disk
        expect(disk[2] - disk[0]).toBeGreaterThan(HALF_DISK);
        expect(disk[3] - disk[1]).toBeGreaterThan(HALF_DISK);
    });

    it('reprojects Europe into a box on the disk of a geostationary satellite view', () => {
        const [minX, minY, maxX, maxY] = coordinates(service.reprojectBbox(bbox(-10, 35, 30, 60), WGS_84.spatialReference, geos));

        expect(minX).toBeGreaterThan(-HALF_DISK);
        expect(minY).toBeGreaterThan(0);
        expect(maxX).toBeLessThan(HALF_DISK);
        expect(maxY).toBeLessThan(HALF_DISK);
        expect(minX).toBeLessThan(maxX);
        expect(minY).toBeLessThan(maxY);
    });

    it('reprojects bounds beyond the horizon into the extent of a geostationary satellite view', () => {
        const disk = coordinates(service.reprojectBbox(bbox(120, 0, 150, 30), WGS_84.spatialReference, geos));

        expect(disk).toEqual([-HALF_DISK, -HALF_DISK, HALF_DISK, HALF_DISK]);
    });

    it('reprojects the disk of a geostationary satellite view back into finite bounds', () => {
        const [minX, minY, maxX, maxY] = coordinates(
            service.reprojectBbox(bbox(-HALF_DISK, -HALF_DISK, HALF_DISK, HALF_DISK), geos, WGS_84.spatialReference),
        );

        for (const value of [minX, minY, maxX, maxY]) {
            expect(Number.isFinite(value)).toBe(true);
        }
        expect(minX).toBeGreaterThan(-90);
        expect(maxX).toBeLessThan(90);
    });

    it('reprojects the world into Web Mercator as its extent', () => {
        const extent = coordinates(service.reprojectBbox(bbox(-180, -90, 180, 90), WGS_84.spatialReference, WEB_MERCATOR.spatialReference));

        expect(extent[0]).toBeCloseTo(-20037508.34, 0);
        expect(extent[1]).toBeCloseTo(-20037508.34, 0);
        expect(extent[2]).toBeCloseTo(20037508.34, 0);
        expect(extent[3]).toBeCloseTo(20037508.34, 0);
    });
});
