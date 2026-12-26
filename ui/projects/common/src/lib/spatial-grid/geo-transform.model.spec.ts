import {describe, expect, it} from 'vitest';
import {Coordinate2D} from '../spatial-features/coordinate.model';
import {GeoTransform} from './geo-transform.model';
import {GridBoundingBox2D} from './grid-bounding-box.model';
import {GridIdx2D} from './grid-idx.model';

describe('GeoTransform', () => {
    it('round-trips grid bounds with an inclusive max', () => {
        // NDVI test dataset: 3600x1800 pixels
        const gt = new GeoTransform(new Coordinate2D([-180, 90]), 0.1, -0.1);
        const gridBounds = new GridBoundingBox2D(new GridIdx2D(0, 0), new GridIdx2D(3599, 1799));

        const result = gt.spatialToGridBounds(gt.gridBoundsToSpatialBounds(gridBounds));

        // JSON, as the API sends it, has no -0
        expect(JSON.stringify(result.toDict())).toBe(JSON.stringify(gridBounds.toDict()));
    });
});
