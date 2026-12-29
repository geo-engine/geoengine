import {Injectable, inject} from '@angular/core';
import {boundingExtent, getIntersection, isEmpty} from 'ol/extent';
import {get as olGetProjection, addProjection as olAddProjection} from 'ol/proj';
import {getTransform, transformExtent} from 'ol/proj';
import {register as olProj4Register} from 'ol/proj/proj4';
import OlProjection from 'ol/proj/Projection';
import {Units} from 'ol/proj/Units';
import proj4 from 'proj4';
import {BoundingBox2D as BBoxDict, SpatialReferencesApi} from '@geoengine/api-client';
import {
    bboxDictToExtent,
    extentToBboxDict,
    NamedSpatialReference,
    SpatialReference,
    SpatialReferenceSpecification,
    UserService,
    SrsString,
} from '@geoengine/common';
import {CoreConfig} from '../config.service';

export const WEB_MERCATOR = new NamedSpatialReference('WGS 84 / Pseudomercator', 'EPSG:3857');
export const WGS_84 = new NamedSpatialReference('WGS 84', 'EPSG:4326');

/** Intervals per axis of the grid of points that `reprojectBbox` projects. */
const BBOX_SAMPLE_INTERVALS = 20;

/**
 * Service for managing spatial references and projections
 */
@Injectable({
    providedIn: 'root',
})
export class SpatialReferenceService {
    protected userService = inject(UserService);
    protected readonly config = inject(CoreConfig);

    private specs = new Map<string, SpatialReferenceSpecification>();
    /** Requests that are running, so that a spec is requested only once. */
    private pendingSpecs = new Map<string, Promise<SpatialReferenceSpecification>>();

    constructor() {
        this.registerDefaults();
    }

    /**
     * get the list of known spatial references
     */
    getSpatialReferences(): Array<NamedSpatialReference> {
        const srefs = [];

        for (const spec of this.specs.values()) {
            srefs.push(new NamedSpatialReference(spec.name, spec.spatialReference.srsString));
        }

        srefs.sort((a, b) => a.name.localeCompare(b.name));
        return srefs;
    }

    /**
     * lookup specification by srs string authority:code
     */
    async getSpatialReferenceSpecification(srsString: SrsString): Promise<SpatialReferenceSpecification> {
        const key = srsString.toUpperCase();
        const spec = this.specs.get(key);
        if (spec) {
            return spec;
        }

        let pending = this.pendingSpecs.get(key);
        if (!pending) {
            pending = this.getAndRegisterSpec(srsString).finally(() => this.pendingSpecs.delete(key));
            this.pendingSpecs.set(key, pending);
        }
        return pending;
    }

    getOlProjection(spatialReference: SpatialReference): OlProjection {
        const projection = olGetProjection(spatialReference.srsString);

        if (projection) {
            return projection;
        } else {
            throw new Error(`Projection ${spatialReference.srsString} not found`);
        }
    }

    reprojectExtent(
        extent: [number, number, number, number],
        from: SpatialReference,
        to: SpatialReference,
        /** Points per edge. Without them only the corners count, which misses where an edge bulges out. */
        stops?: number,
    ): [number, number, number, number] {
        return transformExtent(extent, from.srsString, to.srsString, stops) as [number, number, number, number];
    }

    clipBoundsIfAvailable(extent: [number, number, number, number], projection: SpatialReference): [number, number, number, number] {
        try {
            const olProjection = this.getOlProjection(projection);
            return getIntersection(extent, olProjection.getExtent()) as [number, number, number, number];
        } catch (_e) {
            // on error, just return the extent
            return extent;
        }
    }

    /**
     * `bbox` in `to`, within the extent of `to`.
     *
     * Parts of `bbox` can lie outside of the domain of `to`, e.g., beyond the horizon of a geostationary satellite view,
     * where points have no finite coordinates. So a grid of points over `bbox` is projected, and only the finite ones
     * count. If there is none, `bbox` lies completely outside and the result is the extent of `to`.
     */
    reprojectBbox(bbox: BBoxDict, from: SpatialReference, to: SpatialReference): BBoxDict {
        const [minX, minY, maxX, maxY] = bboxDictToExtent(bbox);
        const transform = getTransform(from.srsString, to.srsString);
        if (!transform) {
            throw new Error(`No transformation from ${from.srsString} to ${to.srsString}`);
        }
        const toExtent = this.getOlProjection(to).getExtent();

        const projected: Array<[number, number]> = [];
        for (let i = 0; i <= BBOX_SAMPLE_INTERVALS; i++) {
            for (let j = 0; j <= BBOX_SAMPLE_INTERVALS; j++) {
                const point = [minX + ((maxX - minX) * i) / BBOX_SAMPLE_INTERVALS, minY + ((maxY - minY) * j) / BBOX_SAMPLE_INTERVALS];
                const [x, y] = transform(point);
                if (Number.isFinite(x) && Number.isFinite(y)) {
                    projected.push([x, y]);
                }
            }
        }

        const bounds = projected.length ? boundingExtent(projected) : toExtent;
        const clipped = toExtent ? getIntersection(bounds, toExtent) : bounds;
        return extentToBboxDict((isEmpty(clipped) ? toExtent : clipped) as [number, number, number, number]);
    }

    private registerDefaults(): void {
        this.specs.set(
            'EPSG:4326',
            new SpatialReferenceSpecification({
                name: 'WGS84',
                spatialReference: 'EPSG:4326',
                projString: '+proj=longlat +datum=WGS84 +no_defs +type=crs',
                extent: {
                    lowerLeftCoordinate: {
                        x: -180,
                        y: -90,
                    },
                    upperRightCoordinate: {
                        x: 180,
                        y: 90,
                    },
                },
                axisLabels: ['longitude', 'latitude'],
            }),
        );

        this.specs.set(
            'EPSG:3857',
            new SpatialReferenceSpecification({
                name: 'WGS84 Webmercator',
                spatialReference: 'EPSG:3857',
                projString:
                    '+proj=merc +a=6378137 +b=6378137 +lat_ts=0 +lon_0=0 +x_0=0 +y_0=0 +k=1 +units=m +nadgrids=@null +wktext +no_defs +type=crs',
                extent: {
                    lowerLeftCoordinate: {
                        x: -20037508.34,
                        y: -20037508.34,
                    },
                    upperRightCoordinate: {
                        x: 20037508.34,
                        y: 20037508.34,
                    },
                },
            }),
        );

        for (const sref of this.config.SPATIAL_REFERENCES) {
            if (this.specs.has(sref.SRS_STRING)) continue;
            this.getSpatialReferenceSpecification(sref.SRS_STRING).catch((error: unknown) =>
                console.error(`Could not load the spatial reference ${sref.SRS_STRING}`, error),
            );
        }
    }

    private async getAndRegisterSpec(srsString: SrsString): Promise<SpatialReferenceSpecification> {
        const api = await this.userService.api(SpatialReferencesApi);
        const dict = await api.getSpatialReferenceSpecificationHandler({srsString});
        const spec = SpatialReferenceSpecification.fromDict(dict);

        proj4.defs(spec.spatialReference.srsString, spec.projString);
        const def = proj4.defs(spec.spatialReference.srsString);

        olProj4Register(proj4);

        olAddProjection(
            new OlProjection({
                code: spec.spatialReference.srsString,
                extent: spec.extent,
                units: def?.units as Units,
            }),
        );

        this.specs.set(spec.spatialReference.srsString, spec);
        return spec;
    }
}
