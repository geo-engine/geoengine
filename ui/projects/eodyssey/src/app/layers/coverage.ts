import {equals, squaredDistance} from 'ol/coordinate';
import {buffer, containsExtent} from 'ol/extent';
import type {Extent} from 'ol/extent';
import GeoJSON from 'ol/format/GeoJSON';
import MultiPolygon from 'ol/geom/MultiPolygon';
import Polygon from 'ol/geom/Polygon';
import {toLonLat, transformExtent} from 'ol/proj';
import type Projection from 'ol/proj/Projection';

export interface GeographicCenter {
    longitude: number;
    latitude: number;
}

/** Coverage geometries remain in GeoJSON's WGS84 longitude/latitude coordinates. */
export type GeographicCoverage = Polygon | MultiPolygon;

export interface MapViewport {
    extent: Extent;
    projection: Projection;
}

const geoJSON = new GeoJSON();

/** Read the bootstrapper's edv:coverage metadata, ignoring unusable geometries. */
export function parseCoverage(value: string | undefined): GeographicCoverage | undefined {
    if (!value) return undefined;
    try {
        const geometry = geoJSON.readGeometry(value, {dataProjection: 'EPSG:4326', featureProjection: 'EPSG:4326'});
        if (!(geometry instanceof Polygon || geometry instanceof MultiPolygon)) return undefined;
        // OpenLayers reads GeoJSON but is not a validator. Keep basic guards for catalogue metadata.
        if (!geometry.getFlatCoordinates().every(Number.isFinite) || !containsExtent([-180, -90, 180, 90], geometry.getExtent()))
            return undefined;
        const polygons = geometry instanceof Polygon ? [geometry] : geometry.getPolygons();
        return polygons.length && polygons.every(isUsablePolygon) ? geometry : undefined;
    } catch {
        return undefined;
    }
}

/** Boundary points count as covered; holes exclude their interior but include their boundary. */
export function coverageContains(coverage: GeographicCoverage, center: GeographicCenter): boolean {
    if (!Number.isFinite(center.longitude) || !Number.isFinite(center.latitude) || center.latitude < -90 || center.latitude > 90)
        return false;
    const coordinate = toLonLat([center.longitude, center.latitude], 'EPSG:4326');
    // Both representations of the antimeridian describe the same map center.
    const coordinates = Math.abs(coordinate[0]) === 180 ? [coordinate, [-coordinate[0], coordinate[1]]] : [coordinate];
    return coordinates.some(
        (point) =>
            coverage.intersectsCoordinate(point) ||
            // intersectsCoordinate excludes boundaries; getClosestPoint also covers hole boundaries.
            squaredDistance(point, coverage.getClosestPoint(point)) <= 1e-20,
    );
}

/** Metres in a degree of latitude where it is shortest, at the equator. */
const METRES_PER_DEGREE_LATITUDE = 110_574;
/** Metres in a degree of longitude on the equator of a sphere with the WGS 84 major radius; never more than on the ellipsoid. */
const METRES_PER_DEGREE_LONGITUDE = 111_320;

/**
 * Match the unwrapped coverage of the map's OGC tiles. A touching edge counts as overlap.
 * Imagery reaches up to `margin` metres beyond the coverage (`edv:coverageMargin`), e.g. tiles overlapping a UTM zone edge,
 * so the view counts as outside only if no part of it is that close to the coverage.
 */
export function viewportOutsideCoverage(coverage: GeographicCoverage, viewport: MapViewport, margin = 0): boolean {
    const extent = transformExtent(viewport.extent, viewport.projection, 'EPSG:4326', 8);
    return extent.every(Number.isFinite) && !coverage.intersectsExtent(buffer(widen(extent, margin), 1e-10));
}

/** Widen a longitude/latitude extent by at least `margin` metres on every side. */
function widen([west, south, east, north]: Extent, margin: number): Extent {
    if (margin <= 0) return [west, south, east, north];
    const latitudeDegrees = margin / METRES_PER_DEGREE_LATITUDE;
    const widenedSouth = Math.max(south - latitudeDegrees, -90);
    const widenedNorth = Math.min(north + latitudeDegrees, 90);
    // a degree of longitude is shortest at the latitude farthest from the equator
    const cosine = Math.cos((Math.max(Math.abs(widenedSouth), Math.abs(widenedNorth)) * Math.PI) / 180);
    const longitudeDegrees = Math.min(margin / (METRES_PER_DEGREE_LONGITUDE * cosine), 360);
    return [west - longitudeDegrees, widenedSouth, east + longitudeDegrees, widenedNorth];
}

function isUsablePolygon(polygon: Polygon): boolean {
    const rings = polygon.getLinearRings();
    return (
        rings.length > 0 &&
        rings.every(
            (ring) =>
                ring.getCoordinates().length >= 4 &&
                equals(ring.getFirstCoordinate(), ring.getLastCoordinate()) &&
                Math.abs(ring.getArea()) > 5e-13,
        )
    );
}
