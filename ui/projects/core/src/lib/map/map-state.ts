import {Signal} from '@angular/core';
import OlFeature from 'ol/Feature';
import OlGeometry from 'ol/geom/Geometry';
import {SpatialReference, Time, TimeStepDuration} from '@geoengine/common';

export type FeatureId = string | number;

export interface FeatureSelection {
    feature?: FeatureId;
    /** The layer of the feature, if known */
    layerId?: string;
}

/**
 * What the map and the footprints need to know, whoever keeps it: the project of the GIS or an app itself.
 *
 * Provide it in the app, e.g. `{provide: MapState, useExisting: ProjectService}`.
 */
export abstract class MapState {
    abstract readonly time: Signal<Time | undefined>;
    abstract readonly spatialReference: Signal<SpatialReference | undefined>;
    abstract readonly timeStepDuration: Signal<TimeStepDuration | undefined>;
    abstract readonly selectedFeature: Signal<FeatureSelection>;

    abstract setSelectedFeature(feature?: OlFeature<OlGeometry>, layerId?: string): void;

    /** A signal that aborts the queries of a layer once their results are no longer needed, see `QueryAbortSignals` */
    abstract createQueryAbortSignal(layerId: string): AbortSignal;
}
