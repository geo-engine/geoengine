import {Injectable, Signal, computed, inject, signal} from '@angular/core';
import OlFeature from 'ol/Feature';
import OlGeometry from 'ol/geom/Geometry';
import {SpatialReference, Time, TimeStepDuration, UserService} from '@geoengine/common';
import {FeatureSelection, MapState, QueryAbortSignals, defaultTime, defaultTimeStepDuration} from '@geoengine/core';
import {AppConfig} from './app-config.service';

/**
 * The state of the map of EOdyssey: its time, time step and fixed projection.
 *
 * EOdyssey has no project: it starts with the configured defaults and keeps its state in memory,
 * so that nothing of a project of the GIS leaks into it.
 */
@Injectable()
export class EodysseyMapStateService extends MapState {
    private readonly config = inject(AppConfig);
    private readonly userService = inject(UserService);

    private readonly _time = signal<Time>(defaultTime(this.config), {
        equal: (a, b) => a.isSame(b),
    });
    readonly time: Signal<Time> = this._time.asReadonly();

    private readonly _timeStepDuration = signal<TimeStepDuration>(defaultTimeStepDuration(this.config.DEFAULTS.PROJECT.TIMESTEP));
    readonly timeStepDuration: Signal<TimeStepDuration> = this._timeStepDuration.asReadonly();

    readonly spatialReference: Signal<SpatialReference> = signal(
        new SpatialReference(this.config.DEFAULTS.PROJECT.PROJECTION),
    ).asReadonly();

    private readonly _selectedFeature = signal<FeatureSelection>({feature: undefined});
    readonly selectedFeature: Signal<FeatureSelection> = this._selectedFeature.asReadonly();

    private readonly queryAbortSignals = new QueryAbortSignals(
        computed(() => ({
            time: this.time(),
            spatialReference: this.spatialReference(),
            sessionToken: this.userService.sessionToken(),
        })),
    );

    /** Selects a time; an invalid one is ignored, so that no query goes out without a time */
    setTime(time: Time): void {
        if (!time.isValid()) return;
        this._time.set(time);
    }

    setTimeStepDuration(timeStepDuration: TimeStepDuration): void {
        this._timeStepDuration.set(timeStepDuration);
    }

    setSelectedFeature(feature?: OlFeature<OlGeometry>, layerId?: string): void {
        this._selectedFeature.set({feature: feature?.getId(), layerId: feature ? layerId : undefined});
    }

    createQueryAbortSignal(layerId: string): AbortSignal {
        return this.queryAbortSignals.create(layerId);
    }
}
