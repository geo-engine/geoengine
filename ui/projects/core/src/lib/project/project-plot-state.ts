import {Injector, ResourceRef, Signal, computed, linkedSignal, resource, untracked} from '@angular/core';
import {ResponseError, WrappedPlotOutput} from '@geoengine/api-client';
import {
    GeoEngineError,
    NotificationService,
    PROJECTS_PROVIDER_ID,
    Plot,
    PlotsService,
    SpatialReference,
    Time,
    extentToBboxDict,
} from '@geoengine/common';
import {LoadingState} from './loading-state.model';
import {loadingStateOf} from './project-layer-state';
import type {ViewportSize} from '../map/map.service';
import {abortableDelay} from '../util/abortable-delay';

/**
 * The state of a plot of the project: its data for the view of the map, and the error if it could not be computed.
 */
export interface PlotState {
    readonly plot: Plot;
    /** The output of the last computation, which stays while the next one runs */
    readonly data: Signal<WrappedPlotOutput | undefined>;
    /** The error of the last computation, `undefined` if it succeeded */
    readonly error: Signal<GeoEngineError | undefined>;
    readonly status: Signal<LoadingState>;
}

/** What the state of a plot needs from the project and its services */
export interface PlotStateContext {
    readonly time: Signal<Time | undefined>;
    readonly spatialReference: Signal<SpatialReference | undefined>;
    readonly viewport: Signal<ViewportSize>;
    /** How long the plot waits for further changes of the view before it is computed, in milliseconds */
    readonly debounceMs: number;
    readonly plotsService: PlotsService;
    readonly notificationService: NotificationService;
    /** The injector of the resource, which lives until `destroy` */
    readonly injector: Injector;
}

/** What a plot is computed for */
interface PlotQuery {
    readonly time: Time;
    readonly spatialReference: SpatialReference;
    readonly viewport: ViewportSize;
}

/**
 * The state of a plot of the project, see `PlotState`, which the `ProjectService` creates for each of its plots.
 */
export class ProjectPlotState implements PlotState {
    private readonly dataResource: ResourceRef<WrappedPlotOutput | undefined>;
    readonly data: Signal<WrappedPlotOutput | undefined>;
    readonly error: Signal<GeoEngineError | undefined>;
    readonly status: Signal<LoadingState>;

    constructor(
        readonly plot: Plot,
        context: PlotStateContext,
    ) {
        this.dataResource = resource({
            params: (): PlotQuery | undefined => {
                const time = context.time();
                const spatialReference = context.spatialReference();
                return time && spatialReference ? {time, spatialReference, viewport: context.viewport()} : undefined;
            },
            loader: async ({params: query, abortSignal}) => {
                // waits for further changes, e.g., while the map moves
                await abortableDelay(context.debounceMs, abortSignal);
                try {
                    // TODO: add image size for png
                    // no resolution, so that the plot is computed on the native resolution of the data
                    return await context.plotsService.getLayerPlot(
                        PROJECTS_PROVIDER_ID,
                        plot.id,
                        extentToBboxDict(query.viewport.extent),
                        query.time,
                        query.spatialReference,
                        abortSignal,
                    );
                } catch (error) {
                    if (abortSignal.aborted) {
                        throw error;
                    }
                    const plotError = await plotErrorFromResponse(error);
                    context.notificationService.error(`${plot.name}: ${plotError.name} ${plotError.message}`);
                    throw plotError;
                }
            },
            injector: context.injector,
        });

        this.data = linkedSignal<WrappedPlotOutput | undefined, WrappedPlotOutput | undefined>({
            source: () => (this.dataResource.hasValue() ? this.dataResource.value() : undefined),
            computation: (data, previous) => data ?? previous?.value,
        });
        this.error = computed(() => {
            const error = this.dataResource.error();
            return error instanceof GeoEngineError ? error : undefined;
        });
        this.status = computed(() => loadingStateOf(this.dataResource.status()));
    }

    /** Computes the plot again, e.g., after an error */
    reload(): void {
        untracked(() => this.dataResource.reload());
    }

    destroy(): void {
        this.dataResource.destroy();
    }
}

/**
 * Extracts the backend error of a failed plot request.
 */
export async function plotErrorFromResponse(error: unknown): Promise<GeoEngineError> {
    if (error instanceof GeoEngineError) {
        return error;
    }

    if (!(error instanceof ResponseError)) {
        return new GeoEngineError('Error', error instanceof Error ? error.message : String(error));
    }

    const errorDict: unknown = await error.response.json().catch(() => undefined);

    if (
        typeof errorDict === 'object' &&
        errorDict !== null &&
        'error' in errorDict &&
        'message' in errorDict &&
        typeof errorDict.error === 'string' &&
        typeof errorDict.message === 'string'
    ) {
        return GeoEngineError.fromDict({error: errorDict.error, message: errorDict.message});
    }

    return new GeoEngineError(`${error.response.status}`, error.response.statusText);
}
