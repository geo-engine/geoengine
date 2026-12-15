import {Injectable, inject} from '@angular/core';
import {BoundingBox2D, PlotsApi, WrappedPlotOutput} from '@geoengine/api-client';
import {UUID} from '../datasets/dataset.model';
import {Bindings, bindingsToQueryParameters} from '../processing-graphs/bindings';
import {SpatialReference} from '../spatial-references/spatial-reference.model';
import {Time} from '../time/time.model';
import {UserService} from '../user/user.service';
import {bboxDictToExtent} from '../util/conversions';

@Injectable({
    providedIn: 'root',
})
export class PlotsService {
    private sessionService = inject(UserService);

    /**
     * Computes a plot.
     *
     * If `spatialResolution` is set, raster inputs are read at a coarser overview level, which is faster but less exact.
     * Use this only where an approximation suffices, e.g., for deriving a colorizer.
     * Otherwise, raster inputs are read at their native resolution.
     *
     * Aborting `signal` cancels the request, which also stops the computation in the backend.
     *
     * `bindings` are values for the parameters that the plot's processing graph declares.
     */
    async getPlot(
        id: UUID,
        bbox: BoundingBox2D,
        time: Time,
        spatialResolution?: {x: number; y: number},
        crs?: SpatialReference,
        signal?: AbortSignal,
        bindings?: Bindings,
    ): Promise<WrappedPlotOutput> {
        const plotApi = await this.sessionService.api(PlotsApi);

        return plotApi.getPlotHandler(
            {
                bbox: bboxDictToExtent(bbox).join(','),
                time: time.asRequestString(),
                spatialResolution: spatialResolution ? `${spatialResolution.x},${spatialResolution.y}` : undefined,
                id,
                crs: crs?.srsString,
                bindings: bindingsToQueryParameters(bindings),
            },
            {signal},
        );
    }

    /**
     * Get the plot of a layer of a data connector, e.g. a plot of a project.
     */
    async getLayerPlot(
        provider: UUID,
        layer: string,
        bbox: BoundingBox2D,
        time: Time,
        crs?: SpatialReference,
        signal?: AbortSignal,
        bindings?: Bindings,
    ): Promise<WrappedPlotOutput> {
        const plotApi = await this.sessionService.api(PlotsApi);

        return plotApi.getLayerPlotHandler(
            {
                bbox: bboxDictToExtent(bbox).join(','),
                time: time.asRequestString(),
                provider,
                layer,
                crs: crs?.srsString,
                bindings: bindingsToQueryParameters(bindings),
            },
            {signal},
        );
    }
}
