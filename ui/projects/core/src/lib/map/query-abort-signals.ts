import {Signal, effect, untracked} from '@angular/core';
import {SpatialReference, Time} from '@geoengine/common';
import {optionalEquals} from '../util/equality';

/** What the queries of the layers depend on: when one of them changes, the running queries are obsolete */
export interface QueryConditions {
    readonly time?: Time;
    readonly spatialReference?: SpatialReference;
    readonly sessionToken?: string;
}

/** The queries of a layer under the same conditions, which `abortController` aborts together */
interface LayerQueries {
    readonly conditions: QueryConditions;
    readonly abortController: AbortController;
}

/** Why the queries under `issued` are obsolete under `current`, or `undefined` if they are not */
export function obsoleteQueriesReason(issued: QueryConditions, current: QueryConditions): string | undefined {
    if (!optionalEquals((a: Time, b: Time) => a.isSame(b))(issued.time, current.time)) {
        return 'time changed';
    }
    if (issued.sessionToken !== current.sessionToken) {
        return 'session changed';
    }
    if (!optionalEquals((a: SpatialReference, b: SpatialReference) => a.equals(b))(issued.spatialReference, current.spatialReference)) {
        return 'spatial reference changed';
    }
    return undefined;
}

/**
 * The abort signals of the queries of the layers on a map, see `create`.
 *
 * Must be constructed in an injection context, because it watches `conditions` with an effect.
 */
export class QueryAbortSignals {
    /** The running queries of each layer */
    private readonly layerQueries = new Map<string, LayerQueries>();

    constructor(private readonly conditions: Signal<QueryConditions>) {
        // aborts the running queries as soon as their conditions change, and not only when the next query starts
        effect(() => {
            const current = this.conditions();
            untracked(() => {
                for (const [layerId, queries] of this.layerQueries) {
                    const reason = obsoleteQueriesReason(queries.conditions, current);
                    if (reason) {
                        queries.abortController.abort(reason);
                        this.layerQueries.delete(layerId);
                    }
                }
            });
        });
    }

    /**
     * A signal that aborts the queries of a layer once their results are no longer needed: when a condition that
     * invalidates every running query of that layer changes, i.e. the time, the session or the spatial reference,
     * or when the layer is removed (`abortLayer`).
     *
     * Viewport changes are not part of this: a tile that left the viewport or a zoom level that was zoomed past
     * depends on the tile, not on the map state, and is watched per rendered frame by `TileLoader.cancelUnwanted`.
     *
     * Its reason is the condition that made the queries obsolete, e.g. `'time changed'`, for diagnostics.
     */
    create(layerId: string): AbortSignal {
        const conditions = untracked(this.conditions);
        const queries = this.layerQueries.get(layerId);
        if (queries) {
            // the conditions may have changed before the effect that aborts the queries ran
            const reason = obsoleteQueriesReason(queries.conditions, conditions);
            if (!reason) {
                return queries.abortController.signal;
            }
            queries.abortController.abort(reason);
        }

        const abortController = new AbortController();
        this.layerQueries.set(layerId, {conditions, abortController});
        return abortController.signal;
    }

    /** Aborts the running queries of a layer, e.g. because it was removed */
    abortLayer(layerId: string, reason: string): void {
        this.layerQueries.get(layerId)?.abortController.abort(reason);
        this.layerQueries.delete(layerId);
    }
}
