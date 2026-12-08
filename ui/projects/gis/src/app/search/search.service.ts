import {Injectable, inject} from '@angular/core';
import {CollectionItem, LayerListing, ProviderLayerId} from '@geoengine/api-client';
import {LAYER_DB_PROVIDER_ID, LAYER_DB_ROOT_COLLECTION_ID, LayersService} from '@geoengine/common';
import {OperatorListButtonGroups} from '@geoengine/core';
import {OperatorSearchResult, searchOperators} from './operator-search';
import {PlaceSearchResult} from './place-search';
import {AppConfig} from '../app-config.service';

export interface LayerSearchResult {
    readonly id: ProviderLayerId;
    readonly name: string;
    readonly description: string;
}

/** The fewest characters the geocoder searches for */
const MIN_PLACE_QUERY_LENGTH = 2;

interface GeocoderResponse {
    readonly features: Array<{
        readonly geometry: {readonly coordinates: [number, number]};
        readonly properties: {
            readonly name: string;
            readonly label: string;
            readonly subtype: string;
            readonly class?: string | null;
            readonly zoom: number;
        };
    }>;
}

/**
 * The searches of operators, layers and places, with the settings of `SEARCH` in the config.
 * The searches that ask a server find nothing if the request fails, so that the other searches still work.
 * They reject only if `abortSignal` aborted them, i.e., a newer query replaced them.
 */
@Injectable({providedIn: 'root'})
export class SearchService {
    private readonly config = inject(AppConfig).SEARCH;
    private readonly layersService = inject(LayersService);

    /** Whether the search finds places, i.e., the geocoder has an API key */
    readonly isPlacesSearchEnabled = !!this.config.PLACES.API_KEY;

    /** The operators whose name or description contains `query` */
    operators(groups: OperatorListButtonGroups, query: string): Array<OperatorSearchResult> {
        return searchOperators(groups, query, this.config.OPERATORS.LIMIT);
    }

    /** The layers of the Data Catalog whose name contains `query`, in all of its collections */
    async layers(query: string, abortSignal?: AbortSignal): Promise<Array<LayerSearchResult>> {
        const searchString = query.trim();
        if (!searchString) return [];

        const settings = this.config.LAYERS;
        try {
            const collection = await this.layersService.search(
                {
                    provider: LAYER_DB_PROVIDER_ID,
                    collection: LAYER_DB_ROOT_COLLECTION_ID,
                    searchType: 'fulltext',
                    searchString,
                    limit: settings.REQUEST_LIMIT,
                    offset: 0,
                },
                {signal: abortSignal},
            );
            return collection.items
                .filter((item: CollectionItem): item is CollectionItem & LayerListing => item.type === 'layer')
                .slice(0, settings.LIMIT)
                .map(({id, name, description}) => ({id, name, description}));
        } catch (error) {
            return failed('Layer search', error, abortSignal);
        }
    }

    /** The places whose name matches `query`, those near `center` (lon, lat) first */
    async places(query: string, center: [number, number] | undefined, abortSignal?: AbortSignal): Promise<Array<PlaceSearchResult>> {
        const q = query.trim();
        if (!this.isPlacesSearchEnabled || q.length < MIN_PLACE_QUERY_LENGTH) return [];

        const settings = this.config.PLACES;
        const params = new URLSearchParams({q, lang: settings.LANGUAGE, limit: settings.LIMIT.toString()});
        if (center) {
            params.set('lon', center[0].toFixed(4));
            params.set('lat', center[1].toFixed(4));
        }

        try {
            const response = await fetch(`${settings.URL}?${params.toString()}`, {
                headers: [['X-API-Key', settings.API_KEY]],
                signal: abortSignal,
            });
            if (!response.ok) {
                throw new Error(`Geocoder responded with HTTP ${response.status}`);
            }
            const {features} = (await response.json()) as GeocoderResponse;
            return features.map(({geometry, properties}) => ({
                label: properties.label,
                name: properties.name,
                type: properties.class ?? properties.subtype,
                lon: geometry.coordinates[0],
                lat: geometry.coordinates[1],
                zoom: properties.zoom,
            }));
        } catch (error) {
            return failed('Place search', error, abortSignal);
        }
    }
}

/** No results for a failed search, unless `abortSignal` aborted it */
function failed<T>(search: string, error: unknown, abortSignal: AbortSignal | undefined): Array<T> {
    if (abortSignal?.aborted) {
        throw error;
    }
    console.warn(`${search} failed`, error);
    return [];
}
