import {beforeAll, describe, expect, inject, it} from 'vitest';
import {AddLayer, Configuration, LayersApi, ResponseError, SessionApi} from '@geoengine/api-client';
import {LAYER_DB_PROVIDER_ID, LAYER_DB_ROOT_COLLECTION_ID} from '@geoengine/common';
import {tileQueryParameters} from '@geoengine/core';
// declares the URL of the Geo Engine of the tests that `inject` provides
import '../../../../../testing/integration';
import {CLOUD_COVER_DECLARATION, cloudCoverParameters, declaresCloudCover} from './cloud-cover';

/**
 * The names of the maximum cloud cover on the wire. The backend ignores unknown query parameters, so a renamed parameter
 * would leave the tiles unfiltered while the dates follow it; these tests tie the names of the UI to what the backend binds.
 *
 * The test data has no dataset that `MultiBandGdalSource` reads and no layer that declares the maximum cloud cover, so
 * the tests add both: an internal multi-band dataset without tiles, which renders empty tiles, and a layer over it. An
 * internal dataset cannot filter its items, so its tiles fail with the maximum cloud cover bound, and only then.
 */

/** The name of the dataset of the tests, unique in the database that the integration tests share */
const DATA = `cloud_cover_${crypto.randomUUID().replaceAll('-', '')}`;

/** An internal dataset that `MultiBandGdalSource` reads, without tiles, in the format of the API */
const DATASET = {
    dataPath: {volume: 'test_data'},
    definition: {
        properties: {
            name: DATA,
            displayName: 'Cloud cover test',
            description: 'A dataset of the cloud cover integration test',
            sourceOperator: 'MultiBandGdalSource',
        },
        metaData: {
            type: 'GdalMultiBand',
            resultDescriptor: {
                dataType: 'U8',
                spatialReference: 'EPSG:4326',
                time: {bounds: {start: 1_396_310_400_000, end: 1_398_902_400_000}, dimension: {type: 'irregular'}},
                spatialGrid: {
                    descriptor: 'source',
                    spatialGrid: {
                        geoTransform: {originCoordinate: {x: -180, y: 90}, xPixelSize: 0.1, yPixelSize: -0.1},
                        gridBounds: {topLeftIdx: {xIdx: 0, yIdx: 0}, bottomRightIdx: {xIdx: 3599, yIdx: 1799}},
                    },
                },
                bands: [{name: 'ndvi', measurement: {type: 'unitless'}}],
            },
        },
    },
};

const SYMBOLOGY: AddLayer['symbology'] = {
    type: 'raster',
    opacity: 1,
    rasterColorizer: {
        type: 'singleBand',
        band: 0,
        bandColorizer: {
            type: 'linearGradient',
            breakpoints: [
                {value: 0, color: [0, 0, 0, 255]},
                {value: 255, color: [255, 255, 255, 255]},
            ],
            noDataColor: [0, 0, 0, 0],
            underColor: [0, 0, 0, 0],
            overColor: [255, 255, 255, 255],
        },
    },
};

function layer(name: string, metadata: Record<string, string>): AddLayer {
    return {
        name,
        description: 'A layer of the cloud cover integration test',
        processingGraph: {type: 'Raster', operator: {type: 'MultiBandGdalSource', params: {data: DATA}}},
        symbology: SYMBOLOGY,
        metadata,
    };
}

describe('the maximum cloud cover with a Geo Engine', () => {
    const apiUrl = inject('geoengineApiUrl');
    let token: string;
    let layersApi: LayersApi;
    let declaring: string;
    let undeclared: string;

    /** The message of the backend instead of the generic one of the client */
    async function withMessage<T>(request: Promise<T>): Promise<T> {
        try {
            return await request;
        } catch (error) {
            throw error instanceof ResponseError ? new Error(await error.response.text()) : error;
        }
    }

    beforeAll(async () => {
        // the admin of the development settings, who may add layers to the layer database
        const session = await new SessionApi(new Configuration({basePath: apiUrl})).loginHandler({
            userCredentials: {email: 'admin@localhost', password: 'adminadmin'},
        });
        token = session.id;
        const created = await fetch(`${apiUrl}/dataset`, {
            method: 'POST',
            headers: [
                ['Authorization', `Bearer ${token}`],
                ['Content-Type', 'application/json'],
            ],
            body: JSON.stringify(DATASET),
        });
        if (!created.ok) throw new Error(await created.text());
        layersApi = new LayersApi(new Configuration({basePath: apiUrl, accessToken: token}));
        const suffix = crypto.randomUUID();
        declaring = (
            await withMessage(
                layersApi.addLayer({
                    collection: LAYER_DB_ROOT_COLLECTION_ID,
                    addLayer: layer(`declaring ${suffix}`, {[CLOUD_COVER_DECLARATION]: JSON.stringify([DATA])}),
                }),
            )
        ).id;
        undeclared = (
            await withMessage(layersApi.addLayer({collection: LAYER_DB_ROOT_COLLECTION_ID, addLayer: layer(`undeclared ${suffix}`, {})}))
        ).id;
    });

    it('is declared in the layer metadata under the key the UI looks for', async () => {
        expect(declaresCloudCover((await layersApi.layerHandler({provider: LAYER_DB_PROVIDER_ID, layer: declaring})).metadata)).toBe(true);
        expect(declaresCloudCover((await layersApi.layerHandler({provider: LAYER_DB_PROVIDER_ID, layer: undeclared})).metadata)).toBe(
            false,
        );
    });

    it('binds the parameters of the UI into the graph of a declaring layer, and refuses them for another layer', async () => {
        const graph = async (layerId: string, maxCloudCover: number, declared: boolean): Promise<string> =>
            (
                await layersApi.layerToProcessingGraphIdHandler({
                    provider: LAYER_DB_PROVIDER_ID,
                    layer: layerId,
                    ...cloudCoverParameters(maxCloudCover, declared),
                })
            ).id;

        const stored = await graph(declaring, 100, true);
        const filtered = await graph(declaring, 20, true);
        expect(filtered).not.toBe(stored);
        expect(await graph(declaring, 20.5, true)).not.toBe(filtered);

        // the UI sends nothing for a layer without the declaration, which the backend would refuse
        await expect(graph(undeclared, 20, false)).resolves.toBeTypeOf('string');
        const refused = await layersApi
            .layerToProcessingGraphIdHandler({provider: LAYER_DB_PROVIDER_ID, layer: undeclared, maxCloudCover: 20})
            .then(
                () => undefined,
                (error: unknown) => error,
            );
        expect(refused).toBeInstanceOf(ResponseError);
        expect((refused as ResponseError).response.status).toBe(400);
    });

    it('filters the tiles under the name that the map appends to the link of the tiles', async () => {
        const headers = {Authorization: `Bearer ${token}`};
        const tileSetUrl = `${apiUrl}/ogc/${LAYER_DB_PROVIDER_ID}/${declaring}/collections/${declaring}/map/tiles/WebMercatorQuad`;
        const tileSet = (await (await fetch(tileSetUrl, {headers})).json()) as {links: Array<{href: string}>};
        const template = tileSet.links.find((link) => link.href.includes('{datetime}'))?.href;
        expect(template).toBeDefined();
        const tileUrl = template!
            .replace('{tileMatrix}', '0')
            .replace('{tileRow}', '0')
            .replace('{tileCol}', '0')
            .replace('{datetime}', '2014-04-01T00:00:00.000Z');
        const tile = async (query: string): Promise<{status: number; body: string}> => {
            const response = await fetch(tileUrl + query, {headers});
            return {status: response.status, body: await response.text()};
        };

        const stored = await tile('');
        const filtered = await tile(tileQueryParameters(cloudCoverParameters(20, true)));
        // the dataset reads no items under a filter, which only the bound name gets to
        expect(filtered.body).toContain('cannot filter its items');
        expect(stored.body).not.toContain('cannot filter its items');
        // a name the tile route does not bind is ignored, like no parameter
        expect(await tile('&maxCloudCoverage=20')).toEqual(stored);
        expect(await tile(tileQueryParameters(cloudCoverParameters(100, true)))).toEqual(stored);
    });
});
