import {provideHttpClient, withFetch} from '@angular/common/http';
import {TestBed} from '@angular/core/testing';
import {provideRouter} from '@angular/router';
import {afterEach, beforeEach, describe, expect, inject, it, vi} from 'vitest';
import {ProcessingGraph, ProcessingGraphToJSON} from '@geoengine/api-client';
import {
    Bindings,
    CommonConfig,
    NotificationService,
    ProcessingGraphsService,
    RandomColorService,
    RasterLayer,
    RasterSymbology,
    UserService,
    bindingError,
    parameterDefaults,
    urlWithBindings,
    valueAtJsonPointer,
} from '@geoengine/common';
import {until} from '../../../../../testing/integration';
import {CoreConfig, CoreConfigStructure} from '../config.service';
import {MapService} from '../map/map.service';
import {ProjectService} from './project.service';

/** The config of the apps, with the Geo Engine of the test instead of `assets/config.json` */
class TestConfig extends CoreConfig {
    protected override async loadConfigFile(): Promise<Partial<CoreConfigStructure>> {
        return await Promise.resolve({API_URL: inject('geoengineApiUrl')});
    }
}

/**
 * A graph of the test data with a parameter of each type: the window of a temporal aggregation of a scaling of an
 * expression. An integer parameter needs an integer field, since the backend stores the number of a float field, e.g.
 * the slope, as a float, which is no integer even if it is whole.
 */
const PARAMETRIZED_GRAPH: ProcessingGraph = {
    type: 'Raster',
    operator: {
        type: 'TemporalRasterAggregation',
        params: {
            aggregation: {type: 'mean', ignoreNoData: false},
            window: {granularity: 'months', step: 1},
        },
        sources: {
            raster: {
                type: 'RasterScaling',
                params: {
                    slope: {type: 'constant', value: 2},
                    offset: {type: 'constant', value: 0},
                    scalingMode: {type: 'mulSlopeAddOffset'},
                },
                sources: {
                    raster: {
                        type: 'Expression',
                        params: {
                            expression: 'A',
                            outputType: 'F32',
                            outputBand: {name: 'result', measurement: {type: 'unitless'}},
                            mapNoData: false,
                        },
                        sources: {raster: {type: 'GdalSource', params: {data: 'ndvi'}}},
                    },
                },
            },
        },
    },
    parameters: [
        {name: 'window', type: 'integer', targets: ['/operator/params/window/step'], minimum: 1, maximum: 12},
        {name: 'slope', type: 'number', targets: ['/operator/sources/raster/params/slope/value']},
        {name: 'mapNoData', type: 'boolean', targets: ['/operator/sources/raster/sources/raster/params/mapNoData']},
        {name: 'expression', type: 'string', targets: ['/operator/sources/raster/sources/raster/params/expression']},
    ],
};

/** The error notifications of the app, which the tests expect to be empty */
let errorNotifications: Array<string> = [];

/** Starts the services of an app, which log in anonymously */
async function startApp(): Promise<{projectService: ProjectService; config: TestConfig}> {
    const config = new TestConfig();
    await config.load();

    TestBed.configureTestingModule({
        providers: [
            provideHttpClient(withFetch()),
            provideRouter([]),
            {provide: CoreConfig, useValue: config},
            {provide: CommonConfig, useValue: config},
            MapService,
            NotificationService,
            ProjectService,
            RandomColorService,
            UserService,
        ],
    });

    vi.spyOn(TestBed.inject(NotificationService), 'error').mockImplementation((message: string) => {
        errorNotifications.push(message);
    });
    TestBed.inject(MapService).setViewportSize({extent: [-180, -90, 180, 90], resolution: 0.1});

    return {projectService: TestBed.inject(ProjectService), config};
}

describe('Bindings of processing graphs with a Geo Engine', () => {
    let projectService: ProjectService;
    let config: TestConfig;
    let processingGraphId: string;

    beforeEach(async () => {
        localStorage.clear();
        errorNotifications = [];
        ({projectService, config} = await startApp());
        await until(() => projectService.project());
        processingGraphId = await projectService.registerProcessingGraph(PARAMETRIZED_GRAPH);
    });

    afterEach(() => {
        TestBed.resetTestingModule();
        expect(errorNotifications).toEqual([]);
    });

    it('reads the defaults at the targets of a graph that went through the generated client', async () => {
        const processingGraph = await TestBed.inject(ProcessingGraphsService).getProcessingGraph(processingGraphId);

        expect(processingGraph.parameters?.map((parameter) => parameter.name)).toEqual(['window', 'slope', 'mapNoData', 'expression']);
        expect(parameterDefaults(processingGraph)).toEqual({window: 1, slope: 2, mapNoData: false, expression: 'A'});
    });

    it('binds integers, numbers, booleans and texts, which the backend writes at their targets', async () => {
        const processingGraphs = TestBed.inject(ProcessingGraphsService);
        const bindings: Bindings = {window: 3, slope: 0.25, mapNoData: true, expression: 'A + 1'};
        for (const parameter of PARAMETRIZED_GRAPH.parameters ?? []) {
            expect(bindingError(parameter, bindings[parameter.name])).toBeUndefined();
        }

        const metadata = await processingGraphs.getMetadata(processingGraphId, bindings);
        expect(metadata.type).toBe('raster');

        const bound: unknown = ProcessingGraphToJSON(await processingGraphs.getProcessingGraph(processingGraphId, bindings));
        for (const parameter of PARAMETRIZED_GRAPH.parameters ?? []) {
            expect(valueAtJsonPointer(bound, parameter.targets[0])).toBe(bindings[parameter.name]);
        }
        // the bound parameters are no longer declared
        expect((bound as {parameters?: Array<unknown>}).parameters ?? []).toEqual([]);

        // a value that the client would reject, the backend rejects too
        const fraction = {window: 1.5};
        expect(bindingError(PARAMETRIZED_GRAPH.parameters![0], fraction.window)).toBe('Must be a whole number');
        await expect(processingGraphs.getMetadata(processingGraphId, fraction)).rejects.toThrow();
    });

    it('repeats the bindings in the links of the tileset, so that the tiles of the map are bound', async () => {
        const layer = await projectService.addLayer(
            new RasterLayer({
                name: 'Scaled NDVI',
                processingGraphId,
                isVisible: true,
                isLegendVisible: false,
                symbology: RasterSymbology.fromRasterSymbologyDict({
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
                            overColor: [255, 255, 255, 255],
                            underColor: [0, 0, 0, 255],
                        },
                    },
                }),
            }),
        );
        const sessionToken = await TestBed.inject(UserService).getSessionToken();
        const dataConnectorId = projectService.projectsDataConnectorId;
        // as the map layer requests it, see `OlOgcApiMapTileLayerComponent`
        const tileset = urlWithBindings(`${config.ogcApiBaseUrl}/${dataConnectorId}/${layer.id}/collections/${layer.id}/map/tiles/Custom`, {
            window: 3,
            expression: 'A + 1',
        });

        const response = await fetch(tileset, {headers: {Authorization: `Bearer ${sessionToken}`}});
        expect(response.status).toBe(200);
        const links = ((await response.json()) as {links: Array<{rel: string; href: string}>}).links;
        const tiles = links.filter((link) => link.href.includes('{tileMatrix}'));

        expect(tiles.length).toBeGreaterThan(0);
        for (const link of tiles) {
            expect(new URL(link.href.replace(/[{}]/g, '')).searchParams.get('param.window')).toBe('3');
            expect(new URL(link.href.replace(/[{}]/g, '')).searchParams.get('param.expression')).toBe('A + 1');
        }
    });
});
