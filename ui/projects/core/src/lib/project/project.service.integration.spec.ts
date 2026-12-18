import {provideHttpClient, withFetch} from '@angular/common/http';
import {TestBed} from '@angular/core/testing';
import {provideRouter} from '@angular/router';
import moment from 'moment';
import {afterEach, beforeEach, describe, expect, inject, it, vi} from 'vitest';
import {
    CommonConfig,
    LAYER_DB_PROVIDER_ID,
    LayersService,
    NotificationService,
    Plot,
    RandomColorService,
    RasterData,
    RasterLayer,
    RasterSymbology,
    Time,
    UserService,
    VectorData,
    VectorLayer,
    VectorLayerMetadata,
} from '@geoengine/common';
import {until} from '../../../../../testing/integration';
import {CoreConfig, CoreConfigStructure, DEFAULT_CORE_CONFIG} from '../config.service';
import {MapService} from '../map/map.service';
import {WEB_MERCATOR, WGS_84} from '../spatial-references/spatial-reference.service';
import {LoadingState} from './loading-state.model';
import {ProjectService} from './project.service';

/** The config of the apps, with the Geo Engine of the test instead of `assets/config.json` */
class TestConfig extends CoreConfig {
    protected override async loadConfigFile(): Promise<Partial<CoreConfigStructure>> {
        return await Promise.resolve({API_URL: inject('geoengineApiUrl')});
    }
}

function requestUrl(input: string | URL | Request): string {
    return input instanceof Request ? input.url : input.toString();
}

/** Layers of the test collection of `geoengine/test_data` */
const PORTS_IN_GERMANY = {providerId: LAYER_DB_PROVIDER_ID, layerId: 'b75db46e-2b9a-4a86-b33f-bc06a73cd711'};
const NATURAL_EARTH_RGB = {providerId: LAYER_DB_PROVIDER_ID, layerId: '83866f7b-dcee-47b8-9242-e5636ceaf402'};

/** The error notifications of the app, which the tests expect to be empty unless they provoke one */
let errorNotifications: Array<string> = [];

/** Starts the services of an app, which log in as the user of the session in the local storage, or anonymously */
async function startApp(): Promise<ProjectService> {
    const config = new TestConfig();
    await config.load();

    TestBed.configureTestingModule({
        providers: [
            provideHttpClient(withFetch()), // jsdom's XHR would require CORS headers from the backend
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

    const notificationService = TestBed.inject(NotificationService);
    vi.spyOn(notificationService, 'error').mockImplementation((message: string) => {
        errorNotifications.push(message);
    });

    // the whole world, so that the features of the vector layers are in view
    TestBed.inject(MapService).setViewportSize({extent: [-180, -90, 180, 90], resolution: 0.1});

    return TestBed.inject(ProjectService);
}

describe('ProjectService with a Geo Engine', () => {
    let projectService: ProjectService;

    beforeEach(async () => {
        localStorage.clear();
        errorNotifications = [];
        projectService = await startApp();
        await until(() => projectService.project());
    });

    afterEach(() => {
        TestBed.resetTestingModule();
        expect(errorNotifications).toEqual([]);
    });

    /** Adds a layer of the test collection to the project */
    async function addLayer<L extends VectorLayer | RasterLayer>(layerId: typeof PORTS_IN_GERMANY): Promise<L> {
        const layer = (await TestBed.inject(LayersService).resolveLayer(layerId)) as L;
        return await projectService.addLayer(layer);
    }

    it('creates a default project for a new session, restores it for the session and creates further projects', async () => {
        const project = await until(() => projectService.project());
        expect(project.name).toBe(DEFAULT_CORE_CONFIG.DEFAULTS.PROJECT.NAME);

        TestBed.resetTestingModule();
        projectService = await startApp();
        expect((await until(() => projectService.project())).id).toBe(project.id);

        const withDefaults = await projectService.loadAndSetProject((await projectService.createDefaultProject('Defaults')).id);
        // the defaults of `DEFAULT_CORE_CONFIG`
        expect(withDefaults.name).toBe('Defaults');
        expect(withDefaults.spatialReference.srsString).toBe(WGS_84.spatialReference.srsString);
        expect(withDefaults.time.isSame(new Time(moment.utc('2014-04-01')))).toBe(true);
        expect(withDefaults.timeStepDuration).toEqual({durationAmount: 1, durationUnit: 'month'});
        expect(withDefaults.layers).toEqual([]);
        expect(withDefaults.plots).toEqual([]);

        const time = new Time(moment.utc('2021-07-04 11:00:00'));
        const created = await projectService.createProject({
            name: 'Test project',
            description: 'A project of the integration test',
            spatialReference: WEB_MERCATOR.spatialReference,
            time,
            bounds: {lowerLeftCoordinate: {x: -20037508.34, y: -20048966.1}, upperRightCoordinate: {x: 20037508.34, y: 20048966.1}},
            timeStepDuration: {durationAmount: 2, durationUnit: 'days'},
        });
        const withSettings = await projectService.loadAndSetProject(created.id);
        expect(withSettings.name).toBe('Test project');
        expect(withSettings.description).toBe('A project of the integration test');
        expect(withSettings.spatialReference.srsString).toBe(WEB_MERCATOR.spatialReference.srsString);
        expect(withSettings.time.isSame(time)).toBe(true);
        expect(withSettings.timeStepDuration).toEqual({durationAmount: 2, durationUnit: 'days'});
    });

    it('adds layers with ids of the backend, loads their data, aborts outdated queries and clones them with the project', async () => {
        // holds the WFS requests until the time changes, so that the first one still runs then, however fast the backend is
        let releaseWfs: () => void = () => undefined;
        const wfsHeld = new Promise<void>((resolve) => (releaseWfs = resolve));
        const realFetch = globalThis.fetch.bind(globalThis);
        const fetchSpy = vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
            if (requestUrl(input).includes('/wfs/')) {
                await wfsHeld;
            }
            return await realFetch(input, init);
        });
        const resolvedPorts = await TestBed.inject(LayersService).resolveLayer(PORTS_IN_GERMANY);
        const ports = (await projectService.addLayer(resolvedPorts)) as VectorLayer;

        expect(ports.id).not.toBe(resolvedPorts.id);
        expect(projectService.layers().map((layer) => layer.id)).toEqual([ports.id]);
        expect(projectService.layerState(ports.id)?.layer()).toBe(projectService.layers()[0]);

        // a new time aborts the query for the old one
        const wfsRequest = await until(() => fetchSpy.mock.calls.find(([input]) => requestUrl(input).includes('/wfs/')));
        const abortSignal = wfsRequest[1]?.signal;
        expect(abortSignal?.aborted).toBe(false);
        await projectService.setTime(new Time(moment.utc('2014-06-01')));
        await until(() => (abortSignal?.aborted ? true : undefined));
        releaseWfs();

        // the ports of the new time are clustered for the view of the whole world
        await until(() => (projectService.layerState(ports.id)?.dataStatus() === LoadingState.OK ? true : undefined));
        const portsData = projectService.layerState(ports.id)?.data();
        expect(portsData).toBeInstanceOf(VectorData);
        expect((portsData as VectorData).data.length).toBeGreaterThan(0);
        expect(projectService.layerState(ports.id)?.status()).toBe(LoadingState.OK);
        expect(await projectService.layerMetadata(ports)).toBeInstanceOf(VectorLayerMetadata);

        const naturalEarth = await addLayer<RasterLayer>(NATURAL_EARTH_RGB);
        expect(projectService.layers().map((layer) => layer.name)).toEqual(['Natural Earth II – RGB', 'Ports in Germany']);
        const rasterMetadata = await projectService.layerMetadata(naturalEarth);
        expect(rasterMetadata.bands.map((band) => band.name)).toEqual(['blue', 'green', 'red']);
        const rasterData = await until(() => projectService.layerState(naturalEarth.id)?.data());
        expect(rasterData).toBeInstanceOf(RasterData);
        expect((rasterData as RasterData).time.isSame(projectService.time()!)).toBe(true);

        const original = projectService.project()!;
        const clone = await projectService.cloneProject('Clone');
        expect(clone.id).not.toBe(original.id);
        expect(clone.name).toBe('Clone');
        expect(clone.layers.map((layer) => layer.name)).toEqual(['Natural Earth II – RGB', 'Ports in Germany']);
        expect((await projectService.loadAndSetProject(original.id)).name).toBe(original.name);
    });

    it('stores its changes in the project of the backend', async () => {
        const ports = await addLayer<VectorLayer>(PORTS_IN_GERMANY);
        const naturalEarth = await addLayer<RasterLayer>(NATURAL_EARTH_RGB);
        const time = new Time(moment.utc('2014-06-01'));

        await projectService.setTime(time);
        await projectService.setSpatialReference(WEB_MERCATOR.spatialReference);
        await projectService.changeLayer(ports, {name: 'Ports'});
        await projectService.changeLayer(naturalEarth, {
            symbology: naturalEarth.symbology.cloneWith({opacity: 0.5}),
        });
        await projectService.setLayers([...projectService.layers()].reverse());

        const stored = await projectService.loadAndSetProject(projectService.project()!.id);

        expect(stored.time.isSame(time)).toBe(true);
        expect(stored.spatialReference.srsString).toBe(WEB_MERCATOR.spatialReference.srsString);
        expect(stored.layers.map((layer) => layer.name)).toEqual(['Ports', 'Natural Earth II – RGB']);
        expect((stored.layers[1].symbology as RasterSymbology).opacity).toBe(0.5);

        await projectService.removeLayer(stored.layers[0]);
        const storedAfterRemoval = await projectService.loadAndSetProject(stored.id);

        expect(storedAfterRemoval.layers.map((layer) => layer.name)).toEqual(['Natural Earth II – RGB']);
        expect(projectService.layerState(ports.id)).toBeUndefined();
    });

    it('computes the plots it adds and reports the error of one that cannot be computed', async () => {
        const naturalEarth = await addLayer<RasterLayer>(NATURAL_EARTH_RGB);
        const histogram = await addHistogram(naturalEarth, 'red');

        const data = await until(() => projectService.plotState(histogram.id)?.data());
        expect(data.outputFormat).toBe('JsonVega');
        expect(projectService.plotState(histogram.id)?.error()).toBeUndefined();
        expect(projectService.plotState(histogram.id)?.status()).toBe(LoadingState.OK);

        // a pie chart has at most 32 slices, which only the computation finds out: there are more than 1000 ports
        const ports = await TestBed.inject(LayersService).resolveLayer(PORTS_IN_GERMANY);
        const portsInGermany = await projectService.getProcessingGraph(ports.workflowId);
        if (portsInGermany.type !== 'Vector' || portsInGermany.operator.type !== 'PointInPolygonFilter') {
            throw new Error('not the processing graph of the ports in Germany');
        }
        const workflowId = await projectService.registerProcessingGraph({
            type: 'Plot',
            operator: {
                type: 'PieChart',
                params: {type: 'count', columnName: 'name'},
                sources: {vector: portsInGermany.operator.sources.points},
            },
        });
        const pieChart = await projectService.addPlot(new Plot({workflowId, name: 'Ports by name'}));

        const error = await until(() => projectService.plotState(pieChart.id)?.error());
        expect(error.message).toContain('32');
        expect(projectService.plotState(pieChart.id)?.data()).toBeUndefined();
        expect(projectService.plotState(pieChart.id)?.status()).toBe(LoadingState.ERROR);
        expect(projectService.plotState(histogram.id)?.status()).toBe(LoadingState.OK);
        expect(errorNotifications).toEqual([expect.stringContaining('Ports by name')]);
        errorNotifications = [];
    });

    /** Adds a histogram of `band` of `layer` to the project */
    async function addHistogram(layer: RasterLayer, band: string): Promise<Plot> {
        const source = await projectService.getProcessingGraph(layer.workflowId);
        if (source.type !== 'Raster') {
            throw new Error('not a raster');
        }
        const workflowId = await projectService.registerProcessingGraph({
            type: 'Plot',
            operator: {
                type: 'Histogram',
                params: {columnName: band, buckets: {type: 'number', value: 10}, bounds: 'data'},
                sources: {source: source.operator},
            },
        });
        return await projectService.addPlot(new Plot({workflowId, name: `Histogram of ${band}`}));
    }
});
