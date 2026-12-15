import {Injector, WritableSignal, signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import moment from 'moment';
import {afterEach, beforeEach, describe, expect, it, vi, type Mock} from 'vitest';
import {Configuration, DefaultConfig, OGCWFSApi, Project as ProjectDict, ProjectsApi, SessionApi} from '@geoengine/api-client';
import {
    LayersService,
    NotificationService,
    PointSymbology,
    ProcessingGraphsService,
    RasterLayer,
    RasterSymbology,
    SpatialReferenceSpecification,
    Time,
    UserService,
    Session,
    UUID,
    VectorLayer,
} from '@geoengine/common';
import {User} from '@geoengine/common';
import {CoreConfig, DEFAULT_CORE_CONFIG} from '../config.service';
import {MapService, ViewportSize} from '../map/map.service';
import {SpatialReferenceService, WGS_84} from '../spatial-references/spatial-reference.service';
import {LoadingState} from './loading-state.model';
import {Project} from './project.model';
import {ProjectService} from './project.service';

/** A graph with a required parameter `value`, whose default is 5, and an optional one */
const REQUIRED_VALUE_GRAPH = {
    type: 'Raster',
    operator: {type: 'Constant', params: {value: 5, other: 1}},
    parameters: [
        {name: 'value', type: 'integer', targets: ['/operator/params/value'], required: true},
        {name: 'other', type: 'integer', targets: ['/operator/params/other']},
    ],
};

/** How long a test waits for a project of a session, which a CI run with coverage takes longer for */
const WAIT_FOR_PROJECT = {timeout: 5000};

describe('test project methods in projectService', () => {
    let notificationServiceSpy: {
        error: Mock;
    };
    let mapServiceSpy: {
        viewportSize: WritableSignal<ViewportSize>;
    };
    let userServiceSpy: {
        /** stays `undefined`, so that the service loads no starting project, which would replace the project of a test */
        session: WritableSignal<Session | undefined>;
        sessionToken: WritableSignal<UUID | undefined>;
        getSessionToken: Mock;
        api: Mock;
    };
    let spatialReferenceSpy: {
        getSpatialReferenceSpecification: Mock;
    };
    let layersServiceSpy: {
        resolveLayer: Mock;
    };
    let processingGraphsServiceSpy: {
        getMetadata: Mock;
        getProcessingGraph: Mock;
    };

    let projectService: ProjectService;

    afterEach(() => {
        vi.restoreAllMocks();
    });

    beforeEach(() => {
        notificationServiceSpy = {
            error: vi.fn().mockName('NotificationService.error'),
        };
        mapServiceSpy = {
            viewportSize: signal<ViewportSize>({extent: [0, 0, 100, 100], resolution: 10}),
        };
        userServiceSpy = {
            session: signal<Session | undefined>(undefined),
            sessionToken: signal<UUID | undefined>(undefined),
            getSessionToken: vi.fn().mockName('UserService.getSessionToken'),
            api: vi.fn().mockName('UserService.api'),
        };
        spatialReferenceSpy = {
            getSpatialReferenceSpecification: vi.fn().mockName('SpatialRefernceService.getSpatialReferenceSpecification'),
        };
        layersServiceSpy = {
            resolveLayer: vi.fn().mockName('LayersSerivce.resolveLayer'),
        };
        processingGraphsServiceSpy = {
            // the metadata of a layer is not of interest unless a test says so
            getMetadata: vi
                .fn()
                .mockName('ProcessingGraphsService.getMetadata')
                .mockReturnValue(new Promise(() => undefined)),
            // as is the graph, which tells the parameters of a layer
            getProcessingGraph: vi
                .fn()
                .mockName('ProcessingGraphsService.getProcessingGraph')
                .mockReturnValue(new Promise(() => undefined)),
        };

        const sessionToken = 'ffffffff-ffff-4fff-afff-ffffffffffff';

        const session: Session = {
            sessionToken,
            apiConfiguration: new Configuration({
                basePath: DefaultConfig.basePath,
                fetchApi: DefaultConfig.fetchApi,
                middleware: DefaultConfig.middleware,
                queryParamsStringify: DefaultConfig.queryParamsStringify,
                username: DefaultConfig.username,
                password: DefaultConfig.password,
                apiKey: DefaultConfig.apiKey,
                accessToken: sessionToken,
                headers: DefaultConfig.headers,
                credentials: DefaultConfig.credentials,
            }),
            user: new User({
                id: 'cccccccc-cccc-4ccc-accc-cccccccccccc',
            }),
            validUntil: moment.utc('3000-01-01'),
        };

        userServiceSpy.sessionToken.set(sessionToken);
        userServiceSpy.getSessionToken.mockResolvedValue(sessionToken);
        userServiceSpy.api.mockImplementation(<T>(api: new (configuration: Configuration) => T) =>
            Promise.resolve(new api(session.apiConfiguration)),
        );

        spatialReferenceSpy.getSpatialReferenceSpecification.mockResolvedValue(
            new SpatialReferenceSpecification({
                name: 'WGS84',
                spatialReference: 'EPSG:4326',
                projString: '+proj=longlat +datum=WGS84 +no_defs +type=crs',
                extent: {
                    lowerLeftCoordinate: {
                        x: -180,
                        y: -90,
                    },
                    upperRightCoordinate: {
                        x: 180,
                        y: 90,
                    },
                },
                axisLabels: ['longitude', 'latitude'],
            }),
        );

        // for constructor
        vi.spyOn(ProjectsApi.prototype, 'listProjectsHandler').mockReturnValue(new Promise(() => undefined)); // never set any project

        vi.spyOn(SessionApi.prototype, 'sessionProjectHandler').mockResolvedValue(undefined);

        TestBed.configureTestingModule({
            providers: [
                ProjectService,
                {provide: CoreConfig, useValue: DEFAULT_CORE_CONFIG},
                {provide: NotificationService, useValue: notificationServiceSpy},
                {provide: MapService, useValue: mapServiceSpy},
                {provide: UserService, useValue: userServiceSpy},
                {provide: SpatialReferenceService, useValue: spatialReferenceSpy},
                {provide: LayersService, useValue: layersServiceSpy},
                {provide: ProcessingGraphsService, useValue: processingGraphsServiceSpy},
            ],
        });

        projectService = TestBed.inject(ProjectService);
    });

    const makeProject = (time: Time, layers: Array<RasterLayer> = []): Project =>
        new Project({
            id: 'dddddddd-dddd-4ddd-addd-dddddddddddd',
            name: 'test',
            description: 'test',
            spatialReference: WGS_84.spatialReference,
            time,
            bbox: {lowerLeftCoordinate: {x: -180, y: -90}, upperRightCoordinate: {x: 180, y: 90}},
            plots: [],
            layers,
            timeStepDuration: {
                durationAmount: 1,
                durationUnit: 'month',
            },
            version: {
                changed: new Date(),
                id: '0',
            },
        });

    const makeLayer = (): RasterLayer =>
        new RasterLayer({
            id: 'layer-1',
            name: 'test',
            processingGraphId: 'ffffffff-ffff-4fff-afff-ffffffffffff',
            isVisible: true,
            isLegendVisible: true,
            symbology: {opacity: 1} as RasterSymbology,
        });

    // the requests to the backend are tested against a Geo Engine, see `project.service.integration.spec.ts`
    it('#project should be the project that #setProject set', () => {
        const first = makeProject(new Time(moment.utc('2014-04-01 12:00:00')));
        projectService.setProject(first);
        expect(projectService.project()).toBe(first);

        const second = makeProject(new Time(moment.utc('2021-07-04 11:00:00')), [makeLayer()]);
        projectService.setProject(second);
        expect(projectService.project()).toBe(second);
        expect(projectService.time()?.isSame(new Time(moment.utc('2021-07-04 11:00:00')))).toBe(true);
        expect(projectService.layers().map((layer) => layer.id)).toEqual(['layer-1']);
        expect(projectService.layerState('layer-1')?.layer()).toBe(second.layers[0]);
    });

    describe('starting project', () => {
        /** A session of the user that continues the project with the id `lastProjectId` */
        const sessionWithProject = (lastProjectId: UUID): Session => ({
            sessionToken: 'eeeeeeee-eeee-4eee-aeee-eeeeeeeeeeee',
            apiConfiguration: new Configuration(),
            user: new User({id: 'cccccccc-cccc-4ccc-accc-cccccccccccc'}),
            validUntil: moment.utc('3000-01-01'),
            lastProjectId,
        });

        /** The stored project with the id `id` */
        const storedProject = (id: UUID): ProjectDict => ({
            ...makeProject(new Time(moment.utc('2014-04-01 12:00:00'))).toDict(),
            id,
        });

        it('creates a new project if the last one cannot be loaded', async () => {
            vi.spyOn(ProjectsApi.prototype, 'loadProjectLatestHandler').mockRejectedValue(new Error('not found'));
            vi.spyOn(ProjectsApi.prototype, 'createProjectHandler').mockResolvedValue({id: 'new-project'});

            userServiceSpy.session.set(sessionWithProject('deleted-project'));
            TestBed.tick();

            await vi.waitFor(() => expect(projectService.project()?.id).toBe('new-project'), WAIT_FOR_PROJECT);
            expect(notificationServiceSpy.error).toHaveBeenCalled();
        });

        it('keeps the project of the newest session if an older one loads later', async () => {
            let resolveOlder: (project: ProjectDict) => void = () => undefined;
            vi.spyOn(ProjectsApi.prototype, 'loadProjectLatestHandler').mockImplementation(async ({project}) =>
                project === 'older' ? await new Promise<ProjectDict>((resolve) => (resolveOlder = resolve)) : storedProject(project),
            );

            userServiceSpy.session.set(sessionWithProject('older'));
            TestBed.tick();
            userServiceSpy.session.set(sessionWithProject('newer'));
            TestBed.tick();
            await vi.waitFor(() => expect(projectService.project()?.id).toBe('newer'), WAIT_FOR_PROJECT);

            resolveOlder(storedProject('older'));
            await new Promise((resolve) => setTimeout(resolve));

            expect(projectService.project()?.id).toBe('newer');
        });

        it('deletes the temporary project of the session before', async () => {
            const createdIds = ['first', 'second'];
            vi.spyOn(ProjectsApi.prototype, 'createProjectHandler').mockImplementation(() => Promise.resolve({id: createdIds.shift()!}));
            const deleteProject = vi.spyOn(ProjectsApi.prototype, 'deleteProjectHandler').mockResolvedValue(undefined);
            // the service of the test module loads the last project of the session instead, which must not create one
            vi.spyOn(ProjectsApi.prototype, 'loadProjectLatestHandler').mockReturnValue(new Promise(() => undefined));
            // a service of its own, since temporary projects need a config of their own
            const temporaryProjects = Injector.create({
                providers: [
                    {provide: ProjectService},
                    {
                        provide: CoreConfig,
                        useValue: {
                            ...DEFAULT_CORE_CONFIG,
                            PROJECT: {...DEFAULT_CORE_CONFIG.PROJECT, CREATE_TEMPORARY_PROJECT_AT_STARTUP: true},
                        },
                    },
                ],
                parent: TestBed.inject(Injector),
            }).get(ProjectService);

            userServiceSpy.session.set(sessionWithProject('unused'));
            TestBed.tick();
            await vi.waitFor(() => expect(temporaryProjects.project()?.id).toBe('first'), WAIT_FOR_PROJECT);
            userServiceSpy.session.set(sessionWithProject('unused'));
            TestBed.tick();
            await vi.waitFor(() => expect(temporaryProjects.project()?.id).toBe('second'), WAIT_FOR_PROJECT);

            await vi.waitFor(() => expect(deleteProject).toHaveBeenCalledExactlyOnceWith({project: 'first'}), WAIT_FOR_PROJECT);
        });
    });

    describe('#changeLayer', () => {
        it('keeps the changes of a layer that are stored at the same time', async () => {
            // a symbology that the request can serialize
            const symbology = {opacity: 1, toDict: () => ({}), equals: () => true} as unknown as RasterSymbology;
            const layer = makeLayer().updateFields({symbology});
            projectService.setProject(makeProject(new Time(moment.utc('2014-04-01 12:00:00')), [layer]));
            vi.spyOn(ProjectsApi.prototype, 'updateProjectHandler').mockImplementation(async () => {
                // the second change is requested while the first one is stored
                await new Promise((resolve) => setTimeout(resolve));
                return {...makeProject(new Time(moment.utc('2014-04-01 12:00:00')), [layer]).toDict()};
            });

            await Promise.all([
                projectService.changeLayer(layer, {name: 'renamed'}),
                projectService.changeLayer(layer, {isVisible: false}),
            ]);

            const [changedLayer] = projectService.layers();
            expect(changedLayer.name).toBe('renamed');
            expect(changedLayer.isVisible).toBe(false);
        });
    });

    describe('#setLayerBindings', () => {
        const metadataDict = {
            type: 'raster',
            dataType: 'U8',
            spatialReference: 'EPSG:4326',
            time: {bounds: null, dimension: {type: 'irregular'}},
            spatialGrid: {
                descriptor: 'source',
                spatialGrid: {
                    geoTransform: {originCoordinate: {x: 0, y: 0}, xPixelSize: 1, yPixelSize: -1},
                    gridBounds: {topLeftIdx: {xIdx: 0, yIdx: 0}, bottomRightIdx: {xIdx: 9, yIdx: 9}},
                },
            },
            bands: [{name: 'band', measurement: {type: 'unitless'}}],
        };

        it('requests the metadata with the bindings and keeps them in the app without storing the project', async () => {
            processingGraphsServiceSpy.getMetadata.mockResolvedValue(metadataDict);
            const updateProject = vi.spyOn(ProjectsApi.prototype, 'updateProjectHandler');
            const layer = makeLayer();
            projectService.setProject(makeProject(new Time(moment.utc('2014-04-01 12:00:00')), [layer]));
            await projectService.layerMetadata(layer);
            expect(processingGraphsServiceSpy.getMetadata).toHaveBeenLastCalledWith(layer.workflowId, layer.bindings);

            await projectService.setLayerBindings(layer, {shift: 2});
            const [boundLayer] = projectService.layers();
            expect(boundLayer.bindings).toEqual({shift: 2});
            expect(boundLayer.equals(layer)).toBe(false);
            expect(projectService.layerState(layer.id)?.layer()).toBe(boundLayer);
            TestBed.tick();
            await vi.waitFor(() => expect(processingGraphsServiceSpy.getMetadata).toHaveBeenLastCalledWith(layer.workflowId, {shift: 2}));
            expect(updateProject).not.toHaveBeenCalled();

            // the same values again request nothing
            const metadataRequests = processingGraphsServiceSpy.getMetadata.mock.calls.length;
            await projectService.setLayerBindings(boundLayer, {shift: 2});
            TestBed.tick();
            expect(projectService.layers()[0]).toBe(boundLayer);
            expect(processingGraphsServiceSpy.getMetadata.mock.calls.length).toBe(metadataRequests);
        });

        it('loads the parameters of the layer and binds the defaults of required ones', async () => {
            processingGraphsServiceSpy.getProcessingGraph.mockResolvedValue(REQUIRED_VALUE_GRAPH);
            const layer = makeLayer();
            projectService.setProject(makeProject(new Time(moment.utc('2014-04-01 12:00:00')), [layer]));

            await vi.waitFor(() => {
                TestBed.tick();
                expect(projectService.layers()[0].bindings).toEqual({value: 5});
            });
            expect(projectService.layerState(layer.id)?.parameters()?.defaults).toEqual({value: 5, other: 1});
        });

        it('holds the data of a layer until its parameters are known, and binds the default of a required one', async () => {
            let resolveGraph: (graph: unknown) => void = () => undefined;
            processingGraphsServiceSpy.getProcessingGraph.mockReturnValue(new Promise((resolve) => (resolveGraph = resolve)));
            processingGraphsServiceSpy.getMetadata.mockResolvedValue(metadataDict);
            const layer = makeLayer();
            projectService.setProject(makeProject(new Time(moment.utc('2014-04-01 12:00:00')), [layer]));
            const state = projectService.layerState(layer.id);

            // the metadata does not wait, since the backend answers it without bindings for required parameters
            await vi.waitFor(() => {
                TestBed.tick();
                expect(processingGraphsServiceSpy.getMetadata).toHaveBeenCalledTimes(1);
            });
            // the map does not request tiles without bindings
            expect(state?.bindings()).toBeUndefined();
            expect(state?.status()).toBe(LoadingState.LOADING);

            resolveGraph(REQUIRED_VALUE_GRAPH);
            await vi.waitFor(() => {
                TestBed.tick();
                expect(state?.bindings()).toEqual({value: 5});
            });
            // binding a default gives the same metadata
            await vi.waitFor(() => {
                TestBed.tick();
                expect(projectService.layers()[0].bindings).toEqual({value: 5});
            });
            expect(processingGraphsServiceSpy.getMetadata).toHaveBeenCalledTimes(1);
        });

        it('shows a failed load of the parameters as an error of the layer, and loads them again on reload', async () => {
            processingGraphsServiceSpy.getProcessingGraph.mockRejectedValueOnce(new Error('unavailable'));
            processingGraphsServiceSpy.getMetadata.mockResolvedValue(metadataDict);
            const layer = makeLayer();
            projectService.setProject(makeProject(new Time(moment.utc('2014-04-01 12:00:00')), [layer]));
            const state = projectService.layerState(layer.id);

            await vi.waitFor(() => {
                TestBed.tick();
                expect(state?.status()).toBe(LoadingState.ERROR);
            });
            expect(state?.bindings()).toBeUndefined();

            processingGraphsServiceSpy.getProcessingGraph.mockResolvedValue(REQUIRED_VALUE_GRAPH);
            projectService.reloadLayer(layer);
            await vi.waitFor(() => {
                TestBed.tick();
                expect(state?.bindings()).toEqual({value: 5});
            });
            expect(processingGraphsServiceSpy.getProcessingGraph).toHaveBeenCalledTimes(2);
        });

        it('requests no features of a vector layer before its parameters are known', async () => {
            let resolveGraph: (graph: unknown) => void = () => undefined;
            processingGraphsServiceSpy.getProcessingGraph.mockReturnValue(new Promise((resolve) => (resolveGraph = resolve)));
            processingGraphsServiceSpy.getMetadata.mockResolvedValue({
                type: 'vector',
                dataType: 'MultiPoint',
                spatialReference: 'EPSG:4326',
                columns: {},
                time: null,
                bbox: null,
            });
            const wfsHandler = vi.spyOn(OGCWFSApi.prototype, 'wfsHandler').mockResolvedValue({type: 'FeatureCollection', features: []});
            const layer = new VectorLayer({
                id: 'points',
                name: 'Points',
                processingGraphId: 'ffffffff-ffff-4fff-afff-ffffffffffff',
                isLegendVisible: false,
                isVisible: true,
                symbology: PointSymbology.fromPointSymbologyDict({
                    type: 'point',
                    radius: {type: 'static', value: 5},
                    stroke: {width: {type: 'static', value: 1}, color: {type: 'static', color: [0, 0, 0, 255]}},
                    fillColor: {type: 'static', color: [255, 0, 0, 255]},
                }),
            });
            projectService.setProject(makeProject(new Time(moment.utc('2014-04-01 12:00:00')), [layer as unknown as RasterLayer]));
            const state = projectService.layerState(layer.id);
            await vi.waitFor(() => {
                TestBed.tick();
                expect(state?.metadata()).toBeDefined();
            });
            await new Promise((resolve) => setTimeout(resolve, DEFAULT_CORE_CONFIG.DELAYS.DEBOUNCE + 50));
            TestBed.tick();
            expect(wfsHandler).not.toHaveBeenCalled();

            resolveGraph(REQUIRED_VALUE_GRAPH);
            await vi.waitFor(() => {
                TestBed.tick();
                expect(wfsHandler).toHaveBeenCalledWith(
                    // eslint-disable-next-line @typescript-eslint/naming-convention -- the query parameter of a binding
                    expect.objectContaining({bindings: {'param.value': '5'}}),
                    expect.anything(),
                );
            }, WAIT_FOR_PROJECT);
            expect(wfsHandler).toHaveBeenCalledTimes(1);
        });

        it('keeps the bindings through a stored change of the layer', async () => {
            const symbology = {opacity: 1, toDict: () => ({}), equals: () => true} as unknown as RasterSymbology;
            const layer = makeLayer().updateFields({symbology});
            projectService.setProject(makeProject(new Time(moment.utc('2014-04-01 12:00:00')), [layer]));
            vi.spyOn(ProjectsApi.prototype, 'updateProjectHandler').mockResolvedValue(
                makeProject(new Time(moment.utc('2014-04-01 12:00:00')), [layer]).toDict(),
            );

            await projectService.setLayerBindings(layer, {shift: 2});
            await projectService.changeLayer(layer, {name: 'renamed'});

            const [changedLayer] = projectService.layers();
            expect(changedLayer.name).toBe('renamed');
            expect(changedLayer.bindings).toEqual({shift: 2});
        });
    });

    describe('#layerMetadata', () => {
        it('rejects if the metadata cannot be loaded', async () => {
            processingGraphsServiceSpy.getMetadata.mockRejectedValue(new Error('not found'));
            const layer = makeLayer();
            projectService.setProject(makeProject(new Time(moment.utc('2014-04-01 12:00:00')), [layer]));

            const metadata = projectService.layerMetadata(layer);
            TestBed.tick();

            await expect(metadata).rejects.toThrow('not found');
        });

        it('rejects if the layer is removed while its metadata loads', async () => {
            const layer = makeLayer();
            projectService.setProject(makeProject(new Time(moment.utc('2014-04-01 12:00:00')), [layer]));

            const metadata = projectService.layerMetadata(layer);
            TestBed.tick();
            projectService.setProject(makeProject(new Time(moment.utc('2014-04-01 12:00:00'))));

            await expect(metadata).rejects.toThrow('was removed');
        });
    });

    describe('#createQueryAbortSignal', () => {
        beforeEach(() => {
            projectService.setProject(makeProject(new Time(moment.utc('2014-04-01 12:00:00'))));
        });

        it('does not abort on a viewport change, which is watched per rendered frame instead', () => {
            const abortSignal = projectService.createQueryAbortSignal('layer-1');

            // neither a pan that moves the tile away nor a zoom may abort here: `TileLoader.cancelUnwanted`
            // decides that per tile, because the viewport alone cannot tell whether a tile is still wanted
            mapServiceSpy.viewportSize.set({extent: [100, 100, 200, 200], resolution: 10});
            TestBed.tick();
            mapServiceSpy.viewportSize.set({extent: [100, 100, 200, 200], resolution: 20});
            TestBed.tick();

            expect(abortSignal.aborted).toBe(false);
            expect(projectService.createQueryAbortSignal('layer-1')).toBe(abortSignal);
        });

        it('aborts when the project time changes', () => {
            const abortSignal = projectService.createQueryAbortSignal('layer-1');

            projectService.setProject(makeProject(new Time(moment.utc('2014-04-02 12:00:00'))));
            TestBed.tick();

            expect(abortSignal.aborted).toBe(true);
            expect(abortSignal.reason).toBe('time changed');
        });

        it('hands out a fresh signal when the time changed before its queries were aborted', () => {
            const abortSignal = projectService.createQueryAbortSignal('layer-1');

            projectService.setProject(makeProject(new Time(moment.utc('2014-04-02 12:00:00'))));
            const nextAbortSignal = projectService.createQueryAbortSignal('layer-1');

            expect(abortSignal.aborted).toBe(true);
            expect(nextAbortSignal.aborted).toBe(false);
        });

        it('aborts when the layer is removed from the project', () => {
            projectService.setProject(makeProject(new Time(moment.utc('2014-04-01 12:00:00')), [makeLayer()]));

            const abortSignal = projectService.createQueryAbortSignal('layer-1');

            projectService.setProject(makeProject(new Time(moment.utc('2014-04-01 12:00:00'))));

            expect(abortSignal.aborted).toBe(true);
        });
    });
});
