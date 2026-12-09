import {WritableSignal, signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import moment from 'moment';
import {NEVER, of} from 'rxjs';
import {afterEach, beforeEach, describe, expect, it, vi, type Mock, type MockInstance} from 'vitest';
import {Configuration, DefaultConfig, Project as ProjectDict, ProjectsApi, SessionApi} from '@geoengine/api-client';
import {
    LayersService,
    NotificationService,
    RasterLayer,
    RasterSymbology,
    SpatialReferenceSpecification,
    Time,
    timeStepDurationToTimeStepDict,
    UserService,
} from '@geoengine/common';
import {Project} from './project.model';
import {ProjectService} from './project.service';
import {UUID} from '../backend/backend.model';
import {BackendService} from '../backend/backend.service';
import {CoreConfig, DEFAULT_CORE_CONFIG} from '../config.service';
import {MapService, ViewportSize} from '../map/map.service';
import {SpatialReferenceService, WGS_84} from '../spatial-references/spatial-reference.service';
import {Session} from '../users/session.model';
import {User} from '../users/user.model';

describe('test project methods in projectService', () => {
    let notificationServiceSpy: {
        error: Mock;
    };
    let mapServiceSpy: {
        viewportSize: WritableSignal<ViewportSize>;
    };
    let backendSpy: {
        getWorkflowMetadata: Mock;
    };
    let createProjectSpy: MockInstance<ProjectsApi['createProjectHandler']>;
    let updateProjectSpy: MockInstance<ProjectsApi['updateProjectHandler']>;
    let userServiceSpy: {
        getSessionStream: Mock;
        getSessionTokenStream: Mock;
        getSessionTokenForRequest: Mock;
    };
    let spatialReferenceSpy: {
        getSpatialReferenceSpecification: Mock;
    };
    let layersServiceSpy: {
        resolveLayer: Mock;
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
        backendSpy = {
            getWorkflowMetadata: vi.fn().mockName('BackendService.getWorkflowMetadata'),
        };
        userServiceSpy = {
            getSessionStream: vi.fn().mockName('UserService.getSessionStream'),
            getSessionTokenStream: vi.fn().mockName('UserService.getSessionTokenStream'),
            getSessionTokenForRequest: vi.fn().mockName('UserService.getSessionTokenForRequest'),
        };
        spatialReferenceSpy = {
            getSpatialReferenceSpecification: vi.fn().mockName('SpatialRefernceService.getSpatialReferenceSpecification'),
        };
        layersServiceSpy = {
            resolveLayer: vi.fn().mockName('LayersSerivce.resolveLayer'),
        };

        const sessionToken = 'ffffffff-ffff-4fff-afff-ffffffffffff';

        // always return the same session
        userServiceSpy.getSessionStream.mockReturnValue(
            of<Session>({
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
            }),
        );

        userServiceSpy.getSessionTokenForRequest.mockReturnValue(of<UUID>(sessionToken));
        userServiceSpy.getSessionTokenStream.mockReturnValue(of<UUID>(sessionToken));

        spatialReferenceSpy.getSpatialReferenceSpecification.mockReturnValue(
            of<SpatialReferenceSpecification>(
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
            ),
        );

        // for constructor
        vi.spyOn(ProjectsApi.prototype, 'listProjectsHandler').mockReturnValue(new Promise(() => undefined)); // never set any project

        vi.spyOn(SessionApi.prototype, 'sessionProjectHandler').mockResolvedValue(undefined);

        backendSpy.getWorkflowMetadata.mockReturnValue(NEVER); // layer metadata is not of interest here

        createProjectSpy = vi.spyOn(ProjectsApi.prototype, 'createProjectHandler').mockResolvedValue({
            id: 'dddddddd-dddd-4ddd-addd-dddddddddddd',
        });

        // the backend returns the stored project, here: the cloned default project
        updateProjectSpy = vi.spyOn(ProjectsApi.prototype, 'updateProjectHandler').mockImplementation(async ({project}) =>
            Promise.resolve<ProjectDict>({
                id: project,
                name: 'newTestName',
                description: 'Default project',
                version: {id: '0', changed: new Date()},
                bounds: {
                    spatialReference: 'EPSG:4326',
                    boundingBox: {lowerLeftCoordinate: {x: -180, y: -90}, upperRightCoordinate: {x: 180, y: 90}},
                    timeInterval: new Time(moment.utc('2014-04-01 00:00:00')).toDict(),
                },
                layers: [],
                plots: [],
                timeStep: timeStepDurationToTimeStepDict({durationAmount: 1, durationUnit: 'month'}),
            }),
        );

        TestBed.configureTestingModule({
            providers: [
                ProjectService,
                {provide: CoreConfig, useValue: DEFAULT_CORE_CONFIG},
                {provide: NotificationService, useValue: notificationServiceSpy},
                {provide: MapService, useValue: mapServiceSpy},
                {provide: BackendService, useValue: backendSpy},
                {provide: UserService, useValue: userServiceSpy},
                {provide: SpatialReferenceService, useValue: spatialReferenceSpy},
                {provide: LayersService, useValue: layersServiceSpy},
            ],
        });

        projectService = TestBed.inject(ProjectService);
    });

    it('#createDefaultProject should create a default project', async () => {
        const project = await projectService.createDefaultProject();
        expect(project.toDict()).toEqual(
            new Project({
                id: 'dddddddd-dddd-4ddd-addd-dddddddddddd',
                name: 'Default',
                description: 'Default project',
                spatialReference: WGS_84.spatialReference,
                time: new Time(moment.utc('2014-04-01 00:00:00')),
                bbox: {lowerLeftCoordinate: {x: -180, y: -90}, upperRightCoordinate: {x: 180, y: 90}},
                plots: [],
                layers: [],
                timeStepDuration: {
                    durationAmount: 1,
                    durationUnit: 'month',
                },
                version: {
                    changed: project.version.changed,
                    id: '0',
                },
            }).toDict(),
        );
        expect(createProjectSpy).toHaveBeenCalledTimes(1);
        expect(createProjectSpy).toHaveBeenCalledWith({
            createProject: {
                name: 'Default',
                description: 'Default project',
                bounds: {
                    boundingBox: {
                        lowerLeftCoordinate: {
                            x: -180,
                            y: -90,
                        },
                        upperRightCoordinate: {
                            x: 180,
                            y: 90,
                        },
                    },
                    spatialReference: 'EPSG:4326',
                    timeInterval: {start: 1396310400000, end: 1396310400000},
                },
                timeStep: {
                    step: 1,
                    granularity: 'months',
                },
            },
        });
    });

    it('#createProject should create a project', async () => {
        const project = await projectService.createProject({
            name: 'testProject',
            description: 'testDescription',
            spatialReference: WGS_84.spatialReference,
            time: new Time(moment.utc('2021-07-04 11:00:00')),
            bounds: {lowerLeftCoordinate: {x: -180, y: -90}, upperRightCoordinate: {x: 180, y: 90}},
            timeStepDuration: {
                durationAmount: 1,
                durationUnit: 'month',
            },
        });
        expect(project.toDict()).toEqual(
            new Project({
                id: 'dddddddd-dddd-4ddd-addd-dddddddddddd',
                name: 'testProject',
                description: 'testDescription',
                spatialReference: WGS_84.spatialReference,
                time: new Time(moment.utc('2021-07-04 11:00:00')),
                bbox: {lowerLeftCoordinate: {x: -180, y: -90}, upperRightCoordinate: {x: 180, y: 90}},
                plots: [],
                layers: [],
                timeStepDuration: {
                    durationAmount: 1,
                    durationUnit: 'month',
                },
                version: {
                    changed: project.version.changed,
                    id: '0',
                },
            }).toDict(),
        );
    });

    it('#cloneProject should clone a project', async () => {
        // create project instance
        projectService.setProject(await projectService.createDefaultProject());

        // clone the current project and test
        const project = await projectService.cloneProject('newTestName');
        expect(project.toDict()).toEqual(
            new Project({
                id: 'dddddddd-dddd-4ddd-addd-dddddddddddd',
                name: 'newTestName',
                description: 'Default project',
                spatialReference: WGS_84.spatialReference,
                time: new Time(moment.utc('2014-04-01 00:00:00')),
                bbox: {lowerLeftCoordinate: {x: -180, y: -90}, upperRightCoordinate: {x: 180, y: 90}},
                plots: [],
                layers: [],
                timeStepDuration: {
                    durationAmount: 1,
                    durationUnit: 'month',
                },
                version: {
                    changed: project.version.changed,
                    id: '0',
                },
            }).toDict(),
        );
    });

    it('#project should be the project that #setProject set', async () => {
        const defaultProject = await projectService.createDefaultProject();
        projectService.setProject(defaultProject);
        expect(projectService.project()?.toDict()).toEqual(defaultProject.toDict());

        const project = await projectService.createProject({
            name: 'testProject',
            description: 'testDescription',
            spatialReference: WGS_84.spatialReference,
            time: new Time(moment.utc('2021-07-04 11:00:00')),
            bounds: {lowerLeftCoordinate: {x: -180, y: -90}, upperRightCoordinate: {x: 180, y: 90}},
            timeStepDuration: {
                durationAmount: 1,
                durationUnit: 'month',
            },
        });
        projectService.setProject(project);
        expect(projectService.project()?.toDict()).toEqual(project.toDict());
        expect(projectService.name()).toBe('testProject');
        expect(projectService.time()?.isSame(new Time(moment.utc('2021-07-04 11:00:00')))).toBe(true);
    });

    it('#addLayer should return the layer with the id the server assigned', async () => {
        const project = await projectService.createDefaultProject();
        projectService.setProject(project);

        const layer = new RasterLayer({
            name: 'test',
            processingGraphId: 'ffffffff-ffff-4fff-afff-ffffffffffff',
            isVisible: true,
            isLegendVisible: true,
            symbology: {opacity: 1, toDict: () => ({})} as unknown as RasterSymbology,
        });

        updateProjectSpy.mockImplementation(async ({project: projectId}) =>
            Promise.resolve({
                ...project.toDict(),
                id: projectId,
                layers: [{...layer.toProjectLayerDict(), id: 'stored-layer-id'}],
            }),
        );

        const savedLayer = await projectService.addLayer(layer);

        expect(savedLayer.id).toBe('stored-layer-id');
        expect(savedLayer.name).toBe('test');
        // the new layer is sent without id
        const layerUpdate = updateProjectSpy.mock.lastCall?.[0].updateProject.layers?.[0];
        expect(typeof layerUpdate === 'object' ? layerUpdate.id : 'not a layer').toBeUndefined();

        expect(projectService.layers().map((l) => l.id)).toEqual(['stored-layer-id']);
    });

    describe('#createQueryAbortSignal', () => {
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
