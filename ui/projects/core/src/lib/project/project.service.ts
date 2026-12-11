import {Injectable, Injector, OnDestroy, Signal, computed, effect, inject, signal, untracked} from '@angular/core';
import OlFeature from 'ol/Feature';
import OlGeometry from 'ol/geom/Geometry';
import {combineLatest, firstValueFrom, from, Observable, ReplaySubject} from 'rxjs';
import {filter, map, mergeMap} from 'rxjs/operators';
import {
    CollectionItem,
    OGCWFSApi,
    ProjectsApi,
    SessionApi,
    Project as ProjectDict,
    ProjectLayerUpdate as ProjectLayerUpdateDict,
    ProviderLayerId,
    ProcessingGraph,
    ProvenanceEntry,
    RasterOperator,
    TypedResultDescriptor,
    VectorOperator,
    ProcessingGraphsApi,
    TypedOperator,
} from '@geoengine/api-client';
import {
    apiConfigurationWithAccessKey,
    extentToBboxDict,
    HasPlotId,
    isDefined,
    Layer,
    LayerMetadata,
    LayersService,
    NotificationService,
    Plot,
    RasterLayer,
    RasterLayerMetadata,
    SpatialReference,
    SpatialReferenceSpecification,
    Symbology,
    Time,
    TimeStepDuration,
    timeStepDurationToTimeStepDict,
    UserService,
    VectorLayer,
    VectorLayerMetadata,
    ProcessingGraphsService,
    PlotsService,
    PROJECTS_PROVIDER_ID,
    Session,
    errorMessage,
} from '@geoengine/common';
import {BBoxDict, ToDict, UUID} from '../backend/backend.model';
import {BackendService} from '../backend/backend.service';
import {CoreConfig} from '../config.service';
import {MapService} from '../map/map.service';
import type {TileLoadState} from '../map/tile-loader';
import {SpatialReferenceService} from '../spatial-references/spatial-reference.service';
import {optionalEquals} from '../util/equality';
import {AsyncSequencer} from '../util/sequencer';
import {getProjectionTarget} from '../util/spatial_reference';
import {LoadingState} from './loading-state.model';
import {LayerState, LayerStateContext, ProjectLayerState} from './project-layer-state';
import {PlotState, PlotStateContext, ProjectPlotState} from './project-plot-state';
import {Project} from './project.model';

export type FeatureId = string | number;

export interface FeatureSelection {
    feature?: FeatureId;
    /** The layer of the feature, if known */
    layerId?: string;
}

/** The changes of a project that `changeProjectConfig` stores */
interface ProjectChanges {
    name?: string;
    spatialReference?: SpatialReference;
    bbox?: BBoxDict;
    time?: Time;
    plots?: Array<Plot>;
    layers?: Array<Layer>;
    timeStepDuration?: TimeStepDuration;
}

/** The changes of a project, or what derives them from the latest project once the changes before are stored */
type ProjectUpdate = ProjectChanges | ((project: Project) => ProjectChanges);

/** A project that only lives as long as the session that created it, see `CREATE_TEMPORARY_PROJECT_AT_STARTUP` */
interface TemporaryProject {
    readonly id: UUID;
    /** The token of the session that created the project and may delete it */
    readonly sessionToken: UUID;
}

/** What the queries of the layers depend on: when one of them changes, the running queries are obsolete */
interface QueryConditions {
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
function obsoleteQueriesReason(issued: QueryConditions, current: QueryConditions): string | undefined {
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

const NO_LAYERS: Array<Layer> = [];
const NO_PLOTS: Array<Plot> = [];

/***
 * The ProjectService is the main housekeeping component of geoengine.
 * All layers, plots, and provenance are registered with the ProjectService.
 */
@Injectable()
export class ProjectService implements OnDestroy {
    protected config = inject(CoreConfig);
    protected notificationService = inject(NotificationService);
    protected mapService = inject(MapService);
    protected backend = inject(BackendService);
    protected userService = inject(UserService);
    protected spatialReferenceService = inject(SpatialReferenceService);
    protected layersService = inject(LayersService);
    protected readonly processingGraphsService = inject(ProcessingGraphsService);
    protected readonly plotsService = inject(PlotsService);

    private readonly injector = inject(Injector);

    /** The current project for the requests that wait until it is loaded */
    private project$ = new ReplaySubject<Project | undefined>(1);
    private readonly _project = signal<Project | undefined>(undefined);

    /** The current project, `undefined` while it loads, e.g., after a login */
    readonly project: Signal<Project | undefined> = this._project.asReadonly();

    /** The layers of the current project, the top one first */
    readonly layers: Signal<Array<Layer>> = computed(() => this.project()?.layers ?? NO_LAYERS);

    /** The plots of the current project, the newest one first */
    readonly plots: Signal<Array<Plot>> = computed(() => this.project()?.plots ?? NO_PLOTS);

    readonly name: Signal<string | undefined> = computed(() => this.project()?.name);

    /** The time of the current project, e.g., for rendering its layers */
    readonly time: Signal<Time | undefined> = computed(() => this.project()?.time, {
        equal: optionalEquals((a: Time, b: Time) => a.isSame(b)),
    });

    readonly timeStepDuration: Signal<TimeStepDuration | undefined> = computed(() => this.project()?.timeStepDuration, {
        equal: optionalEquals(
            (a: TimeStepDuration, b: TimeStepDuration) => a.durationAmount === b.durationAmount && a.durationUnit === b.durationUnit,
        ),
    });

    /** The spatial reference of the current project, e.g., for rendering its layers */
    readonly spatialReference: Signal<SpatialReference | undefined> = computed(() => this.project()?.spatialReference, {
        equal: optionalEquals((a: SpatialReference, b: SpatialReference) => a.srsString === b.srsString),
    });

    private readonly _selectedFeature = signal<FeatureSelection>({feature: undefined});
    /** The feature that is selected on the map or in a table */
    readonly selectedFeature: Signal<FeatureSelection> = this._selectedFeature.asReadonly();

    private readonly _plotAdditions = signal(0);
    /** Counts the plots that were added with `notify`, e.g., for showing the list of plots */
    readonly plotAdditions: Signal<number> = this._plotAdditions.asReadonly();

    private readonly layerStates = signal<ReadonlyMap<string, ProjectLayerState>>(new Map());
    private readonly plotStates = signal<ReadonlyMap<string, ProjectPlotState>>(new Map());

    private readonly sessionToken = this.userService.sessionToken;
    private readonly processingGraphAPI = computed<ProcessingGraphsApi>(() => {
        const sessionToken = this.sessionToken();
        if (!sessionToken) return new ProcessingGraphsApi();
        return new ProcessingGraphsApi(apiConfigurationWithAccessKey(sessionToken));
    });

    /** The conditions of the queries of the layers, see `createQueryAbortSignal` */
    private readonly queryConditions = computed<QueryConditions>(() => ({
        time: this.time(),
        spatialReference: this.spatialReference(),
        sessionToken: this.sessionToken(),
    }));
    /** The running queries of each layer, see `createQueryAbortSignal` */
    private readonly layerQueries = new Map<string, LayerQueries>();

    /** The temporary project of the current session, see `CREATE_TEMPORARY_PROJECT_AT_STARTUP` */
    private temporaryProject?: TemporaryProject;
    /** Stores the changes of the project one after another, so that none overwrites another */
    private readonly projectChanges = new AsyncSequencer();

    private readonly layerStateContext: LayerStateContext = {
        time: this.time,
        spatialReference: this.spatialReference,
        viewport: this.mapService.viewportSize,
        debounceMs: this.config.DELAYS.DEBOUNCE,
        wmsBaseUrl: this.backend.wmsBaseUrl,
        wfsApi: computed(() => {
            const sessionToken = this.sessionToken();
            return sessionToken ? new OGCWFSApi(apiConfigurationWithAccessKey(sessionToken)) : new OGCWFSApi();
        }),
        processingGraphsService: this.processingGraphsService,
        notificationService: this.notificationService,
        injector: this.injector,
    };

    private readonly plotStateContext: PlotStateContext = {
        time: this.time,
        spatialReference: this.spatialReference,
        viewport: this.mapService.viewportSize,
        debounceMs: this.config.DELAYS.DEBOUNCE,
        plotsService: this.plotsService,
        notificationService: this.notificationService,
        injector: this.injector,
    };

    /** The data connector that provides the layers and plots of projects. */
    readonly projectsDataConnectorId = PROJECTS_PROVIDER_ID;

    constructor() {
        // TODO: currently the ProjectService also handles layer data.
        //       The temporary projects are a workaround to make dashboards work.
        //       Instead, the ProjectService should be refactored to only handle
        //       projects and extract the map layer handing.

        // set the starting project upon login
        effect(() => {
            const session = this.userService.session();
            if (!session) return;

            untracked(() => void this.startSession(session));
        });

        // aborts the running queries as soon as their conditions change, and not only when the next query starts
        effect(() => {
            const conditions = this.queryConditions();
            untracked(() => {
                for (const [layerId, queries] of this.layerQueries) {
                    const reason = obsoleteQueriesReason(queries.conditions, conditions);
                    if (reason) {
                        queries.abortController.abort(reason);
                        this.layerQueries.delete(layerId);
                    }
                }
            });
        });
    }

    // eslint-disable-next-line @typescript-eslint/no-misused-promises
    async ngOnDestroy(): Promise<void> {
        const temporaryProject = this.temporaryProject;
        this.temporaryProject = undefined;
        if (temporaryProject) {
            await this.deleteTemporaryProject(temporaryProject);
        }
    }

    /**
     * Generate a default Project with values from the config file.
     */
    async createDefaultProject(projectName?: string): Promise<Project> {
        const name = projectName ?? this.config.DEFAULTS.PROJECT.NAME;
        const timeConfig = this.config.DEFAULTS.PROJECT.TIME;
        let time: Time;
        if (typeof timeConfig === 'string') {
            time = new Time(timeConfig);

            if (!time.start.isValid()) {
                throw new Error(
                    // eslint-disable-next-line @typescript-eslint/restrict-plus-operands, @typescript-eslint/no-base-to-string
                    "Couldn't create default project because the configured start time is invalid:" + this.config.DEFAULTS.PROJECT.TIME,
                );
            }
        } else {
            const timeConfigDict = timeConfig;
            const isRange = this.config.TIME.ALLOW_RANGES && timeConfigDict.end;
            time = isRange ? new Time(timeConfigDict.start, timeConfigDict.end) : new Time(timeConfigDict.start, timeConfigDict.start);

            if (!time.start.isValid() || (isRange && (!time.end.isValid() || time.end.isBefore(time.start)))) {
                throw new Error(
                    // eslint-disable-next-line @typescript-eslint/restrict-plus-operands, @typescript-eslint/no-base-to-string
                    "Couldn't create default project because the configured time range is invalid:" + this.config.DEFAULTS.PROJECT.TIME,
                );
            }
        }

        const timeStepDuration = this.getDefaultTimeStep();

        // TODO: solidify default project creation

        const spec: SpatialReferenceSpecification = await firstValueFrom(
            this.spatialReferenceService.getSpatialReferenceSpecification(this.config.DEFAULTS.PROJECT.PROJECTION),
        );

        return await this.createProject({
            name,
            description: 'Default project',
            spatialReference: spec.spatialReference,
            bounds: extentToBboxDict(spec.extent),
            time,
            timeStepDuration,
        });
    }

    /**
     * Generate a default Project with values from the config file.
     */
    async createProject(config: {
        name: string;
        description: string;
        spatialReference: SpatialReference;
        bounds: BBoxDict;
        time: Time;
        timeStepDuration: TimeStepDuration;
    }): Promise<Project> {
        const sessionToken = await this.userService.getSessionToken();
        const {id} = await this.projectsApi(sessionToken).createProjectHandler({
            createProject: {
                name: config.name,
                description: config.description,
                bounds: {
                    boundingBox: config.bounds,
                    spatialReference: config.spatialReference.srsString,
                    timeInterval: config.time.toDict(),
                },
                timeStep: timeStepDurationToTimeStepDict(config.timeStepDuration),
            },
        });

        return new Project({
            id,
            name: config.name,
            description: config.description,
            spatialReference: config.spatialReference,
            bbox: config.bounds,
            layers: [],
            plots: [],
            time: config.time,
            timeStepDuration: config.timeStepDuration,
            version: {
                // TODO
                changed: new Date(),
                id: '0',
            },
        });
    }

    /**
     * Stores a copy of the current project with a new name, and returns the copy.
     */
    async cloneProject(newName: string): Promise<Project> {
        const oldProject = await this.loadedProject();
        const newProject = await this.createProject({
            name: newName,
            description: oldProject.description,
            spatialReference: oldProject.spatialReference,
            bounds: oldProject._bbox,
            time: oldProject.time,
            timeStepDuration: oldProject.timeStepDuration,
        });
        const sessionToken = await this.userService.getSessionToken();

        const dict = await this.projectsApi(sessionToken).updateProjectHandler({
            project: newProject.id,
            updateProject: {
                id: newProject.id,
                // the layers and plots are new layers of the new project, so they get new ids
                layers: oldProject.layers.map((layer) => ({...layer.toDict(), id: undefined})),
                plots: oldProject.plots.map((plot) => ({...plot.toDict(), id: undefined})),
            },
        });

        return Project.fromDict(dict);
    }

    /**
     * Set a new Project. The ProjectService will clear all layer, plots, and provenance.
     * Does *not* store the project.
     */
    setProject(project: Project): void {
        this.removeLayerStates(this.layerStates().keys());
        this.removePlotStates(this.plotStates().keys());
        this.addLayerStates(project.layers);
        this.addPlotStates(project.plots);

        // propagate new project
        this.propagateProject(project);

        // store current project in session
        void this.userService
            .api(SessionApi)
            .then((sessionApi) => sessionApi.sessionProjectHandler({project: project.id}))
            .catch((error: unknown) => console.error('Could not store the project in the session', error));
    }

    /**
     * Set the time of the current project.
     */
    async setTime(time: Time): Promise<void> {
        const project = await this.loadedProject();
        if (time?.isValid() && !time.isSame(project.time)) {
            await this.changeProjectConfig({time});
        }
    }

    /**
     * Set a time duration for the current project.
     */
    async setTimeStepDuration(timeStepDuration: TimeStepDuration): Promise<void> {
        await this.changeProjectConfig({timeStepDuration});
    }

    /**
     * Set the projection used by the current project.
     */
    async setSpatialReference(spatialReference: SpatialReference): Promise<void> {
        const project = await this.loadedProject();
        let bbox = project._bbox;
        if (project.spatialReference.srsString !== spatialReference.srsString) {
            bbox = this.spatialReferenceService.reprojectBbox(project._bbox, project.spatialReference, spatialReference);
        }
        await this.changeProjectConfig({spatialReference, bbox});
    }

    async registerProcessingGraph(processingGraph: ProcessingGraph): Promise<UUID> {
        const response = await this.processingGraphAPI().registerProcessingGraphHandler({processingGraph});
        return response.id;
    }

    async getProcessingGraph(processingGraphId: UUID): Promise<ProcessingGraph> {
        return await this.processingGraphAPI().loadProcessingGraphHandler({id: processingGraphId});
    }

    getProcessingGraphMetaData(processingGraphId: UUID): Observable<TypedResultDescriptor> {
        return from(this.processingGraphsService.getMetadata(processingGraphId));
    }

    getProcessingGraphProvenance(processingGraphId: UUID): Observable<Array<ProvenanceEntry>> {
        return from(this.processingGraphsService.getProvenance(processingGraphId));
    }

    /**
     * Determines a common projection for all layers and return their operator with an added a projection if necessary
     */
    getAutomaticallyProjectedOperatorsFromLayers(layers: Array<Layer>): Observable<Array<TypedOperator>> {
        const meta: Array<Observable<TypedResultDescriptor>> = layers.map((l) => this.getProcessingGraphMetaData(l.workflowId));

        return combineLatest(meta).pipe(
            mergeMap((descriptors: Array<TypedResultDescriptor>) => {
                const srefs = descriptors.map((l) => SpatialReference.fromSrsString(l.spatialReference));
                const targetSref = getProjectionTarget(srefs);

                const workflowsObservable = layers.map((l) => from(this.getProcessingGraph(l.workflowId)));

                return combineLatest(workflowsObservable).pipe(
                    map((workflows: Array<ProcessingGraph>) => {
                        const projectedOperators: Array<TypedOperator> = [];

                        for (let i = 0; i < workflows.length; i++) {
                            const sref: SpatialReference = srefs[i];
                            const workflow = workflows[i];
                            if (workflow.type === 'Plot') continue;
                            const operator: RasterOperator | VectorOperator = workflow.operator;
                            if (sref.srsString === targetSref.srsString) {
                                projectedOperators.push(workflow);
                            } else {
                                projectedOperators.push({
                                    type: workflow.type,
                                    operator: {
                                        type: 'Reprojection',
                                        params: {
                                            targetSpatialReference: targetSref.srsString,
                                        },
                                        sources: {
                                            source: operator,
                                        },
                                    },
                                });
                            }
                        }

                        return projectedOperators;
                    }),
                );
            }),
        );
    }

    /**
     * Add a new layer to the project.
     */
    async addLayer<L extends Layer>(layer: L): Promise<L> {
        // the stored layer is an updated copy of `layer`, so it has the same type
        const [savedLayer] = await this.addLayers([layer]);
        return savedLayer as L;
    }

    /**
     * Add a plot to the project.
     */
    async addPlot(plot: Plot, notify = true): Promise<Plot> {
        // the state of the new plot exists before it appears in the project
        const savedProject = await this.changeProjectConfigAndGet(
            (project) => ({plots: [plot, ...project.plots]}),
            (stored) => this.addPlotStates([stored.plots[0]]),
        );

        if (notify) {
            this._plotAdditions.update((count) => count + 1);
        }

        return savedProject.plots[0];
    }

    /**
     * The state of a layer of the project, e.g., its metadata and data, or `undefined` if the project has no such layer
     */
    layerState(layerId: string): LayerState | undefined {
        return this.layerStates().get(layerId);
    }

    /**
     * The state of a plot of the project, e.g., its data, or `undefined` if the project has no such plot
     */
    plotState(plotId: string): PlotState | undefined {
        return this.plotStates().get(plotId);
    }

    /**
     * The metadata of a layer of the project, once it is loaded
     */
    async layerMetadata(layer: VectorLayer): Promise<VectorLayerMetadata>;
    async layerMetadata(layer: RasterLayer): Promise<RasterLayerMetadata>;
    async layerMetadata(layer: Layer): Promise<LayerMetadata>;
    async layerMetadata(layer: Layer): Promise<LayerMetadata> {
        const state = untracked(() => this.layerStates().get(layer.id));
        if (!state) {
            throw Error(`layer metadata for layer with id ${layer.id} is undefined`);
        }
        return await state.loadedMetadata();
    }

    /**
     * Reload everything for the layer manually (e.g. on error).
     */
    reloadLayer(layer: Layer): void {
        untracked(() => this.layerStates().get(layer.id))?.reload();
    }

    /**
     * Reload the data for the plot manually (e.g. on error).
     */
    reloadPlot(plot: Plot): void {
        untracked(() => this.plotStates().get(plot.id))?.reload();
    }

    /**
     * Remove a plot from the project.
     */
    async removePlot(plot: HasPlotId): Promise<void> {
        // no changes, and so no request, if the project has no such plot
        await this.changeProjectConfig((project) =>
            project.plots.some((p) => p.id === plot.id) ? {plots: project.plots.filter((p) => p.id !== plot.id)} : {},
        );
        this.removePlotStates([plot.id]);
    }

    /**
     * Reports the load state of the tiles of a raster layer, e.g. from its map layer.
     */
    reportRasterLayerLoadState(layerId: string, state: TileLoadState): void {
        const loadingState = {idle: LoadingState.OK, loading: LoadingState.LOADING, error: LoadingState.ERROR};
        untracked(() => this.layerStates().get(layerId))?.setRasterDataStatus(loadingState[state]);
    }

    /**
     * Removes a layer from the current project.
     */
    async removeLayer(layer: Layer): Promise<void> {
        // no changes, and so no request, if the project has no such layer
        await this.changeProjectConfig((project) =>
            project.layers.some((l) => l.id === layer.id) ? {layers: project.layers.filter((l) => l.id !== layer.id)} : {},
        );
        this.removeLayerStates([layer.id]);
    }

    /**
     * Remove all layers from the current project.
     */
    async clearLayers(): Promise<void> {
        let removedLayerIds: Array<string> = [];
        await this.changeProjectConfig((project) => {
            removedLayerIds = project.layers.map((layer) => layer.id);
            return {layers: []};
        });
        this.removeLayerStates(removedLayerIds);
    }

    /**
     * Sets the layers, e.g., in a new order
     */
    async setLayers(layers: Array<Layer>): Promise<void> {
        const project = await this.loadedProject();
        if (project.layers !== layers) {
            await this.changeProjectConfig({layers});
        }
    }

    async changeLayer(
        layer: Layer,
        changes: {
            name?: string;
            workflowId?: UUID;
            symbology?: Symbology;
            isVisible?: boolean;
            isLegendVisible?: boolean;
        },
    ): Promise<void> {
        if (Object.keys(changes).length === 0) {
            return;
        }

        // the changes apply to the latest version of the layer, e.g., after a rename that the caller does not know yet
        await this.changeProjectConfig((project) => ({
            layers: project.layers.map((l) => (l.id === layer.id ? l.updateFields(changes) : l)),
        }));
    }

    /**
     * Toggle the layer's legend visibility.
     */
    async toggleLegend(layer: Layer): Promise<void> {
        await this.changeLayer(layer, {isLegendVisible: !layer.isLegendVisible});
    }

    async loadAndSetProject(projectId: UUID): Promise<Project> {
        const sessionToken = await this.userService.getSessionToken();
        const project = Project.fromDict(await this.projectsApi(sessionToken).loadProjectLatestHandler({project: projectId}));
        this.setProject(project);
        return project;
    }

    setSelectedFeature(feature?: OlFeature<OlGeometry>, layerId?: string): void {
        this._selectedFeature.set({feature: feature?.getId(), layerId: feature ? layerId : undefined});
    }

    /**
     * A signal that aborts the queries of a layer once their results are no longer needed: when a condition that
     * invalidates every running query of that layer changes, i.e. the time, the session or the spatial reference,
     * or when the layer is removed.
     *
     * Viewport changes are not part of this: a tile that left the viewport or a zoom level that was zoomed past
     * depends on the tile, not on the project, and is watched per rendered frame by `TileLoader.cancelUnwanted`.
     *
     * If the layer is not registered with the project service (e.g. in the EOdyssey app), the signal does not
     * abort when the layer is removed, only on the conditions above.
     *
     * Its reason is the condition that made the queries obsolete, e.g. `'time changed'`, for diagnostics.
     */
    createQueryAbortSignal(layerId: string): AbortSignal {
        const conditions = untracked(this.queryConditions);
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

    /** Sets the starting project of a new session, unless a newer session started meanwhile */
    private async startSession(session: Session): Promise<void> {
        this.propagateProject(undefined);
        try {
            if (this.config.PROJECT.CREATE_TEMPORARY_PROJECT_AT_STARTUP) {
                await this.startTemporaryProject(session);
            } else {
                const project = await this.loadMostRecentProject(session);
                if (this.userService.session() !== session) return;
                this.setProject(project);
            }
        } catch (error) {
            if (this.userService.session() !== session) return;
            this.notificationService.error(`Could not load a project: ${errorMessage(error)}`);
        }
    }

    /**
     * Creates a temporary project for the session and deletes the one of the session before.
     * TODO: remove temporary projects and do not use the project service for dashboards
     */
    private async startTemporaryProject(session: Session): Promise<void> {
        const project = await this.createDefaultProject(crypto.randomUUID());
        const temporaryProject: TemporaryProject = {id: project.id, sessionToken: session.sessionToken};

        if (this.userService.session() !== session) {
            // a newer session started meanwhile and created a project of its own
            await this.deleteTemporaryProject(temporaryProject);
            return;
        }

        const previousProject = this.temporaryProject;
        this.temporaryProject = temporaryProject;
        this.setProject(project);
        if (previousProject) {
            await this.deleteTemporaryProject(previousProject);
        }
    }

    /** Deletes a temporary project with the session that created it, since the current one may belong to another user */
    private async deleteTemporaryProject(project: TemporaryProject): Promise<void> {
        try {
            await this.projectsApi(project.sessionToken).deleteProjectHandler({project: project.id});
        } catch (_error) {
            // the session may have ended meanwhile, so the project stays in the backend
        }
    }

    protected async loadMostRecentProject(session: Session): Promise<Project> {
        // the project id from the session, or else the most recently used one
        const projectId =
            session.lastProjectId ??
            (await this.projectsApi(session.sessionToken).listProjectsHandler({order: 'DateDesc', offset: 0, limit: 1}))[0]?.id;

        if (!projectId) {
            return await this.createDefaultProject();
        }

        try {
            return Project.fromDict(await this.projectsApi(session.sessionToken).loadProjectLatestHandler({project: projectId}));
        } catch (error) {
            // e.g., the project was deleted meanwhile
            this.notificationService.error(`Could not load the last project, so a new one is created: ${errorMessage(error)}`);
            return await this.createDefaultProject();
        }
    }

    protected static optimizeVecUpdates<Content extends ToDict<ContentDict> & {equals(other: Content): boolean}, ContentDict>(
        oldLayers: Array<Content>,
        newLayers: Array<Content>,
    ): Array<ContentDict | 'none' | 'delete'> {
        return newLayers.map((layer, i) => (layer.equals(oldLayers[i]) ? 'none' : layer.toDict()));

        // TODO: optimize deletions, etc.
    }

    /**
     * Takes the ids that the server assigned to new layers or plots.
     * The stored list has the same order as the local one, and layers that were stored before keep
     * their objects, so that they stay equal to the local ones.
     */
    protected static withStoredIds<Content extends {readonly isSaved: boolean; updateFields(changes: {id?: string}): Content}>(
        local: Array<Content>,
        stored: Array<{id: string}>,
    ): Array<Content> {
        if (local.length !== stored.length) {
            throw new Error('The stored project does not match the local one.');
        }

        return local.map((content, i) => (content.isSaved ? content : content.updateFields({id: stored[i].id})));
    }

    protected projectsApi(sessionToken: UUID): ProjectsApi {
        return new ProjectsApi(apiConfigurationWithAccessKey(sessionToken));
    }

    protected async changeProjectConfig(update: ProjectUpdate): Promise<void> {
        await this.changeProjectConfigAndGet(update);
    }

    /**
     * Stores the changes and returns the stored project, whose new layers and plots have ids.
     * `beforePropagation` is called with the stored project before it is propagated.
     * The changes are stored after the ones before, and without changes, nothing is requested.
     */
    protected async changeProjectConfigAndGet(update: ProjectUpdate, beforePropagation?: (project: Project) => void): Promise<Project> {
        return await this.projectChanges.enqueue(async () => await this.storeProjectChanges(update, beforePropagation));
    }

    private async storeProjectChanges(update: ProjectUpdate, beforePropagation?: (project: Project) => void): Promise<Project> {
        const [oldProject, sessionToken] = await Promise.all([this.loadedProject(), this.userService.getSessionToken()]);
        const changes = typeof update === 'function' ? update(oldProject) : update;
        if (Object.keys(changes).length === 0) {
            return oldProject;
        }
        const project: Project = oldProject.updateFields(changes);

        const stored: ProjectDict = await this.projectsApi(sessionToken).updateProjectHandler({
            project: project.id,
            updateProject: {
                id: project.id,
                name: changes.name,
                layers: changes.layers
                    ? ProjectService.optimizeVecUpdates<Layer, ProjectLayerUpdateDict>(oldProject.layers, project.layers)
                    : undefined,
                plots: changes.plots
                    ? ProjectService.optimizeVecUpdates<Plot, ProjectLayerUpdateDict>(oldProject.plots, project.plots)
                    : undefined,
                bounds: changes.time || changes.spatialReference || changes.bbox ? project.toBoundsDict() : undefined,
                // TODO: description: changes.description,
                timeStep: changes.timeStepDuration ? timeStepDurationToTimeStepDict(changes.timeStepDuration) : undefined,
            },
        });

        const storedProject = project.updateFields({
            layers: ProjectService.withStoredIds(project.layers, stored.layers),
            plots: ProjectService.withStoredIds(project.plots, stored.plots),
            version: stored.version,
        });

        beforePropagation?.(storedProject);
        this.propagateProject(storedProject);

        return storedProject;
    }

    private propagateProject(project: Project | undefined): void {
        if (project) {
            // the states have the latest version of their layers
            const layerStates = untracked(this.layerStates);
            for (const layer of project.layers) {
                layerStates.get(layer.id)?.setLayer(layer);
            }
        }

        this._project.set(project);
        this.project$.next(project);
    }

    /** The current project once it is loaded, for the requests that change it */
    private async loadedProject(): Promise<Project> {
        return await firstValueFrom(this.project$.pipe(filter(isDefined)));
    }

    private addLayerStates(layers: Array<Layer>): void {
        const layerStates = new Map(untracked(this.layerStates));
        for (const layer of layers) {
            layerStates.set(layer.id, new ProjectLayerState(layer, this.layerStateContext));
        }
        this.layerStates.set(layerStates);
    }

    private removeLayerStates(layerIds: Iterable<string>): void {
        const layerStates = new Map(untracked(this.layerStates));
        for (const layerId of layerIds) {
            layerStates.get(layerId)?.destroy();
            layerStates.delete(layerId);
            this.layerQueries.get(layerId)?.abortController.abort('layer removed');
            this.layerQueries.delete(layerId);
        }
        this.layerStates.set(layerStates);
    }

    private addPlotStates(plots: Array<Plot>): void {
        const plotStates = new Map(untracked(this.plotStates));
        for (const plot of plots) {
            plotStates.set(plot.id, new ProjectPlotState(plot, this.plotStateContext));
        }
        this.plotStates.set(plotStates);
    }

    private removePlotStates(plotIds: Iterable<string>): void {
        const plotStates = new Map(untracked(this.plotStates));
        for (const plotId of plotIds) {
            plotStates.get(plotId)?.destroy();
            plotStates.delete(plotId);
        }
        this.plotStates.set(plotStates);
    }

    private getDefaultTimeStep(): TimeStepDuration {
        switch (this.config.DEFAULTS.PROJECT.TIMESTEP) {
            case '15 minutes':
                return {durationAmount: 15, durationUnit: 'minutes'};
            case '1 hour':
                return {durationAmount: 1, durationUnit: 'hour'};
            case '1 day':
                return {durationAmount: 1, durationUnit: 'day'};
            case '1 month':
                return {durationAmount: 1, durationUnit: 'month'};
            case '6 months':
                return {durationAmount: 6, durationUnit: 'months'};
            case '1 year':
                return {durationAmount: 1, durationUnit: 'year'};
            default:
                return {durationAmount: 1, durationUnit: 'month'};
        }
    }

    /**
     * Add all layers (directly) contained in a layer collection to the current project.
     */
    async addCollectionLayersToProject(collectionItems: Array<CollectionItem>): Promise<void> {
        const layers = await Promise.all(
            collectionItems.filter((item) => item.type === 'layer').map((item) => this.layersService.resolveLayer(item.id)),
        );
        await this.addLayers(layers);
    }

    /**
     * Add a layer to the current project.
     */
    async addLayerbyId(layerId: ProviderLayerId): Promise<void> {
        const layer = await this.layersService.resolveLayer(layerId);
        await this.addLayer(layer);
    }

    /**
     * Add a set of new layers to the project.
     *
     * The layers are stored in the project first, which gives them their ids.
     * Returns the stored layers, in the same order as `layers`.
     */
    private async addLayers(layers: Array<Layer>): Promise<Array<Layer>> {
        const savedProject = await this.changeProjectConfigAndGet(
            (project) => ({layers: [...layers].reverse().concat(project.layers)}),
            (stored) => {
                // the new layers are at the front, in reverse order; their states exist before they appear in the project
                this.addLayerStates(stored.layers.slice(0, layers.length));
            },
        );

        return savedProject.layers.slice(0, layers.length).reverse();
    }
}
