import {
    afterNextRender,
    ChangeDetectionStrategy,
    ChangeDetectorRef,
    Component,
    contentChildren,
    effect,
    ElementRef,
    DestroyRef,
    inject,
    Injector,
    input,
    viewChild,
    viewChildren,
    signal,
    computed,
    untracked,
} from '@angular/core';
import {MatGridList, MatGridListModule, MatGridTile} from '@angular/material/grid-list';
import {ol as flatgeobuf} from 'flatgeobuf';
import OlAttribution from 'ol/control/Attribution';
import OlControl from 'ol/control/Control';
import {containsCoordinate, getCenter} from 'ol/extent';
import {FeatureLike as OlFeatureLike} from 'ol/Feature';
import OlFeature from 'ol/Feature';
import OlFormatMVT from 'ol/format/MVT';
import {Type as OlGeometryType} from 'ol/geom/Geometry';
import OlGeometry from 'ol/geom/Geometry';
import OlGeomPoint from 'ol/geom/Point';
import OlInteractionDraw, {GeometryFunction} from 'ol/interaction/Draw';
import OlInteractionSelect from 'ol/interaction/Select';
import {SelectEvent as OlSelectEvent} from 'ol/interaction/Select';
import OlLayer from 'ol/layer/Layer';
import OlLayerTile from 'ol/layer/Tile';
import OlLayerVector from 'ol/layer/Vector';
import OlLayerVectorTile from 'ol/layer/VectorTile';
import OlMap from 'ol/Map';
import OlSource from 'ol/source/Source';
import OlTileSource from 'ol/source/Tile';
import OlTileWmsSource from 'ol/source/TileWMS';
import OlSourceVector from 'ol/source/Vector';
import OlSourceVectorTile from 'ol/source/VectorTile';
import OlCircleStyle from 'ol/style/Circle';
import OlStyleFill from 'ol/style/Fill';
import OlStyleStroke from 'ol/style/Stroke';
import OlStyleStyle, {StyleLike as OlStyleLike} from 'ol/style/Style';
import OlView from 'ol/View';
import {applyBackground, stylefunction} from 'ol-mapbox-style';
import {olExtentToTuple, SpatialReference, Symbology, VectorSymbology} from '@geoengine/common';
import {Basemap, CoreConfig, DrawSettingsStyle, VectorTiles, withApiKey, Wms} from '../../config.service';
import {BasemapService, ShownBasemap} from '../../layers/basemap.service';
import {SpatialReferenceService, WGS_84} from '../../spatial-references/spatial-reference.service';
import {AsyncSequencer} from '../../util/sequencer';
import {watchTileReachability} from '../basemap-reachability';
import {MapLayerComponent} from '../map-layer.component';
import {FeatureSelection, MapState} from '../map-state';
import {Extent, MapService} from '../map.service';
import {
    fullMapExtent,
    gridColumns,
    NO_VIEW_PADDING,
    resolutionsUpToZoom,
    setMapsDoubleClickZoom,
    ViewPadding,
    viewPaddingEquals,
} from './map-utils';

// eslint-disable-next-line @typescript-eslint/no-explicit-any
type MapLayer = MapLayerComponent<OlLayer<OlSource, any>, OlSource, Symbology>;

const DEFAULT_ZOOM_LEVEL = 2;
const MIN_ZOOM_LEVEL = 0;
const MAX_ZOOM_LEVEL = 28;

/**
 * The `geoengine-map-container` component encapsulates openLayers maps.
 * It displays `geoengine-map-layer` components as child components, i.e., either layers on a single map or a grid of maps.
 */
/** A zoom of the map to an extent, see `MapContainerComponent.zoomTo` */
interface MapZoom {
    readonly boundingBox: Extent;
    readonly duration?: number;
}

@Component({
    selector: 'geoengine-map-container',
    templateUrl: 'map-container.component.html',
    styleUrls: ['map-container.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [MatGridListModule],
})
export class MapContainerComponent {
    private config = inject(CoreConfig);
    private changeDetectorRef = inject(ChangeDetectorRef);
    private mapService = inject(MapService);
    private readonly mapState = inject(MapState);
    private readonly injector = inject(Injector);
    private spatialReferenceService = inject(SpatialReferenceService);

    /**
     * display a grid of maps or all layers on a single map
     */
    readonly grid = input(true); // TODO: false;

    /**
     * The padding of the view in pixels: top, right, bottom and left.
     * Panels over the map cover this area, so that `zoomTo` and the center of the view refer to the rest of the map.
     * The grid view ignores it, since all maps share the view.
     */
    readonly viewPadding = input<ViewPadding>(NO_VIEW_PADDING);

    /**
     * Whether the map shows the attribution of the basemap in its bottom right corner.
     * Turn it off if the app shows the attribution elsewhere, e.g., the GIS in the basemap row of the layer list.
     */
    readonly showAttribution = input(true);

    private readonly effectiveViewPadding = computed<ViewPadding>(() => (this.grid() ? NO_VIEW_PADDING : this.viewPadding()), {
        equal: viewPaddingEquals,
    });

    readonly gridListElement = viewChild.required<MatGridList, ElementRef<HTMLElement>>(MatGridList, {read: ElementRef});
    readonly mapContainers = viewChildren<MatGridTile, ElementRef<HTMLElement>>(MatGridTile, {read: ElementRef});

    /**
     * These are the layers from the layer list (as dom elements in the template)
     */
    readonly mapLayersRaw = contentChildren<MapLayer>(MapLayerComponent);
    mapLayers: Array<MapLayer> = []; // filtered

    /** Whether the content (the map layers) is initialized, i.e., whether the layers can be drawn. */
    private contentInitialized = false;

    numberOfColumns = 1;
    rowHeight = 'fit';

    private maps: Array<OlMap>;
    private view: OlView;
    /** Whether the map got its projection and its views, see `initMap` */
    private isMapInitialized = false;
    /** The extent that the map zooms to once it is initialized, if `zoomTo` came before */
    private pendingZoom?: MapZoom;
    private backgroundLayerSource?: OlSource;
    /** The basemap of the `backgroundLayerSource` */
    private shownBasemap?: ShownBasemap;
    private stopWatchingBasemap?: VoidFunction;
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    private backgroundLayers: Array<OlLayer<OlSource, any>> = [];

    readonly overlayLayer = signal<OlLayerVector<OlSourceVector<OlFeature<OlGeometry>>> | undefined>(undefined);
    /** A layer that describes the data on the map, kept below the `overlayLayer`. */
    readonly dataOverlayLayer = signal<OlLayerVector<OlSourceVector<OlFeature<OlGeometry>>> | undefined>(undefined);

    private userSelect?: OlInteractionSelect;

    private selectedFeature?: OlFeature<OlGeometry> = undefined;
    private selectedFeatureOriginalStyle?: OlStyleLike = undefined;

    private drawInteractionSource?: OlSourceVector<OlFeature>;
    private drawType: OlGeometryType = 'Point';
    private drawGeometryFunction?: GeometryFunction;
    private drawSingleFeature = false;
    private drawInteractions: Array<OlInteractionDraw> = [];
    private drawInteractionLayers: Array<OlLayerVector<OlSourceVector<OlFeature>>> = [];
    private endDrawCallback?: (feature: OlFeature<OlGeometry>) => void;

    private attributions = new OlAttribution({
        collapsible: true,
    });

    /** Controls that other components add to the map, e.g., a scale line */
    private readonly additionalControls = new Set<OlControl>();

    private readonly basemapService = inject(BasemapService);
    private readonly destroyRef = inject(DestroyRef);

    /** Ensures that asynchronous operations that modify the map execute sequentially */
    private mapSequencer = new AsyncSequencer();

    /**
     * Create the component and inject several dependencies via DI.
     */
    constructor() {
        // set dummy maps so that they are not uninitialized
        this.view = new OlView({
            zoom: DEFAULT_ZOOM_LEVEL,
        });
        this.maps = [
            new OlMap({
                view: this.view,
            }),
        ];

        this.destroyRef.onDestroy(() => {
            this.stopWatchingBasemap?.();
            this.backgroundLayerSource = undefined; // ignores a style that fails later
        });

        // a redraw reads the layers and their visibility: untracked, so each effect only reruns for what it names
        effect(() => {
            this.basemapService.basemap();
            this.basemapService.unreachableBasemaps();
            untracked(() => {
                this.backgroundLayerSource = undefined; // reset source to force recreation
                this.redraw();
            });
        });

        effect(() => {
            // keeps the rendered map in place, see the setter of `OlView.padding`
            this.view.padding = [...this.effectiveViewPadding()];
        });

        effect(() => {
            this.overlayLayer();
            this.dataOverlayLayer();
            untracked(() => this.redraw());
        });

        // A redraw adds only the visible layers, see `redrawLayers`, so one shown later needs a redraw. A hidden layer
        // stays on the map and hides itself, so hiding needs none.
        effect(() => {
            this.grid();
            untracked(() => this.redraw());
        });

        // the layers clear their features when they load new data, so the selected feature needs its style again
        effect((onCleanup) => {
            const subscriptions = this.mapLayersRaw().map((layer) =>
                layer.dataLoaded.subscribe(() => {
                    this.resetSelection();
                    this.performSelection(this.mapState.selectedFeature());
                }),
            );
            onCleanup(() => subscriptions.forEach((subscription) => subscription.unsubscribe()));
        });

        effect(() => {
            const shown = this.mapLayersRaw().filter((layer) => layer.isVisible());
            if (shown.every((layer) => this.mapLayers.includes(layer))) return;
            untracked(() => this.redraw());
        });

        // the map needs its elements, which exist after the first render
        afterNextRender(() => {
            this.contentInitialized = true;
            this.followProjection();
        });
    }

    /** The map starts with the first projection of the project, and redraws its layers for each change of them */
    private followProjection(): void {
        effect(
            () => {
                this.mapLayersRaw();
                const projection = this.mapState.spatialReference();
                if (!projection) {
                    return;
                }
                untracked(() => {
                    if (!this.isMapInitialized) {
                        this.initMap(projection);
                    }
                    this.redrawLayers(projection);
                });
            },
            {injector: this.injector},
        );
    }

    /**
     * Increases the zoom level if it is not larger than the maximum zoom level
     */
    zoomIn(): void {
        const zoomLevel = this.view.getZoom();
        if (zoomLevel && zoomLevel < MAX_ZOOM_LEVEL) {
            this.view.adjustZoom(1);
        }
    }

    /**
     * Decreases the zoom level if it is not smaller than the minimum zoom level
     */
    zoomOut(): void {
        const zoomLevel = this.view.getZoom();
        if (zoomLevel && zoomLevel > MIN_ZOOM_LEVEL) {
            this.view.adjustZoom(-1);
        }
    }

    /**
     * Zoom to and focus a bounding box
     */
    zoomTo(boundingBox: Extent, duration?: number): void {
        if (!this.isMapInitialized) {
            // e.g., the parent component zooms in its effects, which run before the effect that initializes the map
            this.pendingZoom = {boundingBox, duration};
            return;
        }

        this.maps[0].updateSize();
        this.view.fit(boundingBox, {
            nearest: true,
            maxZoom: MAX_ZOOM_LEVEL,
            duration,
        });
    }

    /**
     * Adds a control to the map, e.g., a scale line, until `removeControl` removes it.
     */
    addControl(control: OlControl): void {
        this.additionalControls.add(control);
        this.maps[0].addControl(control);
    }

    removeControl(control: OlControl): void {
        this.additionalControls.delete(control);
        this.maps[0].removeControl(control);
    }

    /**
     * Enable user input (hand drawn) for the map
     */
    public startDrawInteraction(
        drawType: OlGeometryType,
        drawSingleFeature = false,
        geometryFunction?: GeometryFunction,
        endDrawCallback?: (feature: OlFeature<OlGeometry>) => void,
    ): void {
        if (this.isDrawInteractionAttached()) {
            throw new Error('only one draw interaction can be active!');
        }

        this.drawType = drawType;
        this.drawGeometryFunction = geometryFunction;
        this.drawSingleFeature = drawSingleFeature;
        this.drawInteractionSource = new OlSourceVector({wrapX: false});
        this.endDrawCallback = endDrawCallback;

        this.reattachDrawInteractions();
    }

    /**
     * Indicator if the map currently has a source for user input (hand drawn)
     */
    public isDrawInteractionAttached(): boolean {
        return !!this.drawInteractionSource;
    }

    /**
     * Disable user input (hand drawn) for the map and return the result
     */
    public endDrawInteraction(): OlSourceVector<OlFeature> | undefined {
        if (!this.isDrawInteractionAttached()) {
            console.error('no interaction or layer active!');
            return undefined;
        }

        const source = this.drawInteractionSource;

        this.drawInteractionSource = undefined;

        this.reattachDrawInteractions();

        return source;
    }

    /**
     * Force a redraw for each map layer
     */
    public layerForcesRedraw(): void {
        this.redraw();
    }

    public getMap(index = 0): OlMap {
        return this.maps[index];
    }

    private createDrawInteractionLayer(): OlLayerVector<OlSourceVector<OlFeature>> {
        const layer = new OlLayerVector({
            source: this.drawInteractionSource,
            style: [drawContrastStrokeStyle(this.config.MAP.DRAWING.AFTER_DRAW_STYLE), drawStyle(this.config.MAP.DRAWING.AFTER_DRAW_STYLE)],
        });

        return layer;
    }

    private createDrawInteraction(): OlInteractionDraw {
        return new OlInteractionDraw({
            source: this.drawInteractionSource,
            type: this.drawType,
            geometryFunction: this.drawGeometryFunction,
            maxPoints: this.drawSingleFeature ? 2 : undefined,
            style: [drawContrastStrokeStyle(this.config.MAP.DRAWING.DRAW_STYLE), drawStyle(this.config.MAP.DRAWING.DRAW_STYLE)],
        });
    }

    private reattachDrawInteractions(): void {
        // remove layers
        this.drawInteractionLayers.forEach((layer, index) => {
            if (index < this.maps.length) {
                this.maps[index].removeLayer(layer);
            }
            layer.setMap(null);
        });
        this.drawInteractionLayers.length = 0;

        // remove interactions
        this.drawInteractions.forEach((interaction, index) => {
            if (index < this.maps.length) {
                this.maps[index].removeInteraction(interaction);
            }
        });
        this.drawInteractions.length = 0;

        // reattach
        if (this.isDrawInteractionAttached()) {
            this.maps.forEach((map) => {
                const drawInteractionLayer = this.createDrawInteractionLayer();
                this.drawInteractionLayers.push(drawInteractionLayer);
                map.addLayer(drawInteractionLayer);

                const drawInteraction = this.createDrawInteraction();
                this.drawInteractions.push(drawInteraction);
                map.addInteraction(drawInteraction);

                drawInteraction.on('drawend', (event) => {
                    if (this.drawSingleFeature) {
                        this.endDrawInteraction();
                    }
                    this.endDrawCallback?.(event.feature);
                });
            });
        }

        setTimeout(() => {
            setMapsDoubleClickZoom(this.maps, !this.isDrawInteractionAttached());
        }, this.config.DELAYS.DEBOUNCE /* wait a short time to prevent double-clicks at the end of the draw interaction */);
    }

    private calculateGrid(): void {
        const gridList = this.gridListElement().nativeElement;
        this.numberOfColumns = gridColumns(this.desiredNumberOfMaps(), gridList.clientWidth, gridList.clientHeight);
    }

    /**
     * Redraws the maps when the grid needs another number of columns for the size of the container, e.g., after
     * the window turned from landscape to portrait. OpenLayers keeps each map at the size of its tile by itself.
     */
    private redrawOnGridResize(): void {
        if (typeof ResizeObserver === 'undefined') {
            return;
        }

        const gridList = this.gridListElement().nativeElement;
        const resizeObserver = new ResizeObserver(() => {
            if (gridColumns(this.desiredNumberOfMaps(), gridList.clientWidth, gridList.clientHeight) !== this.numberOfColumns) {
                this.redraw();
            }
        });
        resizeObserver.observe(gridList);

        this.destroyRef.onDestroy(() => resizeObserver.disconnect());
    }

    private initMap(projection: SpatialReference): void {
        this.maps.forEach((map) => map.setTarget(undefined)); // initially reset all DOM bindings

        this.initOpenlayersMap(projection);
        this.isMapInitialized = true;

        if (this.pendingZoom) {
            this.zoomToOnceSized(this.pendingZoom.boundingBox, this.pendingZoom.duration);
            this.pendingZoom = undefined;
        }

        // since all viewports are linked and there will always be the first map, we link the event only to map 0
        this.maps[0].on('moveend', (_event) => this.emitViewportSize());

        this.initUserSelect();
        this.redrawOnGridResize();
    }

    /** Redraws the layers in the projection of the project, once it is loaded */
    private redraw(): void {
        const projection = this.mapState.spatialReference();
        if (projection) {
            this.redrawLayers(projection);
        }
    }

    private initOpenlayersMap(projection: SpatialReference): void {
        this.maps = [
            new OlMap({
                controls: [...(this.showAttribution() ? [this.attributions] : []), ...this.additionalControls],
            }),
        ];
        this.createAndSetView(projection);
    }

    private initUserSelect(): void {
        this.userSelect = new OlInteractionSelect({style: null});
        this.attachUserSelectToMap();

        this.userSelect.on(['select'], (selectEvent) => {
            if (!(selectEvent instanceof OlSelectEvent)) {
                throw new Error(`unexpected event type ${selectEvent.type}}, expected ${`select`}`);
            }

            if (selectEvent.selected.length > 0) {
                const feature = selectEvent.selected[0];
                const olLayer = this.userSelect?.getLayer(feature);
                const layerId = this.mapLayersRaw()
                    .find((layer) => layer.mapLayer === olLayer)
                    ?.layerId();
                this.mapState.setSelectedFeature(feature, layerId);
            } else {
                this.mapState.setSelectedFeature(undefined);
            }
        });

        effect(
            () => {
                const selection = this.mapState.selectedFeature();
                untracked(() => {
                    this.resetSelection();
                    this.performSelection(selection);
                });
            },
            {injector: this.injector},
        );
    }

    private performSelection(selection: FeatureSelection): void {
        if (!selection.feature) {
            return;
        }
        // the ids of features are only unique within a layer
        const layers = this.mapLayersRaw().filter((layer) => selection.layerId === undefined || layer.layerId() === selection.layerId);
        for (const layer of layers) {
            const source = layer.mapLayer.getSource();
            if (source instanceof OlSourceVector) {
                for (const feature of source.getFeatures() as Array<OlFeature<OlGeometry>>) {
                    if (feature.getId() === selection.feature) {
                        this.selectedFeature = feature;
                        this.selectedFeatureOriginalStyle = feature.getStyle() ?? undefined;
                        const style = (layer.symbology() as VectorSymbology).createHighlightStyle(feature);
                        feature.setStyle(style);
                        this.userSelect?.getFeatures().push(feature);
                        return;
                    }
                }
            }
        }
    }

    /**
     * Gives the selected feature its style back. It uses the feature itself instead of its id, since the ids of features
     * are only unique within a layer.
     */
    private resetSelection(): void {
        this.userSelect?.getFeatures().clear();
        this.selectedFeature?.setStyle(this.selectedFeatureOriginalStyle);
        this.selectedFeature = undefined;
        this.selectedFeatureOriginalStyle = undefined;
    }

    private attachUserSelectToMap(): void {
        if (!this.userSelect) {
            // called too early
            return;
        }

        // TODO: add to all maps in grid view
        const firstMap: OlMap = this.maps[0];
        firstMap.addInteraction(this.userSelect);
    }

    private redrawLayers(projection: SpatialReference): void {
        if (!this.contentInitialized) {
            return;
        }
        this.mapLayers = this.mapLayersRaw().filter((mapLayer) => mapLayer.isVisible());

        this.calculateGrid();
        this.changeDetectorRef.detectChanges();

        const mapContainers = this.mapContainers();
        if (this.grid() && this.mapLayers.length && mapContainers.length !== this.mapLayers.length) {
            console.error('race condition!');
        }

        while (this.maps.length > this.desiredNumberOfMaps()) {
            const removedMap = this.maps.pop();
            removedMap?.setTarget(undefined); // remove DOM reference to map
        }
        while (this.maps.length < this.desiredNumberOfMaps()) {
            // enlarge maps if necessary
            this.maps.push(
                new OlMap({
                    controls: [],
                    view: this.view,
                }),
            );
        }

        mapContainers.forEach((mapContainer, i) => {
            const mapTarget = mapContainer.nativeElement.children[0] as HTMLElement;
            this.maps[i].setTarget(mapTarget);
            this.maps[i].updateSize();
        });

        const oldProjection = this.view ? this.view.getProjection() : undefined;
        const projectionChanged = oldProjection?.getCode() !== projection.srsString;

        if (projectionChanged) {
            this.createAndSetView(projection);
        }

        if (projectionChanged || !this.backgroundLayerSource) {
            this.replaceBackgroundLayerSource(projection);
            this.backgroundLayers.length = 0;
        }

        if (this.backgroundLayers.length > this.desiredNumberOfMaps()) {
            // reduce background layers if necessary
            this.backgroundLayers.length = this.desiredNumberOfMaps();
        }
        while (this.shownBasemap && this.backgroundLayers.length < this.desiredNumberOfMaps()) {
            // create background layers if necessary
            this.backgroundLayers.push(this.createBackgroundLayer(this.shownBasemap.basemap));
        }

        this.maps.forEach((map, index) => {
            map.getLayers().clear();
            map.getLayers().push(this.backgroundLayers[index]);

            if (this.grid()) {
                if (this.mapLayers.length) {
                    const inverseIndex = this.mapLayers.length - index - 1;
                    map.getLayers().push(this.mapLayers[inverseIndex].mapLayer);
                }
            } else {
                this.mapLayers.forEach((layerComponent) => map.addLayer(layerComponent.mapLayer));
            }

            const dataOverlayLayer = this.dataOverlayLayer();
            if (dataOverlayLayer) {
                map.getLayers().push(dataOverlayLayer);
            }

            const overlayLayer = this.overlayLayer();
            if (overlayLayer) {
                map.getLayers().push(overlayLayer);
            }
        });

        this.reattachDrawInteractions();

        this.attachUserSelectToMap();
    }

    private desiredNumberOfMaps(): number {
        return this.grid() ? Math.max(this.mapLayers.length, 1) : 1;
    }

    /** Zooms to `boundingBox` once the map has a size, e.g., after it got its element */
    private zoomToOnceSized(boundingBox: Extent, duration?: number): void {
        const firstMap = this.maps[0];
        if (firstMap.getSize()) {
            this.zoomTo(boundingBox, duration);
            return;
        }

        firstMap.once('change:size', () => this.zoomTo(boundingBox, duration));
    }

    private createAndSetView(projection: SpatialReference): void {
        let zoomLevel = this.view ? this.view.getZoom() : DEFAULT_ZOOM_LEVEL;
        const olProjection = this.spatialReferenceService.getOlProjection(projection);

        let newCenterPoint: OlGeomPoint;
        let focusExtent: Extent | undefined;
        const centerCoord = this.view?.getCenter();
        if (centerCoord) {
            const oldCenterPoint = new OlGeomPoint(centerCoord);
            newCenterPoint = oldCenterPoint.transform(this.view.getProjection(), olProjection);

            const olProjectionExtent = olProjection.getExtent();
            if (olProjectionExtent && !containsCoordinate(olProjectionExtent, newCenterPoint.getCoordinates())) {
                newCenterPoint = new OlGeomPoint(getCenter(olProjectionExtent));
                zoomLevel = DEFAULT_ZOOM_LEVEL;
            }
        } else if (this.config.DEFAULTS.FOCUS_EXTENT) {
            focusExtent = this.spatialReferenceService.clipBoundsIfAvailable(
                this.spatialReferenceService.reprojectExtent(this.config.DEFAULTS.FOCUS_EXTENT, WGS_84.spatialReference, projection),
                projection,
            );

            newCenterPoint = new OlGeomPoint(getCenter(focusExtent));
        } else {
            newCenterPoint = new OlGeomPoint([0, 0]);
        }

        this.view = new OlView({
            projection: olProjection,
            center: newCenterPoint.getCoordinates(),
            minZoom: MIN_ZOOM_LEVEL,
            maxZoom: MAX_ZOOM_LEVEL,
            zoom: zoomLevel,
            enableRotation: false,
            constrainResolution: true, // no intermediate zoom levels
            multiWorld: true,
            padding: [...untracked(this.effectiveViewPadding)],
        });
        this.mapService.setView(this.view);
        this.maps.forEach((map) => map.setView(this.view));

        if (focusExtent) {
            this.zoomToOnceSized(focusExtent);
        }

        this.emitViewportSize();

        // get resolution changes
        // TODO: update selected features
        // this.view.on('change:resolution', () => {
        //     // remove selected features on resolution change
        //     this.layerService.updateSelectedFeatures(
        //         [],
        //         this.layerService.getSelectedFeatures().selected.toArray()
        //     );
        // });
    }

    /** Publishes the current view before viewport-dependent requests resume. */
    emitViewportSize(): void {
        const resolution = this.view.getResolution();
        if (!resolution) {
            return;
        }

        // the whole map, since layers load and show their data under the panels as well
        const size = this.maps[0].getSize();
        const extent = size ? fullMapExtent(this.view, size) : this.view.calculateExtent();
        const maxExtent = this.view.getProjection().getExtent();

        if (!extent || !maxExtent) {
            return;
        }

        this.mapService.setViewportSize({
            extent: olExtentToTuple(extent),
            resolution,
            maxExtent: olExtentToTuple(maxExtent),
        });
    }

    /** Creates the source of the basemap that is shown in `projection`, and shows another basemap if it cannot be reached. */
    private replaceBackgroundLayerSource(projection: SpatialReference): void {
        this.stopWatchingBasemap?.();

        const shownBasemap = this.basemapService.shownBasemap(projection.srsString);
        if (shownBasemap.unavailable?.reason === 'projection') {
            console.warn(`The basemap "${shownBasemap.unavailable.name}" is not available for projection ${projection.srsString}`);
        }

        const source = this.createBackgroundLayerSource(projection, shownBasemap.basemap);
        this.shownBasemap = shownBasemap;
        this.backgroundLayerSource = source;

        if (source instanceof OlTileSource) {
            this.stopWatchingBasemap = watchTileReachability(source as OlTileSource, this.config.DELAYS.BASEMAP_TIMEOUT, () =>
                this.reportUnreachable(source),
            );
        }
    }

    /** Reports the basemap of `source`, unless the map shows another source by now. */
    private reportUnreachable(source: OlSource): void {
        if (this.shownBasemap && source === this.backgroundLayerSource) {
            this.basemapService.reportUnreachable(this.shownBasemap.name);
        }
    }

    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    private createBackgroundLayer(basemap: Basemap): OlLayer<OlSource, any> {
        switch (basemap.TYPE) {
            case 'MVT': {
                const vectorTilesBasemap = basemap as VectorTiles;

                const source = this.backgroundLayerSource as OlSourceVectorTile;
                // declutter avoids overlapping labels
                const layer = new OlLayerVectorTile({source, declutter: true});

                // the error messages leave out the URL, because it can contain the API key
                void fetch(vectorTileStyleUrl(vectorTilesBasemap), {signal: AbortSignal.timeout(this.config.DELAYS.BASEMAP_TIMEOUT)})
                    .then(async (response) => {
                        if (!response.ok) {
                            console.error(`Could not load the style of the vector tile basemap (HTTP ${response.status})`);
                            this.reportUnreachable(source);
                            return;
                        }
                        // eslint-disable-next-line @typescript-eslint/naming-convention
                        const glStyle = (await response.json()) as {layers: Array<{id: string; paint: {'background-color'?: string}}>};

                        await applyBackground(layer, glStyle);

                        // the zoom levels of the style are those of the tile grid, so that they also fit for EPSG:4326,
                        // continued up to the maximum zoom of the view, so that the style also applies beyond the last tile zoom level
                        const tileGridResolutions = source.getTileGrid()?.getResolutions();
                        const resolutions = tileGridResolutions ? resolutionsUpToZoom(tileGridResolutions, MAX_ZOOM_LEVEL) : undefined;
                        stylefunction(layer, glStyle, vectorTilesBasemap.SOURCE, resolutions);
                    })
                    .catch(() => {
                        console.error('Could not load the style of the vector tile basemap');
                        this.reportUnreachable(source);
                    });

                return layer;
            }
            case 'WMS': {
                return new OlLayerTile({
                    source: this.backgroundLayerSource as OlTileWmsSource,
                });
            }
            case 'FGB': {
                return new OlLayerVector({
                    source: this.backgroundLayerSource as OlSourceVector,
                    background: 'rgba(158, 189, 255, 1)',
                    style: (feature: OlFeatureLike, _resolution: number): OlStyleStyle => {
                        if (feature.getId() === 'BACKGROUND') {
                            return new OlStyleStyle({
                                fill: new OlStyleFill({
                                    color: 'rgba(158, 189, 255, 1)',
                                }),
                            });
                        } else {
                            return new OlStyleStyle({
                                stroke: new OlStyleStroke({
                                    color: 'rgba(225, 230, 240, .5)',
                                    width: 1,
                                }),
                                fill: new OlStyleFill({
                                    color: 'rgba(225, 230, 240, 1)',
                                }),
                            });
                        }
                    },
                });
            }
        }
    }

    private createBackgroundLayerSource(projection: SpatialReference, basemap: Basemap): OlSource {
        const attributions = `<em>Basemap:</em> ${basemap.ATTRIBUTION}`;

        switch (basemap.TYPE) {
            case 'MVT': {
                const vectorTilesBasemap = basemap as VectorTiles;

                let url = vectorTilesBasemap.URL;
                // possible custom replacement strings other than `{z}`, `{x}` and `{y}`
                if (url.includes('{epsg}')) {
                    url = url.replace('{epsg}', projection.srsString.split(':')[1]);
                }
                url = withApiKey(url, vectorTilesBasemap.API_KEY);
                return new OlSourceVectorTile({
                    format: new OlFormatMVT({layerName: 'mvt:layer'}),
                    url,
                    extent: vectorTilesBasemap.LAYER_EXTENTS[projection.srsString],
                    maxZoom: vectorTilesBasemap.MAX_ZOOM,
                    wrapX: false,
                    projection: projection.srsString,
                    attributions,
                });
            }
            case 'WMS': {
                const wmsBasemap = basemap as Wms;

                let projectionString = projection.srsString;

                if (wmsBasemap.MAP_900913 && projectionString === 'EPSG:3857') {
                    // use the 900913 projection for WMS layers that require it
                    projectionString = 'EPSG:900913';
                }

                let layers: string;
                if (typeof wmsBasemap.LAYER === 'string') {
                    layers = wmsBasemap.LAYER;
                } else {
                    // use the layer for the current projection
                    layers = wmsBasemap.LAYER[projection.srsString];
                }

                return new OlTileWmsSource({
                    url: wmsBasemap.URL,
                    params: {
                        layers,
                        projection: projection.srsString,
                        version: wmsBasemap.VERSION,
                    },
                    wrapX: false,
                    projection: projectionString,
                    crossOrigin: 'anonymous',
                    attributions,
                });
            }
            case 'FGB': {
                const source = new OlSourceVector({
                    wrapX: false,
                    attributions,
                });

                source.setLoader(async (_extent, _resolution, sourceProjection): Promise<Array<OlFeatureLike>> => {
                    const dataProjection = 'EPSG:4326';
                    const response = await fetch(basemap.URL).catch(() => undefined);

                    if (!response?.ok) {
                        console.error('Could not load the features of the basemap');
                        this.reportUnreachable(source);
                        return [];
                    }

                    if (response.body === null) {
                        return [];
                    }

                    const features = [];
                    for await (const _feature of flatgeobuf.deserialize(response.body)) {
                        const geometry = _feature.getGeometry()!;
                        geometry.transform(dataProjection, sourceProjection);

                        const feature = new OlFeature(geometry);
                        feature.setProperties(_feature.getProperties());
                        feature.setId(_feature.getId());

                        features.push(feature);
                    }

                    return features;
                });

                return source;
            }
        }
    }

    /**
     * Returns the current map view as an image.
     * @returns A data URL representing the map image.
     */
    async mapAsImage(): Promise<string> {
        return this.mapSequencer.enqueue(() => this.exportMapAsImage());
    }

    /**
     * Returns the current map view as an image.
     * @returns A data URL representing the map image.
     */
    private async exportMapAsImage(): Promise<string> {
        const map = this.maps[0];

        const mapCanvas = document.createElement('canvas');
        const size = map.getSize();

        if (!size) {
            throw new Error('Map size is not available');
        }

        mapCanvas.width = size[0];
        mapCanvas.height = size[1];

        const currentTarget = map.getTargetElement();
        map.setTarget(mapCanvas);

        // Listen once for the render completion pass
        await new Promise<void>((resolve) => {
            map.once('rendercomplete', () => resolve());
        });

        // Swap the map target back & render the map
        map.setTarget(currentTarget);
        map.render();

        return mapCanvas.toDataURL('image/png');
    }
}

/**
 * Returns an OpenLayers style for drawing features based on the provided draw settings.
 */
export function drawStyle(style: DrawSettingsStyle): OlStyleStyle {
    const {STROKE_COLOR, WIDTH, DASH_PATTERN, FILL_COLOR, IMAGE_WIDTH} = style;
    return new OlStyleStyle({
        fill: new OlStyleFill({
            color: FILL_COLOR,
        }),
        stroke: new OlStyleStroke({
            color: STROKE_COLOR,
            width: WIDTH + 2,
            lineDash: DASH_PATTERN,
        }),
        image: new OlCircleStyle({
            radius: IMAGE_WIDTH,
            fill: new OlStyleFill({
                color: FILL_COLOR,
            }),
            stroke: new OlStyleStroke({
                color: STROKE_COLOR,
            }),
        }),
    });
}

/**
 * Returns an OpenLayers style for drawing features with a contrasting stroke based on the provided draw settings.
 */
export function drawContrastStrokeStyle(style: DrawSettingsStyle): OlStyleStyle {
    const {WIDTH, DASH_PATTERN, STROKE_CONTRAST_COLOR: STROKE_CONSTRAST_COLOR} = style;
    return new OlStyleStyle({
        stroke: new OlStyleStroke({
            color: STROKE_CONSTRAST_COLOR,
            width: WIDTH + 2,
            lineDash: DASH_PATTERN,
        }),
    });
}

/** The style URL of `basemap`, with its API key if the style comes from the tile server. */
function vectorTileStyleUrl(basemap: VectorTiles): string {
    const styleUrl = new URL(basemap.STYLE_URL, window.location.href);
    const tileUrl = new URL(basemap.URL, window.location.href);

    if (styleUrl.origin !== tileUrl.origin) {
        return basemap.STYLE_URL;
    }

    return withApiKey(basemap.STYLE_URL, basemap.API_KEY);
}
