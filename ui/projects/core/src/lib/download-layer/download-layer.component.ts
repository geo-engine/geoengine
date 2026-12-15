import {ChangeDetectionStrategy, Component, effect, inject, input, OnInit, signal} from '@angular/core';
import {form, FormField, hidden, required} from '@angular/forms/signals';
import {MatOption} from '@angular/material/autocomplete';
import {MatButton} from '@angular/material/button';
import {MatCard, MatCardHeader, MatCardTitle, MatCardSubtitle, MatCardContent} from '@angular/material/card';
import {MatFormField, MatLabel, MatInput, MatHint} from '@angular/material/input';
import {MatSelect} from '@angular/material/select';
import moment from 'moment';
import {
    OGCWCSApi,
    OGCWFSApi,
    RasterResultDescriptor,
    TypedResultDescriptor,
    WcsHandlerRequest,
    WfsHandlerRequest,
} from '@geoengine/api-client';
import {
    Layer,
    SpatialReference,
    Time,
    olExtentToTuple,
    geoengineValidators,
    TimeInterval,
    UserService,
    NotificationService,
    FxLayoutDirective,
    FxFlexDirective,
    FxLayoutGapDirective,
    unixTimestampToIsoString,
    bindingsToQueryParameters,
    GeoEngineError,
    TimeIntervalInputComponent,
} from '@geoengine/common';
import {CoreConfig} from '../config.service';
import {MapService} from '../map/map.service';
import {PanelHeaderComponent} from '../panel/panel-header/panel-header.component';
import {ProjectService} from '../project/project.service';
import {SpatialReferenceService} from '../spatial-references/spatial-reference.service';
import {bboxAsOgcString, gridOffsetsAsOgcString, gridOriginAsOgcString} from '../util/spatial_reference';

interface DownloadLayerModel {
    bboxMinX: number | null;
    bboxMaxX: number | null;
    bboxMinY: number | null;
    bboxMaxY: number | null;

    timeInterval: TimeInterval;

    /** Whether the download has the resolution of the source or the one of `inputResolutionX` and `inputResolutionY` */
    inputResolution: 'source' | 'value';
    inputResolutionX: number | null;
    inputResolutionY: number | null;
}

@Component({
    selector: 'geoengine-download-layer',
    templateUrl: './download-layer.component.html',
    styleUrls: ['./download-layer.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        PanelHeaderComponent,
        FormField,
        FxLayoutDirective,
        FxFlexDirective,
        MatCard,
        MatCardHeader,
        MatCardTitle,
        MatCardSubtitle,
        MatCardContent,
        FxLayoutGapDirective,
        MatFormField,
        MatLabel,
        MatInput,
        MatButton,
        MatSelect,
        MatOption,
        MatHint,
        TimeIntervalInputComponent,
    ],
})
export class DownloadLayerComponent implements OnInit {
    protected readonly projectService = inject(ProjectService);
    protected readonly userService = inject(UserService);
    protected readonly mapService = inject(MapService);
    protected readonly notificationService = inject(NotificationService);
    protected readonly spatialReferenceService = inject(SpatialReferenceService);
    public readonly config = inject(CoreConfig);

    readonly layer = input.required<Layer>();

    // initialize with the current time to have a defined value
    readonly model = signal<DownloadLayerModel>({
        bboxMinX: -180.0,
        bboxMaxX: 180.0,
        bboxMinY: -90.0,
        bboxMaxY: 90.0,
        timeInterval: {start: moment.utc(), timeAsPoint: true, end: moment.utc()},
        inputResolution: 'source',
        inputResolutionX: 1.0,
        inputResolutionY: 1.0,
    });
    readonly form = form(this.model, (path) => {
        required(path.bboxMinX);
        required(path.bboxMaxX);
        required(path.bboxMinY);
        required(path.bboxMaxY);
        required(path.timeInterval);
        for (const resolution of [path.inputResolutionX, path.inputResolutionY]) {
            hidden(resolution, (ctx) => ctx.valueOf(path.inputResolution) !== 'value');
            required(resolution);
            geoengineValidators.largerThan(resolution, 0);
        }
    });

    isSelectingBox = false;
    readonly isDownloading = signal(false);

    private editedExtent = false;
    private editedResolution = false;
    private editedTime = false;

    private readonly projectTime = this.projectService.time;
    private readonly viewportSize = this.mapService.viewportSize;

    constructor() {
        this.updateRegionByExtent(olExtentToTuple(this.mapService.viewportSize().extent));

        effect(() => {
            const t = this.projectTime();

            if (!t) return;

            if (this.editedTime) return;

            const newTime = t.clone();

            this.form.timeInterval().value.set({
                start: newTime.start,
                end: newTime.end,
                timeAsPoint: newTime.start.isSame(newTime.end),
            });
        });

        effect(() => {
            const viewport = this.viewportSize();

            if (!viewport) return;

            if (this.editedExtent && this.editedResolution) return;

            const extent = olExtentToTuple(viewport.extent);

            if (!this.editedExtent) this.updateRegionByExtent(extent);
            if (!this.editedResolution) this.updateResolution(viewport.resolution);
        });
    }

    ngOnInit(): void {
        if (this.layer().layerType === 'vector') {
            this.form.inputResolution().value.set('value');
        }
    }

    setEditedExtent(): void {
        this.editedExtent = true;
    }

    setEditedResolution(): void {
        this.editedResolution = true;
    }

    setEditedTime(): void {
        this.editedTime = true;
    }

    selectBox(): void {
        this.isSelectingBox = true;
        this.notificationService.info('Select region on the map');
        this.mapService.startBoxDrawInteraction((feature) => {
            const b = feature.getGeometry()?.getExtent();
            if (b) this.updateRegionByExtent([b[0], b[1], b[2], b[3]]);
            this.isSelectingBox = false;

            this.setEditedExtent();
        });
    }

    async download(): Promise<void> {
        const sref = this.projectService.spatialReference();
        if (this.form().invalid() || !sref || this.isDownloading()) return;

        const layer = this.layer();
        this.isDownloading.set(true);
        try {
            const resultDescriptor = await this.projectService.getProcessingGraphMetaData(layer.workflowId, layer.bindings);
            const file =
                layer.layerType === 'raster'
                    ? await this.rasterFile(layer, sref, resultDescriptor)
                    : await this.vectorFile(layer, sref, resultDescriptor);
            downloadFile(file);
        } catch (error) {
            this.notificationService.error(`File download failed: ${await GeoEngineError.toText(error, 'Unknown error')}`);
        } finally {
            this.isDownloading.set(false);
        }
    }

    private async rasterFile(layer: Layer, sref: SpatialReference, resultDescriptor: TypedResultDescriptor): Promise<File> {
        const wcsApi = await this.userService.api(OGCWCSApi);
        // the generated client reads the response as text, which would break the GeoTIFF
        const response = await wcsApi.wcsHandlerRaw(this.makeWcsParams(layer, sref, resultDescriptor));
        return new File([await response.raw.blob()], `${layer.name}.tiff`);
    }

    private async vectorFile(layer: Layer, sref: SpatialReference, resultDescriptor: TypedResultDescriptor): Promise<File> {
        const wfsApi = await this.userService.api(OGCWFSApi);
        const geoJson = await wfsApi.wfsHandler(this.makeWfsParams(layer, sref, resultDescriptor));
        return new File([JSON.stringify(geoJson)], `${layer.name}.json`);
    }

    private updateRegionByExtent([bboxMinX, bboxMinY, bboxMaxX, bboxMaxY]: [number, number, number, number]): void {
        this.model.update((model) => ({...model, bboxMinX, bboxMinY, bboxMaxX, bboxMaxY}));
    }

    private updateResolution(resolution: number): void {
        this.model.update((model) => ({...model, inputResolutionX: resolution, inputResolutionY: resolution}));
    }

    /** The region of the form, which is valid when it is downloaded */
    private formToBbox(): {minX: number; maxX: number; minY: number; maxY: number} {
        const {bboxMinX, bboxMaxX, bboxMinY, bboxMaxY} = this.model();
        if (bboxMinX === null || bboxMaxX === null || bboxMinY === null || bboxMaxY === null) {
            throw new Error('The region of the download is incomplete');
        }
        return {minX: bboxMinX, maxX: bboxMaxX, minY: bboxMinY, maxY: bboxMaxY};
    }

    private makeWcsParams(layer: Layer, sref: SpatialReference, resultDescriptor: TypedResultDescriptor): WcsHandlerRequest {
        const wcsUrn = sref.wcsUrn();
        if (!wcsUrn) {
            throw new Error('Could not determine WCS URN for spatial reference');
        }

        if (resultDescriptor.type !== 'raster') {
            throw new Error('Result descriptor is not of type raster');
        }

        const {minX, maxX, minY, maxY} = this.formToBbox();

        const bboxOgc = bboxAsOgcString(minX, maxX, minY, maxY, sref.srsString);

        const time = this.formToTime();

        const resolution = this.formToResolution(sref, resultDescriptor);

        return {
            processingGraph: layer.workflowId,
            service: 'WCS',
            request: 'GetCoverage',
            version: '1.1.1',
            identifier: layer.workflowId,
            boundingbox: `${bboxOgc},${wcsUrn}`,
            format: 'image/tiff',
            gridbasecrs: wcsUrn,
            gridorigin: gridOriginAsOgcString(minX, maxY, sref.srsString),
            gridoffsets: gridOffsetsAsOgcString(resolution.x, resolution.y, sref.srsString),
            time: time.asRequestString(),
            bindings: bindingsToQueryParameters(layer.bindings),
        };
    }

    private makeWfsParams(layer: Layer, sref: SpatialReference, resultDescriptor: TypedResultDescriptor): WfsHandlerRequest {
        if (resultDescriptor.type !== 'vector') {
            throw new Error('Result descriptor is not of type vector');
        }

        const {minX, maxX, minY, maxY} = this.formToBbox();
        const bbox = [minX, minY, maxX, maxY].join(',');

        const time = this.formToTime().toDict();

        return {
            processingGraph: layer.workflowId,
            service: 'WFS',
            version: '2.0.0',
            request: 'GetFeature',
            typeNames: layer.workflowId,
            bbox,
            time: `${unixTimestampToIsoString(time.start)}/${unixTimestampToIsoString(time.end)}`,
            srsName: sref.srsString,
            bindings: bindingsToQueryParameters(layer.bindings),
        };
    }

    private formToResolution(sref: SpatialReference, resultDescriptor: RasterResultDescriptor): {x: number; y: number} {
        const {inputResolution, inputResolutionX, inputResolutionY} = this.model();
        if (inputResolution === 'source') return sourceResolution(sref, resultDescriptor);
        if (inputResolutionX === null || inputResolutionY === null) {
            throw new Error('The resolution of the download is incomplete');
        }
        return {x: inputResolutionX, y: inputResolutionY};
    }

    private formToTime(): Time {
        const timeInterval = this.model().timeInterval;

        const start = timeInterval.start;
        const timeAsPoint = timeInterval.timeAsPoint;
        let end = timeInterval.end;

        if (timeAsPoint) {
            end = start;
        }

        return new Time(start, end);
    }
}

/**
 * The resolution of the source of a raster in the spatial reference of the download.
 *
 * It exists only if the raster is in the same spatial reference, since the backend does not tell the resolution in another one.
 */
export function sourceResolution(sref: SpatialReference, resultDescriptor: RasterResultDescriptor): {x: number; y: number} {
    if (resultDescriptor.spatialReference !== sref.srsString) {
        throw new Error(`The source resolution exists only in the projection of the layer (${resultDescriptor.spatialReference})`);
    }
    const {xPixelSize, yPixelSize} = resultDescriptor.spatialGrid.spatialGrid.geoTransform;
    return {x: Math.abs(xPixelSize), y: Math.abs(yPixelSize)};
}

/** Lets the browser download a file */
function downloadFile(file: File): void {
    const url = window.URL.createObjectURL(file);
    const anchor = document.createElement('a');
    anchor.href = url;
    anchor.download = file.name;
    anchor.click();
    // the browser reads the file after the click
    setTimeout(() => window.URL.revokeObjectURL(url));
}
