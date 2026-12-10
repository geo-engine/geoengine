import {ChangeDetectionStrategy, Component, effect, inject, input, OnInit, signal} from '@angular/core';
import {FormControl, FormGroup, ValidatorFn, Validators, FormsModule, ReactiveFormsModule} from '@angular/forms';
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
    CommonModule,
    unixTimestampToIsoString,
    GeoEngineError,
} from '@geoengine/common';
import {CoreConfig} from '../config.service';
import {MapService} from '../map/map.service';
import {PanelHeaderComponent} from '../panel/panel-header/panel-header.component';
import {ProjectService} from '../project/project.service';
import {SpatialReferenceService} from '../spatial-references/spatial-reference.service';
import {bboxAsOgcString, gridOffsetsAsOgcString, gridOriginAsOgcString} from '../util/spatial_reference';

export interface DownloadLayerForm {
    bboxMinX: FormControl<number>;
    bboxMaxX: FormControl<number>;
    bboxMinY: FormControl<number>;
    bboxMaxY: FormControl<number>;

    timeInterval: FormControl<TimeInterval>;

    interpolationMethod: FormControl<string>;
    inputResolution: FormControl<string>;
    inputResolutionX: FormControl<number>;
    inputResolutionY: FormControl<number>;
}

@Component({
    selector: 'geoengine-download-layer',
    templateUrl: './download-layer.component.html',
    styleUrls: ['./download-layer.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        PanelHeaderComponent,
        FormsModule,
        FxLayoutDirective,
        ReactiveFormsModule,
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
        CommonModule,
        MatSelect,
        MatOption,
        MatHint,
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

    readonly rasterInterpolationMethods = [
        ['Nearest Neighbor', 'nearestNeighbor'],
        ['Bilinear', 'biLinear'],
    ];

    form: FormGroup<DownloadLayerForm>;

    isSelectingBox = false;
    readonly isDownloading = signal(false);

    private editedExtent = false;
    private editedResolution = false;
    private editedTime = false;

    private readonly projectTime = this.projectService.time;
    private readonly viewportSize = this.mapService.viewportSize;

    constructor() {
        // initialize with the current time to have a defined value
        const time = new Time(moment.utc(), moment.utc());

        this.form = new FormGroup<DownloadLayerForm>({
            bboxMinX: new FormControl(-180.0, {
                nonNullable: true,
                validators: [Validators.required],
            }),
            bboxMaxX: new FormControl(180.0, {
                nonNullable: true,
                validators: [Validators.required],
            }),
            bboxMinY: new FormControl(-90.0, {
                nonNullable: true,
                validators: [Validators.required],
            }),
            bboxMaxY: new FormControl(90.0, {
                nonNullable: true,
                validators: [Validators.required],
            }),
            timeInterval: new FormControl(
                {start: time.start, timeAsPoint: true, end: time.end},
                {nonNullable: true, validators: [Validators.required]},
            ),
            interpolationMethod: new FormControl(this.rasterInterpolationMethods[0][1], {
                nonNullable: true,
                validators: [Validators.required],
            }),
            inputResolution: new FormControl('source', {
                nonNullable: true,
                validators: [Validators.required],
            }),
            inputResolutionX: new FormControl(1.0, {
                nonNullable: true,
                validators: [this.resolutionValidator()],
            }),
            inputResolutionY: new FormControl(1.0, {
                nonNullable: true,
                validators: [this.resolutionValidator()],
            }),
        });

        this.updateRegionByExtent(olExtentToTuple(this.mapService.viewportSize().extent));

        effect(() => {
            const t = this.projectTime();

            if (!t) return;

            if (this.editedTime) return;

            const newTime = t.clone();

            this.form.controls['timeInterval'].setValue({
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
            this.form.controls['inputResolution'].setValue('value');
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
            if (b) {
                this.form.controls['bboxMinX'].setValue(b[0]);
                this.form.controls['bboxMaxX'].setValue(b[2]);
                this.form.controls['bboxMinY'].setValue(b[1]);
                this.form.controls['bboxMaxY'].setValue(b[3]);
            }
            this.isSelectingBox = false;

            this.setEditedExtent();
        });
    }

    async download(): Promise<void> {
        const sref = this.projectService.spatialReference();
        if (this.form.invalid || !sref || this.isDownloading()) {
            return;
        }

        const layer = this.layer();
        this.isDownloading.set(true);
        try {
            const resultDescriptor = await this.projectService.getProcessingGraphMetaData(layer.workflowId);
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

    private updateRegionByExtent(extent: [number, number, number, number]): void {
        this.form.controls['bboxMinX'].setValue(extent[0]);
        this.form.controls['bboxMinY'].setValue(extent[1]);
        this.form.controls['bboxMaxX'].setValue(extent[2]);
        this.form.controls['bboxMaxY'].setValue(extent[3]);
    }

    private updateResolution(resolution: number): void {
        this.form.controls['inputResolutionX'].setValue(resolution);
        this.form.controls['inputResolutionY'].setValue(resolution);
    }

    private makeWcsParams(layer: Layer, sref: SpatialReference, resultDescriptor: TypedResultDescriptor): WcsHandlerRequest {
        const wcsUrn = sref.wcsUrn();
        if (!wcsUrn) {
            throw new Error('Could not determine WCS URN for spatial reference');
        }

        if (resultDescriptor.type !== 'raster') {
            throw new Error('Result descriptor is not of type raster');
        }

        const [minX, maxX, minY, maxY] = [
            this.form.controls['bboxMinX'].value,
            this.form.controls['bboxMaxX'].value,
            this.form.controls['bboxMinY'].value,
            this.form.controls['bboxMaxY'].value,
        ];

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
        };
    }

    private makeWfsParams(layer: Layer, sref: SpatialReference, resultDescriptor: TypedResultDescriptor): WfsHandlerRequest {
        if (resultDescriptor.type !== 'vector') {
            throw new Error('Result descriptor is not of type vector');
        }

        const bbox = [
            this.form.controls['bboxMinX'].value,
            this.form.controls['bboxMinY'].value,
            this.form.controls['bboxMaxX'].value,
            this.form.controls['bboxMaxY'].value,
        ].join(',');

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
        };
    }

    private formToResolution(sref: SpatialReference, resultDescriptor: RasterResultDescriptor): {x: number; y: number} {
        if (this.form.controls['inputResolution'].value === 'source') {
            return sourceResolution(sref, resultDescriptor);
        }
        return {
            x: this.form.controls['inputResolutionX'].value,
            y: this.form.controls['inputResolutionY'].value,
        };
    }

    private formToTime(): Time {
        const timeInterval = this.form.get('timeInterval')!.value;

        const start = timeInterval.start;
        const timeAsPoint = timeInterval.timeAsPoint;
        let end = timeInterval.end;

        if (timeAsPoint) {
            end = start;
        }

        return new Time(start, end);
    }

    private resolutionValidator(): ValidatorFn {
        const validator = Validators.compose([Validators.required, geoengineValidators.largerThan(0.0)]);

        if (!validator) {
            throw Error('Invalid validator');
        }

        return geoengineValidators.conditionalValidator(validator, () => this.form?.get('inputResolution')?.value === 'value');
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
