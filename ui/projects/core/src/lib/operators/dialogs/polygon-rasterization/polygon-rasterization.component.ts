import {KeyValuePipe} from '@angular/common';
import {ChangeDetectionStrategy, Component, computed, effect, inject, signal, untracked, viewChild} from '@angular/core';
import {form, FormField, FormRoot, hidden, min, required} from '@angular/forms/signals';
import {MatOption} from '@angular/material/autocomplete';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatCheckbox} from '@angular/material/checkbox';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatLabel, MatInput, MatHint} from '@angular/material/input';
import {MatSelect} from '@angular/material/select';
import moment, {Moment} from 'moment';
import {
    PolygonRasterizationAggregation,
    PolygonRasterizationParameters,
    PolygonRasterizationTime,
    PolygonRasterizationValue,
    RasterDataType as ApiRasterDataType,
    TimeGranularity,
    VectorOperator,
} from '@geoengine/api-client';
import {
    geoengineValidators,
    NotificationService,
    RasterDataType,
    RasterDataTypes,
    RasterLayer,
    RasterLayerMetadata,
    ResultTypes,
    SpatialReference,
    TimeInputComponent,
    timeStepGranularityOptions,
    VectorColumnDataTypes,
    VectorLayer,
    VectorLayerMetadata,
    GeoEngineError,
} from '@geoengine/common';
import {SymbologyCreatorComponent} from '../../../layers/symbology/symbology-creator/symbology-creator.component';
import {PanelHeaderComponent} from '../../../panel/panel-header/panel-header.component';
import {ProjectService} from '../../../project/project.service';
import {layerMetadataResource} from '../helpers/layer-metadata';
import {LayerSelectionComponent} from '../helpers/layer-selection/layer-selection.component';
import {OperatorDialogContainerComponent} from '../helpers/operator-dialog-container/operator-dialog-container.component';
import {OperatorOutputNameComponent} from '../helpers/operator-output-name/operator-output-name.component';

export type ValueMode = PolygonRasterizationValue['type'];
export type TimeMode = PolygonRasterizationTime['type'];

/**
 * The raw values of the dialog's form that define the operator parameters.
 */
export interface PolygonRasterizationFormValues {
    resolutionX: number;
    resolutionY: number;
    originX: number;
    originY: number;
    valueMode: ValueMode;
    constant: number;
    column: string;
    aggregation: PolygonRasterizationAggregation;
    ignoreNoData: boolean;
    outputType: RasterDataType | undefined;
    timeMode: TimeMode;
    granularity: TimeGranularity;
    step: number;
    referenceChecked: boolean;
    reference: Moment;
}

/** The numbers of the form values, which are empty while the user edits them */
type NumberField = 'resolutionX' | 'resolutionY' | 'originX' | 'originY' | 'constant' | 'step';

/**
 * The state of the dialog's form.
 */
interface PolygonRasterizationModel extends Omit<PolygonRasterizationFormValues, NumberField | 'outputType'> {
    layer: VectorLayer | null;
    /** The raster whose grid the output is aligned with */
    gridLayer: RasterLayer | null;
    resolutionX: number | null;
    resolutionY: number | null;
    originX: number | null;
    originY: number | null;
    constant: number | null;
    step: number | null;
    /** `null` uses the default of the value mode */
    outputType: RasterDataType | null;
    name: string;
}

/**
 * The form values of the dialog's state, if all its numbers are set.
 */
function formValues(model: PolygonRasterizationModel): PolygonRasterizationFormValues | undefined {
    const {resolutionX, resolutionY, originX, originY, constant, step, outputType} = model;
    if (resolutionX === null || resolutionY === null || originX === null || originY === null) {
        return undefined;
    }
    if ((model.valueMode === 'constant' && constant === null) || (model.timeMode === 'regular' && step === null)) {
        return undefined;
    }
    return {
        ...model,
        resolutionX,
        resolutionY,
        originX,
        originY,
        constant: constant ?? 0,
        step: step ?? 1,
        outputType: outputType ?? undefined,
    };
}

/**
 * Creates the operator parameters from the form values, omitting what the backend derives by default.
 */
export function polygonRasterizationParams(values: PolygonRasterizationFormValues): PolygonRasterizationParameters {
    let value: PolygonRasterizationValue;
    switch (values.valueMode) {
        case 'constant':
            value = {type: 'constant', value: values.constant};
            break;
        case 'count':
            value = {type: 'count'};
            break;
        case 'attribute':
            value = {type: 'attribute', column: values.column, aggregation: values.aggregation, ignoreNoData: values.ignoreNoData};
            break;
    }

    let time: PolygonRasterizationTime;
    switch (values.timeMode) {
        case 'featureTimes':
            time = {type: 'featureTimes'};
            break;
        case 'regular':
            time = {
                type: 'regular',
                step: {granularity: values.granularity, step: values.step},
                reference: values.referenceChecked ? values.reference.valueOf() : undefined,
            };
            break;
        case 'allFeatures':
            time = {type: 'allFeatures'};
            break;
    }

    return {
        spatialResolution: {x: values.resolutionX, y: values.resolutionY},
        originCoordinate: {x: values.originX, y: values.originY},
        value,
        outputType: values.outputType ? (values.outputType.getCode() as ApiRasterDataType) : undefined,
        time,
    };
}

/**
 * The grid values of the form that align the output with the grid of a raster.
 */
export function gridOfRaster(
    metadata: RasterLayerMetadata,
): Pick<PolygonRasterizationFormValues, 'resolutionX' | 'resolutionY' | 'originX' | 'originY' | 'outputType'> {
    const grid = metadata.spatialGrid.spatialGrid;
    return {
        resolutionX: Math.abs(grid.pixelSizeX),
        resolutionY: Math.abs(grid.pixelSizeY),
        originX: grid.originCoordinate.x,
        originY: grid.originCoordinate.y,
        outputType: metadata.dataType,
    };
}

/**
 * Reprojects the vector operator if its spatial reference differs from the target.
 */
export function reprojectedVectorOperator(
    operator: VectorOperator,
    spatialReference: SpatialReference,
    targetSpatialReference: SpatialReference | undefined,
): VectorOperator {
    if (!targetSpatialReference || spatialReference.equals(targetSpatialReference)) {
        return operator;
    }

    return {
        type: 'Reprojection',
        params: {targetSpatialReference: targetSpatialReference.srsString},
        sources: {source: operator},
    };
}

/**
 * This component allows creating the polygon rasterization operator.
 */
@Component({
    selector: 'geoengine-polygon-rasterization',
    templateUrl: './polygon-rasterization.component.html',
    styleUrls: ['./polygon-rasterization.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        PanelHeaderComponent,
        FormRoot,
        FormField,
        OperatorDialogContainerComponent,
        MatIconButton,
        MatIcon,
        LayerSelectionComponent,
        MatFormField,
        MatLabel,
        MatSelect,
        MatOption,
        MatInput,
        MatHint,
        MatCheckbox,
        TimeInputComponent,
        OperatorOutputNameComponent,
        SymbologyCreatorComponent,
        MatButton,
        KeyValuePipe,
    ],
})
export class PolygonRasterizationComponent {
    private readonly projectService = inject(ProjectService);
    private readonly notificationService = inject(NotificationService);

    readonly inputTypes = [ResultTypes.POLYGONS];
    readonly rasterDataTypes = RasterDataTypes.ALL_DATATYPES;
    readonly timeGranularityOptions: Array<TimeGranularity> = timeStepGranularityOptions;

    readonly valueModes: Record<ValueMode, string> = {
        constant: 'Constant value',
        count: 'Number of overlapping polygons',
        attribute: 'Value of a column',
    };
    readonly defaultOutputTypes: Record<ValueMode, string> = {
        constant: 'U8',
        count: 'U32',
        attribute: 'F64',
    };
    readonly aggregations: Record<PolygonRasterizationAggregation, string> = {
        first: 'First',
        last: 'Last',
        min: 'Minimum',
        max: 'Maximum',
        sum: 'Sum',
        mean: 'Mean',
        medianEstimate: 'Median (estimate)',
    };
    readonly timeModes: Record<TimeMode, string> = {
        featureTimes: 'From the feature times',
        regular: 'Regular time steps',
        allFeatures: 'All features in one time slice',
    };

    readonly model = signal<PolygonRasterizationModel>({
        layer: null,
        gridLayer: null,
        resolutionX: 0.1,
        resolutionY: 0.1,
        originX: 0,
        originY: 0,
        valueMode: 'constant',
        constant: 1,
        column: '',
        aggregation: 'max',
        ignoreNoData: true,
        outputType: null,
        timeMode: 'featureTimes',
        granularity: 'months',
        step: 1,
        referenceChecked: false,
        reference: moment.utc(0),
        name: '',
    });
    readonly form = form(
        this.model,
        (path) => {
            required(path.layer);
            required(path.resolutionX);
            geoengineValidators.largerThan2(path.resolutionX, 0);
            required(path.resolutionY);
            geoengineValidators.largerThan2(path.resolutionY, 0);
            required(path.originX);
            required(path.originY);
            required(path.valueMode);

            hidden(path.constant, (ctx) => ctx.valueOf(path.valueMode) !== 'constant');
            required(path.constant);
            // the value is taken from the column
            hidden(path.column, (ctx) => ctx.valueOf(path.valueMode) !== 'attribute');
            required(path.column);

            required(path.timeMode);
            hidden(path.step, (ctx) => ctx.valueOf(path.timeMode) !== 'regular');
            required(path.step);
            min(path.step, 1);
            hidden(path.reference, (ctx) => ctx.valueOf(path.timeMode) !== 'regular' || !ctx.valueOf(path.referenceChecked));
            required(path.reference);

            required(path.name);
            geoengineValidators.notOnlyWhitespace2(path.name);
        },
        {submission: {action: async (): Promise<void> => this.add()}},
    );

    readonly valueMode = computed(() => this.model().valueMode);
    readonly timeMode = computed(() => this.model().timeMode);

    readonly layer = computed(() => this.model().layer);
    private readonly layerMetadata = layerMetadataResource(this.projectService, this.layer);

    /** The numeric and categorical columns of the selected layer, which can be burned into the raster */
    readonly columns = computed(() => {
        const metadata = this.layerMetadata.value();
        if (!(metadata instanceof VectorLayerMetadata)) {
            return [];
        }
        return metadata.dataTypes
            .filter((columnType) => columnType.isNumeric || columnType === VectorColumnDataTypes.Category)
            .keySeq()
            .toArray();
    });

    /** The raster layers of the project, whose grid the output can be aligned with */
    readonly rasterLayers = computed(() => this.projectService.layers().filter((layer) => layer instanceof RasterLayer));

    readonly gridLayer = computed(() => this.model().gridLayer);
    private readonly gridMetadata = layerMetadataResource(this.projectService, this.gridLayer);

    /** The spatial reference the polygons are reprojected to, if it differs from theirs */
    readonly reprojectionTarget = computed(() => {
        const polygonSpatialReference = this.layerMetadata.value()?.spatialReference;
        const gridSpatialReference = this.gridMetadata.value()?.spatialReference;
        if (!polygonSpatialReference || !gridSpatialReference || polygonSpatialReference.equals(gridSpatialReference)) {
            return undefined;
        }
        return gridSpatialReference;
    });

    readonly nameSuggestion = computed(() => `Rasterized ${this.layer()?.name ?? 'Polygons'}`);

    readonly symbologyCreator = viewChild.required(SymbologyCreatorComponent);

    constructor() {
        // reset the column when the layer changes, since it may not exist anymore
        effect(() => {
            this.layer();
            untracked(() => this.form.column().value.set(''));
        });

        // align the output with the grid of the selected raster
        effect(() => {
            const metadata = this.gridMetadata.value();
            if (metadata instanceof RasterLayerMetadata) {
                const grid = gridOfRaster(metadata);
                untracked(() => this.model.update((model) => ({...model, ...grid, outputType: grid.outputType ?? null})));
            }
        });
    }

    /** Keeps the declaration order of the options for the `keyvalue` pipe */
    keepOrder(): number {
        return 0;
    }

    async add(): Promise<void> {
        const model = this.model();
        const values = formValues(model);
        if (!model.layer || !values) {
            return;
        }

        try {
            const polygons = await this.projectService.getProcessingGraph(model.layer.workflowId);
            if (polygons.type !== 'Vector') {
                throw new Error('Expected a vector processing graph for polygon rasterization.');
            }
            const polygonMetadata = await this.projectService.layerMetadata(model.layer);

            const workflowId = await this.projectService.registerProcessingGraph({
                type: 'Raster',
                operator: {
                    type: 'PolygonRasterization',
                    params: polygonRasterizationParams(values),
                    sources: {
                        vector: reprojectedVectorOperator(
                            polygons.operator,
                            polygonMetadata.spatialReference,
                            this.gridMetadata.value()?.spatialReference,
                        ),
                    },
                },
            });

            const symbology = await this.symbologyCreator().symbologyForRasterLayer(workflowId);

            await this.projectService.addLayer(
                new RasterLayer({processingGraphId: workflowId, name: model.name, symbology, isLegendVisible: false, isVisible: true}),
            );
        } catch (error) {
            this.notificationService.error(await GeoEngineError.toText(error, 'Could not add the layer'));
        }
    }
}
