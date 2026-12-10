import {KeyValuePipe} from '@angular/common';
import {ChangeDetectionStrategy, Component, computed, inject, signal, viewChild} from '@angular/core';
import {form, FormField, FormRoot, hidden, min, required, validate} from '@angular/forms/signals';
import {MatOption} from '@angular/material/autocomplete';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatCheckbox} from '@angular/material/checkbox';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatLabel, MatInput, MatHint} from '@angular/material/input';
import {MatSelect} from '@angular/material/select';
import moment, {Moment} from 'moment';
import {Aggregation, RasterDataType as ApiRasterDataType, TimeGranularity} from '@geoengine/api-client';
import {
    geoengineValidators,
    NotificationService,
    RasterDataType,
    RasterDataTypes,
    RasterLayer,
    RasterLayerMetadata,
    ResultTypes,
    TimeInputComponent,
    timeStepGranularityOptions,
    GeoEngineError,
} from '@geoengine/common';
import {SymbologyCreatorComponent} from '../../../layers/symbology/symbology-creator/symbology-creator.component';
import {PanelHeaderComponent} from '../../../panel/panel-header/panel-header.component';
import {ProjectService} from '../../../project/project.service';
import {layerMetadataResource} from '../helpers/layer-metadata';
import {LayerSelectionComponent} from '../helpers/layer-selection/layer-selection.component';
import {OperatorDialogContainerComponent} from '../helpers/operator-dialog-container/operator-dialog-container.component';
import {OperatorOutputNameComponent} from '../helpers/operator-output-name/operator-output-name.component';

type AggregationType = Aggregation['type'];

interface TemporalRasterAggregationModel {
    layer: RasterLayer | null;
    granularity: TimeGranularity;
    windowSize: number | null;
    windowReferenceChecked: boolean;
    windowReference: Moment;
    aggregation: AggregationType;
    /** only for `percentileEstimate` */
    percentile: number | null;
    ignoreNoData: boolean;
    /** `null` keeps the data type of the input */
    dataType: RasterDataType | null;
    name: string;
}

@Component({
    selector: 'geoengine-temporal-raster-aggregation',
    templateUrl: './temporal-raster-aggregation.component.html',
    styleUrls: ['./temporal-raster-aggregation.component.scss'],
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
export class TemporalRasterAggregationComponent {
    private readonly projectService = inject(ProjectService);
    private readonly notificationService = inject(NotificationService);

    readonly inputTypes = [ResultTypes.RASTER];
    readonly rasterDataTypes = RasterDataTypes.ALL_DATATYPES;

    readonly timeGranularityOptions: Array<TimeGranularity> = timeStepGranularityOptions;
    readonly aggregations: Record<AggregationType, string> = {
        count: 'Count',
        first: 'First',
        last: 'Last',
        max: 'Maximum',
        percentileEstimate: 'Percentile (estimate)',
        mean: 'Mean',
        min: 'Minimum',
        sum: 'Sum',
    };

    readonly symbologyCreator = viewChild.required(SymbologyCreatorComponent);

    readonly model = signal<TemporalRasterAggregationModel>({
        layer: null,
        granularity: 'months',
        windowSize: 1,
        windowReferenceChecked: false,
        windowReference: moment.utc(0),
        aggregation: 'mean',
        percentile: 0.5,
        ignoreNoData: false,
        dataType: null,
        name: '',
    });
    readonly form = form(
        this.model,
        (path) => {
            required(path.layer);
            required(path.granularity);
            required(path.windowSize);
            min(path.windowSize, 1);
            hidden(path.windowReference, (ctx) => !ctx.valueOf(path.windowReferenceChecked));
            required(path.windowReference);
            required(path.aggregation);
            hidden(path.percentile, (ctx) => ctx.valueOf(path.aggregation) !== 'percentileEstimate');
            required(path.percentile);
            validate(path.percentile, ({value}) => {
                const percentile = value();
                return percentile !== null && (percentile <= 0 || percentile >= 1) ? {kind: 'valueNotInRange'} : null;
            });
            required(path.name);
            geoengineValidators.notOnlyWhitespace2(path.name);
        },
        {submission: {action: async (): Promise<void> => this.add()}},
    );

    private readonly layer = computed(() => this.model().layer);
    private readonly layerMetadata = layerMetadataResource(this.projectService, this.layer);
    readonly inputDataTypeDisplay = computed(() => {
        const metadata = this.layerMetadata.value();
        return metadata instanceof RasterLayerMetadata ? `(${metadata.dataType.toString()})` : '';
    });

    readonly nameSuggestion = computed(() => {
        const layer = this.layer();
        return layer ? `Temporal Aggregation of ${layer.name}` : '';
    });

    async add(): Promise<void> {
        const {
            layer,
            granularity,
            windowSize,
            windowReferenceChecked,
            windowReference,
            aggregation,
            percentile,
            ignoreNoData,
            dataType,
            name,
        } = this.model();
        if (!layer || windowSize === null) {
            return;
        }

        const aggregationParams: Aggregation =
            aggregation === 'percentileEstimate'
                ? {type: 'percentileEstimate', ignoreNoData, percentile: percentile ?? 0.5}
                : {type: aggregation, ignoreNoData};

        try {
            const inputWorkflow = await this.projectService.getProcessingGraph(layer.workflowId);
            if (inputWorkflow.type !== 'Raster') {
                throw new Error('Expected a raster processing graph for temporal raster aggregation.');
            }

            const workflowId = await this.projectService.registerProcessingGraph({
                type: 'Raster',
                operator: {
                    type: 'TemporalRasterAggregation',
                    params: {
                        aggregation: aggregationParams,
                        window: {granularity, step: windowSize},
                        windowReference: windowReferenceChecked ? windowReference.valueOf() : undefined,
                        outputType: dataType ? (dataType.getCode() as ApiRasterDataType) : undefined,
                    },
                    sources: {raster: inputWorkflow.operator},
                },
            });
            const symbology = await this.symbologyCreator().symbologyForRasterLayer(workflowId, layer);
            await this.projectService.addLayer(
                new RasterLayer({processingGraphId: workflowId, name, symbology, isLegendVisible: false, isVisible: true}),
            );
        } catch (error) {
            this.notificationService.error(await GeoEngineError.toText(error, 'Could not add the layer'));
        }
    }
}
