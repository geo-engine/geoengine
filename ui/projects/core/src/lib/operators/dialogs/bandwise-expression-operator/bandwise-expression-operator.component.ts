import {ChangeDetectionStrategy, Component, computed, effect, inject, input, signal, untracked, viewChild} from '@angular/core';
import {form, FormField, FormRoot, required} from '@angular/forms/signals';
import {MatOption} from '@angular/material/autocomplete';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatCheckbox} from '@angular/material/checkbox';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatLabel, MatError} from '@angular/material/input';
import {MatSelect} from '@angular/material/select';
import {RasterDataType as ApiRasterDataType} from '@geoengine/api-client';
import {
    CodeEditorComponent,
    GeoEngineError,
    RasterDataType,
    RasterLayer,
    RasterLayerMetadata,
    RasterSymbology,
    ResultTypes,
    SingleBandRasterColorizer,
    geoengineValidators,
    errorToText,
} from '@geoengine/common';
import {SymbologyCreatorComponent} from '../../../layers/symbology/symbology-creator/symbology-creator.component';
import {LayoutService, PanelConfig} from '../../../layout.service';
import {PanelHeaderComponent} from '../../../panel/panel-header/panel-header.component';
import {ProjectService} from '../../../project/project.service';
import {layerMetadataResource} from '../helpers/layer-metadata';
import {LayerSelectionComponent} from '../helpers/layer-selection/layer-selection.component';
import {OperatorDialogContainerComponent} from '../helpers/operator-dialog-container/operator-dialog-container.component';
import {OperatorOutputNameComponent} from '../helpers/operator-output-name/operator-output-name.component';
import {outputDataTypeOptions} from '../helpers/output-data-types';

interface BandwiseExpressionModel {
    rasterLayer: RasterLayer | null;
    expression: string;
    dataType: RasterDataType | null;
    mapNoData: boolean;
    name: string;
}

/**
 * This dialog allows calculations on all bands of a raster layer.
 */
@Component({
    selector: 'geoengine-bandwise-expression-operator',
    templateUrl: './bandwise-expression-operator.component.html',
    styleUrls: ['./bandwise-expression-operator.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        PanelHeaderComponent,
        FormRoot,
        FormField,
        OperatorDialogContainerComponent,
        MatIconButton,
        MatIcon,
        LayerSelectionComponent,
        CodeEditorComponent,
        MatCheckbox,
        MatFormField,
        MatLabel,
        MatSelect,
        MatOption,
        OperatorOutputNameComponent,
        MatError,
        SymbologyCreatorComponent,
        MatButton,
    ],
})
export class BandwiseExpressionOperatorComponent {
    protected readonly projectService = inject(ProjectService);
    protected readonly layoutService = inject(LayoutService);

    /**
     * If the list is empty, show the following button.
     */
    readonly dataListConfig = input<PanelConfig>();

    readonly RASTER_TYPE = [ResultTypes.RASTER];
    readonly model = signal<BandwiseExpressionModel>({
        rasterLayer: null,
        expression: '1 * x',
        dataType: null,
        mapNoData: false,
        name: 'Expression',
    });
    readonly form = form(
        this.model,
        (path) => {
            required(path.rasterLayer);
            required(path.expression);
            required(path.dataType);
            required(path.name);
            geoengineValidators.notOnlyWhitespace2(path.name);
        },
        {submission: {action: async (): Promise<void> => this.add()}},
    );

    readonly lastError = signal<string | undefined>(undefined);
    readonly projectHasRasterLayers = computed(() => this.projectService.layers().some((layer) => layer.layerType === 'raster'));

    readonly symbologyCreator = viewChild.required(SymbologyCreatorComponent);

    private readonly rasterLayerMetadata = layerMetadataResource(this.projectService, () => this.model().rasterLayer);
    private readonly inputDataType = computed(() => {
        const metadata = this.rasterLayerMetadata.value();
        return metadata instanceof RasterLayerMetadata ? metadata.dataType : undefined;
    });

    readonly outputDataTypes = computed(() => outputDataTypeOptions(this.inputDataType()));

    constructor() {
        // use the data type of the input as the default output data type
        effect(() => {
            const inputDataType = this.inputDataType();
            if (inputDataType) {
                untracked(() => this.form.dataType().value.set(inputDataType));
            }
        });
    }

    /**
     * Uses the user input and creates a new expression operator.
     * The resulting layer is added to the map.
     */
    async add(): Promise<void> {
        const {name, dataType, expression, rasterLayer, mapNoData} = this.model();
        if (!dataType || !rasterLayer) {
            return; // checked by form validator
        }

        try {
            const inputWorkflow = await this.projectService.getProcessingGraph(rasterLayer.workflowId);
            if (inputWorkflow.type !== 'Raster') {
                throw new Error('Expected a raster processing graph for bandwise expression operator.');
            }

            const workflowId = await this.projectService.registerProcessingGraph({
                type: 'Raster',
                operator: {
                    type: 'BandwiseExpression',
                    params: {expression, outputType: dataType.getCode() as ApiRasterDataType, mapNoData},
                    sources: {raster: inputWorkflow.operator},
                },
            });

            const symbology = await this.symbologyCreator().symbologyForRasterLayer(workflowId, rasterLayer);
            if (!(symbology.rasterColorizer instanceof SingleBandRasterColorizer)) {
                throw new GeoEngineError('SymbologyError', 'The input Symbology must be a single band colorizer.');
            }
            const outSymbology = new RasterSymbology(symbology.opacity, symbology.rasterColorizer.replaceBand(0));

            await this.projectService.addLayer(
                new RasterLayer({processingGraphId: workflowId, name, symbology: outSymbology, isLegendVisible: false, isVisible: true}),
            );
            this.lastError.set(undefined);
        } catch (error) {
            this.lastError.set(await errorToText(error, 'Could not add the layer'));
        }
    }

    goToAddDataTab(): void {
        const dataListConfig = this.dataListConfig();
        if (!dataListConfig) {
            return;
        }

        this.layoutService.setPanel(dataListConfig);
    }
}
