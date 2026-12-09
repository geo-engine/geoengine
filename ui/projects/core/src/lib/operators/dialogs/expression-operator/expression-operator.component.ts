import {ChangeDetectionStrategy, Component, computed, effect, inject, input, signal, untracked, viewChild} from '@angular/core';
import {form, FormField, FormRoot, required} from '@angular/forms/signals';
import {MatOption} from '@angular/material/autocomplete';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatCheckbox} from '@angular/material/checkbox';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatLabel, MatInput, MatError} from '@angular/material/input';
import {MatSelect} from '@angular/material/select';
import {Completion} from '@codemirror/autocomplete';
import {RasterDataType as ApiRasterDataType} from '@geoengine/api-client';
import {
    CodeEditorComponent,
    GeoEngineError,
    MeasurementComponent,
    RasterDataType,
    RasterLayer,
    RasterLayerMetadata,
    RasterSymbology,
    ResultTypes,
    SingleBandRasterColorizer,
    geoengineValidators,
    errorToText,
    expressionBandVariables,
    EXPRESSION_FUNCTIONS,
    EXPRESSION_KEYWORDS,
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

/**
 * A raster band and the variable that refers to it in the expression.
 */
interface BandVariable {
    variable: string;
    bandName: string;
    index: number;
}

interface ExpressionModel {
    rasterLayer: RasterLayer | null;
    expression: string;
    dataType: RasterDataType | null;
    mapNoData: boolean;
    outputBandName: string;
    name: string;
}

/**
 * This dialog allows calculations on (one or more) raster layers.
 */
@Component({
    selector: 'geoengine-expression-operator',
    templateUrl: './expression-operator.component.html',
    styleUrls: ['./expression-operator.component.scss'],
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
        MeasurementComponent,
        MatCheckbox,
        MatFormField,
        MatLabel,
        MatSelect,
        MatOption,
        MatInput,
        OperatorOutputNameComponent,
        MatError,
        SymbologyCreatorComponent,
        MatButton,
    ],
})
export class ExpressionOperatorComponent {
    protected readonly projectService = inject(ProjectService);
    protected readonly layoutService = inject(LayoutService);

    /**
     * If the list is empty, show the following button.
     */
    readonly dataListConfig = input<PanelConfig>();

    readonly measurementComponent = viewChild(MeasurementComponent);
    readonly symbologyCreator = viewChild.required(SymbologyCreatorComponent);

    readonly RASTER_TYPE = [ResultTypes.RASTER];

    readonly model = signal<ExpressionModel>({
        rasterLayer: null,
        expression: '',
        dataType: null,
        mapNoData: false,
        outputBandName: 'band',
        name: 'Expression',
    });
    readonly form = form(
        this.model,
        (path) => {
            required(path.rasterLayer);
            required(path.expression);
            required(path.dataType);
            required(path.outputBandName);
            geoengineValidators.notOnlyWhitespace2(path.outputBandName);
            required(path.name);
            geoengineValidators.notOnlyWhitespace2(path.name);
        },
        {submission: {action: async (): Promise<void> => this.add()}},
    );

    readonly projectHasRasterLayers = computed(() => this.projectService.layers().some((layer) => layer.layerType === 'raster'));

    /** The metadata of the selected raster layer. */
    private readonly rasterLayerMetadata = layerMetadataResource(this.projectService, () => this.model().rasterLayer);
    private readonly inputDataType = computed(() => {
        const metadata = this.rasterLayerMetadata.value();
        return metadata instanceof RasterLayerMetadata ? metadata.dataType : undefined;
    });

    readonly outputDataTypes = computed(() => outputDataTypeOptions(this.inputDataType()));

    private readonly bandVariables = computed<Array<BandVariable>>(() => {
        const metadata = this.rasterLayerMetadata.value();
        const bandNames = metadata instanceof RasterLayerMetadata ? metadata.bands.map((band) => band.name) : [];
        return expressionBandVariables(bandNames).map((variable, index) => ({
            variable,
            bandName: bandNames[index],
            index,
        }));
    });

    readonly fnSignature = computed(
        () =>
            `fn(${this.bandVariables()
                .map((band) => band.variable)
                .join(', ')}):`,
    );

    readonly completions = computed(() => expressionCompletions(this.bandVariables()));

    readonly lastError = signal<string | undefined>(undefined);

    /** The expression that was suggested last. It is only replaced as long as the user does not change it. */
    private suggestedExpression = '';

    constructor() {
        // use the data type of the input as the default output data type
        effect(() => {
            const inputDataType = this.inputDataType();
            if (inputDataType) {
                untracked(() => this.form.dataType().value.set(inputDataType));
            }
        });

        // suggest an expression with the first band, unless the user has changed the expression
        effect(() => {
            const firstBand = this.bandVariables().at(0);
            untracked(() => {
                const expression = this.form.expression().value;
                if (!firstBand || expression() !== this.suggestedExpression) {
                    return;
                }
                this.suggestedExpression = `1 * ${firstBand.variable}`;
                expression.set(this.suggestedExpression);
            });
        });
    }

    /**
     * Uses the user input and creates a new expression operator.
     * The resulting layer is added to the map.
     */
    async add(): Promise<void> {
        const {name, dataType, expression, rasterLayer, mapNoData, outputBandName} = this.model();
        if (!dataType || !rasterLayer) {
            return; // checked by form validator
        }

        const outputBand = {
            name: outputBandName,
            measurement: this.measurementComponent()?.measurement() ?? {type: 'unitless'},
        };

        try {
            const inputWorkflow = await this.projectService.getProcessingGraph(rasterLayer.workflowId);
            if (inputWorkflow.type !== 'Raster') {
                throw new Error('Expected a raster processing graph for expression operator.');
            }

            const workflowId = await this.projectService.registerProcessingGraph({
                type: 'Raster',
                operator: {
                    type: 'Expression',
                    params: {
                        expression,
                        outputType: dataType.getCode() as ApiRasterDataType,
                        outputBand,
                        mapNoData,
                    },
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

/**
 * Suggestions for the expression editor: the band variables, the functions and the keywords.
 */
function expressionCompletions(bands: ReadonlyArray<BandVariable>): Array<Completion> {
    const variables: Array<Completion> = bands.map((band) => ({
        label: band.variable,
        type: 'variable',
        detail: `band ${band.index + 1}`,
        info: band.bandName !== band.variable ? `band name: ${band.bandName}` : undefined,
        boost: 2,
    }));

    const functions: Array<Completion> = EXPRESSION_FUNCTIONS.map((fn) => ({
        label: fn.name,
        type: 'function',
        detail: fn.signature,
        info: fn.description,
        apply: `${fn.name}(`,
        boost: 1,
    }));

    const keywords: Array<Completion> = EXPRESSION_KEYWORDS.map((keyword) => ({
        label: keyword === 'nodata' ? 'NODATA' : keyword === 'is' ? 'IS NODATA' : keyword,
        type: 'keyword',
    }));

    return [...variables, ...functions, ...keywords];
}
