import {Component, ChangeDetectionStrategy, computed, effect, inject, signal, untracked} from '@angular/core';
import {applyEach, disabled, form, FormField, FormRoot, hidden, maxLength, required, validate} from '@angular/forms/signals';
import {MatOption} from '@angular/material/autocomplete';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatLabel, MatInput, MatHint} from '@angular/material/input';
import {MatRadioGroup, MatRadioButton} from '@angular/material/radio';
import {MatSelect} from '@angular/material/select';
import {OutputColumn, VectorExpressionParameters} from '@geoengine/api-client';
import {
    CodeEditorComponent,
    RandomColorService,
    ResultTypes,
    SymbologyType,
    UnitlessMeasurement,
    VectorColumnDataTypes,
    VectorLayer,
    VectorLayerMetadata,
    VectorSymbology,
    createVectorSymbology,
    geoengineValidators,
    FxLayoutDirective,
    FxFlexDirective,
    FxLayoutAlignDirective,
    GeoEngineError,
} from '@geoengine/common';
import {DialogSectionHeadingComponent} from '../../../dialogs/dialog-section-heading/dialog-section-heading.component';
import {PanelHeaderComponent} from '../../../panel/panel-header/panel-header.component';
import {ProjectService} from '../../../project/project.service';
import {layerMetadataResource} from '../helpers/layer-metadata';
import {LayerSelectionComponent} from '../helpers/layer-selection/layer-selection.component';
import {OperatorDialogContainerComponent} from '../helpers/operator-dialog-container/operator-dialog-container.component';
import {OperatorOutputNameComponent} from '../helpers/operator-output-name/operator-output-name.component';

const MAX_NUMBER_OF_COLUMNS = 8;
const ALLOWED_EXPRESSION_COLUMN_TYPES = [VectorColumnDataTypes.Float, VectorColumnDataTypes.Int];

type OutputColumnType = OutputColumn['type'];
type GeometryType = 'MultiPoint' | 'MultiLineString' | 'MultiPolygon';

interface VectorExpressionModel {
    source: VectorLayer | null;
    inputColumns: Array<string | null>;
    outputColumnType: OutputColumnType;
    /** for `column` */
    outputColumnName: string;
    /** for `geometry` */
    outputGeometryType: GeometryType;
    expression: string;
    geometryColumnName: string;
    layerName: string;
}

@Component({
    selector: 'geoengine-vector-expression',
    templateUrl: './vector-expression.component.html',
    styleUrls: ['./vector-expression.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        PanelHeaderComponent,
        FormRoot,
        FormField,
        OperatorDialogContainerComponent,
        MatIconButton,
        MatIcon,
        LayerSelectionComponent,
        DialogSectionHeadingComponent,
        MatFormField,
        MatLabel,
        MatInput,
        MatHint,
        FxLayoutDirective,
        FxFlexDirective,
        FxLayoutAlignDirective,
        MatButton,
        MatSelect,
        MatOption,
        MatRadioGroup,
        MatRadioButton,
        CodeEditorComponent,
        OperatorOutputNameComponent,
    ],
})
export class VectorExpressionComponent {
    private readonly projectService = inject(ProjectService);
    private readonly randomColorService = inject(RandomColorService);

    readonly allowedLayerTypes = ResultTypes.VECTOR_TYPES;

    readonly model = signal<VectorExpressionModel>({
        source: null,
        inputColumns: [],
        outputColumnType: 'column',
        outputColumnName: '',
        outputGeometryType: 'MultiPoint',
        expression: '1',
        geometryColumnName: 'geom',
        layerName: 'VectorExpression',
    });

    private readonly source = computed(() => this.model().source);
    private readonly sourceMetadata = layerMetadataResource(this.projectService, this.source);
    /** The data types of all columns of the source */
    private readonly columnTypes = computed(() => {
        const metadata = this.sourceMetadata.value();
        return metadata instanceof VectorLayerMetadata ? metadata.dataTypes : undefined;
    });

    readonly form = form(
        this.model,
        (path) => {
            required(path.source);
            maxLength(path.inputColumns, MAX_NUMBER_OF_COLUMNS);
            applyEach(path.inputColumns, (column) => required(column));
            required(path.outputColumnType);
            hidden(path.outputColumnName, (ctx) => ctx.valueOf(path.outputColumnType) !== 'column');
            required(path.outputColumnName);
            geoengineValidators.notOnlyWhitespace2(path.outputColumnName);
            validate(path.outputColumnName, ({value}) =>
                this.columnTypes()?.has(value()) ? {kind: 'duplicateName', message: 'A column with this name already exists.'} : null,
            );
            hidden(path.outputGeometryType, (ctx) => ctx.valueOf(path.outputColumnType) !== 'geometry');
            required(path.expression);
            geoengineValidators.notOnlyWhitespace2(path.expression);
            disabled(path.geometryColumnName);
            required(path.layerName);
            geoengineValidators.notOnlyWhitespace2(path.layerName);
        },
        {submission: {action: async (): Promise<void> => this.add()}},
    );

    readonly inputGeometryType = computed<GeometryType | undefined>(() => {
        switch (this.source()?.symbology.getSymbologyType()) {
            case SymbologyType.POINT:
                return 'MultiPoint';
            case SymbologyType.LINE:
                return 'MultiLineString';
            case SymbologyType.POLYGON:
                return 'MultiPolygon';
            default:
                return undefined;
        }
    });

    /** The numeric columns of the source that are not selected yet */
    readonly availableAttributes = computed(() => {
        const usedColumns = this.model().inputColumns;
        const columnTypes = this.columnTypes();
        if (!columnTypes) {
            return [];
        }
        return columnTypes
            .filter((columnType, columnName) => ALLOWED_EXPRESSION_COLUMN_TYPES.includes(columnType) && !usedColumns.includes(columnName))
            .entrySeq()
            .map(([name, datatype]) => ({name, datatype}))
            .toArray();
    });

    readonly addColumnDisabled = computed(() => this.model().inputColumns.length >= MAX_NUMBER_OF_COLUMNS);

    readonly fnSignature = computed(() => {
        const {inputColumns, geometryColumnName, outputColumnType, outputGeometryType} = this.model();
        const variables = inputColumns.filter((column) => column !== null).map((column) => canonicalizeVariableName(column));
        const geometryComma = variables.length > 0 ? ', ' : '';
        const returnType = outputColumnType === 'column' ? VectorColumnDataTypes.Float.toString() : outputGeometryType;
        return `fn(${geometryColumnName}${geometryComma}${variables.join(', ')}) -> ${returnType}:`;
    });

    readonly nameSuggestion = computed(() => {
        const source = this.source();
        return source ? `Expression on ${source.name}` : '';
    });

    readonly lastError = signal<string | undefined>(undefined);

    constructor() {
        // the columns belong to the source
        effect(() => {
            this.source();
            untracked(() => this.form.inputColumns().value.set([]));
        });
    }

    typeOfColumn(column: string): string | undefined {
        return this.columnTypes()?.get(column)?.toString();
    }

    addColumn(): void {
        if (this.addColumnDisabled()) {
            return;
        }
        this.form.inputColumns().value.update((columns) => [...columns, null]);
    }

    removeColumn(i: number): void {
        this.form.inputColumns().value.update((columns) => columns.filter((_column, index) => index !== i));
    }

    async add(): Promise<void> {
        const {source, inputColumns, outputColumnType, outputColumnName, outputGeometryType, expression, geometryColumnName, layerName} =
            this.model();
        if (!source) {
            return;
        }

        const outputColumn: OutputColumn =
            outputColumnType === 'column' ? {type: 'column', value: outputColumnName} : {type: 'geometry', value: outputGeometryType};

        try {
            const inputWorkflow = await this.projectService.getProcessingGraph(source.workflowId);
            if (inputWorkflow.type !== 'Vector') {
                throw new Error('Expected a vector processing graph for the vector expression.');
            }

            const workflowId = await this.projectService.registerProcessingGraph({
                type: 'Vector',
                operator: {
                    type: 'VectorExpression',
                    params: {
                        inputColumns: inputColumns.map((column) => column ?? ''),
                        outputColumn,
                        expression,
                        geometryColumnName,
                        // TODO: add form component (build generic one)
                        outputMeasurement: new UnitlessMeasurement().toDict(),
                    } satisfies VectorExpressionParameters,
                    sources: {vector: inputWorkflow.operator},
                },
            });
            await this.projectService.addLayer(
                new VectorLayer({
                    processingGraphId: workflowId,
                    name: layerName,
                    symbology: createSymbology(this.randomColorService, source.symbology, outputColumnType, outputGeometryType),
                    isLegendVisible: false,
                    isVisible: true,
                }),
            );
            this.lastError.set(undefined);
        } catch (error) {
            this.lastError.set(await GeoEngineError.toText(error, 'Could not add the layer'));
        }
    }
}

/**
 * Canonicalizes a column name to a variable name.
 */
function canonicalizeVariableName(name: string): string {
    // if starts with number
    const additionalPrefix = /^\d/.exec(name) ? '_' : '';

    // replace all non-alphanumeric characters with _
    const canonicalName = name.replace(/[^a-zA-Z0-9_]/g, '_');

    return `${additionalPrefix}${canonicalName}`;
}

function createSymbology(
    randomColorService: RandomColorService,
    oldSymbology: VectorSymbology,
    newOutputType: OutputColumnType,
    newGeometryType: GeometryType,
): VectorSymbology {
    if (newOutputType === 'column') {
        return oldSymbology.clone();
    }

    let newSymbologyType: SymbologyType;
    switch (newGeometryType) {
        case 'MultiPoint':
            newSymbologyType = SymbologyType.POINT;
            break;
        case 'MultiLineString':
            newSymbologyType = SymbologyType.LINE;
            break;
        case 'MultiPolygon':
            newSymbologyType = SymbologyType.POLYGON;
            break;
    }

    if (oldSymbology.getSymbologyType() === newSymbologyType) {
        return oldSymbology.clone();
    }
    return createVectorSymbology(newGeometryType, randomColorService.getRandomColorRgba());
}
