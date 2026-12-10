import {ChangeDetectionStrategy, Component, computed, inject, input, signal, viewChild} from '@angular/core';
import {form, FormField, FormRoot, required, validate} from '@angular/forms/signals';
import {MatOption} from '@angular/material/autocomplete';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatLabel, MatInput, MatError} from '@angular/material/input';
import {MatMenuTrigger, MatMenu, MatMenuItem} from '@angular/material/menu';
import {MatSelect} from '@angular/material/select';
import {NeighborhoodAggregate, NeighborhoodKernel} from '@geoengine/api-client';
import {
    geoengineValidators,
    RasterLayer,
    ResultTypes,
    FxLayoutDirective,
    FxLayoutAlignDirective,
    FxLayoutGapDirective,
    FxFlexDirective,
    GeoEngineError,
} from '@geoengine/common';
import {SymbologyCreatorComponent} from '../../../layers/symbology/symbology-creator/symbology-creator.component';
import {LayoutService, PanelConfig} from '../../../layout.service';
import {PanelHeaderComponent} from '../../../panel/panel-header/panel-header.component';
import {ProjectService} from '../../../project/project.service';
import {LayerSelectionComponent} from '../helpers/layer-selection/layer-selection.component';
import {OperatorDialogContainerComponent} from '../helpers/operator-dialog-container/operator-dialog-container.component';
import {OperatorOutputNameComponent} from '../helpers/operator-output-name/operator-output-name.component';

/** A matrix of weights, whose cells are empty while the user edits them */
type Weights = Array<Array<number | null>>;

type NeighborhoodType = NeighborhoodKernel['type'];
type AggregateFunction = NeighborhoodAggregate['params']['aggregateFunction']['type'];

interface NeighborhoodAggregateModel {
    rasterLayer: RasterLayer | null;
    neighborhoodType: NeighborhoodType;
    /** for `weightsMatrix` */
    weights: Weights;
    /** for `rectangle` */
    dimensions: {x: number | null; y: number | null};
    aggregateFunction: AggregateFunction;
    name: string;
}

/**
 * The dialog for applying a `NeighborhoodAggregate` operator.
 */
@Component({
    selector: 'geoengine-neighborhood-aggregate',
    templateUrl: './neighborhood-aggregate.component.html',
    styleUrls: ['./neighborhood-aggregate.component.scss'],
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
        MatButton,
        MatMenuTrigger,
        MatMenu,
        MatMenuItem,
        MatInput,
        FxLayoutDirective,
        FxLayoutAlignDirective,
        FxLayoutGapDirective,
        FxFlexDirective,
        OperatorOutputNameComponent,
        MatError,
        SymbologyCreatorComponent,
    ],
})
export class NeighborhoodAggregateComponent {
    protected readonly projectService = inject(ProjectService);
    protected readonly layoutService = inject(LayoutService);

    /**
     * If the inputs are empty, show the following button.
     */
    readonly dataListConfig = input<PanelConfig>();

    readonly RASTER_TYPE = [ResultTypes.RASTER];

    readonly model = signal<NeighborhoodAggregateModel>({
        rasterLayer: null,
        neighborhoodType: 'weightsMatrix',
        weights: [
            [1.0, 0.0, -1.0],
            [2.0, 0.0, -2.0],
            [1.0, 0.0, -1.0],
        ],
        dimensions: {x: 3, y: 3},
        aggregateFunction: 'sum',
        name: 'Neighborhood Aggregate',
    });
    readonly form = form(
        this.model,
        (path) => {
            required(path.rasterLayer);
            required(path.neighborhoodType);
            validate(path.neighborhoodType, (ctx) => {
                const message = neighborhoodError(ctx.value(), ctx.valueOf(path.weights), ctx.valueOf(path.dimensions));
                return message ? {kind: 'invalidNeighborhood', message} : null;
            });
            required(path.aggregateFunction);
            required(path.name);
            geoengineValidators.notOnlyWhitespace2(path.name);
        },
        {submission: {action: async (): Promise<void> => this.add()}},
    );

    readonly lastError = signal<string | undefined>(undefined);

    readonly projectHasRasterLayers = computed(() => this.projectService.layers().some((layer) => layer.layerType === 'raster'));

    readonly symbologyCreator = viewChild.required(SymbologyCreatorComponent);

    enlargeMatrix(): void {
        this.updateMatrix(increaseMatrix);
    }

    smallenMatrix(): void {
        this.updateMatrix(decreaseMatrix);
    }

    rotate90(): void {
        this.updateMatrix(rotateMatrixClockwise);
    }

    presetDerivativeForSobel(): void {
        this.updateMatrix(() => [
            [1.0, 0.0, -1.0],
            [2.0, 0.0, -2.0],
            [1.0, 0.0, -1.0],
        ]);
    }

    presetMean(): void {
        this.updateMatrix(() => [
            [1 / 9, 1 / 9, 1 / 9],
            [1 / 9, 1 / 9, 1 / 9],
            [1 / 9, 1 / 9, 1 / 9],
        ]);
    }

    presetGaussianBlur(): void {
        this.updateMatrix(() => [
            [0.003, 0.0133, 0.0219, 0.0133, 0.003],
            [0.0133, 0.0596, 0.0983, 0.0596, 0.0133],
            [0.0219, 0.0983, 0.1621, 0.0983, 0.0219],
            [0.0133, 0.0596, 0.0983, 0.0596, 0.0133],
            [0.003, 0.0133, 0.0219, 0.0133, 0.003],
        ]);
    }

    /**
     * Uses the user input and creates a new neighborhood aggregate operator.
     * The resulting layer is added to the map.
     */
    async add(): Promise<void> {
        const {rasterLayer, aggregateFunction, name} = this.model();
        const kernel = this.kernel();
        if (!rasterLayer || !kernel) {
            return; // checked by form validator
        }

        try {
            const [raster] = await this.projectService.getAutomaticallyProjectedOperatorsFromLayers([rasterLayer]);
            if (raster?.type !== 'Raster') {
                throw new Error('Expected a raster processing graph for neighborhood aggregate.');
            }

            const workflowId = await this.projectService.registerProcessingGraph({
                type: 'Raster',
                operator: {
                    type: 'NeighborhoodAggregate',
                    params: {neighborhood: kernel, aggregateFunction: {type: aggregateFunction}},
                    sources: {raster: raster.operator},
                } as NeighborhoodAggregate,
            });
            const symbology = await this.symbologyCreator().symbologyForRasterLayer(workflowId, rasterLayer);
            await this.projectService.addLayer(
                new RasterLayer({processingGraphId: workflowId, name, symbology, isLegendVisible: false, isVisible: true}),
            );
            this.lastError.set(undefined);
        } catch (error) {
            this.lastError.set(await GeoEngineError.toText(error, 'Could not add the layer'));
        }
    }

    goToAddDataTab(): void {
        const dataListConfig = this.dataListConfig();
        if (!dataListConfig) {
            return;
        }

        this.layoutService.setPanel(dataListConfig);
    }

    private updateMatrix(update: (weights: Weights) => Weights): void {
        this.form.weights().value.update(update);
    }

    private kernel(): NeighborhoodKernel | undefined {
        const {neighborhoodType, weights, dimensions} = this.model();
        if (neighborhoodError(neighborhoodType, weights, dimensions)) {
            return undefined;
        }
        switch (neighborhoodType) {
            case 'weightsMatrix':
                return {type: 'weightsMatrix', weights: weights.map((row) => row.map((weight) => weight ?? 0))};
            case 'rectangle':
                return {type: 'rectangle', dimensions: [dimensions.x ?? 0, dimensions.y ?? 0]};
        }
    }
}

/**
 * Increase matrix by one column and row.
 * Copy the previous matrix into the center, fill the rest with zeros.
 */
export function increaseMatrix(matrix: Weights): Weights {
    const halfPadding = 1;

    const rows = matrix.length;
    const cols = rows > 0 ? matrix[0].length : 0;

    const newMatrix: Weights = [];

    for (let r = 0; r < rows + 2 * halfPadding; ++r) {
        const newRow: Array<number | null> = [];

        for (let c = 0; c < cols + 2 * halfPadding; ++c) {
            if (r < halfPadding || r > rows || c < halfPadding || c > cols) {
                newRow.push(0);
            } else {
                newRow.push(matrix[r - halfPadding][c - halfPadding]);
            }
        }

        newMatrix.push(newRow);
    }
    return newMatrix;
}

/**
 * Decrease matrix by one column and row.
 * Copy the previous matrix into the center, omit the outer ring.
 *
 * Do nothing if matrix is already 1x1.
 */
export function decreaseMatrix(matrix: Weights): Weights {
    const halfPadding = 1;

    const rows = matrix.length;
    const cols = rows > 0 ? matrix[0].length : 0;

    if (rows <= 1 || cols <= 1) {
        return matrix;
    }

    const newMatrix: Weights = [];

    for (let r = halfPadding; r < rows - halfPadding; ++r) {
        newMatrix.push([]);
        for (let c = halfPadding; c < cols - halfPadding; ++c) {
            newMatrix[r - 1].push(matrix[r][c]);
        }
    }
    return newMatrix;
}

/**
 * Rotate the matrix by 90 degrees.
 */
export function rotateMatrixClockwise(matrix: Weights): Weights {
    const rows = matrix.length;
    const cols = rows > 0 ? matrix[0].length : 0;

    if (rows === 0 || cols === 0) {
        return matrix;
    }

    const newMatrix: Weights = [];

    for (let c = 0; c < cols; ++c) {
        newMatrix.push([]);
        for (let r = 0; r < rows; ++r) {
            newMatrix[c].push(matrix[rows - r - 1][c]);
        }
    }

    return newMatrix;
}

/**
 * The reason why the neighborhood is invalid, if it is.
 */
export function neighborhoodError(
    neighborhoodType: NeighborhoodType,
    weights: Weights,
    dimensions: {x: number | null; y: number | null},
): string | undefined {
    let rows: number;
    let cols: number;
    let values: Array<number | null> = [];

    switch (neighborhoodType) {
        case 'weightsMatrix':
            rows = weights.length;
            cols = rows > 0 ? weights[0].length : 0;
            values = weights.flat();
            break;
        case 'rectangle':
            rows = dimensions.x ?? 0;
            cols = dimensions.y ?? 0;
            break;
    }

    if (!rows || !cols) {
        return 'Dimensions must not be empty';
    }
    if (rows < 0 || cols < 0) {
        return 'Dimensions must be positive';
    }
    if (!Number.isInteger(rows) || !Number.isInteger(cols)) {
        return 'Dimensions must be integer values';
    }
    if (rows % 2 === 0 || cols % 2 === 0) {
        return 'Dimensions must be odd';
    }
    if (values.some((value) => value === null || !Number.isFinite(value))) {
        return 'Some values are missing or no numbers';
    }
    return undefined;
}
