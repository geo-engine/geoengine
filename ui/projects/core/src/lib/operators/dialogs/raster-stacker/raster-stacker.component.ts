import {ChangeDetectionStrategy, Component, computed, effect, inject, resource, signal, untracked} from '@angular/core';
import {form, FormField, FormRoot, maxLength, minLength, required, validate} from '@angular/forms/signals';
import {MatOption} from '@angular/material/autocomplete';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatButtonToggleGroup, MatButtonToggle} from '@angular/material/button-toggle';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatLabel, MatInput, MatError, MatHint} from '@angular/material/input';
import {MatSelect} from '@angular/material/select';
import {Coordinate2D, RasterOperator, RenameBands} from '@geoengine/api-client';
import {
    geoengineValidators,
    NotificationService,
    RasterDataType,
    RasterLayer,
    RasterLayerMetadata,
    ResultTypes,
    SpatialGridDefinition,
    GeoEngineError,
} from '@geoengine/common';
import {PanelHeaderComponent} from '../../../panel/panel-header/panel-header.component';
import {ProjectService} from '../../../project/project.service';
import {LetterNumberConverter, MultiLayerSelectionComponent} from '../helpers/multi-layer-selection/multi-layer-selection.component';
import {OperatorDialogContainerComponent} from '../helpers/operator-dialog-container/operator-dialog-container.component';
import {OperatorOutputNameComponent} from '../helpers/operator-output-name/operator-output-name.component';

type RenameBandsType = RenameBands['type'];

type SpatialReferenceString = string;

export interface Regrid {
    origin: Coordinate2D;
    resolution: {x: number; y: number};
}

/**
 * Puts a layer onto the target grid with a single `Warp`.
 * It reprojects if the spatial reference differs, and resamples if the resolution or origin of the layer,
 * after reprojection, differs from the target grid.
 * `Warp` handles grids that are coarser in one axis and finer in the other, so no case distinction is needed.
 *
 * @param operator the layer's operator
 * @param sourceSpatialReference the layer's spatial reference
 * @param targetSpatialReference the spatial reference of the stacked output
 * @param layerGrid the layer's grid after reprojection to `targetSpatialReference`
 * @param targetRegrid the origin and resolution of the stacked output
 * @returns `operator` itself if nothing differs, otherwise `operator` wrapped in a `Warp`
 */
export function regriddedOperator(
    operator: RasterOperator,
    sourceSpatialReference: SpatialReferenceString,
    targetSpatialReference: SpatialReferenceString,
    layerGrid: SpatialGridDefinition,
    targetRegrid: Regrid,
): RasterOperator {
    const spatialReferenceDiffers = sourceSpatialReference !== targetSpatialReference;

    const targetResolution = {x: Math.abs(targetRegrid.resolution.x), y: Math.abs(targetRegrid.resolution.y)};
    const resolutionDiffers =
        Math.abs(layerGrid.pixelSizeX) !== targetResolution.x || Math.abs(layerGrid.pixelSizeY) !== targetResolution.y;

    const layerOrigin = layerGrid.originCoordinate;
    const originDiffers = layerOrigin.x !== targetRegrid.origin.x || layerOrigin.y !== targetRegrid.origin.y;

    if (!spatialReferenceDiffers && !resolutionDiffers && !originDiffers) {
        return operator;
    }

    return {
        type: 'Warp',
        params: {
            ...(spatialReferenceDiffers ? {targetSpatialReference} : {}),
            ...(resolutionDiffers ? {outputResolution: targetResolution} : {}),
            ...(originDiffers ? {outputOriginReference: {x: targetRegrid.origin.x, y: targetRegrid.origin.y}} : {}),
        },
        sources: {
            raster: operator,
        },
    };
}

/** A choice for the output, with the inputs that already have it */
export interface OutputOption<T> {
    value: T;
    /** like `(like layers A, C)`, or empty if no input has it */
    likeLayers: string;
}

/**
 * The distinct values of the inputs as options, each with the inputs that have it.
 */
export function outputOptions<T>(values: Array<T>, equals: (a: T, b: T) => boolean = (a, b) => a === b): Array<OutputOption<T>> {
    const distinctValues = values.filter((value, i) => values.findIndex((other) => equals(other, value)) === i);
    return distinctValues.map((value) => {
        const letters = values
            .map((other, index) => (equals(other, value) ? LetterNumberConverter.toLetters(index + 1) : undefined))
            .filter((letter) => letter !== undefined);
        return {value, likeLayers: `(like ${letters.length > 1 ? 'layers' : 'layer'} ${letters.join(', ')})`};
    });
}

/** The metadata and operators of the inputs */
interface StackerInputs {
    metadata: Array<RasterLayerMetadata>;
    operators: Array<RasterOperator>;
}

interface RasterStackerModel {
    rasterLayers: Array<RasterLayer>;
    renameBands: RenameBandsType;
    /** a suffix per raster for `suffix`, a name per band for `rename` */
    renameValues: Array<string>;
    dataType: RasterDataType | null;
    spatialReference: SpatialReferenceString;
    regrid: Regrid | null;
    // TODO: up/downsampling method for each input?
    name: string;
}

@Component({
    selector: 'geoengine-raster-stacker',
    templateUrl: './raster-stacker.component.html',
    styleUrls: ['./raster-stacker.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        PanelHeaderComponent,
        FormRoot,
        FormField,
        OperatorDialogContainerComponent,
        MatIconButton,
        MatIcon,
        MultiLayerSelectionComponent,
        MatButtonToggleGroup,
        MatButtonToggle,
        MatFormField,
        MatLabel,
        MatInput,
        MatError,
        MatSelect,
        MatOption,
        OperatorOutputNameComponent,
        MatHint,
        MatButton,
    ],
})
export class RasterStackerComponent {
    private readonly projectService = inject(ProjectService);
    private readonly notificationService = inject(NotificationService);

    readonly inputTypes = [ResultTypes.RASTER];
    readonly minNumberOfInputs = 2;
    readonly maxNumberOfInputs = 8;

    readonly model = signal<RasterStackerModel>({
        rasterLayers: [],
        renameBands: 'default',
        renameValues: [],
        dataType: null,
        spatialReference: 'EPSG:4326',
        regrid: null,
        name: 'Stacked raster bands',
    });

    private readonly rasterLayers = computed(() => this.model().rasterLayers);
    private readonly spatialReference = computed(() => this.model().spatialReference);
    private readonly renameBandsType = computed(() => this.model().renameBands);

    private readonly inputs = resource({
        defaultValue: {metadata: [], operators: []},
        params: () => this.rasterLayers(),
        loader: async ({params}): Promise<StackerInputs> => {
            const [metadata, graphs] = await Promise.all([
                Promise.all(params.map((layer) => this.projectService.layerMetadata(layer))),
                Promise.all(params.map((layer) => this.projectService.getProcessingGraph(layer.workflowId))),
            ]);
            const operators = graphs.map((graph) => {
                if (graph.type !== 'Raster') {
                    throw new Error('Expected raster processing graphs for the raster stacker.');
                }
                return graph.operator;
            });
            return {metadata, operators};
        },
    });
    private readonly inputMetadata = computed(() => (this.inputs.hasValue() ? this.inputs.value().metadata : []));

    /** The metadata of the inputs after the reprojection to the output spatial reference */
    private readonly reprojectedMetadata = resource({
        defaultValue: [] as Array<RasterLayerMetadata>,
        params: () => ({inputs: this.inputs.hasValue() ? this.inputs.value() : undefined, spatialReference: this.spatialReference()}),
        loader: async ({params: {inputs, spatialReference}}): Promise<Array<RasterLayerMetadata>> => {
            if (!inputs) {
                return [];
            }
            return await Promise.all(
                inputs.operators.map(async (operator, i) => {
                    if (inputs.metadata[i].spatialReference.srsString === spatialReference) {
                        return inputs.metadata[i];
                    }
                    const workflowId = await this.projectService.registerProcessingGraph({
                        type: 'Raster',
                        operator: {type: 'Reprojection', params: {targetSpatialReference: spatialReference}, sources: {source: operator}},
                    });
                    const descriptor = await this.projectService.getProcessingGraphMetaData(workflowId);
                    if (descriptor.type !== 'raster') {
                        throw new Error('Expected raster result descriptor');
                    }
                    return RasterLayerMetadata.fromDict(descriptor);
                }),
            );
        },
    });

    /** Whether the metadata of the inputs, which the options and `add` need, is still loading */
    readonly isLoadingMetadata = computed(() => this.inputs.isLoading() || this.reprojectedMetadata.isLoading());

    readonly outputDataTypes = computed(() => outputOptions(this.inputMetadata().map((metadata) => metadata.dataType)));
    readonly outputSpatialReferences = computed(() =>
        outputOptions(this.inputMetadata().map((metadata) => metadata.spatialReference.srsString)),
    );
    readonly outputRegrids = computed(() =>
        outputOptions(
            (this.reprojectedMetadata.hasValue() ? this.reprojectedMetadata.value() : []).map((metadata) =>
                spatialGridToRegrid(metadata.spatialGrid.spatialGrid),
            ),
            areRegridsEqual,
        ),
    );

    readonly form = form(
        this.model,
        (path) => {
            minLength(path.rasterLayers, this.minNumberOfInputs);
            maxLength(path.rasterLayers, this.maxNumberOfInputs);
            required(path.renameBands);
            validate(path.renameValues, ({value}) => {
                const values = value();
                if (this.model().renameBands === 'rename' && values.some((name) => name.trim().length === 0)) {
                    return {kind: 'emptyName', message: 'The names must be non-empty.'};
                }
                return new Set(values).size === values.length ? null : {kind: 'duplicate', message: 'Duplicate Name'};
            });
            required(path.dataType);
            required(path.spatialReference);
            required(path.regrid);
            required(path.name);
            geoengineValidators.notOnlyWhitespace2(path.name);
        },
        {submission: {action: async (): Promise<void> => this.add()}},
    );

    constructor() {
        // propose the names of the inputs and choose the data type and spatial reference of an input
        effect(() => {
            const metadata = this.inputMetadata();
            const renameBands = this.renameBandsType();
            untracked(() => {
                this.form.renameValues().value.set(defaultRenameValues(renameBands, metadata));

                if (metadata.length === 0) {
                    return;
                }
                const {dataType, spatialReference} = this.model();
                if (!dataType || !metadata.some((input) => input.dataType === dataType)) {
                    this.form.dataType().value.set(metadata[0].dataType);
                }
                if (!metadata.some((input) => input.spatialReference.srsString === spatialReference)) {
                    this.form.spatialReference().value.set(metadata[0].spatialReference.srsString);
                }
            });
        });

        // without the metadata, there are no options to choose from, so tell why
        effect(() => {
            const error = this.inputs.error() ?? this.reprojectedMetadata.error();
            if (error) {
                untracked(() => void this.notifyError(error, 'Could not load the metadata of the inputs'));
            }
        });

        // keep the chosen grid if it is still an option, otherwise choose the first one
        effect(() => {
            const outputRegrids = this.outputRegrids();
            untracked(() => {
                const currentRegrid = this.model().regrid;
                const matchingRegrid = outputRegrids.find((option) => currentRegrid && areRegridsEqual(option.value, currentRegrid));
                this.form.regrid().value.set(matchingRegrid?.value ?? outputRegrids.at(0)?.value ?? null);
            });
        });
    }

    regridToString(regrid: Regrid): string {
        return `Origin: (${regrid.origin.x}, ${regrid.origin.y}), Resolution: (${regrid.resolution.x}, ${regrid.resolution.y})`;
    }

    renameHint(i: number): string {
        switch (this.model().renameBands) {
            case 'default':
                return '';
            case 'suffix':
                return `Suffix for input ${i}`;
            case 'rename':
                return `New name for band ${i}`;
        }
    }

    async add(): Promise<void> {
        const {name, dataType, rasterLayers, spatialReference, regrid} = this.model();
        const inputs = this.inputs.hasValue() ? this.inputs.value() : undefined;
        const reprojectedMetadata = this.reprojectedMetadata.hasValue() ? this.reprojectedMetadata.value() : [];
        if (!dataType || !regrid || !inputs) {
            return; // checked by form validator
        }
        if (this.isLoadingMetadata() || reprojectedMetadata.length !== inputs.operators.length) {
            return; // the submit button is disabled while loading, and a failed loading is reported
        }

        try {
            // reproject and regrid each layer in one step, and convert its data type
            const processedOperators: Array<RasterOperator> = inputs.operators.map((operator, index) => {
                const regridded = regriddedOperator(
                    operator,
                    inputs.metadata[index].spatialReference.srsString,
                    spatialReference,
                    reprojectedMetadata[index].spatialGrid.spatialGrid,
                    regrid,
                );
                if (inputs.metadata[index].dataType === dataType) {
                    return regridded;
                }
                return {
                    type: 'RasterTypeConversion',
                    params: {outputDataType: dataType.getCode()},
                    sources: {raster: regridded},
                } as RasterOperator;
            });

            const workflowId = await this.projectService.registerProcessingGraph({
                type: 'Raster',
                operator: {
                    type: 'RasterStacker',
                    params: {renameBands: this.renameBands()},
                    sources: {rasters: processedOperators},
                },
            });

            await this.projectService.addLayer(
                new RasterLayer({
                    processingGraphId: workflowId,
                    name,
                    symbology: rasterLayers[0].symbology.clone(),
                    isLegendVisible: false,
                    isVisible: true,
                }),
            );
        } catch (error) {
            await this.notifyError(error, 'Could not add the layer');
        }
    }

    private async notifyError(error: unknown, defaultMessage: string): Promise<void> {
        this.notificationService.error(await GeoEngineError.toText(error, defaultMessage));
    }

    private renameBands(): RenameBands {
        const {renameBands, renameValues} = this.model();
        switch (renameBands) {
            case 'default':
                return {type: 'default'};
            case 'suffix':
            case 'rename':
                return {type: renameBands, values: renameValues};
        }
    }
}

/**
 * The names to start with: a suffix per raster or the names of their bands.
 */
function defaultRenameValues(renameBands: RenameBandsType, inputs: Array<RasterLayerMetadata>): Array<string> {
    switch (renameBands) {
        case 'default':
            return [];
        case 'suffix':
            return inputs.map((_input, i) => `_${i}`);
        case 'rename':
            return inputs.flatMap((input) => input.bands.map((band) => band.name));
    }
}

function spatialGridToRegrid(spatialGrid: SpatialGridDefinition): Regrid {
    return {
        origin: spatialGrid.geoTransform.originCoordinate,
        resolution: {
            x: Math.abs(spatialGrid.geoTransform.pixelSizeX),
            y: Math.abs(spatialGrid.geoTransform.pixelSizeY),
        },
    };
}

function areRegridsEqual(regrid1: Regrid, regrid2: Regrid): boolean {
    return (
        regrid1.origin.x === regrid2.origin.x &&
        regrid1.origin.y === regrid2.origin.y &&
        regrid1.resolution.x === regrid2.resolution.x &&
        regrid1.resolution.y === regrid2.resolution.y
    );
}
