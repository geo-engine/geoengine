import {ChangeDetectionStrategy, Component, computed, effect, inject, resource, signal, untracked} from '@angular/core';
import {form, FormField, FormRoot, maxLength, minLength, required, validate} from '@angular/forms/signals';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatButtonToggleGroup, MatButtonToggle} from '@angular/material/button-toggle';
import {MatCheckbox} from '@angular/material/checkbox';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatLabel, MatInput, MatHint} from '@angular/material/input';
import {MatRadioGroup, MatRadioButton} from '@angular/material/radio';
import {ColumnNames, RasterVectorJoinParameters} from '@geoengine/api-client';
import {
    geoengineValidators,
    NotificationService,
    PointSymbology,
    RandomColorService,
    RasterLayer,
    RasterLayerMetadata,
    ResultTypes,
    StaticColor,
    VectorLayer,
    FxLayoutDirective,
    GeoEngineError,
} from '@geoengine/common';
import {PanelHeaderComponent} from '../../../panel/panel-header/panel-header.component';
import {ProjectService} from '../../../project/project.service';
import {layerMetadataResource, vectorColumns} from '../helpers/layer-metadata';
import {LayerSelectionComponent} from '../helpers/layer-selection/layer-selection.component';
import {LetterNumberConverter, MultiLayerSelectionComponent} from '../helpers/multi-layer-selection/multi-layer-selection.component';
import {OperatorDialogContainerComponent} from '../helpers/operator-dialog-container/operator-dialog-container.component';
import {OperatorOutputNameComponent} from '../helpers/operator-output-name/operator-output-name.component';

type ColumnNamesType = ColumnNames['type'];

interface RasterVectorJoinModel {
    vectorLayer: VectorLayer | null;
    rasterLayers: Array<RasterLayer>;
    columnNamesType: ColumnNamesType;
    /** a suffix per raster for `suffix`, a name per band for `names` */
    columnNamesValues: Array<string>;
    temporalAggregation: RasterVectorJoinParameters['temporalAggregation'];
    temporalAggregationIgnoreNodata: boolean;
    featureAggregation: RasterVectorJoinParameters['featureAggregation'];
    featureAggregationIgnoreNodata: boolean;
    name: string;
}

@Component({
    selector: 'geoengine-raster-vector-join',
    templateUrl: './raster-vector-join.component.html',
    styleUrls: ['./raster-vector-join.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        PanelHeaderComponent,
        FormRoot,
        FormField,
        OperatorDialogContainerComponent,
        MatIconButton,
        MatIcon,
        LayerSelectionComponent,
        MultiLayerSelectionComponent,
        MatButtonToggleGroup,
        MatButtonToggle,
        MatFormField,
        MatLabel,
        MatInput,
        MatRadioGroup,
        FxLayoutDirective,
        MatRadioButton,
        MatCheckbox,
        OperatorOutputNameComponent,
        MatHint,
        MatButton,
    ],
})
export class RasterVectorJoinComponent {
    private readonly projectService = inject(ProjectService);
    private readonly randomColorService = inject(RandomColorService);
    private readonly notificationService = inject(NotificationService);

    readonly minNumberOfRasterInputs = 1;
    readonly maxNumberOfRasterInputs = 8;
    readonly allowedVectorTypes = [ResultTypes.POINTS, ResultTypes.POLYGONS];
    readonly allowedRasterTypes = [ResultTypes.RASTER];

    readonly model = signal<RasterVectorJoinModel>({
        vectorLayer: null,
        rasterLayers: [],
        columnNamesType: 'default',
        columnNamesValues: [],
        temporalAggregation: 'none',
        temporalAggregationIgnoreNodata: false,
        featureAggregation: 'first',
        featureAggregationIgnoreNodata: false,
        name: 'Vectors With Raster Values',
    });

    private readonly vectorLayerMetadata = layerMetadataResource(this.projectService, () => this.model().vectorLayer);
    private readonly vectorColumns = computed(() => vectorColumns(this.vectorLayerMetadata.value()));

    private readonly rasterLayers = computed(() => this.model().rasterLayers);
    private readonly columnNamesType = computed(() => this.model().columnNamesType);
    private readonly rasterLayerMetadata = resource({
        defaultValue: [] as Array<RasterLayerMetadata>,
        params: () => this.rasterLayers(),
        loader: async ({params}): Promise<Array<RasterLayerMetadata>> =>
            // the layers report the errors of their metadata already
            await Promise.all(params.map((layer) => this.projectService.layerMetadata(layer))).catch(() => []),
    });

    /** The error of each column name, if any */
    readonly columnNameErrors = computed(() =>
        columnNameErrors(
            this.model().columnNamesType,
            this.model().columnNamesValues,
            this.rasterLayerMetadata.value(),
            this.vectorColumns(),
        ),
    );

    readonly form = form(
        this.model,
        (path) => {
            required(path.vectorLayer);
            minLength(path.rasterLayers, this.minNumberOfRasterInputs);
            maxLength(path.rasterLayers, this.maxNumberOfRasterInputs);
            required(path.columnNamesType);
            validate(path.columnNamesValues, () => (this.columnNameErrors().some((error) => error) ? {kind: 'invalidColumnNames'} : null));
            required(path.name);
            geoengineValidators.notOnlyWhitespace2(path.name);
        },
        {submission: {action: async (): Promise<void> => this.add()}},
    );

    constructor() {
        // propose the column names of the inputs
        effect(() => {
            const columnNamesType = this.columnNamesType();
            const metadata = this.rasterLayerMetadata.value();
            untracked(() => this.form.columnNamesValues().value.set(defaultColumnNames(columnNamesType, metadata)));
        });
    }

    columnNameHint(i: number): string {
        switch (this.model().columnNamesType) {
            case 'default':
                return '';
            case 'suffix':
                return `Suffix for input ${i}`;
            case 'names':
                return `New name for column ${i}`;
        }
    }

    async add(): Promise<void> {
        const {vectorLayer, rasterLayers, name, ...model} = this.model();
        if (!vectorLayer || rasterLayers.length === 0) {
            return;
        }

        const params: RasterVectorJoinParameters = {
            names: this.columnNames(),
            temporalAggregation: model.temporalAggregation,
            temporalAggregationIgnoreNoData: model.temporalAggregationIgnoreNodata,
            featureAggregation: model.featureAggregation,
            featureAggregationIgnoreNoData: model.featureAggregationIgnoreNodata,
        };

        try {
            const [vectorWorkflow, ...rasterWorkflows] = await this.projectService.getAutomaticallyProjectedOperatorsFromLayers([
                vectorLayer,
                ...rasterLayers,
            ]);
            if (vectorWorkflow.type !== 'Vector') {
                throw new Error('Expected a vector processing graph for raster-vector join.');
            }
            const rasterOperators = rasterWorkflows.flatMap((rasterWorkflow) =>
                rasterWorkflow.type === 'Raster' ? [rasterWorkflow.operator] : [],
            );

            const workflowId = await this.projectService.registerProcessingGraph({
                type: 'Vector',
                operator: {
                    type: 'RasterVectorJoin',
                    params,
                    sources: {vector: vectorWorkflow.operator, rasters: rasterOperators},
                },
            });
            await this.projectService.addLayer(
                new VectorLayer({
                    processingGraphId: workflowId,
                    name,
                    symbology: this.symbologyWithNewColor(vectorLayer.symbology as PointSymbology),
                    isLegendVisible: false,
                    isVisible: true,
                }),
            );
        } catch (error) {
            this.notificationService.error(await GeoEngineError.toText(error, 'Could not add the layer'));
        }
    }

    toLetters(number: number): string {
        return LetterNumberConverter.toLetters(number);
    }

    private columnNames(): ColumnNames {
        const {columnNamesType, columnNamesValues} = this.model();
        switch (columnNamesType) {
            case 'default':
                return {type: 'default'};
            case 'suffix':
            case 'names':
                return {type: columnNamesType, values: columnNamesValues};
        }
    }

    private symbologyWithNewColor(inputSymbology: PointSymbology): PointSymbology {
        const symbology = inputSymbology.clone();

        // TODO: more sophisticated update method that makes sense for non-points
        symbology.fillColor = new StaticColor(this.randomColorService.getRandomColorRgba());

        return symbology;
    }
}

/**
 * The column names to start with: a suffix per raster or the names of their bands.
 */
export function defaultColumnNames(columnNamesType: ColumnNamesType, rasters: Array<RasterLayerMetadata>): Array<string> {
    switch (columnNamesType) {
        case 'default':
            return [];
        case 'suffix':
            return rasters.map((_raster, i) => `_${i}`);
        case 'names':
            return rasters.flatMap((raster) => raster.bands.map((band) => band.name));
    }
}

/**
 * The error of each column name, if it is empty, duplicates another one or conflicts with a column of the vector layer.
 */
export function columnNameErrors(
    columnNamesType: ColumnNamesType,
    values: Array<string>,
    rasters: Array<RasterLayerMetadata>,
    existingColumns: Array<string>,
): Array<string | undefined> {
    // the new columns of each value: the bands of a raster with its suffix, or the name itself
    const newColumns: Array<Array<string>> =
        columnNamesType === 'suffix'
            ? values.map((suffix, i) => (rasters[i]?.bands ?? []).map((band) => `${band.name}${suffix}`))
            : values.map((value) => [value]);

    return values.map((value, i) => {
        if (columnNamesType === 'names' && value.trim().length === 0) {
            return 'The name must be non-empty';
        }
        if (newColumns[i].some((column) => existingColumns.includes(column))) {
            return 'Conflict with existing column names';
        }
        if (newColumns.some((columns, j) => j !== i && columns.some((column) => newColumns[i].includes(column)))) {
            return 'Duplicate Name';
        }
        return undefined;
    });
}
