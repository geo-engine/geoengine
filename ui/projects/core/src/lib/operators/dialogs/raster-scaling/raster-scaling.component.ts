import {ChangeDetectionStrategy, Component, computed, inject, signal, viewChild} from '@angular/core';
import {apply, form, FormField, FormRoot, hidden, pattern, required, schema} from '@angular/forms/signals';
import {MatOption} from '@angular/material/autocomplete';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatLabel, MatInput, MatHint} from '@angular/material/input';
import {MatDivider} from '@angular/material/list';
import {MatSelect} from '@angular/material/select';
import {ScalingMode, SlopeOffsetSelection} from '@geoengine/api-client';
import {
    geoengineValidators,
    NotificationService,
    RASTER_METADATA_KEY_PATTERN,
    RasterLayer,
    ResultTypes,
    FxLayoutDirective,
    FxLayoutAlignDirective,
    FxLayoutGapDirective,
    FxFlexDirective,
    GeoEngineError,
} from '@geoengine/common';
import {SymbologyCreatorComponent} from '../../../layers/symbology/symbology-creator/symbology-creator.component';
import {PanelHeaderComponent} from '../../../panel/panel-header/panel-header.component';
import {ProjectService} from '../../../project/project.service';
import {LayerSelectionComponent} from '../helpers/layer-selection/layer-selection.component';
import {OperatorDialogContainerComponent} from '../helpers/operator-dialog-container/operator-dialog-container.component';
import {OperatorOutputNameComponent} from '../helpers/operator-output-name/operator-output-name.component';

type ScaleType = ScalingMode['type'];
type SlopeOffsetSelectionType = SlopeOffsetSelection['type'];

interface ScaleTypeOption {
    type: ScaleType;
    formula: string;
}

interface SlopeOffsetModel {
    slopeOffsetSelection: SlopeOffsetSelectionType;
    domain: string;
    key: string;
    constant: number | null;
}

interface RasterScalingModel {
    layer: RasterLayer | null;
    slope: SlopeOffsetModel;
    offset: SlopeOffsetModel;
    scaleType: ScaleType;
    name: string;
}

/** The slope or offset is read from the raster metadata or given as a constant */
const slopeOffsetSchema = schema<SlopeOffsetModel>((path) => {
    required(path.slopeOffsetSelection);
    hidden(path.domain, (ctx) => ctx.valueOf(path.slopeOffsetSelection) !== 'metadataKey');
    pattern(path.domain, /^[a-zA-Z0-9_]*$/);
    hidden(path.key, (ctx) => ctx.valueOf(path.slopeOffsetSelection) !== 'metadataKey');
    required(path.key);
    pattern(path.key, RASTER_METADATA_KEY_PATTERN);
    hidden(path.constant, (ctx) => ctx.valueOf(path.slopeOffsetSelection) !== 'constant');
    required(path.constant);
});

@Component({
    selector: 'geoengine-raster-scaling',
    templateUrl: './raster-scaling.component.html',
    styleUrls: ['./raster-scaling.component.scss'],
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
        FxLayoutDirective,
        FxLayoutAlignDirective,
        FxLayoutGapDirective,
        FxFlexDirective,
        MatInput,
        MatDivider,
        OperatorOutputNameComponent,
        MatHint,
        SymbologyCreatorComponent,
        MatButton,
    ],
})
export class RasterScalingComponent {
    private readonly projectService = inject(ProjectService);
    private readonly notificationService = inject(NotificationService);

    readonly inputTypes = [ResultTypes.RASTER];

    readonly scaleTypes: Array<ScaleTypeOption> = [
        {formula: 'p_new = (p_old - offset)/slope', type: 'subOffsetDivSlope'},
        {formula: 'p_new = p_old * slope + offset', type: 'mulSlopeAddOffset'},
    ];

    readonly slopeOffsetSelectionTypes: Array<SlopeOffsetSelectionType> = ['auto', 'constant', 'metadataKey'];

    readonly symbologyCreator = viewChild.required(SymbologyCreatorComponent);

    readonly model = signal<RasterScalingModel>({
        layer: null,
        slope: {slopeOffsetSelection: 'auto', domain: '', key: 'slope', constant: 1},
        offset: {slopeOffsetSelection: 'auto', domain: '', key: 'offset', constant: 0},
        scaleType: this.scaleTypes[0].type,
        name: '',
    });
    readonly form = form(
        this.model,
        (path) => {
            required(path.layer);
            apply(path.slope, slopeOffsetSchema);
            apply(path.offset, slopeOffsetSchema);
            required(path.scaleType);
            required(path.name);
            geoengineValidators.notOnlyWhitespace2(path.name);
        },
        {submission: {action: async (): Promise<void> => this.add()}},
    );

    readonly scaleFormula = computed(() => this.scaleTypes.find((scaleType) => scaleType.type === this.model().scaleType)?.formula ?? '');

    readonly nameSuggestion = computed(() => {
        const {layer, scaleType} = this.model();
        return layer ? `${layer.name} scaled [${scaleType}]` : '';
    });

    async add(): Promise<void> {
        const {layer, slope, offset, scaleType, name} = this.model();
        if (!layer) {
            return;
        }

        try {
            const inputWorkflow = await this.projectService.getProcessingGraph(layer.workflowId);
            if (inputWorkflow.type !== 'Raster') {
                throw new Error('Expected a raster processing graph for raster scaling.');
            }

            const workflowId = await this.projectService.registerProcessingGraph({
                type: 'Raster',
                operator: {
                    type: 'RasterScaling',
                    params: {
                        slope: slopeOffsetSelection(slope),
                        offset: slopeOffsetSelection(offset),
                        scalingMode: {type: scaleType},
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

function slopeOffsetSelection(model: SlopeOffsetModel): SlopeOffsetSelection {
    switch (model.slopeOffsetSelection) {
        case 'auto':
            return {type: 'auto'};
        case 'metadataKey':
            return {type: 'metadataKey', domain: model.domain, key: model.key};
        case 'constant':
            return {type: 'constant', value: model.constant ?? 0};
    }
}
