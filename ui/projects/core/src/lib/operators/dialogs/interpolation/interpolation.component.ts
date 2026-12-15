import {ChangeDetectionStrategy, Component, computed, inject, signal, viewChild} from '@angular/core';
import {form, FormField, FormRoot, required} from '@angular/forms/signals';
import {MatOption} from '@angular/material/autocomplete';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatLabel, MatInput, MatHint} from '@angular/material/input';
import {MatSelect} from '@angular/material/select';
import {InterpolationMethod, InterpolationResolution} from '@geoengine/api-client';
import {geoengineValidators, NotificationService, RasterLayer, ResultTypes, FxLayoutDirective, GeoEngineError} from '@geoengine/common';
import {SymbologyCreatorComponent} from '../../../layers/symbology/symbology-creator/symbology-creator.component';
import {ProjectService} from '../../../project/project.service';
import {OPERATOR_DIALOG_IMPORTS} from '../helpers/operator-dialog-imports';

interface InterpolationMethodOption {
    label: string;
    value: InterpolationMethod;
}

interface InterpolationModel {
    layer: RasterLayer | null;
    interpolation: InterpolationMethod;
    outputResolution: InterpolationResolution['type'];
    outputResolutionX: number | null;
    outputResolutionY: number | null;
    name: string;
}

@Component({
    selector: 'geoengine-interpolation',
    templateUrl: './interpolation.component.html',
    styleUrls: ['./interpolation.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        ...OPERATOR_DIALOG_IMPORTS,
        FormRoot,
        FormField,
        MatIconButton,
        MatIcon,
        MatFormField,
        MatLabel,
        MatSelect,
        MatOption,
        FxLayoutDirective,
        MatInput,
        MatHint,
        MatButton,
    ],
})
export class InterpolationComponent {
    private readonly projectService = inject(ProjectService);
    private readonly notificationService = inject(NotificationService);

    readonly interpolationMethods: Array<InterpolationMethodOption> = [
        {label: 'Nearest Neighbor', value: 'nearestNeighbor'},
        {label: 'Bilinear', value: 'biLinear'},
    ];
    readonly inputTypes = [ResultTypes.RASTER];

    readonly symbologyCreator = viewChild.required(SymbologyCreatorComponent);

    readonly model = signal<InterpolationModel>({
        layer: null,
        interpolation: this.interpolationMethods[0].value,
        outputResolution: 'fraction',
        outputResolutionX: 1.0,
        outputResolutionY: 1.0,
        name: '',
    });
    readonly form = form(
        this.model,
        (path) => {
            required(path.layer);
            required(path.interpolation);
            required(path.outputResolution);
            required(path.outputResolutionX);
            geoengineValidators.largerThan(path.outputResolutionX, 0);
            required(path.outputResolutionY);
            geoengineValidators.largerThan(path.outputResolutionY, 0);
            required(path.name);
            geoengineValidators.notOnlyWhitespace(path.name);
        },
        {submission: {action: async (): Promise<void> => this.add()}},
    );

    readonly nameSuggestion = computed(() => {
        const layer = this.model().layer;
        return layer ? `${layer.name} interpolated` : '';
    });

    async add(): Promise<void> {
        const {layer, interpolation, outputResolution, outputResolutionX, outputResolutionY, name} = this.model();
        if (!layer || outputResolutionX === null || outputResolutionY === null) return;

        try {
            const inputWorkflow = await this.projectService.getProcessingGraph(layer.workflowId, layer.bindings);
            if (inputWorkflow.type !== 'Raster') {
                throw new Error('Expected a raster processing graph for interpolation.');
            }

            const workflowId = await this.projectService.registerProcessingGraph({
                type: 'Raster',
                operator: {
                    type: 'Interpolation',
                    params: {
                        interpolation,
                        outputResolution: {type: outputResolution, x: outputResolutionX, y: outputResolutionY},
                        outputOriginReference: undefined,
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
