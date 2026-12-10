import {ChangeDetectionStrategy, Component, computed, inject, signal, viewChild} from '@angular/core';
import {form, FormField, FormRoot, required} from '@angular/forms/signals';
import {MatOption} from '@angular/material/autocomplete';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatLabel, MatInput, MatHint} from '@angular/material/input';
import {MatSelect} from '@angular/material/select';
import {DownsamplingMethod, DownsamplingResolution} from '@geoengine/api-client';
import {geoengineValidators, NotificationService, RasterLayer, ResultTypes, FxLayoutDirective, GeoEngineError} from '@geoengine/common';
import {SymbologyCreatorComponent} from '../../../layers/symbology/symbology-creator/symbology-creator.component';
import {PanelHeaderComponent} from '../../../panel/panel-header/panel-header.component';
import {ProjectService} from '../../../project/project.service';
import {LayerSelectionComponent} from '../helpers/layer-selection/layer-selection.component';
import {OperatorDialogContainerComponent} from '../helpers/operator-dialog-container/operator-dialog-container.component';
import {OperatorOutputNameComponent} from '../helpers/operator-output-name/operator-output-name.component';

interface SamplingMethodOption {
    label: string;
    value: DownsamplingMethod;
}

interface DownsamplingModel {
    layer: RasterLayer | null;
    samplingMethod: DownsamplingMethod;
    outputResolution: DownsamplingResolution['type'];
    outputResolutionX: number | null;
    outputResolutionY: number | null;
    name: string;
}

@Component({
    selector: 'geoengine-downsampling',
    templateUrl: './downsampling.component.html',
    styleUrls: ['./downsampling.component.scss'],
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
        MatInput,
        MatHint,
        OperatorOutputNameComponent,
        SymbologyCreatorComponent,
        MatButton,
    ],
})
export class DownsamplingComponent {
    private readonly projectService = inject(ProjectService);
    private readonly notificationService = inject(NotificationService);

    readonly samplingMethods: Array<SamplingMethodOption> = [{label: 'Nearest Neighbor', value: 'nearestNeighbor'}];
    readonly inputTypes = [ResultTypes.RASTER];

    readonly symbologyCreator = viewChild.required(SymbologyCreatorComponent);

    readonly model = signal<DownsamplingModel>({
        layer: null,
        samplingMethod: this.samplingMethods[0].value,
        outputResolution: 'fraction',
        outputResolutionX: 1.0,
        outputResolutionY: 1.0,
        name: '',
    });
    readonly form = form(
        this.model,
        (path) => {
            required(path.layer);
            required(path.samplingMethod);
            required(path.outputResolution);
            required(path.outputResolutionX);
            geoengineValidators.largerThan2(path.outputResolutionX, 0);
            required(path.outputResolutionY);
            geoengineValidators.largerThan2(path.outputResolutionY, 0);
            required(path.name);
            geoengineValidators.notOnlyWhitespace2(path.name);
        },
        {submission: {action: async (): Promise<void> => this.add()}},
    );

    readonly nameSuggestion = computed(() => {
        const layer = this.model().layer;
        return layer ? `${layer.name} downsampled` : '';
    });

    async add(): Promise<void> {
        const {layer, samplingMethod, outputResolution, outputResolutionX, outputResolutionY, name} = this.model();
        if (!layer || outputResolutionX === null || outputResolutionY === null) {
            return;
        }

        try {
            const inputWorkflow = await this.projectService.getProcessingGraph(layer.workflowId);
            if (inputWorkflow.type !== 'Raster') {
                throw new Error('Expected a raster processing graph for downsampling.');
            }

            const workflowId = await this.projectService.registerProcessingGraph({
                type: 'Raster',
                operator: {
                    type: 'Downsampling',
                    params: {
                        samplingMethod,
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
