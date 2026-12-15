import {ChangeDetectionStrategy, Component, computed, inject, signal} from '@angular/core';
import {form, FormField, FormRoot, required} from '@angular/forms/signals';
import {MatOption} from '@angular/material/autocomplete';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatLabel, MatHint} from '@angular/material/input';
import {MatSelect} from '@angular/material/select';
import {RasterOperator, RasterTypeConversionParameters} from '@geoengine/api-client';
import {
    geoengineValidators,
    Layer,
    NotificationService,
    RasterDataType,
    RasterDataTypes,
    RasterLayer,
    ResultTypes,
    GeoEngineError,
} from '@geoengine/common';
import {ProjectService} from '../../../project/project.service';
import {OPERATOR_DIALOG_IMPORTS} from '../helpers/operator-dialog-imports';

interface RasterTypeConversionModel {
    layer: Layer | null;
    dataType: RasterDataType;
    name: string;
}

@Component({
    selector: 'geoengine-raster-type-conversion',
    templateUrl: './raster-type-conversion.component.html',
    styleUrls: ['./raster-type-conversion.component.scss'],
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
        MatHint,
        MatButton,
    ],
})
export class RasterTypeConversionComponent {
    private readonly projectService = inject(ProjectService);
    private readonly notificationService = inject(NotificationService);

    readonly inputTypes = [ResultTypes.RASTER];
    readonly rasterDataTypes = RasterDataTypes.ALL_DATATYPES;

    readonly model = signal<RasterTypeConversionModel>({layer: null, dataType: this.rasterDataTypes[0], name: ''});
    readonly form = form(
        this.model,
        (path) => {
            required(path.layer);
            required(path.dataType);
            required(path.name);
            geoengineValidators.notOnlyWhitespace(path.name);
        },
        {submission: {action: async (): Promise<void> => this.add()}},
    );

    readonly nameSuggestion = computed(() => {
        const {layer, dataType} = this.model();
        return layer ? `${layer.name} as ${dataType.toString()}` : '';
    });

    async add(): Promise<void> {
        const {layer, dataType, name} = this.model();
        if (!(layer instanceof RasterLayer)) return;

        try {
            const inputWorkflow = await this.projectService.getProcessingGraph(layer.workflowId, layer.bindings);
            const workflowId = await this.projectService.registerProcessingGraph({
                type: 'Raster',
                operator: {
                    type: 'RasterTypeConversion',
                    params: {
                        outputDataType: dataType.getCode() as RasterTypeConversionParameters['outputDataType'],
                    },
                    sources: {
                        raster: inputWorkflow.operator as RasterOperator,
                    },
                },
            });
            await this.projectService.addLayer(
                new RasterLayer({
                    processingGraphId: workflowId,
                    name,
                    symbology: layer.symbology.clone(),
                    isLegendVisible: false,
                    isVisible: true,
                }),
            );
        } catch (error) {
            this.notificationService.error(await GeoEngineError.toText(error, 'Could not add the layer'));
        }
    }
}
