import {Component, ChangeDetectionStrategy, inject, signal} from '@angular/core';
import {form, FormField, FormRoot, pattern, required} from '@angular/forms/signals';
import {MatButton} from '@angular/material/button';
import {MatFormField, MatLabel, MatInput, MatHint} from '@angular/material/input';
import {VectorResultDescriptor} from '@geoengine/api-client';
import {
    NotificationService,
    RandomColorService,
    RasterLayer,
    RasterSymbology,
    VectorLayer,
    createVectorSymbology,
    UUID,
    UUID_PATTERN,
    GeoEngineError,
} from '@geoengine/common';
import {DialogHelpComponent} from '../../dialogs/dialog-help/dialog-help.component';
import {PanelHeaderComponent} from '../../panel/panel-header/panel-header.component';
import {ProjectService} from '../../project/project.service';

@Component({
    selector: 'geoengine-add-processing-graph',
    templateUrl: './add-processing-graph.component.html',
    styleUrls: ['./add-processing-graph.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [PanelHeaderComponent, DialogHelpComponent, FormField, FormRoot, MatFormField, MatLabel, MatInput, MatHint, MatButton],
})
export class AddProcessingGraphComponent {
    protected readonly projectService = inject(ProjectService);
    protected readonly notificationService = inject(NotificationService);
    protected readonly randomColorService = inject(RandomColorService);

    readonly model = signal({layerName: 'New Layer', processingGraphId: ''});
    readonly form = form(
        this.model,
        (path) => {
            required(path.layerName);
            required(path.processingGraphId);
            pattern(path.processingGraphId, UUID_PATTERN);
        },
        {
            submission: {
                action: async (): Promise<undefined> => {
                    await this.add();
                    return undefined;
                },
            },
        },
    );

    private async add(): Promise<void> {
        const {layerName, processingGraphId} = this.model();

        try {
            const resultDescriptor = await this.projectService.getProcessingGraphMetaData(processingGraphId);

            if (resultDescriptor.type === 'vector') {
                await this.addVectorLayer(layerName, processingGraphId, resultDescriptor);
            } else if (resultDescriptor.type === 'raster') {
                await this.addRasterLayer(layerName, processingGraphId);
            } else {
                // TODO: implement plots, etc.
                this.notificationService.error('Adding this processing graph type is unimplemented, yet');
            }
        } catch (error) {
            await this.notifyError(error, processingGraphId);
        }
    }

    private async addVectorLayer(layerName: string, processingGraphId: UUID, resultDescriptor: VectorResultDescriptor): Promise<void> {
        const layer = new VectorLayer({
            name: layerName,
            processingGraphId,
            isVisible: true,
            isLegendVisible: false,
            symbology: createVectorSymbology(resultDescriptor.dataType, this.randomColorService.getRandomColorRgba()),
        });

        await this.projectService.addLayer(layer);
    }

    private async addRasterLayer(layerName: string, processingGraphId: UUID): Promise<void> {
        const layer = new RasterLayer({
            name: layerName,
            processingGraphId,
            isVisible: true,
            isLegendVisible: false,
            symbology: RasterSymbology.fromRasterSymbologyDict({
                type: 'raster',
                opacity: 1.0,
                rasterColorizer: {
                    type: 'singleBand',
                    band: 0,
                    bandColorizer: {
                        type: 'linearGradient',
                        breakpoints: [
                            {value: 1, color: [0, 0, 0, 255]},
                            {value: 255, color: [255, 255, 255, 255]},
                        ],
                        overColor: [255, 255, 255, 127],
                        underColor: [0, 0, 0, 127],
                        noDataColor: [0, 0, 0, 0],
                    },
                },
            }),
        });

        await this.projectService.addLayer(layer);
    }

    private async notifyError(error: unknown, processingGraphId: UUID): Promise<void> {
        const geoEngineError = await GeoEngineError.from(error);
        if (geoEngineError.code === 'no-processing-graph-for-given-id') {
            this.notificationService.error(`No processing graph found for id: ${processingGraphId}`);
            return;
        }
        this.notificationService.error(`Unknown error -> ${geoEngineError.toText('Unknown error')}`, geoEngineError);
    }
}
