import {ChangeDetectionStrategy, Component, computed, inject, input} from '@angular/core';
import {RasterLayer, RasterLayerMetadata} from '@geoengine/common';
import {RasterLegendViewComponent} from './raster-legend-view.component';
import {ProjectService} from '../../../project/project.service';

/**
 * The raster legend component.
 * It retrieves the layer metadata from the `ProjectService` and displays it using the `RasterLegendViewComponent`.
 */
@Component({
    selector: 'geoengine-raster-legend',
    template: `<geoengine-raster-legend-view
        [layer]="layer()"
        [metadata]="metadata()"
        [orderValuesDescending]="orderValuesDescending()"
        [showBandNames]="showBandNames()"
    />`,
    styles: [':host { display: block; }'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [RasterLegendViewComponent],
})
export class RasterLegendComponent {
    private readonly projectService = inject(ProjectService);

    readonly layer = input.required<RasterLayer>();
    readonly orderValuesDescending = input<boolean>(false);
    readonly showBandNames = input<boolean>(true);

    readonly metadata = computed(() => {
        const metadata = this.projectService.layerState(this.layer().id)?.metadata();
        return metadata instanceof RasterLayerMetadata ? metadata : undefined;
    });
}
