import {ChangeDetectionStrategy, Component, inject, input} from '@angular/core';
import {MatIconButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatProgressSpinner} from '@angular/material/progress-spinner';
import {MatTooltip} from '@angular/material/tooltip';
import {
    LayoutService,
    MapContainerComponent,
    ProjectService,
    mapImageDownload,
    mapImageFilename,
    ZoomHandlesComponent,
} from '@geoengine/core';

/** The controls of the map: zoom, the map mode and the download of the map as an image */
@Component({
    selector: 'geoengine-map-controls',
    templateUrl: './map-controls.component.html',
    styleUrls: ['./map-controls.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [MatIconButton, MatIcon, MatProgressSpinner, MatTooltip, ZoomHandlesComponent],
})
export class MapControlsComponent {
    readonly map = input.required<MapContainerComponent>();

    protected readonly layoutService = inject(LayoutService);
    private readonly projectService = inject(ProjectService);

    protected readonly mapImage = mapImageDownload();

    /** The map mode hides all panels, until the button, `Esc` or opening a panel restores them */
    protected toggleMapMode(): void {
        if (this.layoutService.mapMode()) {
            this.layoutService.exitMapMode();
        } else {
            this.layoutService.enterMapMode();
        }
    }

    /** Downloads the map as it is shown, without the panels, named after the time and the project */
    protected async downloadMapImage(): Promise<void> {
        await this.mapImage.download(this.map(), mapImageFilename(this.projectService.time()?.toString(), this.projectService.name()));
    }
}
