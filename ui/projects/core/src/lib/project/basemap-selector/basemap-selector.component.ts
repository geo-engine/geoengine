import {KeyValuePipe} from '@angular/common';
import {Component, ChangeDetectionStrategy, computed, inject} from '@angular/core';
import {MatButton} from '@angular/material/button';
import {MatSelectModule} from '@angular/material/select';
import {BasemapService, ShownBasemap} from '../../layers/basemap.service';
import {MapState} from '../../map/map-state';
import {PanelHeaderComponent} from '../../panel/panel-header/panel-header.component';

@Component({
    selector: 'geoengine-basemap-selector',
    templateUrl: './basemap-selector.component.html',
    styleUrls: ['./basemap-selector.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [MatButton, MatSelectModule, KeyValuePipe, PanelHeaderComponent],
})
export class BasemapSelectorComponent {
    protected basmapService = inject(BasemapService);
    private readonly mapState = inject(MapState);

    basemaps = this.basmapService.basemaps;
    selectedBasemap = this.basmapService.selectedBasemapName;
    projections = this.basmapService.basemapProjections;

    /** The basemap that the map shows instead of the selected one, if the selected one could not be reached */
    readonly replacement = computed<ShownBasemap | undefined>(() => {
        const srsString = this.mapState.spatialReference()?.srsString;
        const shownBasemap = srsString ? this.basmapService.shownBasemap(srsString) : undefined;
        return shownBasemap?.unavailable?.reason === 'unreachable' ? shownBasemap : undefined;
    });

    /** Selecting the basemap again makes the map load it again */
    retry(): void {
        this.selectBasemap(this.selectedBasemap());
    }

    selectBasemap(name: string): void {
        this.basmapService.selectBasemap(name);
    }
}
