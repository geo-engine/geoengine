import {Component, ChangeDetectionStrategy, computed, inject} from '@angular/core';
import {MatIconButton} from '@angular/material/button';
import {MatDialog} from '@angular/material/dialog';
import {MatIcon} from '@angular/material/icon';
import {MatMenu, MatMenuItem, MatMenuTrigger} from '@angular/material/menu';
import {MatTooltip} from '@angular/material/tooltip';
import {CoreConfig} from '../../../config.service';
import {LayoutService} from '../../../layout.service';
import {MapState} from '../../../map/map-state';
import {PANELS} from '../../../panel/panels';
import {BasemapService, ShownBasemap, shownBasemap} from '../../basemap.service';
import {attributionText} from '../basemap-attribution/attribution';
import {BasemapAttributionComponent} from '../basemap-attribution/basemap-attribution.component';

/**
 * The basemap below the layers of the layer list, with its attribution. It cannot be removed, and its menu changes it.
 */
@Component({
    selector: 'geoengine-basemap-list-element',
    templateUrl: './basemap-list-element.component.html',
    styleUrls: ['./basemap-list-element.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [MatIcon, MatIconButton, MatMenu, MatMenuItem, MatMenuTrigger, MatTooltip],
})
export class BasemapListElementComponent {
    private readonly basemapService = inject(BasemapService);
    private readonly mapState = inject(MapState);
    private readonly layoutService = inject(LayoutService);
    private readonly dialog = inject(MatDialog);
    readonly config = inject(CoreConfig);

    /** The basemap that the map shows, which is the fallback if the selected one is not available in the projection */
    readonly basemap = computed<ShownBasemap>(() => {
        const name = this.basemapService.selectedBasemapName();
        const basemap = this.basemapService.basemap();
        const srsString = this.mapState.spatialReference()?.srsString;
        return srsString ? shownBasemap(name, basemap, srsString, this.config.MAP.VALID_CRS) : {name, basemap};
    });

    /** The text of the attribution, without the HTML that it may contain */
    readonly attribution = computed<string>(() => attributionText(this.basemap().basemap.ATTRIBUTION));

    /** The full attribution, which the row shortens to one line, and why the map shows the fallback, if it does */
    readonly tooltip = computed<string>(() => {
        const {unavailableName} = this.basemap();
        if (!unavailableName) {
            return this.attribution();
        }

        const srsString = this.mapState.spatialReference()?.srsString;
        return `${unavailableName} is not available in ${srsString}. ${this.attribution()}`;
    });

    changeBasemap(): void {
        this.layoutService.setPanel({component: PANELS.basemapSelector});
    }

    showAttribution(): void {
        const {name, basemap} = this.basemap();
        this.dialog.open(BasemapAttributionComponent, {data: {name, attribution: basemap.ATTRIBUTION}, maxWidth: '40rem'});
    }
}
