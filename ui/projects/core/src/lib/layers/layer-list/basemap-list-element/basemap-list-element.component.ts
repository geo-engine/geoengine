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
import {BasemapService, ShownBasemap} from '../../basemap.service';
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

    /** The basemap that the map shows, which is another one if the selected one is not available */
    readonly basemap = computed<ShownBasemap>(() => {
        const srsString = this.mapState.spatialReference()?.srsString;
        return srsString
            ? this.basemapService.shownBasemap(srsString)
            : {name: this.basemapService.selectedBasemapName(), basemap: this.basemapService.basemap()};
    });

    /** The text of the attribution, without the HTML that it may contain */
    readonly attribution = computed<string>(() => attributionText(this.basemap().basemap.ATTRIBUTION));

    /** The full attribution, which the row shortens to one line, and why the map does not show the selected basemap, if so */
    readonly tooltip = computed<string>(() => {
        const {unavailable} = this.basemap();
        if (!unavailable) {
            return this.attribution();
        }

        if (unavailable.reason === 'unreachable') {
            return `${unavailable.name} could not be reached. ${this.attribution()}`;
        }

        const srsString = this.mapState.spatialReference()?.srsString;
        return `${unavailable.name} is not available in ${srsString}. ${this.attribution()}`;
    });

    changeBasemap(): void {
        this.layoutService.setPanel({component: PANELS.basemapSelector});
    }

    showAttribution(): void {
        const {name, basemap} = this.basemap();
        this.dialog.open(BasemapAttributionComponent, {data: {name, attribution: basemap.ATTRIBUTION}, maxWidth: '40rem'});
    }
}
