import {Component, ChangeDetectionStrategy} from '@angular/core';
import {PanelHeaderComponent} from '@geoengine/core';

@Component({
    selector: 'geoengine-vat-help',
    templateUrl: 'help.component.html',
    styleUrls: ['./help.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [PanelHeaderComponent],
})
export class HelpComponent {}
