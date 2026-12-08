import {ChangeDetectionStrategy, Component, inject} from '@angular/core';
import {MatIconButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatTooltip} from '@angular/material/tooltip';
import {LayoutService} from '../layout.service';
import {SheetTitleComponent} from './sheet-title.component';
import {SheetService} from './sheet.service';

/**
 * A small bar with the name of the content of the `SheetService`, e.g., the data table of a layer.
 * It stands in for the collapsed `SheetComponent` and expands it.
 */
@Component({
    selector: 'geoengine-sheet-bar',
    templateUrl: './sheet-bar.component.html',
    styleUrls: ['./sheet-bar.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [SheetTitleComponent, MatIconButton, MatTooltip, MatIcon],
})
export class SheetBarComponent {
    private readonly sheetService = inject(SheetService);
    private readonly layoutService = inject(LayoutService);

    readonly content = this.sheetService.content;

    expand(): void {
        this.layoutService.setLayerDetailViewVisibility(true);
    }

    close(): void {
        this.sheetService.close();
    }
}
