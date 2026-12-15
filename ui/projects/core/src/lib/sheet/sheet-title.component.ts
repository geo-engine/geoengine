import {ChangeDetectionStrategy, Component, input} from '@angular/core';
import {SheetContent} from './sheet.service';

/**
 * The name and the subtitle of the content of the sheet, in the expanded sheet and in its collapsed bar
 */
@Component({
    selector: 'geoengine-sheet-title',
    template: `
        <span class="name">{{ content().name() }}</span>
        @if (content().subtitle(); as subtitle) {
            <span class="subtitle">{{ subtitle }}</span>
        }
    `,
    styles: `
        :host {
            display: flex;
            align-items: center;
            gap: 0.75rem;
            min-width: 0;
        }

        .name {
            min-width: 0;
            overflow: hidden;
            text-overflow: ellipsis;
            white-space: nowrap;
            font: var(--mat-sys-title-small);
        }

        .subtitle {
            flex: none;
            font: var(--mat-sys-body-medium);
            color: var(--mat-sys-on-surface-variant);
        }
    `,
    changeDetection: ChangeDetectionStrategy.OnPush,
})
export class SheetTitleComponent {
    readonly content = input.required<SheetContent>();
}
