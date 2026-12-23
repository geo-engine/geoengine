import {ChangeDetectionStrategy, Component, input} from '@angular/core';
import {MatIcon} from '@angular/material/icon';

/**
 * A result in the search of the top bar: an icon, the name with a description below and the kind of result on the right.
 * The icon is either an image (`iconUrl`) or a Material icon (`icon`).
 */
@Component({
    selector: 'geoengine-search-result',
    template: `
        @if (iconUrl(); as url) {
            <img [src]="url" alt="" />
        } @else {
            <mat-icon aria-hidden="true">{{ icon() }}</mat-icon>
        }
        <span class="text">
            <span class="name">{{ name() }}</span>
            <span class="description">{{ description() }}</span>
        </span>
        <span class="group">{{ group() }}</span>
    `,
    styles: `
        :host {
            display: flex;
            align-items: center;
            gap: 0.75rem;
            min-width: 0;
        }

        img,
        mat-icon {
            flex: none;
            width: 24px;
            height: 24px;
            border-radius: 50%;
        }

        /* stronger than the margin that options of Angular Material give their icons, so that all names line up */
        :host mat-icon {
            margin: 0;
            color: var(--mat-sys-on-surface-variant);
        }

        .text {
            flex: 1;
            display: flex;
            flex-direction: column;
            min-width: 0;
        }

        .name {
            font: var(--mat-sys-body-medium);
            color: var(--mat-sys-on-surface);
        }

        .description {
            overflow: hidden;
            text-overflow: ellipsis;
            white-space: nowrap;
            font: var(--mat-sys-body-small);
            color: var(--mat-sys-on-surface-variant);
        }

        .group {
            flex: none;
            margin-left: auto;
            font: var(--mat-sys-label-small);
            color: var(--mat-sys-on-surface-variant);
        }
    `,
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [MatIcon],
})
export class SearchResultComponent {
    readonly name = input.required<string>();
    readonly description = input('');
    /** The kind of result, e.g. the group of an operator */
    readonly group = input('');
    /** The name of a Material icon, if there is no `iconUrl` */
    readonly icon = input('');
    readonly iconUrl = input<string>();
}
