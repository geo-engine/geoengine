import {ChangeDetectionStrategy, Component, computed, input, output} from '@angular/core';
import {MatIconButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatTooltip, TooltipPosition} from '@angular/material/tooltip';

@Component({
    selector: 'geoengine-zoom-handles',
    templateUrl: './zoom-handles.component.html',
    styleUrls: ['./zoom-handles.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [MatIconButton, MatTooltip, MatIcon],
})
export class ZoomHandlesComponent {
    /** A row, e.g., in a toolbar, or a column of buttons, e.g., in a group on the map. Projected buttons follow the zoom buttons. */
    readonly orientation = input<'horizontal' | 'vertical'>('horizontal');

    readonly tooltipPosition = computed<TooltipPosition>(() => (this.orientation() === 'vertical' ? 'before' : 'below'));

    readonly zoomIn = output<void>();

    readonly zoomOut = output<void>();
}
