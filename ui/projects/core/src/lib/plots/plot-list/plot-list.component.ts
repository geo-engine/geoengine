import {ChangeDetectionStrategy, Component, ElementRef, effect, inject, input, signal} from '@angular/core';
import {MatButton} from '@angular/material/button';
import {LayoutService} from '../../layout.service';
import {OperatorListComponent} from '../../operators/dialogs/operator-list/operator-list.component';
import {PanelHeaderComponent} from '../../panel/panel-header/panel-header.component';
import {LoadingState} from '../../project/loading-state.model';
import {ProjectService} from '../../project/project.service';
import {PlotListEntryComponent} from '../plot-list-entry/plot-list-entry.component';

/**
 * This component lists all current plots.
 */
@Component({
    selector: 'geoengine-plot-list',
    templateUrl: './plot-list.component.html',
    styleUrls: ['./plot-list.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [PanelHeaderComponent, MatButton, PlotListEntryComponent],
})
export class PlotListComponent {
    readonly projectService = inject(ProjectService);
    private readonly layoutService = inject(LayoutService);
    private readonly elementRef = inject<ElementRef<HTMLElement>>(ElementRef);

    /**
     * If the list is empty, show the following button.
     */
    readonly operatorsListConfig = input({component: OperatorListComponent});

    readonly cardWidth = signal<number | undefined>(undefined);

    readonly defaultLoadingState = LoadingState.LOADING;

    constructor() {
        // measures the width of the cards once, as soon as there is a first one
        const measureCardWidth = effect(() => {
            if (this.projectService.plots().length === 0) {
                return;
            }
            measureCardWidth.destroy();
            setTimeout(() => {
                const cardContent = this.elementRef.nativeElement.querySelector('mat-card-content');
                if (!cardContent) return;
                const width = parseInt(getComputedStyle(cardContent).width, 10);
                this.cardWidth.set(width);
            });
        });
    }

    /**
     * Loads the component in `operatorsListConfig` into the panel
     */
    goToOperatorsTab(): void {
        this.layoutService.setPanel(this.operatorsListConfig());
    }
}
