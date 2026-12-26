import {CdkScrollable} from '@angular/cdk/scrolling';
import {JsonPipe} from '@angular/common';
import {ChangeDetectionStrategy, Component, ElementRef, afterNextRender, computed, inject, signal, viewChild} from '@angular/core';
import {MAT_DIALOG_DATA, MatDialogContent} from '@angular/material/dialog';
import {MatProgressBar} from '@angular/material/progress-bar';
import {WrappedPlotOutput} from '@geoengine/api-client';
import {ErrorMessageComponent, Plot, VegaChartData, VegaViewerComponent} from '@geoengine/common';
import {DialogHeaderComponent} from '../../dialogs/dialog-header/dialog-header.component';
import {LayoutService} from '../../layout.service';
import {ProjectService} from '../../project/project.service';

@Component({
    selector: 'geoengine-plot-detail-view',
    templateUrl: './plot-detail-view.component.html',
    styleUrls: ['./plot-detail-view.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [ErrorMessageComponent, DialogHeaderComponent, CdkScrollable, MatDialogContent, MatProgressBar, JsonPipe, VegaViewerComponent],
})
export class PlotDetailViewComponent {
    projectService = inject(ProjectService);
    plot = inject<Plot>(MAT_DIALOG_DATA);

    readonly matDialogContent = viewChild.required<MatDialogContent, ElementRef<HTMLElement>>(MatDialogContent, {read: ElementRef});
    private readonly dialogHeader = viewChild.required<DialogHeaderComponent, ElementRef<HTMLElement>>(DialogHeaderComponent, {
        read: ElementRef,
    });

    // TODO: implement strategy for PNGs

    readonly maxWidth = signal(1);
    readonly maxHeight = signal(1);

    // initially blank pixel
    // imagePlotData$ = new BehaviorSubject('data:image/gif;base64,R0lGODlhAQABAIAAAP///wAAACH5BAEAAAAALAAAAAABAAEAAAICRAEAOw==');

    private readonly plotState = computed(() => this.projectService.plotState(this.plot.id));
    readonly plotData = computed<WrappedPlotOutput | undefined>(() => this.plotState()?.data());

    /** The chart of a Vega plot */
    readonly vegaChartData = computed(() => {
        const plotData = this.plotData();
        return plotData?.outputFormat === 'JsonVega' ? (plotData.data as VegaChartData) : undefined;
    });
    /** Why the plot could not be computed, while there is no data of it */
    readonly plotError = computed(() => this.plotState()?.error());

    constructor() {
        afterNextRender({
            read: () => {
                this.onResize();
                const topToolbarObserver = new ResizeObserver(() => this.onResize());
                topToolbarObserver.observe(this.matDialogContent().nativeElement);
            },
        });
    }

    private onResize(): void {
        this.maxWidth.set(window.innerWidth - 2 * LayoutService.remInPx);
        this.maxHeight.set(window.innerHeight - 2 * LayoutService.remInPx - this.dialogHeader().nativeElement.offsetHeight);
    }
}
