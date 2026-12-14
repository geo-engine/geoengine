import {
    Component,
    ChangeDetectionStrategy,
    DestroyRef,
    ElementRef,
    inject,
    input,
    output,
    viewChild,
    signal,
    effect,
    untracked,
} from '@angular/core';
import {LoggerInterface, SignalListenerHandler, View, Warn, logger} from 'vega';
import {Spec as VgSpec} from 'vega';
import vegaEmbed from 'vega-embed';
import {TopLevelSpec as VlSpec} from 'vega-lite';
import {CommonConfig} from '../../config.service';
import {NotificationService} from '../../notification.service';
import {GeoEngineError} from '../../util/errors';
import {VegaChartData} from '../plot.model';

/**
 * The maximum length of axis labels in pixels for a chart of the given `height`.
 * Long labels are truncated, so that they leave space for the data on small charts.
 * It is capped at Vega-Lite's default of 200 pixels.
 */
export const axisLabelLimit = (height: number): number => Math.min(200, height * 0.5);

/**
 * Whether a warning of Vega is noise: Vega-Lite drops fitting a chart to its container in a dimension that the rows
 * of the chart give, e.g. the height of a table, and warns about it, although the chart looks as intended.
 */
export const isIgnoredVegaWarning = (message: unknown): boolean => typeof message === 'string' && message.startsWith('Dropping "fit');

/** The logger of Vega, without the warnings of {@link isIgnoredVegaWarning} */
const chartLogger = (): LoggerInterface => {
    const vegaLogger = logger(Warn);
    const warn = vegaLogger.warn.bind(vegaLogger);
    vegaLogger.warn = (...args: ReadonlyArray<unknown>): LoggerInterface => (isIgnoredVegaWarning(args[0]) ? vegaLogger : warn(...args));
    return vegaLogger;
};

interface VegaHandle {
    view: View;
    spec: VlSpec | VgSpec;
    vgSpec: VgSpec;
    finalize: () => void;
}

@Component({
    selector: 'geoengine-vega-viewer',
    template: '<div #chart></div>',
    styleUrls: ['./vega-viewer.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
})
export class VegaViewerComponent {
    protected element = inject<ElementRef<HTMLElement>>(ElementRef);
    protected readonly config = inject(CommonConfig);
    private readonly notificationService = inject(NotificationService);

    readonly chartData = input<VegaChartData>();

    readonly width = input<number>();

    readonly height = input<number>();

    readonly interactionChange = output<Record<string, unknown>>();

    protected readonly chartContainer = viewChild.required<ElementRef<HTMLDivElement>>('chart');

    protected readonly vegaHandle = signal<VegaHandle | undefined>(undefined);

    /**
     * Counts the renderings. Embedding a chart is asynchronous, so a rendering can finish after a newer one started,
     * e.g., when the chart data or the size change while the chart is still being embedded.
     * Only the latest rendering may show its chart, the older ones are dropped.
     */
    private renderings = 0;

    /**
     * Whether the component is destroyed. A rendering that finishes afterwards must finalize its chart itself,
     * since the cleanup on destroy happened before the chart existed.
     */
    private destroyed = false;

    constructor() {
        inject(DestroyRef).onDestroy(() => {
            this.destroyed = true;
            this.vegaHandle()?.finalize();
        });

        effect(() => {
            this.chartData();
            this.width();
            this.height();
            this.chartContainer();

            untracked(() => {
                this.clearContents();
                void this.displayPlot();
            });
        });

        effect((onCleanup) => {
            const vegaHandle = this.vegaHandle();
            const chartDataValue = this.chartData();

            if (!vegaHandle || !chartDataValue) {
                return;
            }

            const selectionName = chartDataValue.metadata?.selectionName;
            if (!selectionName) return;

            const listener: SignalListenerHandler = (_name, value) => {
                this.interactionChange.emit(value as /* fingers crossed */ Record<string, unknown>);
            };
            vegaHandle.view.addSignalListener(selectionName, listener);
            onCleanup(() => vegaHandle.view.removeSignalListener(selectionName, listener));
        });
    }

    private async displayPlot(): Promise<void> {
        const chartData = this.chartData();
        if (!chartData) return;

        const div = this.chartContainer().nativeElement;
        const rendering = ++this.renderings;

        // vega-embed turns `div` into an `inline-block` that collapses to zero width when emptied for a re-render
        const width = this.width() ?? (div.clientWidth || this.element.nativeElement.clientWidth);
        const height = this.height() ?? width / 2;

        // the font of the app, which it has loaded already, instead of Vega's default Arial
        const font = getComputedStyle(this.element.nativeElement).fontFamily;

        // copy the spec, so that embedding it cannot alter the input
        const spec = structuredClone(chartData.vegaSpec);

        let result: VegaHandle;
        try {
            result = await vegaEmbed(div, spec, {
                actions: false,
                logger: chartLogger(),
                theme: this.config.PLOTS.THEME,
                renderer: 'svg',
                config: {
                    font,
                    autosize: {
                        type: 'fit',
                        contains: 'padding',
                    },
                    axis: {
                        labelLimit: axisLabelLimit(height),
                    },
                },
                // This is required, since width and height are ignored for vega-lite specs see https://github.com/vega/vega-embed Options -> Width
                patch: (s: VgSpec) => {
                    s.width = width;
                    s.height = height;
                    // Vega-Lite paints a white background, but the chart sits on the surface it is embedded in
                    s.background = 'transparent';
                    return s;
                },
                width,
                height,
            });
        } catch (error) {
            this.notificationService.error(await GeoEngineError.toText(error, 'Could not display the chart'));
            return;
        }

        if (this.destroyed || rendering !== this.renderings) {
            result.finalize();
            return;
        }
        this.vegaHandle.set(result);
    }

    private clearContents(): void {
        const div = this.chartContainer().nativeElement;
        const vegaHandle = this.vegaHandle();

        if (vegaHandle) {
            vegaHandle.finalize();
            this.vegaHandle.set(undefined);
        }

        while (div.firstChild) {
            div.firstChild.remove();
        }
    }
}
