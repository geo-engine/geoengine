import {KeyValuePipe} from '@angular/common';
import {ChangeDetectionStrategy, ChangeDetectorRef, Component, inject, input, output, signal} from '@angular/core';
import {FormArray, FormControl, FormGroup, NonNullableFormBuilder, Validators, FormsModule, ReactiveFormsModule} from '@angular/forms';
import {MatOption} from '@angular/material/autocomplete';
import {MatCheckbox} from '@angular/material/checkbox';
import {MatFormField, MatLabel, MatInput} from '@angular/material/input';
import {MatProgressBar} from '@angular/material/progress-bar';
import {MatSelect} from '@angular/material/select';
import {RasterOperator, Statistics} from '@geoengine/api-client';
import {UUID} from '../../datasets/dataset.model';
import {VegaChartData} from '../../plots/plot.model';
import {PlotsService} from '../../plots/plots.service';
import {StatisticsRow, statisticsFromPlotData} from '../../plots/statistics';
import {ProcessingGraphsService} from '../../processing-graphs/processing-graphs.service';
import {SymbologyQueryParams} from '../../symbology/symbology.model';
import {OperatorWrapping, WrappedProcessingGraphId} from '../../util/operator-wrapping';
import {RgbaArrayCssGradientPipe} from '../../util/pipes/color-gradients.pipe';
import {Color, RgbaTuple} from '../color';
import {ColorBreakpoint} from '../color-breakpoint.model';
import {ALL_COLORMAPS} from '../colormaps/colormaps';

interface PercentileBreakpointSelectorForm {
    numPercentiles: FormControl<number>;
    percentiles: FormArray<FormControl<number>>;
    colorMap: FormControl<Array<RgbaTuple>>;
    colorMapReverseColors: FormControl<boolean>;
}

/**
 * The ColormapColorizerComponent is a dialog to generate ColorizerData from colormaps.
 */
@Component({
    selector: 'geoengine-percentile-breakpoint-selector',
    templateUrl: 'percentile-breakpoint-selector.component.html',
    styleUrls: ['percentile-breakpoint-selector.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        FormsModule,
        ReactiveFormsModule,
        MatFormField,
        MatLabel,
        MatInput,
        MatSelect,
        MatOption,
        MatCheckbox,
        MatProgressBar,
        KeyValuePipe,
        RgbaArrayCssGradientPipe,
    ],
})
export class PercentileBreakpointSelectorComponent {
    protected readonly changeDetectorRef = inject(ChangeDetectorRef);
    protected readonly formBuilder = inject(NonNullableFormBuilder);
    protected readonly processingGraphsService = inject(ProcessingGraphsService);
    protected readonly plotsService = inject(PlotsService);

    readonly band = input.required<string>();

    readonly workflowId = input.required<UUID>();

    readonly queryParams = input.required<SymbologyQueryParams>();

    /**
     * Emmits colorizer breakpoint arrays
     */
    readonly breakpointsChange = output<Array<ColorBreakpoint>>();

    /**
     * Informs parent to enable "Apply Changes" button
     */
    readonly changesToForm = output<void>();

    readonly colorMaps = ALL_COLORMAPS;

    readonly MAX_PERCENTILES = 8;

    /**
     * The form control used in the template.
     */
    form: FormGroup<PercentileBreakpointSelectorForm>;

    /**
     * The local (work-in-progress) Colorizer.
     */
    breakpoints?: Array<ColorBreakpoint>;

    readonly isLoadingStatistics = signal(false);

    constructor() {
        const formBuilder = this.formBuilder;

        const initialColorMapName = Object.keys(this.colorMaps)[0];

        this.form = formBuilder.group({
            numPercentiles: formBuilder.control(3, [Validators.required, Validators.min(2), Validators.max(this.MAX_PERCENTILES + 2)]),
            percentiles: this.formBuilder.array(
                [0.5].map((p) => this.formBuilder.control(p, [Validators.required])),
                [Validators.maxLength(this.MAX_PERCENTILES)],
            ),
            colorMap: formBuilder.control(this.colorMaps[initialColorMapName], [Validators.required]),
            colorMapReverseColors: formBuilder.control(false),
        });
    }

    /**
     * Clears the local colorizer data.
     */
    removeColorizerData(): void {
        this.breakpoints = undefined;
    }

    /**
     * Apply changes to color table to the colorizer data.
     */
    applyChanges(): void {
        if (!this.breakpoints) {
            return;
        }

        this.breakpointsChange.emit(this.breakpoints);
    }

    async createColorTable(): Promise<void> {
        if (this.form.invalid) {
            return;
        }

        await this.updateColorizerData();
        this.applyChanges();
    }

    get percentiles(): FormArray<FormControl<number>> {
        return this.form.controls.percentiles;
    }

    setNumPercentiles(num: number): void {
        if (num < 2 || num > this.MAX_PERCENTILES + 2) {
            return;
        }

        const percentiles = num - 1;

        this.percentiles.clear();

        for (let i = 1; i < percentiles; i++) {
            this.percentiles.push(this.formBuilder.control(i / percentiles, [Validators.required]));
        }
    }

    public static createBreakpoints(
        colorMap: Array<RgbaTuple>,
        colorMapReverseColors: boolean,
        percentiles: number[],
    ): Array<ColorBreakpoint> {
        const breakpoints = new Array<ColorBreakpoint>();

        for (let i = 0; i < percentiles.length; i++) {
            const value = percentiles[i];

            const frac = i / percentiles.length;

            const colorMapPos = frac * (colorMap.length - 1);
            let colorMapIndex = Math.floor(colorMapPos);
            const colorMapPosRemainder = colorMapPos - colorMapIndex;
            let nextMapIndex = Math.min(colorMapIndex + 1, colorMap.length - 1);

            if (colorMapReverseColors) {
                colorMapIndex = colorMap.length - colorMapIndex - 1;
                nextMapIndex = Math.max(0, colorMapIndex - 1);
            }

            // we use the colorMapPosRemainder to interpolate between the two colors
            //if the remainder is 0, we can just use the colorMapIndex and return the color
            if (colorMapPosRemainder < Number.EPSILON) {
                breakpoints.push(new ColorBreakpoint(value, Color.fromRgbaLike(colorMap[colorMapIndex])));
                continue;
            }

            //otherwise we need to interpolate between the two colors
            const color = Color.fromRgbaLike(colorMap[colorMapIndex]);
            const nextColor = Color.fromRgbaLike(colorMap[nextMapIndex]);

            const r = color.r + colorMapPosRemainder * (nextColor.r - color.r);
            const g = color.g + colorMapPosRemainder * (nextColor.g - color.g);
            const b = color.b + colorMapPosRemainder * (nextColor.b - color.b);
            const a = color.a + colorMapPosRemainder * (nextColor.a - color.a);

            const realColor = Color.fromRgbaLike([Math.trunc(r), Math.trunc(g), Math.trunc(b), Math.trunc(a)]);

            breakpoints.push(new ColorBreakpoint(value, realColor));
        }

        return breakpoints;
    }

    async updateColorizerData(): Promise<void> {
        if (!this.form.valid) {
            this.breakpoints = undefined;
            return;
        }

        this.breakpoints = await this.createBreakpoints();

        this.changeDetectorRef.markForCheck();
    }

    protected async createBreakpoints(): Promise<Array<ColorBreakpoint>> {
        const {colorMap, colorMapReverseColors, percentiles} = this.form.getRawValue();

        const statisticsWorkflow = await this.createStatisticsWorkflow(percentiles);
        let statistics: StatisticsRow;
        try {
            statistics = await this.createStatistics(statisticsWorkflow.id, this.queryParams());
        } catch (error) {
            // the user knows only the processing graph of the raster, not the `Statistics` on top of it
            throw await statisticsWorkflow.wrapping.unwrapError(error);
        }

        // add min and max to percentiles
        const values = [statistics.min, ...statistics.percentiles.map((p) => p.value), statistics.max];
        const percentileValues = values.filter((value): value is number => value !== null);
        if (percentileValues.length !== values.length) {
            throw new Error('The statistics contain no valid values.');
        }

        percentileValues.sort((a, b) => a - b);

        return PercentileBreakpointSelectorComponent.createBreakpoints(colorMap, colorMapReverseColors, percentileValues);
    }

    private async createStatistics(histogramWorkflowId: UUID, queryParams: SymbologyQueryParams): Promise<StatisticsRow> {
        this.isLoadingStatistics.set(true);
        try {
            const plotData = await this.plotsService.getPlot(
                histogramWorkflowId,
                queryParams.bbox,
                queryParams.time,
                queryParams.resolution,
                queryParams.spatialReference,
            );
            const statistics = statisticsFromPlotData(plotData.data as VegaChartData).get(this.band());
            if (!statistics) {
                throw new Error('Band not found in statistics');
            }
            return statistics;
        } finally {
            this.isLoadingStatistics.set(false);
        }
    }

    protected async createStatisticsWorkflow(percentiles: number[]): Promise<WrappedProcessingGraphId> {
        const workflow = await this.processingGraphsService.getProcessingGraph(this.workflowId());
        if (workflow.type !== 'Raster') {
            throw new Error('Expected a raster processing graph for percentile statistics.');
        }

        const sourceOperator: RasterOperator = workflow.operator;
        const operator: Statistics = {
            type: 'Statistics',
            params: {
                attributes: {type: 'names', values: [this.band()]},
                percentiles,
            },
            sources: {
                source: sourceOperator,
            },
        };

        const id = await this.processingGraphsService.registerProcessingGraph({type: 'Plot', operator});
        return {id, wrapping: OperatorWrapping.NONE.wrappedIn(operator)};
    }
}
