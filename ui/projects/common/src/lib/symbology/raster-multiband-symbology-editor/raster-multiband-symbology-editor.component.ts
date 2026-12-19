import {TitleCasePipe} from '@angular/common';
import {ChangeDetectionStrategy, Component, computed, effect, inject, input, linkedSignal, output, signal, untracked} from '@angular/core';
import {apply, disabled, form, FormField, max, min, required, schema, validate} from '@angular/forms/signals';
import {MatButton} from '@angular/material/button';
import {MatCard, MatCardHeader, MatCardTitleGroup, MatCardTitle, MatCardSubtitle, MatCardContent} from '@angular/material/card';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatLabel, MatInput, MatError} from '@angular/material/input';
import {MatProgressSpinner} from '@angular/material/progress-spinner';
import {Statistics, WrappedPlotOutput} from '@geoengine/api-client';
import {Color} from '../../colors/color';
import {UUID} from '../../datasets/dataset.model';
import {VegaChartData} from '../../plots/plot.model';
import {PlotsService} from '../../plots/plots.service';
import {statisticsFromPlotData} from '../../plots/statistics';
import {ProcessingGraphsService} from '../../processing-graphs/processing-graphs.service';
import {OperatorWrapping} from '../../util/operator-wrapping';
import {SymbologyQueryParams, MultiBandRasterColorizer} from '../symbology.model';

interface ChannelModel {
    min: number | null;
    max: number | null;
    scale: number | null;
}

interface RgbSettingsModel {
    red: ChannelModel;
    green: ChannelModel;
    blue: ChannelModel;
    noDataColor: Color;
}

const channelSchema = schema<ChannelModel>((path) => {
    required(path.min);
    required(path.max);
    validate(path.max, (ctx) => {
        const minimum = ctx.valueOf(path.min);
        const maximum = ctx.value();
        return minimum !== null && maximum !== null && minimum >= maximum
            ? {kind: 'minOverMax', message: 'The min value must be smaller than the max value.'}
            : null;
    });
    required(path.scale);
    const scaleMessage = 'The scaling factor must be between 0 and 1.';
    min(path.scale, 0, {message: scaleMessage});
    max(path.scale, 1, {message: scaleMessage});
});

function rgbSettings(colorizer: MultiBandRasterColorizer): RgbSettingsModel {
    return {
        red: {min: colorizer.redMin, max: colorizer.redMax, scale: colorizer.redScale},
        green: {min: colorizer.greenMin, max: colorizer.greenMax, scale: colorizer.greenScale},
        blue: {min: colorizer.blueMin, max: colorizer.blueMax, scale: colorizer.blueScale},
        noDataColor: colorizer.noDataColor,
    };
}

type RgbColorName = 'red' | 'green' | 'blue';

/**
 * This dialog allows calculations on (one or more) raster layers.
 */
@Component({
    selector: 'geoengine-raster-multiband-symbology-editor',
    templateUrl: './raster-multiband-symbology-editor.component.html',
    styleUrls: ['./raster-multiband-symbology-editor.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        MatCard,
        MatCardHeader,
        MatCardTitleGroup,
        MatCardTitle,
        MatCardSubtitle,
        MatIcon,
        MatCardContent,
        FormField,
        MatFormField,
        MatLabel,
        MatInput,
        MatError,
        MatProgressSpinner,
        MatButton,
        TitleCasePipe,
    ],
})
export class RasterMultibandSymbologyEditorComponent {
    private readonly processingGraphsService = inject(ProcessingGraphsService);
    private readonly plotsService = inject(PlotsService);

    readonly workflowId = input.required<UUID>();
    readonly queryParams = input<SymbologyQueryParams>();
    readonly band1 = input.required<{
        name: string;
        index: number;
    }>();
    readonly band2 = input.required<{
        name: string;
        index: number;
    }>();
    readonly band3 = input.required<{
        name: string;
        index: number;
    }>();
    readonly colorizer = input.required<MultiBandRasterColorizer>();
    readonly colorizerChange = output<MultiBandRasterColorizer>();

    readonly channels = computed<Array<{color: RgbColorName; label: string}>>(() => {
        const band1 = this.band1();
        const band2 = this.band2();
        const band3 = this.band3();

        return [
            {color: 'red', label: band1.name},
            {color: 'green', label: band2.name},
            {color: 'blue', label: band3.name},
        ];
    });

    readonly isLoadingRasterStats = signal(false);

    readonly model = linkedSignal(() => rgbSettings(this.colorizer()));
    readonly form = form(this.model, (path) => {
        for (const channel of [path.red, path.green, path.blue]) {
            apply(channel, channelSchema);
            disabled(channel, () => this.isLoadingRasterStats());
        }
    });

    constructor() {
        effect(() => {
            const {red, green, blue, noDataColor} = this.model();
            if (this.form().invalid()) return;

            untracked(() => {
                const colorizer = this.colorizer().withParams(
                    red.min ?? 0,
                    red.max ?? 0,
                    red.scale ?? 0,
                    green.min ?? 0,
                    green.max ?? 0,
                    green.scale ?? 0,
                    blue.min ?? 0,
                    blue.max ?? 0,
                    blue.scale ?? 0,
                    noDataColor,
                );

                if (!this.colorizer().equals(colorizer)) {
                    this.colorizerChange.emit(colorizer);
                }
            });
        });
    }

    async calculateRasterStats(): Promise<void> {
        if (this.isLoadingRasterStats()) {
            return; // checked by form validator
        }
        const queryParams = this.queryParams();
        if (!queryParams) {
            return;
        }

        this.isLoadingRasterStats.set(true);
        try {
            const workflow = await this.processingGraphsService.getProcessingGraph(this.workflowId());

            if (workflow.type !== 'Raster') {
                throw new Error('Expected a raster processing graph for multiband statistics.');
            }

            const bands = {red: this.band1(), green: this.band2(), blue: this.band3()};

            const statisticsOperator: Statistics = {
                type: 'Statistics',
                params: {attributes: {type: 'names', values: [...new Set(Object.values(bands).map((band) => band.name))]}},
                sources: {
                    source: workflow.operator,
                },
            };
            const statsWorkflowId = await this.processingGraphsService.registerProcessingGraph({
                type: 'Plot',
                operator: statisticsOperator,
            });

            let plot: WrappedPlotOutput;
            try {
                plot = await this.plotsService.getPlot(
                    statsWorkflowId,
                    queryParams.bbox,
                    queryParams.time,
                    queryParams.resolution,
                    queryParams.spatialReference,
                );
            } catch (error) {
                // the user knows only the processing graph of the raster, not the `Statistics` on top of it
                throw await OperatorWrapping.NONE.wrappedIn(statisticsOperator).unwrapError(error);
            }

            const statistics = statisticsFromPlotData(plot.data as VegaChartData);

            const model = {...this.model()};
            const colors: Array<RgbColorName> = ['red', 'green', 'blue'];
            for (const color of colors) {
                const bandStatistics = statistics.get(bands[color].name);
                if (bandStatistics?.min == null || bandStatistics.max == null) {
                    throw new Error(`Band ${bands[color].name} has no valid min/max values in the statistics`);
                }
                model[color] = {...model[color], min: bandStatistics.min, max: bandStatistics.max};
            }

            // all channels at once, so that only the complete colorizer is emitted
            this.model.set(model);
        } finally {
            this.isLoadingRasterStats.set(false);
        }
    }
}
