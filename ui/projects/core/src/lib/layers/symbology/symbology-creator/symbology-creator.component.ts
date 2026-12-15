import {ChangeDetectionStrategy, Component, computed, effect, inject, input, signal, untracked} from '@angular/core';
import {form, FormField, hidden, required, validate} from '@angular/forms/signals';
import {MatOption} from '@angular/material/autocomplete';
import {MatFormField, MatLabel, MatHint, MatInput} from '@angular/material/input';
import {MatSelect} from '@angular/material/select';
import {Statistics, WrappedPlotOutput} from '@geoengine/api-client';
import {
    Colorizer,
    ColorMapSelectorComponent,
    LinearGradient,
    OperatorWrapping,
    PlotsService,
    ALL_COLORMAPS,
    RasterLayer,
    RasterResultDescriptor,
    RasterSymbology,
    SingleBandRasterColorizer,
    SpatialReference,
    statisticsFromPlotData,
    TRANSPARENT,
    VegaChartData,
    FxFlexDirective,
    UUID,
} from '@geoengine/common';
import {ProjectService} from '../../../project/project.service';

export enum SymbologyCreationType {
    AS_INPUT = 'AS_INPUT',
    COMPUTE_LINEAR_GRADIENT = 'COMPUTE_LINEAR_GRADIENT',
    LINEAR_GRADIENT_FROM_MIN_MAX = 'LINEAR_GRADIENT_FROM_MIN_MAX',
}

interface SymbologyCreatorModel {
    type: SymbologyCreationType;
    min: number | null;
    max: number | null;
}

/**
 * Lets the user choose how an operator dialog creates the symbology of its new raster layer.
 *
 * The dialog calls `symbologyForRasterLayer` when it adds the layer and checks `invalid` before.
 */
@Component({
    selector: 'geoengine-symbology-creator',
    templateUrl: './symbology-creator.component.html',
    styleUrls: ['./symbology-creator.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [MatFormField, MatLabel, MatSelect, FormField, MatOption, MatHint, FxFlexDirective, MatInput],
})
export class SymbologyCreatorComponent {
    protected readonly projectService = inject(ProjectService);
    protected readonly plotsService = inject(PlotsService);

    readonly AS_INPUT = SymbologyCreationType.AS_INPUT;
    readonly COMPUTE_LINEAR_GRADIENT = SymbologyCreationType.COMPUTE_LINEAR_GRADIENT;
    readonly LINEAR_GRADIENT_FROM_MIN_MAX = SymbologyCreationType.LINEAR_GRADIENT_FROM_MIN_MAX;

    readonly enableCopyInputSymbology = input(true);
    readonly colorMapName = input('viridis');
    readonly opacity = input(1.0);

    readonly model = signal<SymbologyCreatorModel>({type: SymbologyCreationType.AS_INPUT, min: 0, max: 255});
    readonly form = form(this.model, (path) => {
        required(path.type);
        hidden(path.min, (ctx) => ctx.valueOf(path.type) !== SymbologyCreationType.LINEAR_GRADIENT_FROM_MIN_MAX);
        hidden(path.max, (ctx) => ctx.valueOf(path.type) !== SymbologyCreationType.LINEAR_GRADIENT_FROM_MIN_MAX);
        required(path.min, {message: 'Specify a minimum and a maximum.'});
        required(path.max, {message: 'Specify a minimum and a maximum.'});
        validate(path.max, (ctx) => {
            const min = ctx.valueOf(path.min);
            const max = ctx.value();
            if (min !== null && max !== null && max <= min) {
                return {kind: 'maxNotGreater', message: 'The maximum must be greater than the minimum.'};
            }
            return null;
        });
    });

    /** Whether the choice cannot create a symbology */
    readonly invalid = computed(() => this.form().invalid());

    private readonly colorMap = computed(() => {
        const colorMapName = this.colorMapName().toUpperCase();
        if (!(colorMapName in ALL_COLORMAPS)) {
            throw new Error('Unsupported color map name ' + this.colorMapName());
        }
        return ALL_COLORMAPS[colorMapName];
    });

    constructor() {
        // without an input symbology, the gradient is computed
        effect(() => {
            if (!this.enableCopyInputSymbology()) {
                untracked(() =>
                    this.form
                        .type()
                        .value.update((type) =>
                            type === SymbologyCreationType.AS_INPUT ? SymbologyCreationType.COMPUTE_LINEAR_GRADIENT : type,
                        ),
                );
            }
        });
    }

    async symbologyForRasterLayer(workflowId: UUID, inputLayer?: RasterLayer): Promise<RasterSymbology> {
        const {type, min, max} = this.model();
        const opacity = this.opacity();
        if (opacity < 0 || opacity > 1) {
            throw new Error('The opacity needs to be in [0, 1]');
        }

        switch (type) {
            case SymbologyCreationType.AS_INPUT: {
                if (inputLayer) {
                    return inputLayer.symbology;
                } else throw new Error('Input raster layer parameter is missing');
            }
            case SymbologyCreationType.COMPUTE_LINEAR_GRADIENT: {
                return await this.computeSymbologyForRasterLayer(workflowId);
            }
            case SymbologyCreationType.LINEAR_GRADIENT_FROM_MIN_MAX: {
                if (min === null || max === null) {
                    throw new Error('Specify a minimum and a maximum.');
                }
                return new RasterSymbology(opacity, new SingleBandRasterColorizer(0, this.colorizerForMinMax(min, max)));
            }
        }
    }

    protected async computeSymbologyForRasterLayer(workflowId: UUID): Promise<RasterSymbology> {
        const time = this.projectService.time();
        if (!time) {
            throw new Error('The project has no time for the statistics of the symbology.');
        }

        const [resultDescriptor, processingGraph] = await Promise.all([
            this.projectService.getProcessingGraphMetaData(workflowId),
            this.projectService.getProcessingGraph(workflowId),
        ]);
        if (resultDescriptor.type !== 'raster' || processingGraph.type !== 'Raster') {
            throw new Error('Expected a raster processing graph for symbology statistics.');
        }

        // the symbology colorizes the first band
        const bandName = resultDescriptor.bands[0].name;

        const statistics: Statistics = {
            type: 'Statistics',
            params: {
                attributes: {type: 'names', values: [bandName]},
            },
            sources: {
                source: processingGraph.operator,
            },
        };
        const wrapping = OperatorWrapping.NONE.wrappedIn(statistics);

        // if we don't know the bbox of the dataset, we use the projection's whole bbox for guessing the symbology
        // TODO: better use the screen extent?
        const bbox = RasterResultDescriptor.fromDict(resultDescriptor).spatialGrid.bbox();

        // for sampling, we choose a reasonable resolution, so that the backend reads coarser overviews
        const NUM_PIXELS = 1024;
        const spatialResolution = {
            x: (bbox.upperRightCoordinate.x - bbox.lowerLeftCoordinate.x) / NUM_PIXELS,
            y: (bbox.upperRightCoordinate.y - bbox.lowerLeftCoordinate.y) / NUM_PIXELS,
        };

        let plot: WrappedPlotOutput;
        try {
            const statisticsProcessingGraph = await this.projectService.registerProcessingGraph({type: 'Plot', operator: statistics});
            plot = await this.plotsService.getPlot(
                statisticsProcessingGraph,
                bbox,
                time,
                spatialResolution,
                SpatialReference.fromSrsString(resultDescriptor.spatialReference),
            );
        } catch (error) {
            // the user knows only the processing graph of the layer, not the `Statistics` on top of it
            throw await wrapping.unwrapError(error);
        }
        if (plot.plotType !== 'Statistics') {
            throw new Error('Expected `Statistics` plot.');
        }

        const bandStatistics = statisticsFromPlotData(plot.data as VegaChartData).get(bandName);
        if (!bandStatistics) {
            throw new Error(`Band ${bandName} not found in statistics`);
        }

        const {min, max} = bandStatistics;
        if (min === null || min === undefined || max === null || max === undefined) {
            throw new Error('Sample statistics do not have valid min/max values.');
        }

        return new RasterSymbology(this.opacity(), new SingleBandRasterColorizer(0, this.colorizerForMinMax(min, max)));
    }

    private colorizerForMinMax(min: number, max: number): Colorizer {
        const NUMBER_OF_COLOR_STEPS = 16;
        const REVERSE_COLORS = false;

        const breakpoints = ColorMapSelectorComponent.createLinearBreakpoints(this.colorMap(), NUMBER_OF_COLOR_STEPS, REVERSE_COLORS, {
            min,
            max,
        });

        return new LinearGradient(breakpoints, TRANSPARENT, breakpoints[breakpoints.length - 1].color, breakpoints[0].color);
    }
}
