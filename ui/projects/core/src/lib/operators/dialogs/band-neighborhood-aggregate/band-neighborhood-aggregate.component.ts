import {ChangeDetectionStrategy, Component, inject, signal, viewChild} from '@angular/core';
import {form, FormField, FormRoot, hidden, min, required, validate} from '@angular/forms/signals';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatButtonToggleGroup, MatButtonToggle} from '@angular/material/button-toggle';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatLabel, MatInput, MatError, MatHint} from '@angular/material/input';
import {BandNeighborhoodAggregateMethod} from '@geoengine/api-client';
import {
    errorToText,
    GeoEngineError,
    geoengineValidators,
    RasterLayer,
    RasterSymbology,
    ResultTypes,
    SingleBandRasterColorizer,
} from '@geoengine/common';
import {SymbologyCreatorComponent} from '../../../layers/symbology/symbology-creator/symbology-creator.component';
import {PanelHeaderComponent} from '../../../panel/panel-header/panel-header.component';
import {ProjectService} from '../../../project/project.service';
import {LayerSelectionComponent} from '../helpers/layer-selection/layer-selection.component';
import {OperatorDialogContainerComponent} from '../helpers/operator-dialog-container/operator-dialog-container.component';
import {OperatorOutputNameComponent} from '../helpers/operator-output-name/operator-output-name.component';

type NeighborhoodAggregate = BandNeighborhoodAggregateMethod['type'];

interface BandNeighborhoodAggregateModel {
    // TODO: check that the input has at least 2 bands
    rasterLayer: RasterLayer | null;
    neighborhoodAggregate: NeighborhoodAggregate;
    /** for `average` */
    windowSize: number | null;
    /** for `firstDerivative` */
    bandDistance: number | null;
    name: string;
}

@Component({
    selector: 'geoengine-band-neighborhood-aggregate',
    templateUrl: './band-neighborhood-aggregate.component.html',
    styleUrls: ['./band-neighborhood-aggregate.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        PanelHeaderComponent,
        FormRoot,
        FormField,
        OperatorDialogContainerComponent,
        MatIconButton,
        MatIcon,
        LayerSelectionComponent,
        MatButtonToggleGroup,
        MatButtonToggle,
        MatFormField,
        MatLabel,
        MatInput,
        MatError,
        OperatorOutputNameComponent,
        MatHint,
        SymbologyCreatorComponent,
        MatButton,
    ],
})
export class BandNeighborhoodAggregateComponent {
    private readonly projectService = inject(ProjectService);

    readonly RASTER_TYPE = [ResultTypes.RASTER];

    readonly lastError = signal<string | undefined>(undefined);

    readonly model = signal<BandNeighborhoodAggregateModel>({
        rasterLayer: null,
        neighborhoodAggregate: 'average',
        windowSize: 3,
        bandDistance: 1,
        name: 'Neighborhood Aggregate',
    });
    readonly form = form(
        this.model,
        (path) => {
            required(path.rasterLayer);
            required(path.neighborhoodAggregate);

            hidden(path.windowSize, (ctx) => ctx.valueOf(path.neighborhoodAggregate) !== 'average');
            required(path.windowSize, {message: 'The window size is required.'});
            min(path.windowSize, 3, {message: 'Window size must be at least 3.'});
            validate(path.windowSize, ({value}) => {
                const windowSize = value();
                return windowSize === null || windowSize % 2 !== 0 ? null : {kind: 'notOdd', message: 'Window size must be odd.'};
            });

            hidden(path.bandDistance, (ctx) => ctx.valueOf(path.neighborhoodAggregate) !== 'firstDerivative');
            required(path.bandDistance);
            geoengineValidators.largerThan2(path.bandDistance, 0);

            required(path.name);
            geoengineValidators.notOnlyWhitespace2(path.name);
        },
        {submission: {action: async (): Promise<void> => this.add()}},
    );

    readonly symbologyCreator = viewChild.required(SymbologyCreatorComponent);

    async add(): Promise<void> {
        const {rasterLayer, name} = this.model();
        const aggregate = this.aggregate();
        if (!rasterLayer || !aggregate) {
            return; // checked by form validator
        }

        try {
            const inputWorkflow = await this.projectService.getProcessingGraph(rasterLayer.workflowId);
            if (inputWorkflow.type !== 'Raster') {
                throw new Error('Expected a raster processing graph for band neighborhood aggregate.');
            }

            const workflowId = await this.projectService.registerProcessingGraph({
                type: 'Raster',
                operator: {
                    type: 'BandNeighborhoodAggregate',
                    params: {aggregate},
                    sources: {raster: inputWorkflow.operator},
                },
            });

            const symbology = await this.symbologyCreator().symbologyForRasterLayer(workflowId, rasterLayer);
            if (!(symbology.rasterColorizer instanceof SingleBandRasterColorizer)) {
                throw new GeoEngineError('SymbologyError', 'The input Symbology must be a single band colorizer.');
            }
            const outSymbology = new RasterSymbology(symbology.opacity, symbology.rasterColorizer.replaceBand(0));

            await this.projectService.addLayer(
                new RasterLayer({processingGraphId: workflowId, name, symbology: outSymbology, isLegendVisible: false, isVisible: true}),
            );
            this.lastError.set(undefined);
        } catch (error) {
            this.lastError.set(await errorToText(error, 'Could not add the layer'));
        }
    }

    private aggregate(): BandNeighborhoodAggregateMethod | undefined {
        const {neighborhoodAggregate, windowSize, bandDistance} = this.model();
        switch (neighborhoodAggregate) {
            case 'average':
                return windowSize === null ? undefined : {type: 'average', windowSize};
            case 'firstDerivative':
                return bandDistance === null
                    ? undefined
                    : {type: 'firstDerivative', bandDistance: {type: 'equallySpaced', distance: bandDistance}};
        }
    }
}
