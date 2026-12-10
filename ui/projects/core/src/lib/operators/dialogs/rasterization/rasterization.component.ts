import {ChangeDetectionStrategy, Component, inject, signal, viewChild} from '@angular/core';
import {form, FormField, FormRoot, hidden, required, validate} from '@angular/forms/signals';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatLabel, MatInput, MatHint} from '@angular/material/input';
import {MatRadioGroup, MatRadioButton} from '@angular/material/radio';
import {MatTabGroup, MatTab} from '@angular/material/tabs';
import {RasterizationParameters} from '@geoengine/api-client';
import {geoengineValidators, NotificationService, RasterLayer, ResultTypes, VectorLayer, GeoEngineError} from '@geoengine/common';
import {SymbologyCreatorComponent} from '../../../layers/symbology/symbology-creator/symbology-creator.component';
import {PanelHeaderComponent} from '../../../panel/panel-header/panel-header.component';
import {ProjectService} from '../../../project/project.service';
import {LayerSelectionComponent} from '../helpers/layer-selection/layer-selection.component';
import {OperatorDialogContainerComponent} from '../helpers/operator-dialog-container/operator-dialog-container.component';
import {OperatorOutputNameComponent} from '../helpers/operator-output-name/operator-output-name.component';

/** The rasterizations, in the order of their tabs */
const RASTERIZATIONS = ['grid', 'density'] as const;
type Rasterization = (typeof RASTERIZATIONS)[number];

interface RasterizationModel {
    layer: VectorLayer | null;
    rasterization: Rasterization;
    grid: {
        gridSizeMode: 'fixed' | 'relative';
        resX: number | null;
        resY: number | null;
        originX: number | null;
        originY: number | null;
    };
    density: {
        cutoff: number | null;
        stddev: number | null;
    };
    name: string;
}

/**
 * This component allows creating the rasterization operator.
 */
@Component({
    selector: 'geoengine-rasterization',
    templateUrl: './rasterization.component.html',
    styleUrls: ['./rasterization.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        PanelHeaderComponent,
        FormRoot,
        FormField,
        OperatorDialogContainerComponent,
        MatIconButton,
        MatIcon,
        LayerSelectionComponent,
        MatTabGroup,
        MatTab,
        MatRadioGroup,
        MatRadioButton,
        MatFormField,
        MatLabel,
        MatInput,
        MatHint,
        OperatorOutputNameComponent,
        SymbologyCreatorComponent,
        MatButton,
    ],
})
export class RasterizationComponent {
    private readonly projectService = inject(ProjectService);
    private readonly notificationService = inject(NotificationService);

    readonly inputTypes = [ResultTypes.POINTS];
    readonly rasterizations = RASTERIZATIONS;

    readonly symbologyCreator = viewChild.required(SymbologyCreatorComponent);

    readonly model = signal<RasterizationModel>({
        layer: null,
        rasterization: 'grid',
        grid: {gridSizeMode: 'fixed', resX: 10.0, resY: 10.0, originX: 0.0, originY: 0.0},
        density: {cutoff: 0.01, stddev: 1.0},
        name: 'Rasterized',
    });
    readonly form = form(
        this.model,
        (path) => {
            required(path.layer);

            hidden(path.grid, (ctx) => ctx.valueOf(path.rasterization) !== 'grid');
            required(path.grid.resX);
            geoengineValidators.largerThan2(path.grid.resX, 0);
            required(path.grid.resY);
            geoengineValidators.largerThan2(path.grid.resY, 0);
            required(path.grid.originX);
            required(path.grid.originY);

            hidden(path.density, (ctx) => ctx.valueOf(path.rasterization) !== 'density');
            required(path.density.cutoff);
            validate(path.density.cutoff, ({value}) => {
                const cutoff = value();
                return cutoff !== null && (cutoff < 0 || cutoff >= 1) ? {kind: 'valueNotInRange'} : null;
            });
            required(path.density.stddev);
            geoengineValidators.largerThan2(path.density.stddev, 0);

            required(path.name);
            geoengineValidators.notOnlyWhitespace2(path.name);
        },
        {submission: {action: async (): Promise<void> => this.add()}},
    );

    selectRasterization(index: number): void {
        this.form.rasterization().value.set(RASTERIZATIONS[index]);
    }

    async add(): Promise<void> {
        const {layer, name} = this.model();
        if (!layer) {
            return;
        }

        try {
            const [points] = await this.projectService.getAutomaticallyProjectedOperatorsFromLayers([layer]);
            if (points.type !== 'Vector') {
                throw new Error('Expected a vector processing graph for rasterization.');
            }

            const workflowId = await this.projectService.registerProcessingGraph({
                type: 'Raster',
                operator: {
                    type: 'Rasterization',
                    params: this.rasterizationParams(),
                    sources: {vector: points.operator},
                },
            });
            const symbology = await this.symbologyCreator().symbologyForRasterLayer(workflowId);
            await this.projectService.addLayer(
                new RasterLayer({processingGraphId: workflowId, name, symbology, isLegendVisible: false, isVisible: true}),
            );
        } catch (error) {
            this.notificationService.error(await GeoEngineError.toText(error, 'Could not add the layer'));
        }
    }

    private rasterizationParams(): RasterizationParameters {
        const {rasterization, grid, density} = this.model();
        switch (rasterization) {
            case 'grid':
                return {
                    spatialResolution: {x: grid.resX ?? 10, y: grid.resY ?? 10},
                    originCoordinate: {x: grid.originX ?? 0, y: grid.originY ?? 0},
                };
            case 'density':
                return {
                    spatialResolution: {x: 10, y: 10},
                    originCoordinate: {x: 0, y: 0},
                    densityParams: {cutoff: density.cutoff ?? 0.01, stddev: density.stddev ?? 1},
                };
        }
    }
}
