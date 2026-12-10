import {Component, ChangeDetectionStrategy, inject, signal} from '@angular/core';
import {form, FormField, FormRoot, required} from '@angular/forms/signals';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatHint} from '@angular/material/input';
import {
    ClusteredPointSymbology,
    NotificationService,
    PointSymbology,
    RandomColorService,
    ResultTypes,
    VectorLayer,
    colorToDict,
    geoengineValidators,
    FxLayoutDirective,
    GeoEngineError,
} from '@geoengine/common';
import {PanelHeaderComponent} from '../../../panel/panel-header/panel-header.component';
import {ProjectService} from '../../../project/project.service';
import {LayerSelectionComponent} from '../helpers/layer-selection/layer-selection.component';
import {OperatorDialogContainerComponent} from '../helpers/operator-dialog-container/operator-dialog-container.component';
import {OperatorOutputNameComponent} from '../helpers/operator-output-name/operator-output-name.component';

interface PointInPolygonFilterModel {
    pointLayer: VectorLayer | null;
    polygonLayer: VectorLayer | null;
    name: string;
}

/**
 * This component allows creating the point in polygon filter operator.
 */
@Component({
    selector: 'geoengine-point-in-polygon-filter',
    templateUrl: './point-in-polygon-filter.component.html',
    styleUrls: ['./point-in-polygon-filter.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        PanelHeaderComponent,
        FormRoot,
        FormField,
        FxLayoutDirective,
        OperatorDialogContainerComponent,
        MatIconButton,
        MatIcon,
        LayerSelectionComponent,
        OperatorOutputNameComponent,
        MatHint,
        MatButton,
    ],
})
export class PointInPolygonFilterOperatorComponent {
    private readonly randomColorService = inject(RandomColorService);
    private readonly projectService = inject(ProjectService);
    private readonly notificationService = inject(NotificationService);

    readonly ResultTypes = ResultTypes;

    readonly model = signal<PointInPolygonFilterModel>({pointLayer: null, polygonLayer: null, name: 'Filtered Values'});
    readonly form = form(
        this.model,
        (path) => {
            required(path.pointLayer);
            required(path.polygonLayer);
            required(path.name);
            geoengineValidators.notOnlyWhitespace2(path.name);
        },
        {submission: {action: async (): Promise<void> => this.add()}},
    );

    async add(): Promise<void> {
        const {pointLayer, polygonLayer, name} = this.model();
        if (!pointLayer || !polygonLayer) {
            return;
        }

        try {
            const [points, polygons] = await this.projectService.getAutomaticallyProjectedOperatorsFromLayers([pointLayer, polygonLayer]);
            if (points.type !== 'Vector' || polygons.type !== 'Vector') {
                throw new Error('Expected vector processing graphs for point-in-polygon filter.');
            }

            const workflowId = await this.projectService.registerProcessingGraph({
                type: 'Vector',
                operator: {
                    type: 'PointInPolygonFilter',
                    params: {},
                    sources: {points: points.operator, polygons: polygons.operator},
                },
            });
            await this.projectService.addLayer(
                new VectorLayer({
                    processingGraphId: workflowId,
                    name,
                    symbology: ClusteredPointSymbology.fromPointSymbologyDict({
                        type: 'point',
                        radius: {
                            type: 'static',
                            value: PointSymbology.DEFAULT_POINT_RADIUS,
                        },
                        stroke: {
                            width: {
                                type: 'static',
                                value: 1,
                            },
                            color: {
                                type: 'static',
                                color: [0, 0, 0, 255],
                            },
                        },
                        fillColor: {
                            type: 'static',
                            color: colorToDict(this.randomColorService.getRandomColorRgba()),
                        },
                    }),
                    isLegendVisible: false,
                    isVisible: true,
                }),
            );
        } catch (error) {
            this.notificationService.error(await GeoEngineError.toText(error, 'Could not add the layer'));
        }
    }
}
