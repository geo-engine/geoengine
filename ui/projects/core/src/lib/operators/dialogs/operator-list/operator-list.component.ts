import {ComponentType} from '@angular/cdk/portal';
import {Binding, ChangeDetectionStrategy, Component, computed, inject, input, signal} from '@angular/core';
import {
    MatNavList,
    MatListSubheaderCssMatStyler,
    MatListItem,
    MatListItemIcon,
    MatListItemTitle,
    MatListItemLine,
} from '@angular/material/list';
import {createIconDataUrl} from '@geoengine/common';
import {LayoutService} from '../../../layout.service';
import {PanelHeaderComponent} from '../../../panel/panel-header/panel-header.component';
import {PanelSearchComponent} from '../../../panel/panel-search/panel-search.component';
import {ComponentReference, LazyComponent, lazyComponent} from '../../../util/lazy-component';
import {HighlightPipe} from '../../../util/pipes/highlight.pipe';
import {SafeHtmlPipe} from '../../../util/pipes/safe-html.pipe';

/** The operator dialogs, which load together on first use */
type OperatorDialogs = typeof import('../operator-dialogs');

/** The operator dialog that `select` picks, which loads with all other dialogs when the first one opens */
/* @__NO_SIDE_EFFECTS__ */
function operatorDialog(select: (dialogs: OperatorDialogs) => ComponentType<unknown>): LazyComponent {
    return lazyComponent(() => import('../operator-dialogs').then(select));
}

/**
 * This type encapsulates…
 *  * a component to select,
 *  * a type to display (name and icon) and
 *  * a short description text.
 */
export interface OperatorListType {
    /** The dialog, which a `LazyComponent` loads when it opens */
    component: ComponentReference;
    bindings?: Array<Binding>;
    type: {NAME: string; ICON_URL: string};
    description: string;
}

/**
 * This types groups operator list types
 */
export type OperatorListButtonGroups = Array<{
    name: string;
    list: Array<OperatorListType>;
}>;

/**
 * This component provides a list of operator dialogs to choose from.
 *
 * It provides a set of default operators but they can be overridden.
 */
@Component({
    selector: 'geoengine-operator-list',
    templateUrl: './operator-list.component.html',
    styleUrls: ['./operator-list.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        PanelHeaderComponent,
        PanelSearchComponent,
        MatNavList,
        MatListSubheaderCssMatStyler,
        MatListItem,
        MatListItemIcon,
        MatListItemTitle,
        MatListItemLine,
        HighlightPipe,
        SafeHtmlPipe,
    ],
})
export class OperatorListComponent {
    private layoutService = inject(LayoutService);

    static readonly DEFAULT_MIXED_OPERATOR_DIALOGS: Array<OperatorListType> = [
        {
            component: operatorDialog((dialogs) => dialogs.RasterVectorJoinComponent),
            type: {
                NAME: 'Raster Vector Join',
                ICON_URL: createIconDataUrl('Raster Vector Join'),
            },
            description: 'Attach raster values to multi-point data',
        },
        {
            component: operatorDialog((dialogs) => dialogs.TimeShiftComponent),
            type: {
                NAME: 'Time Shift',
                ICON_URL: createIconDataUrl('Time Shift'),
            },
            description: 'Shift the time validity of the input layer',
        },
        {
            component: operatorDialog((dialogs) => dialogs.RasterizationComponent),
            type: {
                NAME: 'Rasterization',
                ICON_URL: createIconDataUrl('Rasterization'),
            },
            description: 'Rasterize points',
        },
        {
            component: operatorDialog((dialogs) => dialogs.PolygonRasterizationComponent),
            type: {
                NAME: 'Polygon Rasterization',
                ICON_URL: createIconDataUrl('Polygon Rasterization'),
            },
            description: 'Rasterize polygons, e.g., to clip a raster',
        },
        // {
        //     component: RasterPolygonClipOperatorComponent,
        //     type: {
        //         NAME: 'Raster Polygon Clip',
        //         ICON_URL: OperatorType.createIconDataUrl('Raster Polygon Clip'),
        //     },
        //     description: 'Clip a raster image via polygon boundaries',
        // },
    ];

    static readonly DEFAULT_PLOT_OPERATOR_DIALOGS: Array<OperatorListType> = [
        {
            component: operatorDialog((dialogs) => dialogs.HistogramOperatorComponent),
            type: {
                NAME: 'Histogram',
                ICON_URL: createIconDataUrl('Histogram'),
            },
            description: 'Create a histogram from vector or raster data',
        },
        {
            component: operatorDialog((dialogs) => dialogs.ClassHistogramOperatorComponent),
            type: {
                NAME: 'Class Histogram',
                ICON_URL: createIconDataUrl('Class Histogram'),
            },
            description: 'Create a class histogram from categorical vector or raster data',
        },
        {
            component: operatorDialog((dialogs) => dialogs.PieChartComponent),
            type: {
                NAME: 'Pie Chart',
                ICON_URL: createIconDataUrl('Pie Chart'),
            },
            description: 'Plot your data as a pie chart',
        },
        {
            component: operatorDialog((dialogs) => dialogs.ScatterplotOperatorComponent),
            type: {
                NAME: 'Scatter Plot',
                ICON_URL: createIconDataUrl('Scatter Plot'),
            },
            description: 'Scatter plot your data',
        },
        {
            component: operatorDialog((dialogs) => dialogs.BoxPlotOperatorComponent),
            type: {
                NAME: 'Box Plot',
                ICON_URL: createIconDataUrl('Box Plot'),
            },
            description: 'Box plot your data',
        },
        {
            component: operatorDialog((dialogs) => dialogs.StatisticsPlotComponent),
            type: {
                NAME: 'Basic Statistics',
                ICON_URL: createIconDataUrl('Basic Statistics'),
            },
            description: 'Get statistics for raster or vector layer',
        },
        {
            component: operatorDialog((dialogs) => dialogs.MeanRasterPixelValuesOverTimeDialogComponent),
            type: {
                NAME: 'Temporal Raster Mean Plot',
                ICON_URL: createIconDataUrl('Temporal Raster Mean Plot'),
            },
            description: 'Create an area chart over the mean pixel values of the images of a raster time series',
        },
        {
            component: operatorDialog((dialogs) => dialogs.FeatureAttributeOvertimeComponent),
            type: {
                NAME: 'Temporal Feature Attribute Plot',
                ICON_URL: createIconDataUrl('Temporal Feature Attribute Plot'),
            },
            description: 'Create a multi line chart over the attribute values of a feature layer',
        },
    ];

    static readonly DEFAULT_RASTER_OPERATOR_DIALOGS: Array<OperatorListType> = [
        {
            component: operatorDialog((dialogs) => dialogs.BandNeighborhoodAggregateComponent),
            type: {
                NAME: 'Band Neighborhood Aggregate',
                ICON_URL: createIconDataUrl('Band Neighborhood Aggregate'),
            },
            description: 'Compute an aggregate function over neighboring bands.',
        },
        {
            component: operatorDialog((dialogs) => dialogs.BandwiseExpressionOperatorComponent),
            type: {
                NAME: 'Bandwise Expression',
                ICON_URL: createIconDataUrl('Bandwise Expression'),
            },
            description: 'Calculate an expression on each band a raster',
        },
        {
            component: operatorDialog((dialogs) => dialogs.ExpressionOperatorComponent),
            type: {
                NAME: 'Expression',
                ICON_URL: 'assets/operator-type-icons/expression.png',
            },
            description: 'Calculate an expression on a raster',
        },
        {
            component: operatorDialog((dialogs) => dialogs.TemporalRasterAggregationComponent),
            type: {
                NAME: 'Temporal Raster Aggregation',
                ICON_URL: createIconDataUrl('Temporal Raster Aggregation'),
            },
            description: 'Aggregate raster time series',
        },
        {
            component: operatorDialog((dialogs) => dialogs.RasterStackerComponent),
            type: {
                NAME: 'Raster Stacker',
                ICON_URL: createIconDataUrl('Raster Stacker'),
            },
            description: 'Stacks bands of a raster to create a new time series',
        },
        {
            component: operatorDialog((dialogs) => dialogs.RasterTypeConversionComponent),
            type: {
                NAME: 'Convert Raster Data Type',
                ICON_URL: createIconDataUrl('Raster Type Conversion'),
            },
            description: 'Converts (casts) the raster type',
        },
        {
            component: operatorDialog((dialogs) => dialogs.InterpolationComponent),
            type: {
                NAME: 'Interpolation',
                ICON_URL: createIconDataUrl('Interpolation'),
            },
            description: 'Interpolates raster data',
        },
        {
            component: operatorDialog((dialogs) => dialogs.DownsamplingComponent),
            type: {
                NAME: 'Spatial Downsampling',
                ICON_URL: createIconDataUrl('Downsampling'),
            },
            description: 'Downsamples raster data',
        },
        {
            component: operatorDialog((dialogs) => dialogs.RasterScalingComponent),
            type: {
                NAME: 'Scale / Unscale Raster Values',
                ICON_URL: createIconDataUrl('RasterScaling'),
            },
            description: 'Transform the values of a raster using offset and scale',
        },
        {
            component: operatorDialog((dialogs) => dialogs.NeighborhoodAggregateComponent),
            type: {
                NAME: 'Neighborhood Aggregate',
                ICON_URL: createIconDataUrl('Neighborhood Aggregate'),
            },
            description: 'Compute a neighborhood aggregate',
        },
        // {
        //     component: RasterMaskComponent,
        //     type: {
        //         NAME: 'Raster Mask',
        //         ICON_URL: OperatorType.createIconDataUrl('Raster Mask'),
        //     },
        //     description: 'Apply a mask to a raster',
        // },
    ];

    static readonly DEFAULT_VECTOR_OPERATOR_DIALOGS: Array<OperatorListType> = [
        {
            component: operatorDialog((dialogs) => dialogs.ColumnRangeFilterComponent),
            type: {
                NAME: 'Column Range Filter',
                ICON_URL: createIconDataUrl('Column Range Filter'),
            },
            description: 'Filter columns by numbers or strings',
        },
        {
            component: operatorDialog((dialogs) => dialogs.PointInPolygonFilterOperatorComponent),
            type: {
                NAME: 'Point in Polygon',
                ICON_URL: createIconDataUrl('Point in Polygon'),
            },
            description: 'Filter points that are enclosed by a polygon',
        },
        {
            component: operatorDialog((dialogs) => dialogs.LineSimplificationComponent),
            type: {
                NAME: 'Line Simplification',
                ICON_URL: createIconDataUrl('Line Simplification'),
            },
            description: 'Reduce vertices of (multi-)line strings and (multi-)polygons',
        },
        {
            component: operatorDialog((dialogs) => dialogs.VectorExpressionComponent),
            type: {
                NAME: 'Vector Expression',
                ICON_URL: createIconDataUrl('Vector Expression'),
            },
            description: 'Calculate an expression on feature collections',
        },
    ];

    /**
     * Specify (optionally) a custom set of operator groups and list entries (buttons)
     */
    readonly operators = input<OperatorListButtonGroups>([
        // default operator set
        {name: 'Mixed', list: OperatorListComponent.DEFAULT_MIXED_OPERATOR_DIALOGS},
        {name: 'Plots', list: OperatorListComponent.DEFAULT_PLOT_OPERATOR_DIALOGS},
        {name: 'Raster', list: OperatorListComponent.DEFAULT_RASTER_OPERATOR_DIALOGS},
        {name: 'Vector', list: OperatorListComponent.DEFAULT_VECTOR_OPERATOR_DIALOGS},
    ]);

    readonly searchString = signal('');

    readonly operatorGroups = computed((): OperatorListButtonGroups => {
        const searchString = this.searchString().toLowerCase();
        const nameComparator = (a: string, b: string): number => {
            const stripped = (s: string): string => s.replace(' ', '');

            return stripped(a).localeCompare(stripped(b));
        };
        const matchesSearch = (operator: OperatorListType): boolean =>
            operator.type.NAME.toLowerCase().includes(searchString) || operator.description.toLowerCase().includes(searchString);

        return this.operators()
            .map((group) => ({
                name: group.name,
                list: group.list.filter(matchesSearch).sort((a, b) => nameComparator(a.type.NAME, b.type.NAME)),
            }))
            .filter((group) => group.list.length > 0)
            .sort((a, b) => nameComparator(a.name, b.name));
    });

    /**
     * Load a selected dialog into the panel
     */
    load(operator: OperatorListType): void {
        this.layoutService.setPanel({component: operator.component, bindings: operator.bindings, keepParent: true});
    }
}
