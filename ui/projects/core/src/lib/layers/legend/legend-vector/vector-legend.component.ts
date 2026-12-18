import {ChangeDetectionStrategy, Component, OnInit, computed, input} from '@angular/core';
import {MatIcon} from '@angular/material/icon';
import {MatDivider} from '@angular/material/list';
import {
    BLACK,
    ClusteredPointSymbology,
    Color,
    ColorBreakpoint,
    ColorParam,
    DerivedColor,
    DerivedNumber,
    LineIconStyle,
    LineSymbology,
    NumberParam,
    PointIconStyle,
    PointSymbology,
    PolygonIconStyle,
    PolygonSymbology,
    SymbologyType,
    VectorLayer,
    VectorSymbology,
    WHITE,
    FxLayoutDirective,
    FxLayoutAlignDirective,
    PointIconComponent,
    LineIconComponent,
    PolygonIconComponent,
    FxFlexDirective,
} from '@geoengine/common';

/** The icon of a vector layer, by the kind of its symbology */
type DefaultIcon =
    | {readonly kind: 'point'; readonly style: PointIconStyle}
    | {readonly kind: 'line'; readonly style: LineIconStyle}
    | {readonly kind: 'polygon'; readonly style: PolygonIconStyle};

@Component({
    selector: 'geoengine-vector-legend',
    templateUrl: 'vector-legend-component.html',
    styleUrls: ['vector-legend.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        FxLayoutDirective,
        FxLayoutAlignDirective,
        MatIcon,
        PointIconComponent,
        LineIconComponent,
        PolygonIconComponent,
        FxFlexDirective,
        MatDivider,
    ],
})
export class VectorLegendComponent implements OnInit {
    readonly ST = SymbologyType;
    readonly showDefaultStyle = input(true);

    readonly layer = input.required<VectorLayer>();

    /** The icon of the default style, with the icon style of its kind of symbology */
    readonly defaultIcon = computed((): DefaultIcon | undefined => {
        const symbology = this.layer().symbology;
        if (symbology instanceof PointSymbology || symbology instanceof ClusteredPointSymbology) {
            return {kind: 'point', style: symbology.getIconStyle()};
        }
        if (symbology instanceof LineSymbology) {
            return {kind: 'line', style: symbology.getIconStyle()};
        }
        if (symbology instanceof PolygonSymbology) {
            return {kind: 'polygon', style: symbology.getIconStyle()};
        }
        return undefined;
    });

    symbology?: VectorSymbology;

    fillColors?: ColorParam;
    strokeColor?: ColorParam;
    strokeWidth?: NumberParam;
    radius?: NumberParam;

    strokeWidthFactor = 1;
    radiusFactor = 1;

    colorBreakPoints?: ColorBreakpoint[];
    strokeColorBreakpoints?: ColorBreakpoint[];

    colorAttributeName = '';
    strokeWidthAttributeName = '';
    strokeColorAttributeName = '';
    radiusAttributeName = '';

    ngOnInit(): void {
        this.symbology = this.layer().symbology;

        if (this.symbology instanceof PointSymbology) {
            this.fillColors = this.symbology.fillColor;
            this.strokeColor = this.symbology.stroke.color;
            this.strokeWidth = this.symbology.stroke.width;
            this.radius = this.symbology.radius;
        } else if (this.symbology instanceof ClusteredPointSymbology) {
            this.fillColors = this.symbology.fillColor;
            this.strokeColor = this.symbology.stroke.color;
            this.strokeWidth = this.symbology.stroke.width;
            this.radius = this.symbology.radius;
        } else if (this.symbology instanceof PolygonSymbology) {
            this.fillColors = this.symbology.fillColor;
            this.strokeColor = this.symbology.stroke.color;
            this.strokeWidth = this.symbology.stroke.width;
        } else if (this.symbology instanceof LineSymbology) {
            this.strokeColor = this.symbology.stroke.color;
            this.strokeWidth = this.symbology.stroke.width;
        }

        if (this.fillColors instanceof DerivedColor) {
            this.colorBreakPoints = this.fillColors.colorizer.getBreakpoints();
            this.colorAttributeName = this.fillColors.attribute;
        }

        if (this.strokeWidth instanceof DerivedNumber) {
            this.strokeWidthFactor = this.strokeWidth.factor;
            this.strokeWidthAttributeName = this.strokeWidth.attribute;
        }

        if (this.strokeColor instanceof DerivedColor) {
            this.strokeColorBreakpoints = this.strokeColor.colorizer.getBreakpoints();
            this.strokeColorAttributeName = this.strokeColor.attribute;
        }

        if (this.radius instanceof DerivedNumber) {
            this.radiusAttributeName = this.radius.attribute;
            this.radiusFactor = this.radius.factor;
        }
    }

    getPointIconStyle(params: {strokeWidth?: number; strokeColor?: Color; fillColor?: Color | null}): PointIconStyle {
        const iconStyle: PointIconStyle = {
            strokeWidth: params.strokeWidth ?? 0,
            strokeRGBA: params.strokeColor ?? BLACK,
            fillRGBA: params.fillColor ?? WHITE,
        };
        return iconStyle;
    }

    getPolygonIconStyle(params: {strokeWidth?: number; strokeColor?: Color; fillColor?: Color | null}): PolygonIconStyle {
        const iconStyle: PolygonIconStyle = {
            strokeWidth: params.strokeWidth ?? 0,
            strokeRGBA: params.strokeColor ?? BLACK,
            fillRGBA: params.fillColor ?? WHITE,
        };
        return iconStyle;
    }

    getLineIconStyle(params: {strokeWidth?: number; strokeColor?: Color | null}): LineIconStyle {
        const iconStyle: LineIconStyle = {
            strokeWidth: params.strokeWidth ?? 0,
            strokeRGBA: params.strokeColor ?? BLACK,
        };
        return iconStyle;
    }
}
