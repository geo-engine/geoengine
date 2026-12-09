import {KeyValuePipe} from '@angular/common';
import {ChangeDetectionStrategy, Component, computed, effect, input, output, signal, untracked} from '@angular/core';
import {form, FormField, required, validate} from '@angular/forms/signals';
import {MatOption} from '@angular/material/autocomplete';
import {MatCheckbox} from '@angular/material/checkbox';
import {MatFormField, MatLabel, MatInput, MatHint} from '@angular/material/input';
import {MatSelect} from '@angular/material/select';
import {MatSlider, MatSliderThumb} from '@angular/material/slider';
import {FxLayoutDirective, FxLayoutAlignDirective, FxFlexDirective} from '../../util/directives/flexbox-legacy.directive';
import {ColorBreakpointsCssGradientPipe, RgbaArrayCssGradientPipe} from '../../util/pipes/color-gradients.pipe';
import {Color, RgbaTuple} from '../color';
import {ColorBreakpoint} from '../color-breakpoint.model';
import {ALL_COLORMAPS} from '../colormaps/colormaps';

interface ColorMapSelectorModel {
    bounds: {min: number | null; max: number | null};
    colorMap: Array<RgbaTuple>;
    colorMapSteps: number;
    colorMapReverseColors: boolean;
}

interface ColorMapConfig {
    bounds: {min: number; max: number};
    colorMap: Array<RgbaTuple>;
    colorMapSteps: number;
    colorMapReverseColors: boolean;
}

/**
 * The ColormapColorizerComponent is a dialog to generate ColorizerData from colormaps.
 */
@Component({
    selector: 'geoengine-color-map-selector',
    templateUrl: 'color-map-selector.component.html',
    styleUrls: ['color-map-selector.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        FormField,
        FxLayoutDirective,
        FxLayoutAlignDirective,
        MatFormField,
        FxFlexDirective,
        MatLabel,
        MatInput,
        MatHint,
        MatSelect,
        MatOption,
        MatCheckbox,
        MatSlider,
        MatSliderThumb,
        KeyValuePipe,
        ColorBreakpointsCssGradientPipe,
        RgbaArrayCssGradientPipe,
    ],
})
export class ColorMapSelectorComponent {
    /**
     * Emmits colorizer breakpoint arrays
     */
    readonly breakpointsChange = output<Array<ColorBreakpoint>>();

    /**
     * Number of breakpoints used in the ColorizerData.
     */
    readonly defaultNumberOfSteps = input(16);

    /**
     * Max allowed number of breakpoints in the ColorizerData.
     */
    readonly maxColormapSteps = input(16);

    /**
     * Sets the min value used for ColorizerData generation.
     */
    readonly minValue = input<number | undefined>(0);

    /**
     * Sets the max value used for ColorizerData generation.
     */
    readonly maxValue = input<number | undefined>(1);

    readonly scale = input<'linear' | 'logarithmic'>('linear');

    readonly colorMaps = ALL_COLORMAPS;

    readonly model = signal<ColorMapSelectorModel>({
        bounds: {min: 0, max: 1},
        colorMap: Object.values(this.colorMaps)[0],
        colorMapSteps: this.defaultNumberOfSteps(),
        colorMapReverseColors: false,
    });
    readonly form = form(this.model, (path) => {
        required(path.bounds.min, {message: 'Specify a minimum and a maximum.'});
        required(path.bounds.max, {message: 'Specify a minimum and a maximum.'});
        validate(path.bounds.min, (ctx) => {
            const minimum = ctx.value();
            return this.scale() === 'logarithmic' && minimum !== null && minimum <= 0
                ? {kind: 'valueNotLarger', message: 'Must be positive for logarithmic gradient.'}
                : null;
        });
        validate(path.bounds.max, (ctx) => {
            const minimum = ctx.valueOf(path.bounds.min);
            const maximum = ctx.value();
            return minimum !== null && maximum !== null && minimum >= maximum
                ? {kind: 'minOverMax', message: 'The maximum must be greater than the minimum.'}
                : null;
        });
        required(path.colorMap);
    });

    /**
     * The local (work-in-progress) Colorizer, `undefined` for an invalid configuration.
     */
    readonly breakpoints = computed((): Array<ColorBreakpoint> | undefined => {
        const config = this.validConfig();
        return config ? this.createBreakpoints(config) : undefined;
    });

    /** The configuration of the form, `undefined` if it is invalid */
    private readonly validConfig = computed((): ColorMapConfig | undefined => {
        const {colorMap, colorMapSteps, colorMapReverseColors, bounds} = this.model();
        const {min, max} = bounds;

        if (!colorMap || min === null || max === null) {
            return undefined;
        }
        if (colorMapSteps > this.maxColormapSteps()) {
            return undefined;
        }
        if (min >= max) {
            return undefined;
        }
        if (this.scale() === 'logarithmic' && min <= 0) {
            return undefined;
        }

        return {colorMap, colorMapSteps, colorMapReverseColors, bounds: {min, max}};
    });

    constructor() {
        effect(() => {
            const min = this.minValue();
            const max = this.maxValue();
            if (typeof min === 'number' && typeof max === 'number') {
                untracked(() => this.form.bounds().value.set({min, max}));
            }
        });
    }

    /**
     * Apply changes to color table to the colorizer data.
     */
    applyChanges(): void {
        const breakpoints = this.breakpoints();
        if (!breakpoints) {
            return;
        }

        this.breakpointsChange.emit(breakpoints);
    }

    public static createLinearBreakpoints(
        colorMap: Array<RgbaTuple>,
        colorMapSteps: number,
        colorMapReverseColors: boolean,
        bounds: {min: number; max: number},
    ): Array<ColorBreakpoint> {
        const breakpoints = new Array<ColorBreakpoint>();

        for (let i = 0; i < colorMapSteps; i++) {
            const frac = i / (colorMapSteps - 1);
            const value = bounds.min + frac * (bounds.max - bounds.min);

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

        // override last because of rounding errors
        breakpoints[breakpoints.length - 1] = breakpoints[breakpoints.length - 1].cloneWithValue(bounds.max);

        return breakpoints;
    }

    protected createBreakpoints({colorMap, colorMapSteps, colorMapReverseColors, bounds}: ColorMapConfig): Array<ColorBreakpoint> {
        if (this.scale() === 'logarithmic') {
            return this.createLogarithmicBreakpoints(colorMap, colorMapSteps, colorMapReverseColors, bounds);
        } else {
            // `this.scale === 'linear'`
            return ColorMapSelectorComponent.createLinearBreakpoints(colorMap, colorMapSteps, colorMapReverseColors, bounds);
        }
    }

    protected createLogarithmicBreakpoints(
        colorMap: Array<RgbaTuple>,
        colorMapSteps: number,
        colorMapReverseColors: boolean,
        bounds: {min: number; max: number},
    ): Array<ColorBreakpoint> {
        if (bounds.min <= 0) {
            // TODO: handle
            throw new Error('logarithmic scale requires min > 0');
        }

        const breakpoints = new Array<ColorBreakpoint>();

        for (let i = 0; i < colorMapSteps; i++) {
            const frac = i / (colorMapSteps - 1);
            const value = Math.exp(Math.log(bounds.min) + frac * (Math.log(bounds.max) - Math.log(bounds.min)));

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

        // override last because of rounding errors
        breakpoints[breakpoints.length - 1] = breakpoints[breakpoints.length - 1].cloneWithValue(bounds.max);

        return breakpoints;
    }
}
