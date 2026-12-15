import {Component, ChangeDetectionStrategy, computed, effect, input, model, untracked, viewChild} from '@angular/core';
import {FormsModule} from '@angular/forms';
import {MatCard, MatCardHeader, MatCardTitleGroup, MatCardTitle, MatCardSubtitle, MatCardContent} from '@angular/material/card';
import {MatIcon} from '@angular/material/icon';
import {Measurement} from '@geoengine/api-client';
import {Color} from '../../colors/color';
import {ColorAttributeInput, ColorAttributeInputComponent} from '../../colors/color-attribute-input/color-attribute-input.component';
import {ColorBreakpoint} from '../../colors/color-breakpoint.model';
import {ColorMapSelectorComponent} from '../../colors/color-map-selector/color-map-selector.component';
import {ColorTableEditorComponent} from '../../colors/color-table-editor/color-table-editor.component';
import {PaletteColorizer} from '../../colors/colorizer.model';

/**
 * An editor for generating raster symbologies.
 */
@Component({
    selector: 'geoengine-raster-palette-symbology-editor',
    templateUrl: 'raster-palette-symbology-editor.component.html',
    styleUrls: ['raster-palette-symbology-editor.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        MatCard,
        MatCardHeader,
        MatCardTitleGroup,
        MatCardTitle,
        MatCardSubtitle,
        MatIcon,
        MatCardContent,
        ColorAttributeInputComponent,
        FormsModule,
        ColorTableEditorComponent,
    ],
})
export class RasterPaletteSymbologyEditorComponent {
    readonly colorMapSelector = viewChild.required(ColorMapSelectorComponent);

    readonly colorPaletteEditor = viewChild.required(ColorTableEditorComponent);

    readonly colorizer = model.required<PaletteColorizer>();
    readonly measurement = input<Measurement>();

    // The min value used for color table generation
    layerMinValue: number | undefined = undefined;
    // The max value used for color table generation
    layerMaxValue: number | undefined = undefined;

    /** The breakpoints of the colorizer, which stay the same object while they are equal, so that the editor keeps its state */
    readonly colorTable = computed(() => this.colorizer().getBreakpoints(), {equal: sameBreakpoints});

    protected readonly defaultColor = computed((): ColorAttributeInput => ({key: 'Default Color', value: this.colorizer().defaultColor}), {
        equal: sameColorAttribute,
    });
    protected readonly noDataColor = computed((): ColorAttributeInput => ({key: 'No Data Color', value: this.colorizer().noDataColor}), {
        equal: sameColorAttribute,
    });

    constructor() {
        effect(() => {
            this.colorizer();
            untracked(() => this.updateLayerMinMaxFromColorizer());
        });
    }

    updateColorTable(colorTable: Array<ColorBreakpoint>): void {
        const colors = new Map<number, Color>();
        for (const breakpoint of colorTable) {
            colors.set(breakpoint.value, breakpoint.color);
        }

        if (this.colorMapEquals(this.colorizer().colors, colors)) {
            return;
        }

        this.colorizer.set(this.colorizer().cloneWith({colors}));
    }

    /**
     * Set the max value to use for color table generation
     */
    updateLayerMinValue(min: number): void {
        if (this.layerMinValue !== min) {
            this.layerMinValue = min;
        }
    }

    /**
     * Set the max value to use for color table generation
     */
    updateLayerMaxValue(max: number): void {
        if (this.layerMaxValue !== max) {
            this.layerMaxValue = max;
        }
    }

    updateBounds(histogramSignal: {binStart: [number, number]}): void {
        if (histogramSignal?.binStart?.length !== 2) {
            return;
        }

        const [min, max] = histogramSignal.binStart;

        this.updateLayerMinValue(min);
        this.updateLayerMaxValue(max);
    }

    getDefaultColor(): ColorAttributeInput {
        return this.defaultColor();
    }

    updateDefaultColor(defaultColorInput: ColorAttributeInput): void {
        const defaultColor = defaultColorInput.value;

        this.colorizer.set(this.colorizer().cloneWith({defaultColor: defaultColor}));
    }

    getNoDataColor(): ColorAttributeInput {
        return this.noDataColor();
    }

    /**
     * Set the no data color
     */
    updateNoDataColor(noDataColorInput: ColorAttributeInput): void {
        const noDataColor = noDataColorInput.value;

        this.colorizer.set(this.colorizer().cloneWith({noDataColor}));
    }

    createColorMap(): Map<number, Color> {
        const colorMap = new Map<number, Color>();
        const colorizer: PaletteColorizer = this.colorizer();
        colorizer.getBreakpoints().forEach((bp, index) => {
            colorMap.set(bp.value, colorizer.getColorAtIndex(index));
        });
        return colorMap;
    }

    /**
     * Sets the layer min/max values from the colorizer.
     */
    updateLayerMinMaxFromColorizer(): void {
        const breakpoints = this.colorizer().getBreakpoints();
        this.updateLayerMinValue(breakpoints[0].value);
        this.updateLayerMaxValue(breakpoints[breakpoints.length - 1].value);
    }

    private colorMapEquals(a: Map<number, Color>, b: Map<number, Color>): boolean {
        if (a.size !== b.size) {
            return false;
        }

        for (const [key, aValue] of a) {
            const bValue = b.get(key);

            if (!bValue || !aValue.equals(bValue)) {
                return false;
            }
        }

        return true;
    }
}

function sameBreakpoints(a: Array<ColorBreakpoint>, b: Array<ColorBreakpoint>): boolean {
    return a.length === b.length && a.every((breakpoint, i) => breakpoint.equals(b[i]));
}

function sameColorAttribute(a: ColorAttributeInput, b: ColorAttributeInput): boolean {
    return a.key === b.key && a.value.equals(b.value);
}
