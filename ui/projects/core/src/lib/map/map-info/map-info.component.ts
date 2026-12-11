import {Clipboard} from '@angular/cdk/clipboard';
import {
    ChangeDetectionStrategy,
    Component,
    DestroyRef,
    ElementRef,
    afterNextRender,
    computed,
    inject,
    input,
    linkedSignal,
    viewChild,
} from '@angular/core';
import {toSignal} from '@angular/core/rxjs-interop';
import {MatIconButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatTooltip} from '@angular/material/tooltip';
import OlMousePosition from 'ol/control/MousePosition';
import OlScaleLine from 'ol/control/ScaleLine';
import {Coordinate} from 'ol/coordinate';
import {Extent} from 'ol/extent';
import {map} from 'rxjs';
import {NotificationService} from '@geoengine/common';
import {ProjectService} from '../../project/project.service';
import {SpatialReferenceService} from '../../spatial-references/spatial-reference.service';
import {MapService} from '../map.service';

/** What the map info shows next to the coordinates of the pointer: the scale line or the resolution of a pixel together with the extent */
export type MapInfoMode = 'scale' | 'resolution';

/** The visible extent of the map, formatted with the same number of fraction digits */
export interface FormattedExtent {
    readonly xMin: string;
    readonly yMin: string;
    readonly xMax: string;
    readonly yMax: string;
}

/**
 * Information about the map, e.g., in a corner of the map: the scale or the resolution of a pixel with the visible extent, and the
 * coordinates of the pointer in the projection of the map.
 * A click anywhere on it switches between the scale and the resolution.
 */
@Component({
    selector: 'geoengine-map-info',
    templateUrl: './map-info.component.html',
    styleUrls: ['./map-info.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [MatIconButton, MatIcon, MatTooltip],
    host: {
        // eslint-disable-next-line @typescript-eslint/naming-convention
        '(click)': 'toggleMode()',
    },
})
export class MapInfoComponent {
    private readonly mapService = inject(MapService);
    private readonly projectService = inject(ProjectService);
    private readonly spatialReferenceService = inject(SpatialReferenceService);
    private readonly clipboard = inject(Clipboard);
    private readonly notificationService = inject(NotificationService);

    /** The mode before the user switches it */
    readonly defaultMode = input<MapInfoMode>('scale');
    readonly mode = linkedSignal(() => this.defaultMode());

    private readonly viewport = toSignal(this.mapService.getViewportSizeStream());
    private readonly units = toSignal(
        this.projectService
            .getSpatialReferenceStream()
            .pipe(map((spatialReference) => this.spatialReferenceService.getOlProjection(spatialReference).getUnits())),
    );

    readonly resolution = computed(() => {
        const viewport = this.viewport();
        const units = this.units();
        return viewport && units ? formatResolution(viewport.resolution, units) : undefined;
    });

    readonly extent = computed(() => {
        const viewport = this.viewport();
        const units = this.units();
        return viewport && units ? formatExtent(viewport.extent, units === 'degrees') : undefined;
    });

    private readonly scaleLineElement = viewChild.required<ElementRef<HTMLElement>>('scaleLine');
    private readonly mousePositionElement = viewChild.required<ElementRef<HTMLElement>>('mousePosition');

    constructor() {
        const destroyRef = inject(DestroyRef);

        afterNextRender(() => {
            const scaleLine = new OlScaleLine({target: this.scaleLineElement().nativeElement, minWidth: 64});
            const mousePosition = new OlMousePosition({
                target: this.mousePositionElement().nativeElement,
                coordinateFormat: (coordinate?: Coordinate): string => this.formatCoordinate(coordinate),
                placeholder: '', // nothing when the pointer is outside the map
            });

            this.mapService.addControl(scaleLine);
            this.mapService.addControl(mousePosition);

            destroyRef.onDestroy(() => {
                this.mapService.removeControl(scaleLine);
                this.mapService.removeControl(mousePosition);
            });
        });
    }

    toggleMode(): void {
        this.mode.update((mode) => (mode === 'scale' ? 'resolution' : 'scale'));
    }

    /** Copies the extent with full precision */
    copyExtent(): void {
        const viewport = this.viewport();
        if (!viewport) {
            return;
        }

        const extent = extentToBbox(viewport.extent);
        this.clipboard.copy(extent);
        this.notificationService.info(`Extent copied to the clipboard: ${extent}`);
    }

    private formatCoordinate(coordinate?: Coordinate): string {
        if (!coordinate) {
            return '';
        }

        const projection = this.mapService.getView().getProjection();
        return formatMapCoordinate(coordinate, projection.getCode(), projection.getUnits() === 'degrees');
    }
}

/**
 * The code of the projection and the coordinate, e.g., `EPSG:4326 · 8.6821, 50.1109` or `EPSG:3857 · 966493, 6465749`
 */
export function formatMapCoordinate(coordinate: Coordinate, projectionCode: string, inDegrees: boolean): string {
    const fractionDigits = inDegrees ? 4 : 0;
    const [x, y] = coordinate.map((value) => value.toFixed(fractionDigits));
    return `${projectionCode} · ${x}, ${y}`;
}

/**
 * The size of a pixel with four significant digits, e.g., `152.9 m/px` or `0.001373 °/px`
 *
 * @param units the units of the projection, as OpenLayers names them
 */
export function formatResolution(resolution: number, units: string): string {
    const unitSymbol = units === 'degrees' ? '°' : units;
    return `${Number(resolution.toPrecision(4))} ${unitSymbol}/px`;
}

/**
 * The extent with four fraction digits for degrees and two otherwise.
 * Trailing zeros that all four numbers share are removed, so that the numbers line up.
 */
export function formatExtent(extent: Extent, inDegrees: boolean): FormattedExtent {
    const fractionDigits = inDegrees ? 4 : 2;
    const [xMin, yMin, xMax, yMax] = extent.map((value) => value.toFixed(fractionDigits));
    const zerosToTrim = Math.min(...[xMin, yMin, xMax, yMax].map(countTrailingFractionZeros));

    return {
        xMin: trimFraction(xMin, zerosToTrim),
        yMin: trimFraction(yMin, zerosToTrim),
        xMax: trimFraction(xMax, zerosToTrim),
        yMax: trimFraction(yMax, zerosToTrim),
    };
}

/** The extent with full precision as `xmin,ymin,xmax,ymax`, the order of the `bbox` parameter of OGC services */
export function extentToBbox(extent: Extent): string {
    return extent.map(String).join(',');
}

function fractionOf(number: string): string {
    return number.split('.')[1] ?? '';
}

function countTrailingFractionZeros(number: string): number {
    return /0*$/.exec(fractionOf(number))?.[0].length ?? 0;
}

/** Removes `count` trailing zeros of the fraction, and the decimal point if no fraction digit is left */
function trimFraction(number: string, count: number): string {
    if (count === 0) {
        return number;
    }
    const withPoint = count === fractionOf(number).length ? count + 1 : count;
    return number.slice(0, -withPoint);
}
