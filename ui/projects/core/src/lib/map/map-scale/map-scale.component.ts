import {ChangeDetectionStrategy, Component, DestroyRef, ElementRef, afterNextRender, inject, viewChild} from '@angular/core';
import OlMousePosition from 'ol/control/MousePosition';
import OlScaleLine from 'ol/control/ScaleLine';
import {Coordinate} from 'ol/coordinate';
import {MapService} from '../map.service';

/**
 * The scale of the map and the coordinates of the pointer, e.g., in a corner of the map.
 * It shows the coordinates in the projection of the map.
 */
@Component({
    selector: 'geoengine-map-scale',
    templateUrl: './map-scale.component.html',
    styleUrls: ['./map-scale.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
})
export class MapScaleComponent {
    private readonly mapService = inject(MapService);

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
