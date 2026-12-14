import {CdkPortalOutlet, ComponentPortal} from '@angular/cdk/portal';
import {ChangeDetectionStrategy, Component, DestroyRef, effect, inject, input, signal, untracked, viewChild} from '@angular/core';
import {MatIconButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatTooltip} from '@angular/material/tooltip';
import {GeoEngineError, NotificationService} from '@geoengine/common';
import {LayoutService} from '../layout.service';
import {LazyComponent} from '../util/lazy-component';
import {clamp} from '../util/math';
import {SheetTitleComponent} from './sheet-title.component';
import {SheetContent, SheetService} from './sheet.service';

/** How far the pointer moves before a press on the handle resizes instead of collapsing */
const RESIZE_THRESHOLD_PX = 4;

/**
 * The percentage of the map height for a sheet of the given height, within the limits of the `LayoutService`.
 */
export function sheetHeightPercentage(height: number, mapHeight: number): number {
    if (mapHeight <= 0) {
        return 0;
    }
    const percentage = clamp(height / mapHeight, 0, 1);
    return LayoutService.calculateLayerDetailViewHeight(percentage, mapHeight) / mapHeight;
}

interface Resize {
    /** The header, which captures the pointer once it drags, so that a click without drag still reaches the handle */
    readonly area: HTMLElement;
    readonly pointerId: number;
    readonly startY: number;
    readonly startHeight: number;
    moved: boolean;
}

/**
 * The sheet below the map that shows a content of the `SheetService`, e.g., the data table of a layer.
 * It is visible if it is expanded. Collapsed, the `SheetBarComponent` stands in for it.
 */
@Component({
    selector: 'geoengine-sheet',
    templateUrl: './sheet.component.html',
    styleUrls: ['./sheet.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [SheetTitleComponent, MatIconButton, MatTooltip, MatIcon, CdkPortalOutlet],
})
export class SheetComponent {
    readonly sheetService = inject(SheetService);
    protected readonly layoutService = inject(LayoutService);
    private readonly notificationService = inject(NotificationService);
    private readonly destroyRef = inject(DestroyRef);

    /** Whether the sheet is expanded */
    readonly expanded = input(true);

    /** The height of the sheet in pixels */
    readonly height = input(0);

    /** The height of the map in pixels, which the height of the sheet is a percentage of */
    readonly mapHeight = input(0);

    readonly keyboardResizeStepPx = 32;

    private currentResize?: Resize;
    /** Whether a pointer drags the sheet to a new height, so that the panels above follow without a transition */
    protected readonly isDragging = signal(false);
    /**
     * A press on the handle that resized the sheet ends with a click, which must not collapse it. A cancelled press
     * ends without a click, and keyboard clicks never follow a press, so only a pointer click consumes it.
     */
    private skipPointerClick = false;

    /** The content to show, e.g., the content of the `SheetService` */
    readonly content = input.required<SheetContent>();

    private readonly portalOutlet = viewChild(CdkPortalOutlet);

    constructor() {
        effect(() => {
            const portalOutlet = this.portalOutlet();
            const content = this.content();

            if (portalOutlet) {
                untracked(() => void this.renderContent(portalOutlet, content));
            }
        });
    }

    /** Starts to resize the sheet with a press on its header, apart from the buttons of the header besides the handle */
    startResize(event: PointerEvent): void {
        const button = (event.target as Element).closest('button');
        if (event.button !== 0 || (button && !button.classList.contains('handle'))) {
            return;
        }
        const area = event.currentTarget as HTMLElement;
        this.currentResize = {area, pointerId: event.pointerId, startY: event.clientY, startHeight: this.height(), moved: false};
        this.skipPointerClick = false;
    }

    resize(event: PointerEvent): void {
        const resize = this.currentResize;
        if (resize?.pointerId !== event.pointerId) {
            return;
        }

        const deltaY = event.clientY - resize.startY;
        if (!resize.moved && Math.abs(deltaY) < RESIZE_THRESHOLD_PX) {
            return;
        }
        if (!resize.moved) {
            resize.area.setPointerCapture(event.pointerId);
            resize.moved = true;
            this.isDragging.set(true);
        }

        // dragging up makes the sheet higher
        this.resizeTo(resize.startHeight - deltaY);
    }

    endResize(event: PointerEvent): void {
        if (this.currentResize?.pointerId !== event.pointerId) {
            return;
        }
        this.skipPointerClick = event.type === 'pointerup' && this.currentResize.moved;
        this.currentResize = undefined;
        this.isDragging.set(false);
    }

    resizeBy(event: Event, deltaPx: number): void {
        event.preventDefault();
        this.resizeTo(this.height() + deltaPx);
    }

    clickHandle(event: MouseEvent): void {
        // keyboard clicks have no detail, i.e., no count of pointer clicks
        const pointerClick = event.detail > 0;
        const skip = pointerClick && this.skipPointerClick;
        if (pointerClick) {
            this.skipPointerClick = false;
        }
        if (!skip) {
            this.collapse();
        }
    }

    collapse(): void {
        this.layoutService.setLayerDetailViewVisibility(false);
    }

    close(): void {
        this.sheetService.close();
    }

    private resizeTo(height: number): void {
        const mapHeight = this.mapHeight();
        if (mapHeight > 0) {
            this.layoutService.setLayerDetailViewHeightPercentage(sheetHeightPercentage(height, mapHeight));
        }
    }

    /**
     * Shows `content` in the outlet: at once, or once its `LazyComponent` is loaded, unless another content replaced it meanwhile.
     */
    protected async renderContent(portalOutlet: CdkPortalOutlet, content: SheetContent): Promise<void> {
        if (portalOutlet.hasAttached()) {
            portalOutlet.detach(); // not the old content below the new title while the new one loads
        }

        let component = content.component;
        if (component instanceof LazyComponent) {
            try {
                component = await component.load();
            } catch (error) {
                this.notificationService.error(await GeoEngineError.toText(error, 'The content of the sheet could not be loaded.'));
                if (this.sheetService.content() === content) {
                    this.sheetService.close(); // so that showing it again tries to load it again
                }
                return;
            }
            // the sheet closed or shows another content meanwhile
            if (this.destroyRef.destroyed || this.content() !== content || portalOutlet.hasAttached()) return;
        }

        portalOutlet.attach(new ComponentPortal(component, null, null, null, content.bindings));
    }
}
