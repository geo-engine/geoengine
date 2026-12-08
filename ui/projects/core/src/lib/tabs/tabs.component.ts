import {CdkPortalOutlet, ComponentPortal} from '@angular/cdk/portal';
import {AsyncPipe} from '@angular/common';
import {ChangeDetectionStrategy, Component, effect, inject, input, untracked, viewChild} from '@angular/core';
import {toSignal} from '@angular/core/rxjs-interop';
import {MatIconButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatTooltip} from '@angular/material/tooltip';
import {LayoutService} from '../layout.service';
import {clamp} from '../util/math';
import {TabContent, TabsService} from './tabs.service';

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
    readonly pointerId: number;
    readonly startY: number;
    readonly startHeight: number;
    moved: boolean;
}

/**
 * The sheet below the map that shows the content of the `TabsService`, e.g., the data table of a layer.
 * It is visible if it is expanded and has a content. Collapsed, the `TabBarComponent` stands in for it.
 */
@Component({
    selector: 'geoengine-tab-panel',
    templateUrl: './tabs.component.html',
    styleUrls: ['./tabs.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [MatIconButton, MatTooltip, MatIcon, CdkPortalOutlet, AsyncPipe],
})
export class TabsComponent {
    readonly tabsService = inject(TabsService);
    protected readonly layoutService = inject(LayoutService);

    /** Whether the sheet is expanded */
    readonly expanded = input(true);

    /** The height of the sheet in pixels */
    readonly height = input(0);

    /** The height of the map in pixels, which the height of the sheet is a percentage of */
    readonly mapHeight = input(0);

    readonly keyboardResizeStepPx = 32;

    private currentResize?: Resize;
    /**
     * A press on the handle that resized the sheet ends with a click, which must not collapse it. A cancelled press
     * ends without a click, and keyboard clicks never follow a press, so only a pointer click consumes it.
     */
    private skipPointerClick = false;

    readonly activeTab = toSignal(this.tabsService.getActiveTabChanges());

    private readonly portalOutlet = viewChild(CdkPortalOutlet);

    constructor() {
        // the outlet exists while the sheet is visible
        effect(() => {
            const portalOutlet = this.portalOutlet();
            const tabContent = this.activeTab();

            if (portalOutlet && tabContent) {
                untracked(() => this.renderTabContent(portalOutlet, tabContent));
            }
        });
    }

    startResize(event: PointerEvent): void {
        if (event.button !== 0) {
            return;
        }
        (event.currentTarget as HTMLElement).setPointerCapture(event.pointerId);
        this.currentResize = {pointerId: event.pointerId, startY: event.clientY, startHeight: this.height(), moved: false};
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
        resize.moved = true;

        // dragging up makes the sheet higher
        this.resizeTo(resize.startHeight - deltaY);
    }

    endResize(event: PointerEvent): void {
        if (this.currentResize?.pointerId !== event.pointerId) {
            return;
        }
        this.skipPointerClick = event.type === 'pointerup' && this.currentResize.moved;
        this.currentResize = undefined;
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

    close(tabContent: TabContent): void {
        this.tabsService.removeComponent(tabContent);
    }

    private resizeTo(height: number): void {
        const mapHeight = this.mapHeight();
        if (mapHeight > 0) {
            this.layoutService.setLayerDetailViewHeightPercentage(sheetHeightPercentage(height, mapHeight));
        }
    }

    protected renderTabContent(portalOutlet: CdkPortalOutlet, tabContent: TabContent): void {
        if (portalOutlet.hasAttached()) {
            portalOutlet.detach();
        }

        const componentRef = portalOutlet.attach(new ComponentPortal(tabContent.component));

        for (const property of Object.keys(tabContent.inputs)) {
            componentRef.setInput(property, tabContent.inputs[property]);
        }
    }
}
