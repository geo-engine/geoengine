import {AsyncPipe} from '@angular/common';
import {
    Component,
    OnInit,
    ChangeDetectionStrategy,
    ViewContainerRef,
    ComponentRef,
    OnDestroy,
    ElementRef,
    AfterViewInit,
    Renderer2,
    Injector,
    inject,
    viewChild,
    viewChildren,
} from '@angular/core';
import {toObservable} from '@angular/core/rxjs-interop';
import {FormsModule} from '@angular/forms';
import {MatIconButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatPrefix, MatLabel, MatInput} from '@angular/material/input';
import {MatSidenav} from '@angular/material/sidenav';
import {MatToolbar} from '@angular/material/toolbar';
import {MatTooltip} from '@angular/material/tooltip';
import {Subscription, combineLatest} from 'rxjs';
import {map} from 'rxjs/operators';
import {LayoutService, PanelConfig} from '../../layout.service';
import {PanelRef} from '../panel-ref.service';

/**
 * This is a container component that encapsulates panel components, dialogs, etc. and
 * provides common functionality, e.g. a search component and back buttons.
 *
 * The functionality can be triggered by using specific components,
 * e.g., `PanelHeaderComponent` or `PanelSearchComponent`.
 */
@Component({
    selector: 'geoengine-panel-container',
    templateUrl: './panel-container.component.html',
    styleUrls: ['./panel-container.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [MatToolbar, MatIconButton, MatTooltip, MatIcon, MatFormField, MatPrefix, MatLabel, MatInput, FormsModule, AsyncPipe],
})
export class PanelContainerComponent implements OnInit, AfterViewInit, OnDestroy {
    readonly panelRef = inject(PanelRef);
    readonly layoutService = inject(LayoutService);
    private readonly renderer = inject(Renderer2);

    readonly target = viewChild.required('target', {read: ViewContainerRef});

    readonly searchElements = viewChildren('searchElements', {read: ViewContainerRef});
    private readonly searchElements$ = toObservable(this.searchElements);

    searchTerm = '';

    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    componentRef?: ComponentRef<any>;

    panelPosition: 'start' | 'end';

    private currentPanelConfig?: PanelConfig;

    private subscriptions: Array<Subscription> = [];

    /**
     * DI for services
     */
    constructor() {
        const parentInjector = inject(Injector, {skipSelf: true});

        // without a `MatSidenav`, e.g., in a panel over the map, the container is at the end
        const panel = parentInjector.get<MatSidenav | null>(MatSidenav, null);

        this.panelPosition = panel?.position ?? 'end';
    }

    ngOnInit(): void {
        this.subscriptions.push(this.panelRef.getCloseStream().subscribe(() => this.close()));
    }

    ngAfterViewInit(): void {
        this.subscriptions.push(
            combineLatest([this.panelRef.getSearchComponentStream(), this.searchElements$])
                .pipe(
                    map(([elements, searchElementsQuery]): [readonly ElementRef[] | undefined, ViewContainerRef | undefined] => [
                        elements,
                        searchElementsQuery.at(0),
                    ]),
                )
                .subscribe(([elements, searchElements]: [readonly ElementRef[] | undefined, ViewContainerRef | undefined]) => {
                    if (searchElements) {
                        searchElements.clear();
                    }
                    if (elements && searchElements) {
                        const parent = searchElements.element.nativeElement as HTMLElement;
                        const nodes = elements.map((e) => e.nativeElement as HTMLElement);

                        for (const node of nodes) {
                            this.renderer.appendChild(parent, node);
                        }
                    }
                }),
        );
    }

    ngOnDestroy(): void {
        this.subscriptions.forEach((subscription) => subscription.unsubscribe());
    }

    /**
     * Loads a component into the panel
     * and sets up functionality, for instance, the back button
     * and the search config
     */
    load(panelConfig?: PanelConfig): void {
        if (this.componentRef) {
            this.target().clear();
            this.componentRef.destroy();
        }

        this.panelRef.setTitle(undefined);

        if (!panelConfig) {
            this.panelRef.setBackButtonComponent(undefined);
        } else if (panelConfig.parent) {
            this.panelRef.setBackButtonComponent(panelConfig.parent);
        } else if (panelConfig.keepParent) {
            this.panelRef.setBackButtonComponent(this.currentPanelConfig);
        } else {
            this.panelRef.setBackButtonComponent(undefined);
        }

        this.panelRef.removeSearch();
        this.searchTerm = '';

        if (this.componentRef) {
            this.target().clear();
            this.componentRef.destroy();
        }
        const target = this.target();
        if (target && panelConfig?.component) {
            this.componentRef = target.createComponent(panelConfig.component);

            if (panelConfig.config) {
                for (const key in panelConfig.config) {
                    if (Object.hasOwn(panelConfig.config, key)) {
                        this.componentRef.setInput(key, panelConfig.config[key]);
                    }
                }
            }

            setTimeout(() => this.componentRef?.changeDetectorRef.markForCheck());
        }

        this.currentPanelConfig = panelConfig;
    }

    /**
     * Close the panel
     */
    close(): void {
        this.layoutService.setPanel(undefined);
    }

    /**
     * Return (load) to the component specified in `backButtonComponent$` of each component config
     */
    back(): void {
        this.layoutService.setPanel(this.panelRef.getBackButtonComponent());
    }
}
