import {AsyncPipe, NgTemplateOutlet} from '@angular/common';
import {Component, OnInit, ChangeDetectionStrategy, OnDestroy, ChangeDetectorRef, inject, input} from '@angular/core';
import {MatButton, MatIconButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatProgressSpinner} from '@angular/material/progress-spinner';
import {MatTooltip} from '@angular/material/tooltip';
import {Subscription, Observable, combineLatest, of as observableOf} from 'rxjs';
import {distinctUntilChanged, map, mergeScan} from 'rxjs/operators';
import {UserService, AsyncStringSanitizer} from '@geoengine/common';
import {CoreConfig} from '../../config.service';
import {LayoutService, SidenavConfig} from '../../layout.service';
import {OidcComponent} from '../../users/oidc/oidc.component';
import {SidenavRef} from '../sidenav-ref.service';

/**
 * Button config for the sidenav navigation
 *
 * The icon can be a name or an svg image.
 * Furthermore, there is the option to define observables that specify icon as well as color
 * upon user-defined events.
 */
/** The color role of a navigation button, set as the class `geoengine-<role>` */
export type NavigationButtonColor = 'primary' | 'tertiary' | 'error';

export interface NavigationButton {
    sidenavConfig?: SidenavConfig;
    icon: NavigationButtonIconName | NavigationButtonIconNameObservable | NavigationButtonIconSvg | NavigationButtonIconLoading;
    tooltip: string;
    colorObservable?: Observable<NavigationButtonColor | undefined>;
    tooltipObservable?: Observable<string>;
}

export interface NavigationButtonIcon {
    type: string;
}

export interface NavigationButtonIconName extends NavigationButtonIcon {
    type: 'icon';
    name: string;
}

export interface NavigationButtonIconSvg extends NavigationButtonIcon {
    type: 'svg';
    name: string;
}

export interface NavigationButtonIconNameObservable extends NavigationButtonIcon {
    type: 'observableIcon';
    name: Observable<string>;
}

export interface NavigationButtonIconLoading extends NavigationButtonIcon {
    type: 'loading';
}

/**
 * This component lists all buttons for the sidenav navigation.
 */
@Component({
    selector: 'geoengine-navigation',
    templateUrl: './navigation.component.html',
    styleUrls: ['./navigation.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [MatButton, MatIconButton, MatTooltip, MatIcon, MatProgressSpinner, AsyncPipe, AsyncStringSanitizer, NgTemplateOutlet],
})
export class NavigationComponent implements OnInit, OnDestroy {
    private layoutService = inject(LayoutService);
    private sidenavRef = inject(SidenavRef);
    private changeDetectorRef = inject(ChangeDetectorRef);

    /**
     * The navigation shows this array of buttons.
     */
    readonly buttons = input.required<Array<NavigationButton>>();

    /**
     * Whether the buttons show their tooltip as a label next to the icon, and mark the button of the open sidenav.
     */
    readonly labelled = input(false);

    private sidenavConfig?: SidenavConfig;
    private sidenavConfigSubscription?: Subscription;

    ngOnInit(): void {
        this.sidenavConfigSubscription = this.layoutService.getSidenavContentComponentStream().subscribe((sidenavConfig) => {
            this.sidenavConfig = sidenavConfig;
            this.changeDetectorRef.markForCheck();
        });
    }

    ngOnDestroy(): void {
        if (this.sidenavConfigSubscription) {
            this.sidenavConfigSubscription.unsubscribe();
        }
    }

    /**
     * Load a component into the sidenav, or close the sidenav if it already shows the component
     */
    toggleComponent(sidenavConfig: SidenavConfig): void {
        this.layoutService.setSidenavContentComponent(this.isActive(sidenavConfig) ? undefined : sidenavConfig);
    }

    /**
     * Whether the sidenav shows the component of `sidenavConfig`, or one that it opened
     */
    isActive(sidenavConfig?: SidenavConfig): boolean {
        if (!sidenavConfig || !this.sidenavConfig) {
            return false;
        }

        const currentComponent = this.sidenavConfig.component;
        const parentComponent = this.sidenavRef.getBackButtonComponent()?.component;
        return currentComponent === sidenavConfig.component || parentComponent === sidenavConfig.component;
    }

    /**
     * Map the sidenavConfig to a color role for the button
     */
    buttonColor(sidenavConfig?: SidenavConfig): NavigationButtonColor | undefined {
        // the labelled buttons mark the active button with a background instead
        if (this.labelled()) {
            return undefined;
        }

        return this.isActive(sidenavConfig) ? 'primary' : undefined;
    }

    /**
     * Default constructor for a login button in the navigation.
     */
    static createLoginButton(
        userService: UserService,
        layoutService: LayoutService,
        config: CoreConfig,
        loginSidenavConfig?: SidenavConfig,
    ): NavigationButton {
        loginSidenavConfig = loginSidenavConfig ?? {component: OidcComponent};
        return {
            sidenavConfig: loginSidenavConfig,
            icon: {
                type: 'observableIcon',
                name: userService.isGuestUserStream().pipe(map((isGuest) => (isGuest ? 'person_outline' : 'person'))),
            },
            tooltip: '',
            tooltipObservable: userService.isGuestUserStream().pipe(map((isGuest) => (isGuest ? 'Login' : 'User Account'))),
            colorObservable: combineLatest([userService.isGuestUserStream(), layoutService.getSidenavContentComponentStream()]).pipe(
                distinctUntilChanged(),
                mergeScan<[boolean, SidenavConfig | undefined], [boolean, NavigationButtonColor | undefined]>(
                    // abort inner observable when new source event arises
                    ([wasGuest, _state], [isGuest, sidenavConfig], _index) => {
                        if (sidenavConfig?.component === loginSidenavConfig?.component) {
                            return observableOf([isGuest, 'primary']);
                        } else if (!wasGuest && isGuest) {
                            // show the tertiary color for some time
                            return new Observable((observer) => {
                                observer.next([isGuest, 'tertiary']);
                                setTimeout(() => {
                                    observer.next([isGuest, undefined]);
                                    observer.complete();
                                }, config.DELAYS.GUEST_LOGIN_HINT);
                            });
                        } else {
                            return observableOf([isGuest, undefined]);
                        }
                    },
                    [true, 'tertiary'],
                ),
                map(([_wasGuest, state]) => state),
            ),
        };
    }

    static createLoadingButton(tooltip: string): NavigationButton {
        return {
            sidenavConfig: undefined,
            icon: {
                type: 'loading',
            },
            tooltip,
        };
    }

    static createAddDataButton(addDataConfig: SidenavConfig): NavigationButton {
        return {
            sidenavConfig: addDataConfig,
            icon: {
                type: 'icon',
                name: 'add_circle',
            },
            tooltip: 'Data',
        };
    }
}
