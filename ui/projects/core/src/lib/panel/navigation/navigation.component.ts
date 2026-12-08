import {NgTemplateOutlet} from '@angular/common';
import {Component, ChangeDetectionStrategy, Signal, computed, effect, inject, input, isSignal, signal} from '@angular/core';
import {MatButton, MatIconButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatMenu, MatMenuItem, MatMenuTrigger} from '@angular/material/menu';
import {MatProgressSpinner} from '@angular/material/progress-spinner';
import {MatTooltip} from '@angular/material/tooltip';
import {UserService} from '@geoengine/common';
import {CoreConfig} from '../../config.service';
import {LayoutService, PanelConfig} from '../../layout.service';
import {OidcComponent} from '../../users/oidc/oidc.component';

/** The color role of a navigation button, set as the class `geoengine-<role>` */
export type NavigationButtonColor = 'primary' | 'tertiary' | 'error';

/** A text of a navigation button, fixed or changing, e.g., with the name of the workspace */
export type NavigationButtonText = string | Signal<string>;

/**
 * Button config for the panel navigation
 *
 * The icon can be a name or an svg image. The name of the icon, the tooltip and the color may change, e.g., with the
 * login of the user.
 */
export interface NavigationButton {
    panelConfig?: PanelConfig;
    icon: NavigationButtonIconName | NavigationButtonIconSvg | NavigationButtonIconLoading;
    tooltip: NavigationButtonText;
    /** The color role of the button, instead of marking it while its panel is open */
    color?: Signal<NavigationButtonColor | undefined>;
}

export interface NavigationButtonIconName {
    type: 'icon';
    name: NavigationButtonText;
}

export interface NavigationButtonIconSvg {
    type: 'svg';
    name: string;
}

export interface NavigationButtonIconLoading {
    type: 'loading';
}

/**
 * This component lists all buttons for the panel navigation.
 */
@Component({
    selector: 'geoengine-navigation',
    templateUrl: './navigation.component.html',
    styleUrls: ['./navigation.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [MatButton, MatIconButton, MatTooltip, MatIcon, MatProgressSpinner, NgTemplateOutlet, MatMenu, MatMenuItem, MatMenuTrigger],
})
export class NavigationComponent {
    private layoutService = inject(LayoutService);

    /**
     * The navigation shows this array of buttons.
     */
    readonly buttons = input.required<Array<NavigationButton>>();

    /**
     * Whether the buttons show their tooltip as a label next to the icon, and mark the button of the open panel.
     */
    readonly labelled = input(false);

    /** Whether the navigation shows its buttons in a menu behind one button, e.g., in a narrow top bar */
    readonly collapsed = input(false);

    /** The name of the button of the menu of a collapsed navigation */
    readonly menuLabel = input('More');

    /** Whether the panel shows the component of one of the buttons, so that the button of the menu marks it */
    readonly isAnyActive = computed(() => this.buttons().some((button) => this.isActive(button.panelConfig)));

    /**
     * Load a component into the panel, or close the panel if it shows exactly this component.
     * If it shows a component that this one opened, e.g., a sub collection of the data catalog, it goes back to this one.
     */
    toggleComponent(panelConfig: PanelConfig): void {
        const shown = this.layoutService.visiblePanel()?.component === panelConfig.component;
        this.layoutService.setPanel(shown ? undefined : panelConfig);
    }

    /**
     * Whether the panel shows the component of `panelConfig`, or one that it opened.
     * A panel that the map mode hides is not active, so that its button shows it again.
     */
    isActive(panelConfig?: PanelConfig): boolean {
        const visiblePanelConfig = this.layoutService.visiblePanel();
        if (!panelConfig || !visiblePanelConfig) {
            return false;
        }

        const currentComponent = visiblePanelConfig.component;
        const parentComponent = this.layoutService.backPanel()?.component;
        return currentComponent === panelConfig.component || parentComponent === panelConfig.component;
    }

    /** The text of a fixed or a changing text of a button */
    text(text: NavigationButtonText): string {
        return isSignal(text) ? text() : text;
    }

    /**
     * Map the panelConfig to a color role for the button
     */
    buttonColor(panelConfig?: PanelConfig): NavigationButtonColor | undefined {
        // the labelled buttons mark the active button with a background instead
        if (this.labelled()) {
            return undefined;
        }

        return this.isActive(panelConfig) ? 'primary' : undefined;
    }

    /**
     * Default constructor for a login button in the navigation. Call it in an injection context, e.g., a constructor.
     * After a logout, the button shows the tertiary color for a while, as a hint to log in again.
     */
    static createLoginButton(config: CoreConfig, loginPanelConfig: PanelConfig = {component: OidcComponent}): NavigationButton {
        const userService = inject(UserService);
        const layoutService = inject(LayoutService);

        const loginHint = signal(false);
        let wasGuest = true;
        effect((onCleanup) => {
            const isGuest = userService.isGuestUser();
            if (!wasGuest && isGuest) {
                loginHint.set(true);
                const timeout = setTimeout(() => loginHint.set(false), config.DELAYS.GUEST_LOGIN_HINT);
                onCleanup(() => clearTimeout(timeout));
            } else {
                loginHint.set(false);
            }
            wasGuest = isGuest;
        });

        return {
            panelConfig: loginPanelConfig,
            icon: {type: 'icon', name: computed(() => (userService.isGuestUser() ? 'person_outline' : 'person'))},
            tooltip: computed(() => (userService.isGuestUser() ? 'Login' : 'User Account')),
            color: computed(() => {
                if (layoutService.visiblePanel()?.component === loginPanelConfig.component) {
                    return 'primary';
                }
                return loginHint() ? 'tertiary' : undefined;
            }),
        };
    }

    static createLoadingButton(tooltip: string): NavigationButton {
        return {
            panelConfig: undefined,
            icon: {
                type: 'loading',
            },
            tooltip,
        };
    }

    static createAddDataButton(addDataConfig: PanelConfig): NavigationButton {
        return {
            panelConfig: addDataConfig,
            icon: {
                type: 'icon',
                name: 'add_circle',
            },
            tooltip: 'Data',
        };
    }
}
