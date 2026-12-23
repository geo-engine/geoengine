import {Breakpoints} from '@angular/cdk/layout';
import {Component, DestroyRef, inject, input, ChangeDetectionStrategy, signal} from '@angular/core';
import {MatNavList, MatListItem} from '@angular/material/list';
import {MatSidenavContainer, MatSidenav, MatSidenavContent} from '@angular/material/sidenav';
import {MatToolbar} from '@angular/material/toolbar';
import {Router} from '@angular/router';
import {UserService} from '@geoengine/common';
import {AppConfig} from '../app-config.service';
import {DatasetsComponent} from '../datasets/datasets.component';
import {LayersComponent} from '../layers/layers.component';
import {ProvidersComponent} from '../providers/providers.component';

export enum NavigationType {
    Datasets = 'datasets',
    Layers = 'layers',
    Providers = 'providers',
}

@Component({
    selector: 'geoengine-manager-navigation',
    templateUrl: './navigation.component.html',
    styleUrls: ['./navigation.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        MatSidenavContainer,
        MatSidenav,
        MatToolbar,
        MatNavList,
        MatListItem,
        MatSidenavContent,
        DatasetsComponent,
        LayersComponent,
        ProvidersComponent,
    ],
})
export class NavigationComponent {
    private userService = inject(UserService);
    private router = inject(Router);
    readonly config = inject<AppConfig>(AppConfig);

    readonly logoutNavigation = input('/signin');

    private readonly handsetQuery = window.matchMedia(Breakpoints.Handset);
    /** Whether the screen is the one of a phone */
    readonly isHandset = signal(this.handsetQuery.matches);

    NavigationType = NavigationType;

    selectedType: NavigationType = NavigationType.Datasets;

    constructor() {
        const onChange = (event: MediaQueryListEvent): void => this.isHandset.set(event.matches);
        this.handsetQuery.addEventListener('change', onChange);
        inject(DestroyRef).onDestroy(() => this.handsetQuery.removeEventListener('change', onChange));
    }

    async logout(): Promise<void> {
        await this.userService.logout();
        const current = this.router.url ?? '';
        const returnUrl = current.split('?')[0];
        await this.router.navigate([this.logoutNavigation()], {queryParams: {returnUrl}});
    }

    toggleSelection(selection: NavigationType): void {
        this.selectedType = selection;
    }
}
