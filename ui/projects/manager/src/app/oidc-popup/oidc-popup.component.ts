import {KeyValuePipe, Location} from '@angular/common';
import {Component, computed, effect, inject, isDevMode, signal, ChangeDetectionStrategy} from '@angular/core';
import {ActivatedRoute, Router} from '@angular/router';
import {AppConfig} from '../app-config.service';

export interface OidcPopupMessage {
    oidcParams: [string, string][];
}

@Component({
    selector: 'geoengine-oidc-popup',
    templateUrl: './oidc-popup.component.html',
    styleUrls: ['./oidc-popup.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [KeyValuePipe],
})
export class OidcPopupComponent {
    protected readonly config = inject<AppConfig>(AppConfig);

    protected readonly location = inject(Location);
    protected readonly router = inject(Router);
    protected readonly route = inject(ActivatedRoute);

    /** The parameters the identity provider redirected with */
    readonly params = signal<Map<string, string>>(
        new Map(Object.entries(this.route.snapshot.queryParams).map(([key, value]) => [key, value as string])),
    );

    readonly isError = computed(() => this.params().has('error'));
    readonly isDebugMode = isDevMode();

    constructor() {
        effect(() => {
            const params = this.params();
            if (params.size === 0) return;

            window.postMessage({oidcParams: Array.from(params.entries())}, '*');
        });
    }
}
