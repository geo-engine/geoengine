import {ChangeDetectionStrategy, Component, DestroyRef, inject} from '@angular/core';
import {MatIconButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {UserService} from '@geoengine/common';

/** The credits of the session, which it loads again regularly */
@Component({
    selector: 'geoengine-quota-info',
    templateUrl: './quota-info.component.html',
    styleUrls: ['./quota-info.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [MatIconButton, MatIcon],
})
export class QuotaInfoComponent {
    private readonly userService = inject(UserService);

    static readonly refreshTime: number = 30000;

    protected readonly sessionQuota = this.userService.sessionQuota;

    constructor() {
        this.refreshQuota();

        const refreshInterval = setInterval(() => this.refreshQuota(), QuotaInfoComponent.refreshTime);
        inject(DestroyRef).onDestroy(() => clearInterval(refreshInterval));
    }

    protected refreshQuota(): void {
        this.userService.refreshSessionQuota();
    }
}
