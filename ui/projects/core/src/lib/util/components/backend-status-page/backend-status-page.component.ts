import {ChangeDetectionStrategy, Component, computed, inject} from '@angular/core';
import {MatButton} from '@angular/material/button';
import {MatCard, MatCardHeader, MatCardTitle, MatCardContent, MatCardActions} from '@angular/material/card';
import {MatLine} from '@angular/material/grid-list';
import {MatIcon} from '@angular/material/icon';
import {MatListItem} from '@angular/material/list';
import {Router} from '@angular/router';
import {ErrorMessageComponent, UserService, FxLayoutDirective, FxLayoutAlignDirective} from '@geoengine/common';

/** The status of the backend, which the app shows while the backend is not available */
@Component({
    selector: 'geoengine-backend-status-page',
    templateUrl: './backend-status-page.component.html',
    styleUrls: ['./backend-status-page.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        ErrorMessageComponent,
        FxLayoutDirective,
        FxLayoutAlignDirective,
        MatCard,
        MatCardHeader,
        MatIcon,
        MatCardTitle,
        MatCardContent,
        MatListItem,
        MatLine,
        MatCardActions,
        MatButton,
    ],
})
export class BackendStatusPageComponent {
    private readonly userService = inject(UserService);
    private readonly router = inject(Router);

    protected readonly backendStatus = this.userService.backendStatus;
    protected readonly backendInfo = computed(() => (this.backendStatus().available ? this.userService.backendInfo() : undefined));

    async refresh(): Promise<void> {
        await this.userService.triggerBackendStatusUpdate();
    }

    /** Goes to the map, once the backend is available */
    async goBack(): Promise<void> {
        await this.userService.triggerBackendStatusUpdate();

        if (this.backendStatus().available) {
            await this.router.navigate(['/map']);
        }
    }
}
