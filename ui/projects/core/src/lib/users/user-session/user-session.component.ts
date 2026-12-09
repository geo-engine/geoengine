import {Clipboard} from '@angular/cdk/clipboard';
import {ChangeDetectionStrategy, Component, inject} from '@angular/core';
import {MatIconButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {NotificationService, UserService} from '@geoengine/common';

@Component({
    selector: 'geoengine-user-session',
    templateUrl: './user-session.component.html',
    styleUrls: ['./user-session.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [MatIconButton, MatIcon],
})
export class UserSessionComponent {
    protected readonly clipboard = inject(Clipboard);
    protected readonly notificationService = inject(NotificationService);

    protected readonly session = inject(UserService).session;

    copySessionTokenToClipboard(): void {
        const session = this.session();
        if (session) {
            this.clipboard.copy(session.sessionToken);
            this.notificationService.info('Session token copied to clipboard: ' + session.sessionToken);
        }
    }
}
