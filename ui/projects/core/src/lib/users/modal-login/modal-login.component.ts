import {ChangeDetectionStrategy, Component, inject, signal} from '@angular/core';
import {form, FormField, FormRoot, required} from '@angular/forms/signals';
import {MatButton} from '@angular/material/button';
import {MatDialogRef} from '@angular/material/dialog';
import {MatFormField, MatInput} from '@angular/material/input';
import {Session, User, geoengineValidators} from '@geoengine/common';
import {CoreConfig} from '../../config.service';

export interface UserLogin {
    email: string;
    password: string;
}

@Component({
    selector: 'geoengine-modal-login',
    templateUrl: './modal-login.component.html',
    styleUrls: ['./modal-login.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [FormRoot, FormField, MatFormField, MatInput, MatButton],
})
export class ModalLoginComponent {
    private readonly config = inject(CoreConfig);
    private readonly dialogRef = inject<MatDialogRef<ModalLoginComponent>>(MatDialogRef);

    readonly model = signal<UserLogin>({email: '', password: ''});
    readonly loginForm = form(
        this.model,
        (path) => {
            required(path.email);
            geoengineValidators.keyword2(path.email, [this.config.USER.GUEST.NAME]);
            required(path.password);
        },
        {submission: {action: async (): Promise<void> => this.login()}},
    );

    user?: User;
    readonly invalidCredentials = signal(false);

    loginCallback!: (credential: UserLogin) => Promise<Session>;

    async login(): Promise<void> {
        try {
            const session = await this.loginCallback(this.model());
            this.user = session.user;
            this.invalidCredentials.set(false);
            this.dialogRef.close();
        } catch {
            this.invalidCredentials.set(true);
            this.loginForm.password().value.set('');
        }
    }
}
