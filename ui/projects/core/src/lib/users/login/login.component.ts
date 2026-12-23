import {ChangeDetectionStrategy, Component, OnInit, inject, signal} from '@angular/core';
import {required, form, FormField} from '@angular/forms/signals';
import {MatButton} from '@angular/material/button';
import {MatFormField, MatInput} from '@angular/material/input';
import {MatProgressSpinner} from '@angular/material/progress-spinner';
import {
    geoengineValidators,
    NotificationService,
    User,
    UserService,
    FxLayoutDirective,
    FxFlexDirective,
    ErrorMessageComponent,
    GeoEngineError,
} from '@geoengine/common';
import {CoreConfig} from '../../config.service';
import {PanelHeaderComponent} from '../../panel/panel-header/panel-header.component';

enum FormStatus {
    LoggedOut,
    LoggedIn,
    Loading,
}

@Component({
    selector: 'geoengine-login',
    templateUrl: './login.component.html',
    styleUrls: ['./login.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        ErrorMessageComponent,
        FormField,
        FxFlexDirective,
        FxLayoutDirective,
        MatButton,
        MatFormField,
        MatInput,
        MatProgressSpinner,
        PanelHeaderComponent,
    ],
})
export class LoginComponent implements OnInit {
    private readonly config = inject(CoreConfig);
    private readonly userService = inject(UserService);
    private readonly notificationService = inject(NotificationService);

    readonly FormStatus = FormStatus;

    readonly formStatus = signal<FormStatus>(FormStatus.Loading);

    readonly loginModel = signal({
        email: '',
        password: '',
    });
    readonly loginForm = form(this.loginModel, (schemaPath) => {
        required(schemaPath.email);
        required(schemaPath.password);

        geoengineValidators.keyword2(schemaPath.email, [this.config.USER.GUEST.NAME]);
    });

    readonly user = signal<User | undefined>(undefined);
    /** The error of the last failed login, e.g., wrong credentials */
    readonly loginError = signal<GeoEngineError | undefined>(undefined);

    ngOnInit(): void {
        void this.onInit();
    }

    async onInit(): Promise<void> {
        const session = await this.userService.waitForSession();

        if (!session.user || session.user.isGuest) {
            this.formStatus.set(FormStatus.LoggedOut);
        } else {
            this.user.set(session.user);
            this.formStatus.set(FormStatus.LoggedIn);
        }
    }

    async login(): Promise<void> {
        this.formStatus.set(FormStatus.Loading);

        try {
            const session = await this.userService.login({
                email: this.loginModel().email,
                password: this.loginModel().password,
            });

            this.user.set(session.user);
            this.loginError.set(undefined);
            this.formStatus.set(FormStatus.LoggedIn);
        } catch (error) {
            this.loginError.set(await GeoEngineError.from(error));
            this.loginForm.password().value.set('');
            this.formStatus.set(FormStatus.LoggedOut);
        }
    }

    async logout(): Promise<void> {
        this.formStatus.set(FormStatus.LoggedOut);

        // we log out by trying to perform a guest login
        // if this fails, we will get logged out
        try {
            await this.userService.guestLogin();
            this.loginForm.password().value.set('');
        } catch (error) {
            const geoEngineError = await GeoEngineError.from(error);
            // the backend refuses a guest login as `unauthorized` if anonymous access is disabled
            if (geoEngineError.code !== 'unauthorized') {
                this.notificationService.error(
                    `The backend is currently unavailable: ${geoEngineError.toText('Unknown error')}`,
                    geoEngineError,
                );
            }
        }
    }
}
