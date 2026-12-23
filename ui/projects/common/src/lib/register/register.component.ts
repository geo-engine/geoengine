import {ChangeDetectionStrategy, Component, input, inject, signal} from '@angular/core';
import {email, form, FormField, FormRoot, minLength, required} from '@angular/forms/signals';
import {MatButton} from '@angular/material/button';
import {MatCard, MatCardHeader, MatCardSubtitle, MatCardContent, MatCardActions} from '@angular/material/card';
import {MatFormField, MatInput, MatHint} from '@angular/material/input';
import {MatProgressSpinner} from '@angular/material/progress-spinner';
import {Router, RouterLink} from '@angular/router';
import {CommonConfig} from '../config.service';
import {NotificationService} from '../notification.service';
import {UserService} from '../user/user.service';
import {ErrorMessageComponent} from '../util/components/error-message.component';
import {FxLayoutDirective, FxLayoutAlignDirective, FxLayoutGapDirective} from '../util/directives/flexbox-legacy.directive';
import {GeoEngineError} from '../util/errors';
import {geoengineValidators} from '../util/form.validators';

@Component({
    selector: 'geoengine-register',
    templateUrl: './register.component.html',
    styleUrls: ['./register.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        ErrorMessageComponent,
        FormRoot,
        FormField,
        FxLayoutDirective,
        FxLayoutAlignDirective,
        MatCard,
        MatCardHeader,
        MatCardSubtitle,
        MatCardContent,
        MatFormField,
        MatInput,
        MatHint,
        MatProgressSpinner,
        MatCardActions,
        FxLayoutGapDirective,
        MatButton,
        RouterLink,
    ],
})
export class RegisterComponent {
    readonly config = inject(CommonConfig);
    private readonly userService = inject(UserService);
    private readonly notificationService = inject(NotificationService);
    private readonly router = inject(Router);

    readonly PASSWORD_MIN_LENGTH = 8;

    readonly loginRedirect = input('/map');

    readonly registrationError = signal<GeoEngineError | undefined>(undefined);

    readonly model = signal({name: '', email: '', password: ''});
    readonly registrationForm = form(
        this.model,
        (path) => {
            required(path.name);
            required(path.email);
            email(path.email);
            geoengineValidators.keyword2(path.email, [this.config.USER.GUEST.NAME]);
            required(path.password);
            minLength(path.password, this.PASSWORD_MIN_LENGTH);
        },
        {submission: {action: async (): Promise<void> => this.register()}},
    );

    async register(): Promise<void> {
        this.registrationError.set(undefined);

        const {name: realName, email: userEmail, password} = this.model();

        try {
            await this.userService.registerUser({
                email: userEmail,
                password,
                realName,
            });

            this.notificationService.info('Registration successful!');
            await this.redirectToMainView();
        } catch (error) {
            this.registrationError.set(await GeoEngineError.from(error));
        }
    }

    async redirectToMainView(): Promise<void> {
        await this.router.navigate([this.loginRedirect()]);
    }
}
