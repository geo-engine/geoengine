import {Injectable, inject} from '@angular/core';
import {ActivatedRouteSnapshot, RouterStateSnapshot} from '@angular/router';
import {CommonConfig} from '../../config.service';

@Injectable({
    providedIn: 'root',
})
export class CanRegisterGuard {
    private readonly config = inject(CommonConfig);

    canActivate(_route: ActivatedRouteSnapshot, _state: RouterStateSnapshot): boolean {
        return this.config.USER.REGISTRATION_AVAILABLE;
    }
}
