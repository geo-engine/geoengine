import {Injectable, inject} from '@angular/core';
import {ActivatedRouteSnapshot, RouterStateSnapshot, UrlTree, Router} from '@angular/router';
import {UserService} from '../../user/user.service';

/** Leads to the status page of the backend while it is not available */
@Injectable({
    providedIn: 'root',
})
export class BackendAvailableGuard {
    private readonly userService = inject(UserService);
    private readonly router = inject(Router);

    async canActivate(_route: ActivatedRouteSnapshot, _state: RouterStateSnapshot): Promise<boolean | UrlTree> {
        const status = await this.userService.waitForBackendCheck();
        return status.available ? true : this.router.parseUrl('/backend-status');
    }
}
