import {Injectable, inject} from '@angular/core';
import {ActivatedRouteSnapshot, RouterStateSnapshot, UrlTree, Router} from '@angular/router';
import {UserService} from '../../user/user.service';

@Injectable({
    providedIn: 'root',
})
export class LogInGuard {
    private readonly userService = inject(UserService);
    private router = inject(Router);

    async canActivate(_route: ActivatedRouteSnapshot, state: RouterStateSnapshot): Promise<boolean | UrlTree> {
        if (await this.userService.isLoggedIn()) {
            return true;
        }
        return this.router.createUrlTree(['/signin'], {queryParams: {returnUrl: state.url}});
    }
}
