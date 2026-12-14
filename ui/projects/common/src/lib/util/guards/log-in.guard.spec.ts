import {TestBed} from '@angular/core/testing';
import {ActivatedRouteSnapshot, provideRouter, Router, RouterStateSnapshot, UrlTree} from '@angular/router';
import {describe, expect, it} from 'vitest';
import {UserService} from '../../user/user.service';
import {LogInGuard} from './log-in.guard';

describe('LogInGuard', () => {
    function canActivate(isLoggedIn: boolean, url: string): Promise<boolean | UrlTree> {
        TestBed.configureTestingModule({
            providers: [
                provideRouter([]),
                {provide: UserService, useValue: {isLoggedIn: (): Promise<boolean> => Promise.resolve(isLoggedIn)}},
            ],
        });
        return TestBed.inject(LogInGuard).canActivate({} as ActivatedRouteSnapshot, {url} as RouterStateSnapshot);
    }

    it('lets a logged-in user through', async () => {
        expect(await canActivate(true, '/map')).toBe(true);
    });

    it('sends a user to the sign-in with the whole URL to return to, so that e.g. the time of EOdyssey survives the login', async () => {
        const url = '/map/layers?date=2026-04-01&source=sentinel&preset=true-color';

        const result = await canActivate(false, url);

        expect(TestBed.inject(Router).serializeUrl(result as UrlTree)).toBe(`/signin?returnUrl=${encodeURIComponent(url)}`);
        expect((result as UrlTree).queryParams['returnUrl']).toBe(url);
    });
});
