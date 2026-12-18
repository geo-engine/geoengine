import {Injectable} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {provideRouter} from '@angular/router';
import {utc} from 'moment';
import {afterEach, describe, expect, it, vi} from 'vitest';
import {Configuration} from '@geoengine/api-client';
import {CommonConfig} from '../config.service';
import {NotificationService} from '../notification.service';
import {Session} from './session.model';
import {UserService} from './user.service';

/** A user service whose session the test sets, as a login would */
@Injectable()
class TestUserService extends UserService {
    startSession(session: Session): void {
        this.setSession(session);
    }
}

const SESSION: Session = {
    sessionToken: 'token',
    apiConfiguration: new Configuration({accessToken: 'token'}),
    validUntil: utc().add(1, 'hour'),
};

function setUp(): TestUserService {
    // no backend in this test
    vi.spyOn(UserService.prototype, 'triggerBackendStatusUpdate').mockResolvedValue();

    TestBed.configureTestingModule({
        providers: [
            provideRouter([]),
            {provide: CommonConfig, useValue: {}},
            NotificationService,
            {provide: UserService, useClass: TestUserService},
        ],
    });

    return TestBed.inject(UserService) as TestUserService;
}

describe('UserService', () => {
    afterEach(() => {
        vi.restoreAllMocks();
        localStorage.clear();
    });

    it('saves the session in the browser', async () => {
        const userService = setUp();

        userService.startSession(SESSION);

        expect(await userService.waitForSessionCheck()).toBe(SESSION);
        expect(localStorage.getItem(userService.getBaseHrefBasedKey() + UserService.SESSION_KEY_SUFFIX)).toBe('token');
    });

    it('ends the session check even if it cannot save the session in the browser', async () => {
        const userService = setUp();
        // like an app without `<base href>`
        vi.spyOn(userService, 'getSpaBaseHref').mockImplementation(() => {
            throw new Error("base_href must start with '/'");
        });
        vi.spyOn(console, 'error').mockImplementation(() => undefined);

        const sessionCheck = userService.waitForSessionCheck();
        const loggedIn = userService.isLoggedIn();
        const session = userService.waitForSession();
        userService.startSession(SESSION);

        expect(await sessionCheck).toBe(SESSION);
        expect(await loggedIn).toBe(true);
        expect(await session).toBe(SESSION);
    });
});
