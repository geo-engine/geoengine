import {TestBed} from '@angular/core/testing';
import {provideRouter} from '@angular/router';
import {firstValueFrom} from 'rxjs';
import {afterEach, beforeEach, describe, expect, inject, it, vi} from 'vitest';
import {UserService} from './user.service';
import {until} from '../../../../../testing/integration';
import {CommonConfig, CommonConfigStructure} from '../config.service';
import {NotificationService} from '../notification.service';

/** The config of the apps, with the Geo Engine of the test instead of `assets/config.json` */
class TestConfig extends CommonConfig {
    protected override async loadConfigFile(): Promise<Partial<CommonConfigStructure>> {
        return await Promise.resolve({API_URL: inject('geoengineApiUrl')});
    }
}

/** The error notifications of the app, which the tests expect to be empty */
let errorNotifications: Array<string> = [];

/** Starts the user service of an app, which logs in as the user of the session in the local storage, or anonymously */
async function startApp(): Promise<UserService> {
    const config = new TestConfig();
    await config.load();

    TestBed.configureTestingModule({
        providers: [provideRouter([]), {provide: CommonConfig, useValue: config}, NotificationService, UserService],
    });

    vi.spyOn(TestBed.inject(NotificationService), 'error').mockImplementation((message: string) => {
        errorNotifications.push(message);
    });

    return TestBed.inject(UserService);
}

/** What the tests check of a session */
interface SessionSummary {
    readonly sessionToken: string;
    readonly email?: string;
}

/** The token of the current session, once there is one */
async function session(userService: UserService): Promise<string> {
    return (await until(() => sessionOf(userService))).sessionToken;
}

/** The key of the local storage that holds the session token */
function sessionKey(sessionToken: string): string {
    const key = Object.keys(localStorage).find((k) => localStorage.getItem(k) === sessionToken);
    if (!key) {
        throw new Error('the session token is not in the local storage');
    }
    return key;
}

/** The current session, if any */
function sessionOf(userService: UserService): SessionSummary | undefined {
    let current: SessionSummary | undefined;
    userService
        .getSessionOrUndefinedStream()
        .subscribe((s) => (current = s ? {sessionToken: s.sessionToken, email: s.user?.email} : undefined))
        .unsubscribe();
    return current;
}

describe('UserService with a Geo Engine', () => {
    beforeEach(() => {
        localStorage.clear();
        errorNotifications = [];
    });

    afterEach(() => {
        TestBed.resetTestingModule();
        expect(errorNotifications).toEqual([]);
    });

    it('keeps the anonymous session of a browser and replaces it once it is not valid anymore', async () => {
        const userService = await startApp();
        const sessionToken = await session(userService);

        expect(await firstValueFrom(userService.isGuestUserStream())).toBe(true);
        expect(await userService.isLoggedIn()).toBe(true);
        const key = sessionKey(sessionToken);

        TestBed.resetTestingModule();
        expect(await session(await startApp())).toBe(sessionToken);

        TestBed.resetTestingModule();
        localStorage.setItem(key, crypto.randomUUID());
        const restarted = await startApp();

        expect(await session(restarted)).not.toBe(sessionToken);
        expect(await firstValueFrom(restarted.isGuestUserStream())).toBe(true);
    });

    it('registers a user, who logs in with the right password only and stays logged in', async () => {
        const userService = await startApp();
        const anonymousSessionToken = await session(userService);
        const email = `ui-test-${crypto.randomUUID()}@example.com`;
        await userService.registerUser({email, password: 'secret-password', realName: 'UI Test'});

        await expect(userService.login({email, password: 'wrong password'})).rejects.toThrow();
        expect(sessionOf(userService)?.sessionToken).toBe(anonymousSessionToken);

        const loggedIn = await userService.login({email, password: 'secret-password'});
        expect(loggedIn.user?.email).toBe(email);
        expect(await firstValueFrom(userService.isGuestUserStream())).toBe(false);

        TestBed.resetTestingModule();
        const restarted = await startApp();
        expect(await until(() => sessionOf(restarted)?.email)).toBe(email);
    });

    it('ends the session in the backend on a guest login and on logout', async () => {
        const userService = await startApp();
        const sessionToken = await session(userService);
        const key = sessionKey(sessionToken);

        const guestSession = await userService.guestLogin();
        expect(guestSession.sessionToken).not.toBe(sessionToken);
        expect(sessionOf(userService)?.sessionToken).toBe(guestSession.sessionToken);

        await userService.logout();
        expect(sessionOf(userService)).toBeUndefined();
        expect(Object.values(localStorage)).not.toContain(guestSession.sessionToken);

        // the backend does not accept the ended sessions anymore, so the app starts a new one
        for (const endedSessionToken of [sessionToken, guestSession.sessionToken]) {
            TestBed.resetTestingModule();
            localStorage.setItem(key, endedSessionToken);
            const restarted = await startApp();
            expect(await session(restarted)).not.toBe(endedSessionToken);
        }
    });
});
