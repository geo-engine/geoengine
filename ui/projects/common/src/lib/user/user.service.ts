import {Location} from '@angular/common';
import {HttpErrorResponse} from '@angular/common/http';
import {Injectable, Signal, computed, inject, resource, signal} from '@angular/core';
import {ActivatedRoute, Router} from '@angular/router';
import {utc} from 'moment';
import {
    ComputationQuota,
    AuthCodeRequestURL,
    Configuration,
    DefaultConfig,
    OperatorQuota,
    GeneralApi,
    RoleDescription,
    ServerInfo,
    SessionApi,
    UserApi,
    UserSession,
    ProcessingGraphsApi,
} from '@geoengine/api-client';
import {CommonConfig} from '../config.service';
import {UUID} from '../datasets/dataset.model';
import {NotificationService} from '../notification.service';
import {errorMessage} from '../util/conversions';
import {Session} from './session.model';
import {BackendStatus, Quota, User} from './user.model';

/** Promises that wait for a value, e.g., for the first session, until it is there */
class Waiters<T> {
    private resolvers: Array<(value: T) => void> = [];

    wait(): Promise<T> {
        return new Promise((resolve) => this.resolvers.push(resolve));
    }

    resolve(value: T): void {
        for (const resolve of this.resolvers.splice(0)) resolve(value);
    }
}

/**
 * A service that is responsible for retrieving user information and modifying the current user.
 */
@Injectable({
    providedIn: 'root',
})
export class UserService {
    static readonly OIDC_RESTORE_ROUTE_KEY = 'oidcRestoreRoute';
    static readonly IS_HASH_SUFFIX = '#/';
    static readonly SESSION_KEY_SUFFIX = 'session';

    protected readonly config = inject(CommonConfig);
    protected readonly notificationService = inject(NotificationService);
    protected readonly router = inject(Router);
    protected readonly activatedRoute = inject(ActivatedRoute);
    protected readonly location = inject(Location);

    private readonly _session = signal<Session | undefined>(undefined);
    private readonly _isSessionChecked = signal(false);
    private readonly sessionWaiters = new Waiters<Session>();
    private readonly sessionCheckWaiters = new Waiters<Session | undefined>();

    private readonly _backendStatus = signal<BackendStatus>({available: false, initial: true});
    private readonly backendStatusWaiters = new Waiters<BackendStatus>();
    private readonly _backendInfo = signal<ServerInfo | undefined>(undefined);
    private readonly sessionQuotaResource = resource<Quota | undefined, {userApi: UserApi; refresh: void} | undefined>({
        // update quota when session changes or update is triggered; stay idle without a session to avoid a 401
        params: () => {
            const refresh = this.refreshSessionQuota$();
            if (!this.sessionToken()) return undefined;
            return {userApi: this.userApi(), refresh};
        },
        loader: async ({params: {userApi}}): Promise<Quota | undefined> => {
            try {
                return Quota.fromDict(await userApi.quotaHandler());
            } catch {
                return undefined;
            }
        },
    });
    protected readonly refreshSessionQuota$ = signal<void>(undefined, {equal: () => false});

    /** The current session, `undefined` while there is none, e.g., while the app starts or after a logout */
    readonly session = this._session.asReadonly();
    /** Whether the app has checked if there is a session, i.e., it has restored one, created one or found that there is none */
    readonly isSessionChecked = this._isSessionChecked.asReadonly();
    readonly sessionToken = computed(() => this.session()?.sessionToken);

    /** Whether the backend is available, `initial` until the first check answered */
    readonly backendStatus = this._backendStatus.asReadonly();
    /** The information about the backend, once it is available */
    readonly backendInfo = this._backendInfo.asReadonly();

    /**
     * The quota of the session, `undefined` without a session or if the backend does not use quotas.
     * {@link refreshSessionQuota} loads it again.
     */
    readonly sessionQuota: Signal<Quota | undefined> = this.sessionQuotaResource.value.asReadonly();

    /** Whether the user is a guest, i.e., not logged in with an email and a name */
    readonly isGuestUser = computed(() => {
        const user = this.session()?.user;
        return !user?.email || !user.realName;
    });

    readonly userApi = computed<UserApi>(() => {
        const sessionToken = this.sessionToken();
        if (!sessionToken) return new UserApi(); // to prevent undefined
        return new UserApi(apiConfigurationWithAccessKey(sessionToken));
    });
    readonly sessionApi = computed<SessionApi>(() => {
        const sessionToken = this.sessionToken();
        if (!sessionToken) return new SessionApi(); // to prevent undefined
        return new SessionApi(apiConfigurationWithAccessKey(sessionToken));
    });
    readonly backendApi = computed<GeneralApi>(() => {
        const sessionToken = this.sessionToken();
        if (!sessionToken) return new GeneralApi(); // to prevent undefined
        return new GeneralApi(apiConfigurationWithAccessKey(sessionToken));
    });
    readonly processingGraphAPI = computed<ProcessingGraphsApi>(() => {
        const sessionToken = this.sessionToken();
        if (!sessionToken) return new ProcessingGraphsApi(); // to prevent undefined
        return new ProcessingGraphsApi(apiConfigurationWithAccessKey(sessionToken));
    });

    private readonly roleDescriptionsResource = resource({
        // stay idle without a session to avoid a 401
        params: () => (this.sessionToken() ? this.userApi() : undefined),
        loader: ({params: userApi}) => userApi.getRoleDescriptions().catch(() => undefined),
    });
    /** The roles of the user, `undefined` without a session */
    readonly roleDescriptions: Signal<Array<RoleDescription> | undefined> = this.roleDescriptionsResource.value.asReadonly();

    protected logoutCallback?: () => void;
    protected sessionInitialized = false;

    // get oidc paramters from url before routing is enabled
    private readonly oidcParams = this.getOidcParametersFromUrl();

    constructor() {
        void this.triggerBackendStatusUpdate();
    }

    /** Loads the info of an available backend; without it, the app still checks the session */
    async setBackendInfo(status: BackendStatus): Promise<void> {
        if (!status.available) return;

        try {
            const info = await this.backendApi().serverInfoHandler();
            this._backendInfo.set(info);
        } catch (error) {
            this.notificationService.error(`Could not load the info of the backend: ${errorMessage(error)}`);
        }
    }

    async tryLogin(
        status: BackendStatus,
        oidcParams:
            | {
                  sessionState: string;
                  code: string;
                  state: string;
              }
            | undefined,
    ): Promise<void> {
        // if the backend is not ready, we cannot do anything
        if (status.initial) {
            return;
        }

        if (!status.available) {
            if (this.sessionInitialized) {
                this.notificationService.error('Session close caused by backend shutdown');
            } else {
                this.notificationService.error('Backend is not available');
            }

            this.sessionInitialized = false;
            this.setSession(undefined);
            return;
        }

        this.sessionInitialized = true;

        const oidcRestoreRoute = sessionStorage.getItem(UserService.OIDC_RESTORE_ROUTE_KEY);
        if (oidcParams && oidcRestoreRoute) {
            const sess = await this.oidcLogin(oidcParams);
            this.setSession(sess);
            await this.router.navigateByUrl(oidcRestoreRoute);
        } else {
            try {
                // restore old session if possible
                const session = await this.sessionFromBrowser(this.config.USER.AUTO_GUEST_LOGIN);
                this.setSession(session);
                // eslint-disable-next-line @typescript-eslint/no-explicit-any
            } catch (error: any) {
                // only show error if we did not expect it
                if (
                    error instanceof HttpErrorResponse &&
                    error.error &&
                    typeof error.error === 'object' &&
                    'error' in error.error &&
                    (error.error as {error?: string}).error !== 'Unauthorized'
                ) {
                    this.notificationService.error(error.message);
                }
                this.setSession(undefined);
            }
        }
    }

    /** Checks whether the backend is available, and then logs in or ends the session */
    async triggerBackendStatusUpdate(): Promise<void> {
        let status: BackendStatus;
        try {
            await this.backendApi().availableHandler();
            status = {available: true};
        } catch (error) {
            status = {available: false, httpError: error as HttpErrorResponse};
        }

        this._backendStatus.set(status);
        this.backendStatusWaiters.resolve(status);

        await this.setBackendInfo(status);
        await this.tryLogin(status, this.oidcParams);
    }

    /** The status of the backend, once the first check answered */
    async waitForBackendCheck(): Promise<BackendStatus> {
        const status = this._backendStatus();
        return status.initial ? await this.backendStatusWaiters.wait() : status;
    }

    async sessionFromBrowser(fallbackToGuest: boolean): Promise<Session | undefined> {
        try {
            return await this.restoreSessionFromBrowser();
        } catch {
            if (fallbackToGuest) {
                return this.createGuestUser();
            } else {
                return undefined;
            }
        }
    }

    async createGuestUser(): Promise<Session> {
        const response = await new SessionApi().anonymousHandler();
        return this.sessionFromDict(response);
    }

    /** The current session, or the next one if there is none, e.g., while the app starts or until the user logs in */
    async waitForSession(): Promise<Session> {
        return this._session() ?? (await this.sessionWaiters.wait());
    }

    /** The token of the current session, or of the next one if there is none, e.g., for a request */
    async getSessionToken(): Promise<UUID> {
        return (await this.waitForSession()).sessionToken;
    }

    /** An API of the backend for the current session, or for the next one if there is none */
    async api<T>(api: new (configuration: Configuration) => T): Promise<T> {
        return new api((await this.waitForSession()).apiConfiguration);
    }

    /** The session, or `undefined` if there is none, once the app has checked it (see {@link isSessionChecked}) */
    async waitForSessionCheck(): Promise<Session | undefined> {
        return this._isSessionChecked() ? this._session() : await this.sessionCheckWaiters.wait();
    }

    /** Loads the quota of the session again, e.g., after a computation */
    refreshSessionQuota(): void {
        this.refreshSessionQuota$.set();
    }

    /**
     * This calls Angulars prepareExternalUrl for route "/".
     * @returns the url string
     **/
    getSpaExternalUrl(): string {
        return this.location.prepareExternalUrl('/');
    }

    /**
     * This returns the url incl. base path of the single page application.
     * We use it for routung and restoring after OIDC login.
     * In most cases it is 'https://abc.app.geoengine.io/'.
     * If angulars '--base-href=something' is used, it is 'https://abc.app.geoengine.io/something/'.
     *
     * @returns the url string
     */
    getSpaExternalUrlWithDomain(): string {
        return window.location.origin + this.getSpaBaseHref();
    }

    /**
     * This returns only the APP_BASE_HREF of the application.
     * Since the APP_BASE_HREF is not directly accessable, we get it from the external url.
     * @returns the APP_BASE_HREF
     */
    getSpaBaseHref(): string {
        const baseHrefUrl = this.getSpaExternalUrl();
        if (!baseHrefUrl.startsWith('/')) {
            // Angular allows to set APP_BASE_HREF to start with the origin. If that happens, this must be covered here!
            throw new Error("base_href must start with '/'");
        }
        if (baseHrefUrl.endsWith('#')) {
            return baseHrefUrl.substring(0, baseHrefUrl.length - 2);
        }
        return baseHrefUrl;
    }

    /**
     * For local storage we use the APP_BASE_HREF as part of the key. (To be able to use multiple apps with one domain?)
     * To get a uniform key, we replace '/' and '-' with '_'.
     * @returns APP_BASE_HREF with '/' and '-' replaces by '_'.
     */
    getBaseHrefBasedKey(): string {
        //
        return this.getSpaBaseHref().replace(/\//g, '_').replace(/-/g, '_');
    }

    /**
     * This allows to identify if hash or path routing is used.
     * @returns 'true' if hash based routing is used.
     */
    isHashRouting(): boolean {
        return this.getSpaExternalUrl().endsWith(UserService.IS_HASH_SUFFIX);
    }

    /**
     * Login using user credentials. If it was successful, set a new user.
     *
     * @param credentials.user The user name.
     * @param credentials.password The user's password.
     * @returns a 'Session' if login completes. Throws otherwise.
     */
    async login(userCredentials: {email: string; password: string}): Promise<Session> {
        const response = await new SessionApi().loginHandler({
            userCredentials,
        });
        const session = this.sessionFromDict(response);

        this.setSession(session);

        return session;
    }

    async guestLogin(): Promise<Session> {
        const oldSession = await this.waitForSessionCheck();

        if (oldSession) {
            await new SessionApi(oldSession.apiConfiguration).logoutHandler();
        }

        try {
            const session = await this.createGuestUser();
            this.setSession(session);

            return session;
        } catch (error) {
            // failing on a guest login means we cannot do it,
            // so we are logged out
            this.setSession(undefined);
            throw error;
        }
    }

    /** Ends the session in the backend and forgets it in the browser */
    async logout(): Promise<void> {
        const session = await this.waitForSessionCheck();
        this.setSession(undefined);

        if (session) {
            try {
                await new SessionApi(session.apiConfiguration).logoutHandler();
            } catch {
                // the session is already invalid in the backend, e.g., because it expired
            }
        }
    }

    async computationsQuota(offset: number, limit: number): Promise<ComputationQuota[]> {
        return this.userApi().computationsQuotaHandler({
            offset,
            limit,
        });
    }

    async computationQuota(computation: UUID): Promise<OperatorQuota[]> {
        return this.userApi().computationQuotaHandler({
            computation,
        });
    }

    async createSessionWithToken(sessionToken: UUID): Promise<Session> {
        const response = await new SessionApi(apiConfigurationWithAccessKey(sessionToken)).sessionHandler();

        const session = this.sessionFromDict(response);

        this.setSession(session);

        return session;
    }

    /**
     * Login using user credentials. If it was successful, set a new user.
     *
     * @param session.user The user name.
     * @param session.password The user's password.
     * @returns `true` if the session is valid, `false` otherwise.
     */
    async isSessionValid(session: Session): Promise<boolean> {
        try {
            await new SessionApi(session.apiConfiguration).sessionHandler();
            return true;
        } catch {
            return false;
        }
    }

    async isLoggedIn(): Promise<boolean> {
        return (await this.waitForSessionCheck()) !== undefined;
    }

    /**
     * This callback is called when the user is logged out.
     * This can be used to re-route to login pages.
     */
    setLogoutCallback(callback: () => void): void {
        this.logoutCallback = callback;
    }

    oidcInit(oidcRestoreRoute: string): Promise<AuthCodeRequestURL> {
        sessionStorage.setItem(UserService.OIDC_RESTORE_ROUTE_KEY, oidcRestoreRoute);

        return new SessionApi().oidcInit({
            redirectUri: this.getSpaExternalUrlWithDomain(),
        });
    }

    oidcLogin(request: {sessionState: string; code: string; state: string}): Promise<Session> {
        const sess = new SessionApi()
            .oidcLogin({
                authCodeResponse: request,
                redirectUri: this.getSpaExternalUrlWithDomain(),
            })
            .then((response) => {
                const session = this.sessionFromDict(response);
                sessionStorage.removeItem(UserService.OIDC_RESTORE_ROUTE_KEY);
                return session;
            });

        return sess;
    }

    saveSettingInLocalStorage(keyValue: string, setting: string): void {
        localStorage.setItem(this.getBaseHrefBasedKey() + keyValue, setting);
    }

    getSettingFromLocalStorage(keyValue: string): string | null {
        return localStorage.getItem(this.getBaseHrefBasedKey() + keyValue);
    }

    protected setSession(session: Session | undefined): void {
        this._session.set(session);
        this._isSessionChecked.set(true);

        this.sessionCheckWaiters.resolve(session);
        if (session) {
            this.sessionWaiters.resolve(session);
        }

        this.saveSessionInBrowser(session);
    }

    /** Keeps the session for the next visit; if that fails, the session still works, it is only not restored */
    protected saveSessionInBrowser(session: Session | undefined): void {
        try {
            const key = this.getBaseHrefBasedKey() + UserService.SESSION_KEY_SUFFIX;
            if (session) {
                localStorage.setItem(key, session.sessionToken);
            } else {
                localStorage.removeItem(key);
            }
        } catch (error) {
            console.error('Could not save the session in the browser', error);
        }
    }

    protected restoreSessionFromBrowser(): Promise<Session> {
        const sessionToken = localStorage.getItem(this.getBaseHrefBasedKey() + UserService.SESSION_KEY_SUFFIX) ?? '';

        return this.createSessionWithToken(sessionToken);
    }

    async getRoleByName(roleName: string): Promise<UUID> {
        return this.userApi()
            .getRoleByNameHandler({
                name: roleName,
            })
            .then((role) => role.id);
    }

    async registerUser(userRegistration: {email: string; password: string; realName: string}): Promise<string> {
        return this.sessionApi().registerUserHandler({userRegistration});
    }

    protected sessionFromDict(sessionDict: UserSession): Session {
        let user: User | undefined;
        if (sessionDict.user) {
            user = new User({
                id: sessionDict.user.id,
                email: sessionDict.user.email ?? undefined,
                realName: sessionDict.user.realName ?? undefined,
            });
        }

        const session: Session = {
            sessionToken: sessionDict.id,
            user,
            validUntil: utc(sessionDict.validUntil),
            lastProjectId: sessionDict.project ?? undefined,
            lastView: sessionDict.view ?? undefined,
            apiConfiguration: apiConfigurationWithAccessKey(sessionDict.id),
        };

        return session;
    }

    private getOidcParametersFromUrl(): {sessionState: string; code: string; state: string} | undefined {
        const params = new URLSearchParams(window.location.search);
        const sessionState = params.get('session_state');
        const code = params.get('code');
        const state = params.get('state');

        if (sessionState && code && state) {
            return {sessionState, code, state};
        }

        return undefined;
    }
}

export const apiConfigurationWithAccessKey = (accessToken: string): Configuration =>
    new Configuration({
        basePath: DefaultConfig.basePath,
        fetchApi: DefaultConfig.fetchApi,
        middleware: DefaultConfig.middleware,
        queryParamsStringify: DefaultConfig.queryParamsStringify,
        username: DefaultConfig.username,
        password: DefaultConfig.password,
        apiKey: DefaultConfig.apiKey,
        accessToken: accessToken,
        headers: DefaultConfig.headers,
        credentials: DefaultConfig.credentials,
    });
