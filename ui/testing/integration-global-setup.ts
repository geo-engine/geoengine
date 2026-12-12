/**
 * Starts a Geo Engine for the integration tests, or uses the one of `with-geoengine.ts`, and provides its API URL as
 * `geoengineApiUrl`, see `inject` of vitest.
 */
import type {TestProject} from 'vitest/node';
import {GeoEngineTestInstance} from './geoengine-test-instance.ts';
import type {} from './integration'; // the type of `geoengineApiUrl`

/**
 * The instance, shared by every run of this setup: the Angular builder wraps the Vitest config in a project of its
 * own, so that the setup runs for the root and for the project.
 */
interface SharedInstance {
    readonly instance: Promise<GeoEngineTestInstance>;
    users: number;
}

const SHARED_INSTANCE_KEY = Symbol.for('geoengine-ui-test-instance');
const shared = globalThis as typeof globalThis & {[SHARED_INSTANCE_KEY]?: SharedInstance};

/** The API URL of a Geo Engine that `with-geoengine.ts` started for several test runs */
const SHARED_API_URL_VAR = 'GEOENGINE_TEST_API_URL';

export default async function setup(project: TestProject): Promise<() => Promise<void>> {
    const sharedApiUrl = process.env[SHARED_API_URL_VAR];
    if (sharedApiUrl) {
        project.provide('geoengineApiUrl', sharedApiUrl);
        return async (): Promise<void> => await Promise.resolve();
    }

    const sharedInstance = (shared[SHARED_INSTANCE_KEY] ??= {instance: GeoEngineTestInstance.start(), users: 0});
    sharedInstance.users++;

    const instance = await sharedInstance.instance;
    project.provide('geoengineApiUrl', instance.apiUrl);

    return async (): Promise<void> => {
        sharedInstance.users--;
        if (sharedInstance.users === 0) {
            delete shared[SHARED_INSTANCE_KEY];
            await instance.stop();
        }
    };
}
