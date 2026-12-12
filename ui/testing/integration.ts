/**
 * Helpers of the integration tests (`*.integration.spec.ts`), which run against the Geo Engine of
 * `integration-global-setup.ts`.
 */
import {TestBed} from '@angular/core/testing';
import {vi} from 'vitest';

declare module 'vitest' {
    export interface ProvidedContext {
        /** The base URL of the API of the Geo Engine of the tests, e.g., `http://127.0.0.1:12345/api` */
        geoengineApiUrl: string;
    }
}

/** Waits until `read` returns a value other than `undefined`, while it runs the effects of the test bed */
export async function until<T>(read: () => T | undefined, timeout = 30_000): Promise<T> {
    return await vi.waitFor(
        () => {
            TestBed.tick();
            const value = read();
            if (value === undefined) {
                throw new Error('not there yet');
            }
            return value;
        },
        {timeout, interval: 50},
    );
}
