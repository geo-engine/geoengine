import {defineConfig, mergeConfig} from 'vitest/config';
import unitTestConfig from './vitest.config';

/** The directory of the coverage report of the integration tests of `project`, which `just ui test-integration` sets */
function integrationCoverageDirectory(project: string | undefined): string {
    return project ? `coverage/${project}-integration` : 'coverage/integration';
}

/** The tests against a running Geo Engine (`*.integration.spec.ts`), see `just ui test-integration` */
export default mergeConfig(
    unitTestConfig,
    defineConfig({
        test: {
            globalSetup: ['testing/integration-global-setup.ts'],
            // the backend computes the data of the layers and plots, which takes a while in a debug build
            testTimeout: 60_000,
            hookTimeout: 60_000,
            // the tests share one backend
            fileParallelism: false,
            // next to the coverage of the unit tests in `coverage/<project>`, instead of overwriting it
            coverage: {reportsDirectory: integrationCoverageDirectory(process.env['GEOENGINE_TEST_PROJECT'])},
        },
    }),
);
