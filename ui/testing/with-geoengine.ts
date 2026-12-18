/**
 * Runs a command with a Geo Engine for the integration tests, whose API URL it passes in `GEOENGINE_TEST_API_URL`,
 * so that several test runs share one server, e.g., `node testing/with-geoengine.ts npx ng test core …`.
 */
import {spawn} from 'node:child_process';
import {GeoEngineTestInstance} from './geoengine-test-instance.ts';

const [command, ...args] = process.argv.slice(2);
if (!command) {
    throw new Error('usage: node testing/with-geoengine.ts <command> [arguments…]');
}

const instance = await GeoEngineTestInstance.start();
let exitCode = 1;
try {
    exitCode = await new Promise<number>((resolve, reject) => {
        const child = spawn(command, args, {
            stdio: 'inherit',
            env: {...process.env, GEOENGINE_TEST_API_URL: instance.apiUrl},
        });
        child.once('error', reject);
        child.once('exit', (code) => resolve(code ?? 1));
    });
} finally {
    await instance.stop();
}
process.exit(exitCode);
