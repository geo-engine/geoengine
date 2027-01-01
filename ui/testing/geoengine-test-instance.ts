/**
 * A Geo Engine server for the integration tests of the UI, like `python/tests/ge_test.py` for the Python library.
 *
 * `with-geoengine.ts` starts one for several test runs, otherwise `integration-global-setup.ts` starts one per run.
 * It runs on a free port, in a database schema of its own that it clears on start and drops on stop, with the test
 * data of `geoengine/test_data`. It needs the PostgreSQL of the development setup (`geoengine`/`geoengine` on
 * `localhost:5432`) and `psql` to drop the schema.
 */
import {ChildProcess, execFile, spawn} from 'node:child_process';
import {randomBytes} from 'node:crypto';
import {createWriteStream, existsSync, mkdtempSync} from 'node:fs';
import {createServer} from 'node:net';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {fileURLToPath} from 'node:url';
import {promisify} from 'node:util';

/** Set to `true` to use the binaries in `geoengine/target/debug` instead of building them with cargo, e.g., in CI */
const SKIP_BUILD_VAR = 'GEOENGINE_TEST_SKIP_BUILD';

/** How long the server may take to start, in seconds */
const STARTUP_TIMEOUT_SECONDS = 60;

const POSTGRES = {
    host: 'localhost',
    port: 5432,
    database: 'geoengine',
    user: 'geoengine',
    password: 'geoengine',
};

const BACKEND_DIRECTORY = fileURLToPath(new URL('../../geoengine', import.meta.url));
const BINARY_DIRECTORY = join(BACKEND_DIRECTORY, 'target', 'debug');

const run = promisify(execFile);

export class GeoEngineTestInstance {
    private readonly process: ChildProcess;
    private readonly schema: string;
    private readonly port: number;
    /** The file with the log of the server */
    readonly logFile: string;

    // no parameter properties, since Node only strips types when `with-geoengine.ts` runs this file
    private constructor(process: ChildProcess, schema: string, port: number, logFile: string) {
        this.process = process;
        this.schema = schema;
        this.port = port;
        this.logFile = logFile;
    }

    /** The base URL of the API, e.g., `http://127.0.0.1:12345/api` */
    get apiUrl(): string {
        return `http://127.0.0.1:${this.port}/api`;
    }

    /** Builds the binaries, unless `GEOENGINE_TEST_SKIP_BUILD` is `true`, and starts a server */
    static async start(): Promise<GeoEngineTestInstance> {
        await buildBinaries();

        const port = await freePort();
        const schema = `uitest_${randomBytes(5).toString('hex')}`;
        const logFile = join(mkdtempSync(join(tmpdir(), 'geoengine-ui-test-')), 'server.log');

        const server = spawn(join(BINARY_DIRECTORY, 'geoengine-server'), {
            cwd: BACKEND_DIRECTORY,
            env: {
                PATH: process.env['PATH'],
                GEOENGINE__WEB__BIND_ADDRESS: `127.0.0.1:${port}`,
                GEOENGINE__POSTGRES__HOST: POSTGRES.host,
                GEOENGINE__POSTGRES__PORT: String(POSTGRES.port),
                GEOENGINE__POSTGRES__DATABASE: POSTGRES.database,
                GEOENGINE__POSTGRES__USER: POSTGRES.user,
                GEOENGINE__POSTGRES__PASSWORD: POSTGRES.password,
                GEOENGINE__POSTGRES__SCHEMA: schema,
                GEOENGINE__POSTGRES__CLEAR_DATABASE_ON_START: 'true',
                GEOENGINE__LOGGING__LOG_SPEC: 'info',
            },
            stdio: ['ignore', 'ignore', 'pipe'],
        });
        const instance = new GeoEngineTestInstance(server, schema, port, logFile);

        try {
            await instance.waitForStartup();
        } catch (error) {
            await instance.stop();
            throw new Error(`The Geo Engine did not start, see its log in ${logFile}`, {cause: error});
        }

        return instance;
    }

    /** Stops the server and drops its schema */
    async stop(): Promise<void> {
        const exited = new Promise<void>((resolve) => {
            if (this.process.exitCode !== null || this.process.signalCode !== null) {
                resolve();
            } else {
                this.process.once('exit', () => resolve());
            }
        });
        this.process.kill('SIGTERM');
        await exited;

        await run('psql', ['--no-psqlrc', '--quiet', '--command', `DROP SCHEMA IF EXISTS ${this.schema} CASCADE`], {
            env: {
                ...process.env,
                PGHOST: POSTGRES.host,
                PGPORT: String(POSTGRES.port),
                PGDATABASE: POSTGRES.database,
                PGUSER: POSTGRES.user,
                PGPASSWORD: POSTGRES.password,
            },
        });
    }

    /**
     * Writes the log of the server to `logFile` and waits until `geoengine-cli` finds the successful startup in it.
     */
    private async waitForStartup(): Promise<void> {
        const log = createWriteStream(this.logFile);
        const check = spawn(
            join(BINARY_DIRECTORY, 'geoengine-cli'),
            ['check-successful-startup', '--timeout', String(STARTUP_TIMEOUT_SECONDS)],
            {stdio: ['pipe', 'ignore', 'inherit']},
        );
        // the check stops reading once the server started, but the log goes on
        check.stdin.on('error', () => undefined);

        this.process.stderr?.on('data', (chunk: Buffer) => {
            log.write(chunk);
            if (check.exitCode === null && check.stdin.writable) {
                check.stdin.write(chunk);
            }
        });

        const exitCode = await new Promise<number | null>((resolve) => check.once('exit', resolve));
        if (exitCode !== 0) {
            throw new Error(`geoengine-cli check-successful-startup exited with ${exitCode}`);
        }
    }
}

async function buildBinaries(): Promise<void> {
    if (process.env[SKIP_BUILD_VAR]?.toLowerCase() === 'true') {
        for (const binary of ['geoengine-server', 'geoengine-cli', 'gdalsource-process', 'gdalwriter-process']) {
            if (!existsSync(join(BINARY_DIRECTORY, binary))) {
                throw new Error(`${binary} is missing in ${BINARY_DIRECTORY}, but ${SKIP_BUILD_VAR} skips the build`);
            }
        }
        return;
    }

    // all binaries, so that the server does not start a stale `gdalsource-process`
    await new Promise<void>((resolve, reject) => {
        const cargo = spawn('cargo', ['build', '--locked', '--bins'], {cwd: BACKEND_DIRECTORY, stdio: ['ignore', 'inherit', 'inherit']});
        cargo.once('error', reject);
        cargo.once('exit', (code) => (code === 0 ? resolve() : reject(new Error(`cargo build exited with ${code}`))));
    });
}

async function freePort(): Promise<number> {
    return await new Promise<number>((resolve, reject) => {
        const server = createServer();
        server.once('error', reject);
        server.listen(0, '127.0.0.1', () => {
            const address = server.address();
            server.close(() => (typeof address === 'object' && address ? resolve(address.port) : reject(new Error('no port'))));
        });
    });
}
