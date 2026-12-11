import {defineConfig} from 'eslint/config';
import angular from 'angular-eslint';
import eslint from '@eslint/js';
import tseslint from 'typescript-eslint';
import eslintConfigPrettier from 'eslint-config-prettier/flat';
import {importX} from 'eslint-plugin-import-x';
import {createTypeScriptImportResolver} from 'eslint-import-resolver-typescript';

/** The backend is reached through the generated API client, and templates read signals instead of observables */
const RESTRICTED_IMPORT_PATHS = [
    {
        name: '@angular/common/http',
        importNames: ['HttpClient', 'HttpErrorResponse', 'HttpHeaders', 'HttpParams'],
        message: 'Use the generated API client (`@geoengine/api-client`) instead.',
    },
    {
        name: '@angular/common',
        importNames: ['AsyncPipe'],
        message: 'Use signals instead of the async pipe.',
    },
];

/** The apps and libraries use signals and promises; only specs may use RxJS, e.g., for mocks of Angular APIs */
const COMMON_IMPORT_PATHS = [
    ...RESTRICTED_IMPORT_PATHS,
    {name: '@angular/core/rxjs-interop', message: 'The common library uses signals and promises instead of RxJS.'},
];

const EODYSSEY_IMPORT_PATHS = [
    ...RESTRICTED_IMPORT_PATHS,
    {
        name: '@geoengine/core',
        importNames: ['ProjectService'],
        message: 'EOdyssey has no project: it keeps its state in `MapStateService`.',
    },
];

const RXJS_PATTERNS = [{group: ['rxjs', 'rxjs/*'], message: 'Use signals and promises instead of RxJS.'}];

const config = defineConfig([
    {
        files: ['**/*.ts'],

        extends: [
            eslint.configs.recommended,
            tseslint.configs.recommendedTypeChecked,
            tseslint.configs.stylisticTypeChecked,
            angular.configs.tsRecommended,
            eslintConfigPrettier,
        ],

        processor: angular.processInlineTemplates,

        plugins: {
            'import-x': importX,
        },

        settings: {
            'import-x/resolver-next': [createTypeScriptImportResolver({project: 'tsconfig.json'})],
        },

        languageOptions: {
            parserOptions: {
                projectService: true,
                tsconfigRootDir: import.meta.dirname,
            },
        },

        rules: {
            eqeqeq: ['error', 'smart'],
            'guard-for-in': 'error',
            'no-bitwise': 'error',
            'no-console': [
                'error',
                {
                    allow: ['warn', 'error'],
                },
            ],

            '@angular-eslint/component-selector': ['error', {type: 'element', prefix: 'geoengine', style: 'kebab-case'}],
            '@angular-eslint/directive-selector': [
                'error',
                {
                    type: 'attribute',
                    prefix: 'geoengine',
                    style: 'camelCase',
                },
            ],
            '@angular-eslint/prefer-signals': 'error',
            '@angular-eslint/use-lifecycle-interface': 'error',
            '@angular-eslint/computed-must-return': 'error',
            '@angular-eslint/reactive-context-must-read-signal': 'error',
            '@angular-eslint/prefer-output-emitter-ref': 'error',
            '@angular-eslint/prefer-output-readonly': 'error',
            '@angular-eslint/no-implicit-take-until-destroyed': 'error',
            '@angular-eslint/no-uncalled-signals': 'error',
            '@angular-eslint/no-async-lifecycle-method': 'error',

            'no-restricted-imports': ['error', {paths: RESTRICTED_IMPORT_PATHS, patterns: RXJS_PATTERNS}],
            'no-restricted-syntax': [
                'error',
                {
                    selector:
                        'MethodDefinition[key.name=/^ng(OnChanges|DoCheck|AfterContentInit|AfterContentChecked|AfterViewInit|AfterViewChecked)$/]',
                    message:
                        'Only ngOnInit and ngOnDestroy: react to inputs with computed or effect, and to the rendered view with afterNextRender, afterEveryRender or afterRenderEffect.',
                },
            ],

            'import-x/order': [
                'error',
                {
                    groups: ['builtin', 'external', 'internal', ['parent', 'sibling', 'index']],
                    pathGroups: [{pattern: '@geoengine/**', group: 'internal'}],
                    pathGroupsExcludedImportTypes: ['builtin'],
                    'newlines-between': 'never',
                    alphabetize: {order: 'asc', caseInsensitive: true},
                },
            ],

            '@typescript-eslint/array-type': 'off',
            '@typescript-eslint/dot-notation': 'off',
            '@typescript-eslint/member-ordering': [
                'error',
                {
                    default: {
                        memberTypes: ['signature', 'field', 'static-initialization', 'constructor', 'accessor', ['get', 'set', 'method']],
                    },
                },
            ],
            '@typescript-eslint/naming-convention': [
                'error',
                {
                    selector: 'default',
                    format: ['camelCase'],
                },
                {
                    selector: 'import',
                    format: ['camelCase', 'PascalCase'],
                },
                {
                    selector: 'variable',
                    format: ['camelCase', 'UPPER_CASE'],
                    leadingUnderscore: 'allow',
                },
                {
                    selector: 'parameter',
                    format: ['camelCase'],
                    leadingUnderscore: 'allow',
                },
                {
                    selector: 'parameterProperty',
                    format: ['camelCase'],
                    leadingUnderscore: 'allow',
                },
                {
                    selector: 'memberLike',
                    modifiers: ['private'],
                    format: ['camelCase'],
                    leadingUnderscore: 'allow',
                },
                {
                    selector: 'property',
                    format: ['camelCase', 'UPPER_CASE', 'PascalCase'],
                    leadingUnderscore: 'allow',
                },
                {
                    selector: 'enumMember',
                    format: ['PascalCase', 'UPPER_CASE'],
                    leadingUnderscore: 'allow',
                },
                {
                    selector: 'accessor',
                    format: ['camelCase', 'UPPER_CASE'],
                },
                {
                    selector: 'typeLike',
                    format: ['PascalCase'],
                },
            ],
            '@typescript-eslint/no-unused-vars': [
                'error',
                {
                    argsIgnorePattern: '^_',
                    caughtErrorsIgnorePattern: '^_',
                    varsIgnorePattern: '^_',
                },
            ],
            '@typescript-eslint/no-shadow': 'error',
            '@typescript-eslint/explicit-function-return-type': 'error',
            '@typescript-eslint/switch-exhaustiveness-check': ['error', {considerDefaultExhaustiveForUnions: true}],
            '@typescript-eslint/unbound-method': ['error', {ignoreStatic: true}],
            '@typescript-eslint/no-inferrable-types': ['error', {ignoreParameters: true, ignoreProperties: true}],
        },
    },
    {
        files: ['projects/common/**/*.ts'],

        rules: {
            'no-restricted-imports': [
                'error',
                {
                    paths: COMMON_IMPORT_PATHS,
                    patterns: RXJS_PATTERNS,
                },
            ],
        },
    },
    {
        files: ['projects/eodyssey/**/*.ts'],

        rules: {
            'no-restricted-imports': [
                'error',
                {
                    paths: EODYSSEY_IMPORT_PATHS,
                    patterns: RXJS_PATTERNS,
                },
            ],
        },
    },
    {
        files: ['**/*.spec.ts'],

        rules: {
            // specs may use RxJS, e.g., to mock the observables of Angular APIs
            'no-restricted-imports': ['error', {paths: RESTRICTED_IMPORT_PATHS}],
        },
    },
    {
        files: ['projects/common/**/*.spec.ts'],

        rules: {
            'no-restricted-imports': ['error', {paths: COMMON_IMPORT_PATHS}],
        },
    },
    {
        files: ['projects/eodyssey/**/*.spec.ts'],

        rules: {
            'no-restricted-imports': ['error', {paths: EODYSSEY_IMPORT_PATHS}],
        },
    },
    {
        files: ['**/*.html'],

        extends: [angular.configs.templateRecommended, eslintConfigPrettier],

        rules: {
            '@angular-eslint/template/button-has-type': 'error',
            '@angular-eslint/template/no-any': 'error',
            '@angular-eslint/template/prefer-at-empty': 'error',
            '@angular-eslint/template/prefer-contextual-for-variables': 'error',
            '@angular-eslint/template/prefer-self-closing-tags': 'error',
        },
    },
]);

const isWarning = (entry) => {
    const severity = Array.isArray(entry) ? entry[0] : entry;
    return severity === 'warn' || severity === 1;
};

/**
 * Collect the effective rules of all config objects for the given file glob (later objects win)
 * and set every rule that ends up as a warning to an error, keeping its options.
 */
const warningsAsErrors = (filesGlob) => {
    const rules = {};
    for (const {files, rules: configRules} of config) {
        if (JSON.stringify(files ?? []).includes(JSON.stringify(filesGlob))) {
            Object.assign(rules, configRules);
        }
    }
    return Object.fromEntries(
        Object.entries(rules)
            .filter(([, entry]) => isWarning(entry))
            .map(([rule, entry]) => [rule, Array.isArray(entry) ? ['error', ...entry.slice(1)] : 'error']),
    );
};

// Warnings from the presets are errors, so that the code stays free of warnings.

export default defineConfig([
    ...config,
    {
        files: ['**/*.ts'],
        rules: warningsAsErrors('**/*.ts'),
    },
    {
        files: ['**/*.html'],
        rules: warningsAsErrors('**/*.html'),
    },
]);
