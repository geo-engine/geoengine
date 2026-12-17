import {ProcessingGraph, ProcessingGraphParameter, ProcessingGraphParameterValue, ProcessingGraphToJSON} from '@geoengine/api-client';

/**
 * Values for the parameters of a processing graph, by parameter name.
 *
 * A parameter without a binding keeps its default, the value the graph holds at its targets.
 * Binding nothing and binding the defaults give the same data, so a client only keeps the values that differ.
 */
export type Bindings = Readonly<Record<string, ProcessingGraphParameterValue>>;

/** The prefix of the query parameters that bind values, e.g. `param.threshold=5`. */
export const BINDING_QUERY_PREFIX = 'param.';

/** The longest text the backend binds, in bytes of UTF-8, since its errors repeat the value. */
export const MAX_BINDING_BYTES = 4096;

/** No bindings, e.g. for a layer whose graph declares no parameters. */
export const NO_BINDINGS: Bindings = Object.freeze({});

/** A value as the backend parses it from a query string. */
export function bindingValueToString(value: ProcessingGraphParameterValue): string {
    return typeof value === 'string' ? value : String(value);
}

/**
 * The bindings as the query parameters of a request, `param.<name>` → value, sorted by name.
 * `undefined` without bindings, so that a request without parameters stays exactly as before.
 *
 * This is the shape that the generated API client takes as `bindings` of a request.
 */
export function bindingsToQueryParameters(bindings: Bindings | undefined): Record<string, string> | undefined {
    if (!bindings) return undefined;
    const names = Object.keys(bindings).sort();
    if (names.length === 0) return undefined;

    const parameters: Record<string, string> = {};
    for (const name of names) {
        parameters[`${BINDING_QUERY_PREFIX}${name}`] = bindingValueToString(bindings[name]);
    }
    return parameters;
}

/**
 * A canonical string of the bindings, e.g. for cache keys and equality: the encoded query string with the names
 * sorted, or the empty string without bindings.
 */
export function bindingsKey(bindings: Bindings | undefined): string {
    const parameters = bindingsToQueryParameters(bindings);
    if (!parameters) return '';
    return new URLSearchParams(Object.entries(parameters)).toString();
}

/** Whether two sets of bindings bind the same values; `undefined` equals no bindings. */
export function bindingsEqual(a: Bindings | undefined, b: Bindings | undefined): boolean {
    return a === b || bindingsKey(a) === bindingsKey(b);
}

/** Appends the bindings to the query of a URL; returns the URL unchanged without bindings. */
export function urlWithBindings(url: string, bindings: Bindings | undefined): string {
    const key = bindingsKey(bindings);
    if (!key) return url;
    const hashIndex = url.indexOf('#');
    const [base, hash] = hashIndex < 0 ? [url, ''] : [url.slice(0, hashIndex), url.slice(hashIndex)];
    const separator = base.includes('?') ? (base.endsWith('?') || base.endsWith('&') ? '' : '&') : '?';
    return `${base}${separator}${key}${hash}`;
}

/** The bindings of the declared parameters only, since the backend rejects a binding to a name that is not declared. */
export function bindingsOfParameters(bindings: Bindings | undefined, parameters: ReadonlyArray<ProcessingGraphParameter>): Bindings {
    if (!bindings) return NO_BINDINGS;
    const declared = new Set(parameters.map((parameter) => parameter.name));
    const result: Record<string, ProcessingGraphParameterValue> = {};
    for (const [name, value] of Object.entries(bindings)) {
        if (declared.has(name)) result[name] = value;
    }
    return Object.keys(result).length ? result : NO_BINDINGS;
}

/**
 * Why a value cannot be bound to the parameter, or `undefined` if it can. Checks the type and the constraints like the
 * backend does, so a control can tell before a request fails.
 */
export function bindingError(parameter: ProcessingGraphParameter, value: ProcessingGraphParameterValue): string | undefined {
    switch (parameter.type) {
        case 'number':
        case 'integer':
            if (typeof value !== 'number' || !Number.isFinite(value)) return 'Must be a number';
            // the backend takes 64 bit integers, of which a number in JavaScript holds only the safe ones exactly
            if (parameter.type === 'integer' && !Number.isSafeInteger(value)) return 'Must be a whole number';
            if (parameter.minimum !== undefined && parameter.minimum !== null && value < parameter.minimum) {
                return `Must be at least ${parameter.minimum}`;
            }
            if (parameter.maximum !== undefined && parameter.maximum !== null && value > parameter.maximum) {
                return `Must be at most ${parameter.maximum}`;
            }
            break;
        case 'boolean':
            if (typeof value !== 'boolean') return 'Must be true or false';
            break;
        case 'string':
            if (typeof value !== 'string') return 'Must be a text';
            if (new TextEncoder().encode(value).length > MAX_BINDING_BYTES) return `Must be at most ${MAX_BINDING_BYTES} bytes long`;
            break;
    }
    if (parameter._enum && parameter._enum.length > 0 && !parameter._enum.includes(value)) {
        return `Must be one of ${parameter._enum.map(bindingValueToString).join(', ')}`;
    }
    return undefined;
}

/**
 * The value at a JSON Pointer (RFC 6901), or `undefined` if the pointer does not resolve.
 */
export function valueAtJsonPointer(document: unknown, pointer: string): unknown {
    if (pointer === '') return document;
    if (!pointer.startsWith('/')) return undefined;

    let current: unknown = document;
    for (const rawToken of pointer.slice(1).split('/')) {
        const token = rawToken.replace(/~1/g, '/').replace(/~0/g, '~');
        if (Array.isArray(current)) {
            if (!/^(0|[1-9][0-9]*)$/.test(token)) return undefined;
            current = current[Number(token)];
        } else if (current !== null && typeof current === 'object' && Object.prototype.hasOwnProperty.call(current, token)) {
            current = (current as Record<string, unknown>)[token];
        } else {
            return undefined;
        }
    }
    return current;
}

/**
 * The defaults of the parameters of a processing graph: the values at their first targets.
 * The targets point into the graph as the API serializes it, so the graph is serialized first.
 */
export function parameterDefaults(processingGraph: ProcessingGraph): Bindings {
    const parameters = processingGraph.parameters ?? [];
    if (parameters.length === 0) return NO_BINDINGS;

    const json: unknown = ProcessingGraphToJSON(processingGraph);
    const defaults: Record<string, ProcessingGraphParameterValue> = {};
    for (const parameter of parameters) {
        const target = parameter.targets[0];
        const value = target === undefined ? undefined : valueAtJsonPointer(json, target);
        if (typeof value === 'number' || typeof value === 'string' || typeof value === 'boolean') {
            defaults[parameter.name] = value;
        } else {
            warnUnresolvedTarget(json, parameter, target);
        }
    }
    return defaults;
}

/** The parameters with a target without a value that were warned about, by graph and parameter */
const warnedTargets = new Set<string>();
/** How many warnings `warnedTargets` remembers before it starts anew */
const MAX_WARNED_TARGETS = 256;

/**
 * Warns once per graph and parameter that the first target of a parameter has no value, so it has no default, e.g. for
 * the `initialBindings` of a required one. The backend checks the targets when a graph is registered, so this is a bug.
 */
function warnUnresolvedTarget(json: unknown, parameter: ProcessingGraphParameter, target: string | undefined): void {
    const key = `${parameter.name}\u0000${target ?? ''}\u0000${JSON.stringify(json)}`;
    if (warnedTargets.has(key)) return;
    if (warnedTargets.size >= MAX_WARNED_TARGETS) warnedTargets.clear();
    warnedTargets.add(key);
    console.warn(
        `The target ${target === undefined ? '(none)' : `"${target}"`} of the parameter "${parameter.name}" has no number, text or boolean, so the parameter has no default`,
    );
}

/** The parameters that a processing graph declares, with their defaults, see `parameterDefaults` */
export interface ParameterDeclarations {
    readonly parameters: ReadonlyArray<ProcessingGraphParameter>;
    readonly defaults: Bindings;
}

/** The declarations of a graph without parameters */
export const NO_PARAMETER_DECLARATIONS: ParameterDeclarations = Object.freeze({parameters: Object.freeze([]), defaults: NO_BINDINGS});

/** The parameters that the graph declares, with their defaults */
export function parameterDeclarations(processingGraph: ProcessingGraph): ParameterDeclarations {
    const parameters = processingGraph.parameters ?? [];
    return parameters.length ? {parameters, defaults: parameterDefaults(processingGraph)} : NO_PARAMETER_DECLARATIONS;
}

/**
 * The bindings without the values that equal the defaults, since binding a default is the same as binding nothing.
 * Parameters that are `required` keep their binding, because a data query without one fails.
 */
export function bindingsWithoutDefaults(
    bindings: Bindings,
    defaults: Bindings,
    parameters: ReadonlyArray<ProcessingGraphParameter> = [],
): Bindings {
    const required = new Set(parameters.filter((parameter) => parameter.required).map((parameter) => parameter.name));
    const result: Record<string, ProcessingGraphParameterValue> = {};
    for (const [name, value] of Object.entries(bindings)) {
        if (required.has(name) || defaults[name] !== value) result[name] = value;
    }
    return Object.keys(result).length ? result : NO_BINDINGS;
}

/**
 * The bindings to start with: the given ones of declared parameters, plus the defaults of `required` parameters, which
 * a data query must bind.
 */
export function initialBindings(
    parameters: ReadonlyArray<ProcessingGraphParameter>,
    defaults: Bindings,
    bindings: Bindings | undefined = undefined,
): Bindings {
    const result: Record<string, ProcessingGraphParameterValue> = {...bindingsOfParameters(bindings, parameters)};
    for (const parameter of parameters) {
        const value = defaults[parameter.name];
        if (parameter.required && !(parameter.name in result) && value !== undefined) result[parameter.name] = value;
    }
    return Object.keys(result).length ? result : NO_BINDINGS;
}

/**
 * The bindings of the data requests of a graph, see `initialBindings`: `undefined` while its declarations are not known,
 * so that no request leaves out a required parameter, and the given ones for a graph without parameters.
 */
export function bindingsOfDeclarations(
    declarations: ParameterDeclarations | undefined,
    bindings: Bindings | undefined,
): Bindings | undefined {
    if (!declarations) return undefined;
    if (!declarations.parameters.length) return bindings ?? NO_BINDINGS;
    return initialBindings(declarations.parameters, declarations.defaults, bindings);
}

/**
 * A value for the parameter, parsed from a text like the backend parses a query string, e.g. from the URL of an app.
 * `undefined` if the value is not valid for the parameter. A number or boolean for a text parameter is its text, as it
 * would be from the URL, e.g. a value that was set for another layer with a parameter of the same name.
 */
export function coerceBinding(
    parameter: ProcessingGraphParameter,
    value: ProcessingGraphParameterValue,
): ProcessingGraphParameterValue | undefined {
    let parsed: ProcessingGraphParameterValue = value;
    if (parameter.type === 'string' && typeof value !== 'string') {
        parsed = bindingValueToString(value);
    } else if (typeof value === 'string') {
        switch (parameter.type) {
            case 'number':
            case 'integer':
                parsed = value.trim() === '' ? Number.NaN : Number(value);
                break;
            case 'boolean':
                if (value !== 'true' && value !== 'false') return undefined;
                parsed = value === 'true';
                break;
            case 'string':
                break;
        }
    }
    return bindingError(parameter, parsed) === undefined ? parsed : undefined;
}

/**
 * The bindings of the declared parameters as typed values, e.g. from the texts of a URL; invalid values are left out.
 */
export function coerceBindings(bindings: Bindings | undefined, parameters: ReadonlyArray<ProcessingGraphParameter>): Bindings {
    if (!bindings) return NO_BINDINGS;
    const result: Record<string, ProcessingGraphParameterValue> = {};
    for (const parameter of parameters) {
        const value = bindings[parameter.name];
        if (value === undefined) continue;
        const coerced = coerceBinding(parameter, value);
        if (coerced !== undefined) result[parameter.name] = coerced;
    }
    return Object.keys(result).length ? result : NO_BINDINGS;
}

/** The bindings in the query parameters of a URL, e.g. `param.shift=2`, as texts. */
export function bindingsFromQueryParameters(queryParameters: Readonly<Record<string, unknown>>): Bindings {
    const result: Record<string, string> = {};
    for (const [key, value] of Object.entries(queryParameters)) {
        if (key.startsWith(BINDING_QUERY_PREFIX) && typeof value === 'string' && key.length > BINDING_QUERY_PREFIX.length) {
            result[key.slice(BINDING_QUERY_PREFIX.length)] = value;
        }
    }
    return Object.keys(result).length ? result : NO_BINDINGS;
}
