// query parameters and JSON Pointers have names that are no identifiers
/* eslint-disable @typescript-eslint/naming-convention */
import {describe, expect, it, vi} from 'vitest';
import {ProcessingGraph, ProcessingGraphParameter} from '@geoengine/api-client';
import {
    MAX_BINDING_BYTES,
    NO_BINDINGS,
    NO_PARAMETER_DECLARATIONS,
    bindingError,
    bindingsFromQueryParameters,
    coerceBinding,
    coerceBindings,
    bindingsEqual,
    bindingsKey,
    bindingsOfParameters,
    bindingsToQueryParameters,
    bindingsWithoutDefaults,
    bindingsOfDeclarations,
    initialBindings,
    parameterDeclarations,
    parameterDefaults,
    urlWithBindings,
    valueAtJsonPointer,
} from './bindings';

const SHIFT: ProcessingGraphParameter = {name: 'shift', type: 'number', targets: ['/operator/params/expression'], minimum: 0, maximum: 10};

describe('bindings', () => {
    it('turns bindings into prefixed query parameters, sorted by name', () => {
        expect(bindingsToQueryParameters({shift: 1.5, flag: true, name: 'a b'})).toEqual({
            'param.flag': 'true',
            'param.name': 'a b',
            'param.shift': '1.5',
        });
        expect(Object.keys(bindingsToQueryParameters({b: 1, a: 2}) ?? {})).toEqual(['param.a', 'param.b']);
    });

    it('has no query parameters without bindings', () => {
        expect(bindingsToQueryParameters(undefined)).toBeUndefined();
        expect(bindingsToQueryParameters({})).toBeUndefined();
        expect(bindingsToQueryParameters(NO_BINDINGS)).toBeUndefined();
    });

    it('has a canonical key that does not depend on the order', () => {
        expect(bindingsKey({b: 1, a: 'x y'})).toBe('param.a=x+y&param.b=1');
        expect(bindingsKey({a: 'x y', b: 1})).toBe(bindingsKey({b: 1, a: 'x y'}));
        expect(bindingsKey(undefined)).toBe('');
        expect(bindingsKey({})).toBe('');
    });

    it('compares bindings by value', () => {
        expect(bindingsEqual({a: 1}, {a: 1})).toBe(true);
        expect(bindingsEqual({a: 1}, {a: 2})).toBe(false);
        expect(bindingsEqual(undefined, {})).toBe(true);
        expect(bindingsEqual({a: 1}, undefined)).toBe(false);
        // a number and its text are the same value in a query string
        expect(bindingsEqual({a: 1}, {a: '1'})).toBe(true);
    });

    it('appends bindings to a URL', () => {
        expect(urlWithBindings('https://x/tiles', {shift: 2})).toBe('https://x/tiles?param.shift=2');
        expect(urlWithBindings('https://x/tiles?f=json', {shift: 2})).toBe('https://x/tiles?f=json&param.shift=2');
        expect(urlWithBindings('https://x/tiles?f=json#a', {shift: 2})).toBe('https://x/tiles?f=json&param.shift=2#a');
        expect(urlWithBindings('https://x/tiles', undefined)).toBe('https://x/tiles');
        expect(urlWithBindings('https://x/tiles', {})).toBe('https://x/tiles');
    });

    it('keeps only the bindings of declared parameters', () => {
        expect(bindingsOfParameters({shift: 1, other: 2}, [SHIFT])).toEqual({shift: 1});
        expect(bindingsOfParameters({other: 2}, [SHIFT])).toBe(NO_BINDINGS);
        expect(bindingsOfParameters(undefined, [SHIFT])).toBe(NO_BINDINGS);
    });

    it('validates values like the backend', () => {
        expect(bindingError(SHIFT, 5)).toBeUndefined();
        expect(bindingError(SHIFT, -1)).toBe('Must be at least 0');
        expect(bindingError(SHIFT, 11)).toBe('Must be at most 10');
        expect(bindingError(SHIFT, Number.NaN)).toBe('Must be a number');
        expect(bindingError(SHIFT, 'a')).toBe('Must be a number');
        expect(bindingError({name: 'n', type: 'integer', targets: []}, 1.5)).toBe('Must be a whole number');
        expect(bindingError({name: 'b', type: 'boolean', targets: []}, 'true')).toBe('Must be true or false');
        expect(bindingError({name: 's', type: 'string', targets: [], _enum: ['a', 'b']}, 'c')).toBe('Must be one of a, b');
        expect(bindingError({name: 's', type: 'string', targets: [], _enum: ['a', 'b']}, 'b')).toBeUndefined();
    });

    it('resolves JSON pointers', () => {
        const document = {a: {'b/c': [1, {'d~e': 'x'}]}};
        expect(valueAtJsonPointer(document, '')).toBe(document);
        expect(valueAtJsonPointer(document, '/a/b~1c/0')).toBe(1);
        expect(valueAtJsonPointer(document, '/a/b~1c/1/d~0e')).toBe('x');
        expect(valueAtJsonPointer(document, '/a/missing')).toBeUndefined();
        expect(valueAtJsonPointer(document, '/a/b~1c/01')).toBeUndefined();
        expect(valueAtJsonPointer(document, 'a')).toBeUndefined();
    });

    it('takes only safe integers and texts that the backend takes', () => {
        const count: ProcessingGraphParameter = {name: 'count', type: 'integer', targets: ['/a']};
        const text: ProcessingGraphParameter = {name: 'text', type: 'string', targets: ['/b']};
        expect(bindingError(count, Number.MAX_SAFE_INTEGER)).toBeUndefined();
        expect(bindingError(count, 2 ** 53)).toBe('Must be a whole number');
        expect(bindingError(text, 'a'.repeat(MAX_BINDING_BYTES))).toBeUndefined();
        expect(bindingError(text, 'a'.repeat(MAX_BINDING_BYTES + 1))).toBe('Must be at most 4096 bytes long');
        // the length in bytes, not in characters
        expect(bindingError(text, 'ä'.repeat(MAX_BINDING_BYTES / 2 + 1))).toBe('Must be at most 4096 bytes long');
    });

    it('reads the defaults at the first target of each parameter', () => {
        const graph: ProcessingGraph = {
            type: 'Raster',
            operator: {
                type: 'Expression',
                params: {
                    expression: 'A + 1',
                    outputType: 'F32',
                    mapNoData: false,
                    outputBand: {name: 'b', measurement: {type: 'unitless'}},
                },
                sources: {raster: {type: 'GdalSource', params: {data: 'ndvi'}}},
            },
            parameters: [
                {name: 'expression', type: 'string', targets: ['/operator/params/expression']},
                {name: 'mapNoData', type: 'boolean', targets: ['/operator/params/mapNoData']},
                {name: 'missing', type: 'number', targets: ['/operator/params/nothing']},
            ],
        } as unknown as ProcessingGraph;

        const warn = vi.spyOn(console, 'warn').mockImplementation(() => undefined);
        expect(parameterDefaults(graph)).toEqual({expression: 'A + 1', mapNoData: false});
        expect(parameterDeclarations(graph)).toEqual({parameters: graph.parameters, defaults: {expression: 'A + 1', mapNoData: false}});

        // once per graph and parameter
        expect(warn).toHaveBeenCalledTimes(1);
        expect(warn.mock.calls[0][0]).toContain('"/operator/params/nothing" of the parameter "missing"');
        parameterDefaults({
            ...graph,
            parameters: [...(graph.parameters ?? []), {name: 'other', type: 'number', targets: ['/operator/params/outputBand']}],
        });
        expect(warn).toHaveBeenCalledTimes(3);
        warn.mockRestore();
    });

    it('has no declarations for a graph without parameters', () => {
        const graph = {type: 'Raster', operator: {type: 'GdalSource', params: {data: 'ndvi'}}} as unknown as ProcessingGraph;
        expect(parameterDeclarations(graph)).toBe(NO_PARAMETER_DECLARATIONS);
        expect(parameterDeclarations({...graph, parameters: []})).toBe(NO_PARAMETER_DECLARATIONS);
    });

    it('drops bindings that equal the defaults', () => {
        expect(bindingsWithoutDefaults({a: 1, b: 2}, {a: 1, b: 3})).toEqual({b: 2});
        expect(bindingsWithoutDefaults({a: 1}, {a: 1})).toBe(NO_BINDINGS);
    });
});

describe('required parameters', () => {
    const REQUIRED: ProcessingGraphParameter = {name: 'r', type: 'integer', targets: ['/operator/params/r'], required: true};

    it('keep a binding that equals the default', () => {
        expect(bindingsWithoutDefaults({r: 1, a: 1}, {r: 1, a: 1}, [REQUIRED, SHIFT])).toEqual({r: 1});
    });

    it('start with their defaults', () => {
        expect(initialBindings([REQUIRED, SHIFT], {r: 3, shift: 0})).toEqual({r: 3});
        expect(initialBindings([REQUIRED, SHIFT], {r: 3, shift: 0}, {r: 4, shift: 2, other: 1})).toEqual({r: 4, shift: 2});
        expect(initialBindings([SHIFT], {shift: 0})).toBe(NO_BINDINGS);
    });

    it('has no bindings for data requests while the declarations are not known', () => {
        expect(bindingsOfDeclarations(undefined, {r: 4})).toBeUndefined();
        expect(bindingsOfDeclarations(NO_PARAMETER_DECLARATIONS, undefined)).toBe(NO_BINDINGS);
        expect(bindingsOfDeclarations(NO_PARAMETER_DECLARATIONS, {other: 1})).toEqual({other: 1});
        expect(bindingsOfDeclarations({parameters: [REQUIRED, SHIFT], defaults: {r: 3, shift: 0}}, {shift: 2, other: 1})).toEqual({
            r: 3,
            shift: 2,
        });
    });
});

describe('bindings from texts', () => {
    it('parses a text by the type of the parameter', () => {
        expect(coerceBinding(SHIFT, '2.5')).toBe(2.5);
        expect(coerceBinding(SHIFT, '11')).toBeUndefined();
        expect(coerceBinding(SHIFT, '')).toBeUndefined();
        expect(coerceBinding(SHIFT, 'x')).toBeUndefined();
        expect(coerceBinding(SHIFT, 3)).toBe(3);
        expect(coerceBinding({name: 'b', type: 'boolean', targets: []}, 'true')).toBe(true);
        expect(coerceBinding({name: 'b', type: 'boolean', targets: []}, 'yes')).toBeUndefined();
        expect(coerceBinding({name: 's', type: 'string', targets: []}, '7')).toBe('7');
        // a value of another layer's parameter of the same name, as it would be from the URL
        expect(coerceBinding({name: 's', type: 'string', targets: []}, 7)).toBe('7');
        expect(coerceBinding({name: 's', type: 'string', targets: []}, false)).toBe('false');
        expect(coerceBinding({name: 's', type: 'string', targets: [], _enum: ['1', '2']}, 2)).toBe('2');
        expect(coerceBinding({name: 's', type: 'string', targets: [], _enum: ['1', '2']}, 3)).toBeUndefined();
    });

    it('keeps the valid values of declared parameters', () => {
        expect(coerceBindings({shift: '4', other: '1'}, [SHIFT])).toEqual({shift: 4});
        expect(coerceBindings({shift: '40'}, [SHIFT])).toBe(NO_BINDINGS);
    });

    it('reads the bindings from the query parameters of a URL', () => {
        expect(bindingsFromQueryParameters({'param.shift': '2', date: '2024-01-01', 'param.': 'x', param: 'y'})).toEqual({shift: '2'});
        expect(bindingsFromQueryParameters({date: '2024-01-01'})).toBe(NO_BINDINGS);
    });
});
