import {TestBed} from '@angular/core/testing';
import {beforeEach, describe, expect, it, vi} from 'vitest';
import {ProblemDetails} from '@geoengine/api-client';
import {NotificationService} from '../../notification.service';
import {GeoEngineError} from '../errors';
import {ErrorMessageComponent, errorMessageBlocks} from './error-message.component';

const REQUEST_ID = 'a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d';

const PARSER_SENTENCE = 'The variable `undefinedVar` was not defined. Available variables: `x`';

const PARSER_FRAME = [' --> 1:9', '  |', '1 | 1 * x + undefinedVar', '  |         ^----------^'].join('\n');

const problem = (status: number, detail: string, causes: Array<string> = []): ProblemDetails => ({
    type: 'https://geoengine.io/errors/test',
    title: 'Test',
    status,
    detail,
    causes,
    retryable: false,
    requestId: REQUEST_ID,
});

describe('errorMessageBlocks', () => {
    it('joins consecutive single-line messages and keeps every multi-line message as a block of its own', () => {
        expect(
            errorMessageBlocks([
                {text: 'Could not add the layer', multiLine: false},
                {text: 'Could not initialize the operator', multiLine: false},
                {text: 'a\n b', multiLine: true},
                {text: 'Unknown band nir', multiLine: false},
            ]),
        ).toEqual([
            {text: 'Could not add the layer: Could not initialize the operator', preformatted: false},
            {text: 'a\n b', preformatted: true},
            {text: 'Unknown band nir', preformatted: false},
        ]);
    });
});

describe('ErrorMessageComponent', () => {
    let copyRequestId: ReturnType<typeof vi.fn>;

    beforeEach(() => {
        copyRequestId = vi.fn();
        TestBed.configureTestingModule({providers: [{provide: NotificationService, useValue: {copyRequestId}}]});
    });

    function render(error: GeoEngineError): HTMLElement {
        const fixture = TestBed.createComponent(ErrorMessageComponent);
        fixture.componentRef.setInput('error', error);
        fixture.detectChanges();
        return fixture.nativeElement as HTMLElement;
    }

    it('shows the message in one line without the request id', () => {
        const host = render(GeoEngineError.fromProblem(problem(400, 'Could not initialize the operator', ['Unknown band nir'])));

        expect(host.textContent?.trim()).toBe('Could not initialize the operator: Unknown band nir');
        expect(host.querySelector('pre')).toBeNull();
        expect(host.querySelector('button')).toBeNull();
        expect(host.querySelector('.operator-path')).toBeNull();
    });

    it('names the path of the operator that failed in a line of its own', () => {
        const host = render(GeoEngineError.fromProblem({...problem(400, 'Unknown band nir'), operatorPath: '[0, 1]'}));

        expect(host.querySelector('div')?.textContent?.trim()).toBe('Unknown band nir');
        expect(host.querySelector('.operator-path')?.textContent?.trim()).toBe('Operator: [0, 1]');
    });

    it('shows a multi-line cause as a preformatted block below the single-line detail', () => {
        const host = render(GeoEngineError.fromProblem(problem(400, PARSER_SENTENCE, [PARSER_FRAME])));

        expect(host.querySelector('div')?.textContent?.trim()).toBe(PARSER_SENTENCE);
        expect(host.querySelector('pre')?.textContent).toBe(PARSER_FRAME);
    });

    it('offers to copy the request id of an internal error', () => {
        const host = render(GeoEngineError.fromProblem(problem(500, 'An internal error occurred.')));
        const button = host.querySelector<HTMLButtonElement>('button[aria-label="Copy request id"]');

        button?.click();

        expect(copyRequestId).toHaveBeenCalledExactlyOnceWith(REQUEST_ID);
    });
});
