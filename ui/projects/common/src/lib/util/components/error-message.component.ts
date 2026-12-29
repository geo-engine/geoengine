import {ChangeDetectionStrategy, Component, computed, input} from '@angular/core';
import {ErrorMessagePart, GeoEngineError} from '../errors';
import {CopyRequestIdButtonComponent} from './copy-request-id-button.component';

/** Consecutive messages of an error that are shown together: single-line ones as one text, a multi-line one as a block */
interface ErrorMessageBlock {
    readonly text: string;
    readonly preformatted: boolean;
}

/**
 * Groups the parts of an error into blocks: consecutive single-line parts are joined with `: ` into one text,
 * every multi-line part is a preformatted block of its own.
 */
export function errorMessageBlocks(parts: ReadonlyArray<ErrorMessagePart>): Array<ErrorMessageBlock> {
    const blocks: Array<ErrorMessageBlock> = [];
    let line: Array<string> = [];
    const endLine = (): void => {
        if (line.length) blocks.push({text: line.join(': '), preformatted: false});
        line = [];
    };
    for (const part of parts) {
        if (part.multiLine) {
            endLine();
            blocks.push({text: part.text.trimEnd(), preformatted: true});
        } else {
            line.push(part.text);
        }
    }
    endLine();
    return blocks;
}

/**
 * The message of an error, shown in place, e.g., in a dialog, a form or a plot entry.
 *
 * Single-line messages are normal text that wraps; consecutive ones are joined with `: `.
 * A multi-line message, e.g., the output of the expression parser, keeps its line breaks and indentation in a fixed-width
 * font, so that a caret points at the right column; it scrolls horizontally if it is too wide.
 * If the error asks the user to report its request id, a small button after the first text copies it,
 * see {@link GeoEngineError#reportableRequestId}.
 * If the error occurred in an operator of a processing graph below its root, a last line names the operators from the root
 * down to it, see {@link GeoEngineError#failedOperatorLine}.
 */
@Component({
    selector: 'geoengine-error-message',
    template: `
        @for (block of blocks(); track $index) {
            @if (block.preformatted) {
                <pre>{{ block.text }}</pre>
            } @else {
                <div>
                    {{ block.text }}
                    @if ($first && requestId(); as requestId) {
                        <geoengine-copy-request-id-button [requestId]="requestId" />
                    }
                </div>
            }
        }
        @if (blocks()[0]?.preformatted && requestId(); as requestId) {
            <geoengine-copy-request-id-button [requestId]="requestId" />
        }
        @if (failedOperatorLine(); as failedOperatorLine) {
            <div class="failed-operator">{{ failedOperatorLine }}</div>
        }
    `,
    styles: [
        `
            :host {
                display: block;
                overflow-wrap: anywhere;
            }

            .failed-operator {
                margin-top: 0.25em;
                opacity: 0.7;
            }

            pre {
                margin: 0.5em 0;
                overflow-x: auto;
                font-family: monospace;
                white-space: pre;
                overflow-wrap: normal;
            }
        `,
    ],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [CopyRequestIdButtonComponent],
})
export class ErrorMessageComponent {
    readonly error = input.required<GeoEngineError>();

    /** The message if the error has no helpful message, e.g., when the backend was not reachable */
    readonly defaultMessage = input('Unknown error');

    protected readonly blocks = computed(() => errorMessageBlocks(this.error().toParts(this.defaultMessage())));

    protected readonly requestId = computed(() => this.error().reportableRequestId);

    protected readonly failedOperatorLine = computed(() => this.error().failedOperatorLine);
}
