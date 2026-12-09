/** Waits for `ms` milliseconds, e.g., for further changes before a request, or rejects with the reason when `signal` aborts */
export async function abortableDelay(ms: number, signal: AbortSignal): Promise<void> {
    signal.throwIfAborted();
    await new Promise<void>((resolve, reject) => {
        const onAbort = (): void => {
            clearTimeout(timeout);
            // like `throwIfAborted`, which rejects with the reason as it is, e.g., a string
            // eslint-disable-next-line @typescript-eslint/prefer-promise-reject-errors
            reject(signal.reason);
        };
        const timeout = setTimeout(() => {
            signal.removeEventListener('abort', onAbort);
            resolve();
        }, ms);
        signal.addEventListener('abort', onAbort, {once: true});
    });
}
