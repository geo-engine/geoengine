import {catchError, EMPTY, from, Observable} from 'rxjs';

/**
 * The value of `promise`, or nothing if it rejects, e.g., for metadata whose error the layer reports already, so that
 * the stream of a form goes on with its next value instead of ending.
 */
export function emptyOnError<T>(promise: Promise<T>): Observable<T> {
    return from(promise).pipe(catchError(() => EMPTY));
}
