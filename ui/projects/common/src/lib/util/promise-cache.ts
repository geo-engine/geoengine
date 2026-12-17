/**
 * Promises by key, so that callers share one request per key, e.g. for answers that do not change like stored
 * processing graphs. Keeps the `capacity` most recently used entries and forgets a promise that rejects, so a failed
 * request is made again.
 */
export class PromiseCache<K, V> {
    private readonly entries = new Map<K, Promise<V>>();

    constructor(readonly capacity: number) {}

    /** The promise for the key, from `load` unless there is one already */
    get(key: K, load: () => Promise<V>): Promise<V> {
        const cached = this.entries.get(key);
        if (cached) {
            // the most recently used entry goes last
            this.entries.delete(key);
            this.entries.set(key, cached);
            return cached;
        }

        let promise: Promise<V>;
        try {
            promise = load();
        } catch (error) {
            return Promise.reject(error instanceof Error ? error : new Error(String(error)));
        }
        this.entries.set(key, promise);
        promise.catch(() => {
            if (this.entries.get(key) === promise) this.entries.delete(key);
        });
        for (const oldest of this.entries.keys()) {
            if (this.entries.size <= this.capacity) break;
            this.entries.delete(oldest);
        }
        return promise;
    }

    /** Whether there is a promise for the key */
    has(key: K): boolean {
        return this.entries.has(key);
    }

    get size(): number {
        return this.entries.size;
    }

    clear(): void {
        this.entries.clear();
    }
}
