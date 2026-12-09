/** Promises that wait for a value, e.g., for the first session, until it is there */
export class Waiters<T> {
    private resolvers: Array<(value: T) => void> = [];

    wait(): Promise<T> {
        return new Promise((resolve) => this.resolvers.push(resolve));
    }

    resolve(value: T): void {
        for (const resolve of this.resolvers.splice(0)) resolve(value);
    }
}
