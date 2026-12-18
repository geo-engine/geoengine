/** Whether two optional values are the same, by `isSame` of their values */
export function optionalEquals<T>(isSame: (a: T, b: T) => boolean): (a: T | undefined, b: T | undefined) => boolean {
    return (a, b) => a === b || (a !== undefined && b !== undefined && isSame(a, b));
}
