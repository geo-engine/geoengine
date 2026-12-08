import {OperatorListButtonGroups, OperatorListType} from '@geoengine/core';

export interface OperatorSearchResult {
    readonly group: string;
    readonly operator: OperatorListType;
}

/**
 * The operators whose name or description contains the query, ignoring the case: those that match by name first.
 */
export function searchOperators(groups: OperatorListButtonGroups, query: string, limit: number): Array<OperatorSearchResult> {
    const needle = query.trim().toLowerCase();
    if (!needle) {
        return [];
    }

    const byName: Array<OperatorSearchResult> = [];
    const byDescription: Array<OperatorSearchResult> = [];

    for (const group of groups) {
        for (const operator of group.list) {
            if (operator.type.NAME.toLowerCase().includes(needle)) {
                byName.push({group: group.name, operator});
            } else if (operator.description.toLowerCase().includes(needle)) {
                byDescription.push({group: group.name, operator});
            }
        }
    }

    const byOperatorName = (a: OperatorSearchResult, b: OperatorSearchResult): number =>
        a.operator.type.NAME.localeCompare(b.operator.type.NAME);

    return [...byName.sort(byOperatorName), ...byDescription.sort(byOperatorName)].slice(0, limit);
}
