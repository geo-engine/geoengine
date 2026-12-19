import {FailedOperator, ProcessingGraph} from '@geoengine/api-client';
import {UUID} from '../datasets/dataset.model';
import {GeoEngineError} from './errors';

/** An operator that the app put on top of a processing graph */
export interface WrappingOperator {
    /** The name of the operator, its `type` in the processing graph, e.g. `VisualPointClustering` */
    readonly name: string;
    /** The index of its source through which the way leads down to the wrapped processing graph */
    readonly sourceIndex: number;
}

/**
 * The operators that the app put on top of a processing graph, e.g., of a layer, before it registers and queries the result,
 * e.g., `VisualPointClustering → Reprojection` on top of the processing graph of a point layer.
 *
 * The backend names the failed operator of the queried processing graph, whose root is the outermost of these operators.
 * The user knows only the wrapped processing graph, so {@link OperatorWrapping#unwrapError} names the failed operator
 * relative to it.
 */
export class OperatorWrapping {
    /** No operators on top of the processing graph */
    static readonly NONE = new OperatorWrapping([]);

    /** The operators from the root of the queried processing graph down to the wrapped processing graph */
    readonly operators: ReadonlyArray<WrappingOperator>;

    private constructor(operators: ReadonlyArray<WrappingOperator>) {
        this.operators = operators;
    }

    /** The wrapping with `operator` on top, whose source with the index `sourceIndex` is the root of this wrapping */
    wrappedIn(operator: {readonly type: string}, sourceIndex = 0): OperatorWrapping {
        return new OperatorWrapping([{name: operator.type, sourceIndex}, ...this.operators]);
    }

    /** Whether no operators are on top of the processing graph */
    get isEmpty(): boolean {
        return this.operators.length === 0;
    }

    /**
     * The failed operator relative to the wrapped processing graph:
     * - its root and the operators below without the wrapping operators above them
     * - `undefined` if one of the wrapping operators failed, i.e., an operator that the user does not know
     * - `operator` unchanged if it is not below the wrapping operators, e.g., if the backend named another processing graph
     */
    unwrapOperator(operator: FailedOperator): FailedOperator | undefined {
        const depth = this.operators.length;
        const levels = [...operator.ancestors, operator];
        const wrappingLevels = levels.slice(0, depth);
        // the root has no source index, so the path of the n-th level has n - 1 indices
        const isOnTheWayDown = wrappingLevels.every(
            (level, i) => level.name === this.operators[i].name && (i === 0 || operator.path[i - 1] === this.operators[i - 1].sourceIndex),
        );
        if (!isOnTheWayDown) return operator;

        if (levels.length <= depth) return undefined;
        if (operator.path[depth - 1] !== this.operators[depth - 1].sourceIndex) return operator;

        // the root of the wrapped processing graph has no input number, as it is the root now
        const [root, ...below] = operator.ancestors.slice(depth);
        const ancestors = root ? [{name: root.name}, ...below] : [];

        return {
            name: operator.name,
            input: ancestors.length > 0 ? operator.input : undefined,
            path: operator.path.slice(depth),
            ancestors,
        };
    }

    /**
     * The error with its failed operator relative to the wrapped processing graph, see {@link OperatorWrapping#unwrapOperator}.
     * Any other error, e.g., one without a failed operator, stays unchanged.
     */
    async unwrapError(error: unknown): Promise<unknown> {
        if (this.isEmpty) return error;
        const geoEngineError = await GeoEngineError.from(error);
        const operator = geoEngineError.operator;
        if (!operator) return error;
        const unwrapped = this.unwrapOperator(operator);
        return unwrapped === operator ? error : geoEngineError.withOperator(unwrapped);
    }
}

/** A processing graph that the app derived from another one by putting operators on top of it */
export interface WrappedProcessingGraph {
    readonly processingGraph: ProcessingGraph;
    readonly wrapping: OperatorWrapping;
}

/** The id of a registered {@link WrappedProcessingGraph} */
export interface WrappedProcessingGraphId {
    readonly id: UUID;
    readonly wrapping: OperatorWrapping;
}
