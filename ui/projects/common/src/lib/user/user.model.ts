import {Quota as QuotaDict, ResponseError} from '@geoengine/api-client';

/**
 * This class represents a geo engine user.
 */
export class User {
    id: string;

    realName?: string;
    email?: string;

    isGuest: boolean;

    constructor(config: {id: string; realName?: string; email?: string}) {
        this.id = config.id;
        this.realName = config.realName;
        this.email = config.email;

        this.isGuest = !config.email || !config.realName;
    }
}

/**
 * This interface represents the status of the used geo engine backend.
 */
export interface BackendStatus {
    available: boolean;
    error?: BackendStatusError;
    initial?: boolean;
}

/** Why the backend is not available, for the user to see */
export interface BackendStatusError {
    name: string;
    message: string;
    /** The HTTP status, if the backend answered */
    status?: number;
    statusText?: string;
}

/** Describes an error of a request to the backend for the backend status */
export function backendStatusError(error: unknown): BackendStatusError {
    const {name, message} = error instanceof Error ? error : {name: 'Error', message: String(error)};
    if (error instanceof ResponseError) {
        return {name, message, status: error.response.status, statusText: error.response.statusText};
    }
    return {name, message};
}

export class Quota {
    protected _used: number;
    protected _available: number;

    constructor(used: number, available: number) {
        this._used = used;
        this._available = available;
    }

    get used(): number {
        return this._used;
    }

    get available(): number {
        return this._available;
    }

    static fromDict(dict: QuotaDict): Quota {
        return new Quota(dict.used, dict.available);
    }
}
