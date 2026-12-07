import {Moment} from 'moment';
import {Configuration} from '@geoengine/api-client';
import {STRectangleDict, UUID} from '../backend/backend.model';
import {User} from './user.model';

/**
 * A user session after login
 */
export interface Session {
    sessionToken: string;
    user?: User; // TODO: split for pro
    apiConfiguration: Configuration;
    validUntil: Moment; // TODO: custom time point?
    lastProjectId?: UUID;
    lastView?: STRectangleDict;
}
