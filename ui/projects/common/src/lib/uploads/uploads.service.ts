import {Injectable, inject} from '@angular/core';
import {IdResponse, UploadFileLayersResponse, UploadFilesResponse, UploadsApi} from '@geoengine/api-client';
import {apiConfigurationWithAccessKey, UserService} from '../user/user.service';
import {UploadProgress, xhrFetch} from './xhr-fetch';

@Injectable({
    providedIn: 'root',
})
export class UploadsService {
    private sessionService = inject(UserService);

    /**
     * Uploads files and returns the id of the upload.
     *
     * `onProgress` gets the progress of the upload, which is why the request goes through `xhrFetch`.
     */
    async upload(files: Array<File>, onProgress: (progress: UploadProgress) => void = (): void => undefined): Promise<IdResponse> {
        const sessionToken = await this.sessionService.getSessionToken();
        const uploadsApi = new UploadsApi(apiConfigurationWithAccessKey(sessionToken, xhrFetch(onProgress)));

        return uploadsApi.uploadHandler({files});
    }

    async getUploadFiles(uploadId: string): Promise<UploadFilesResponse> {
        const uploadsApi = await this.sessionService.api(UploadsApi);

        return uploadsApi.listUploadFilesHandler({uploadId});
    }

    async getUploadFileLayers(uploadId: string, fileName: string): Promise<UploadFileLayersResponse> {
        const uploadsApi = await this.sessionService.api(UploadsApi);

        return uploadsApi.listUploadFileLayersHandler({uploadId, fileName});
    }
}
