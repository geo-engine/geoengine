import {Injectable, inject} from '@angular/core';
import {UploadFileLayersResponse, UploadFilesResponse, UploadsApi} from '@geoengine/api-client';
import {UserService} from '../user/user.service';

@Injectable({
    providedIn: 'root',
})
export class UploadsService {
    private sessionService = inject(UserService);

    async getUploadFiles(uploadId: string): Promise<UploadFilesResponse> {
        const uploadsApi = await this.sessionService.api(UploadsApi);

        return uploadsApi.listUploadFilesHandler({uploadId});
    }

    async getUploadFileLayers(uploadId: string, fileName: string): Promise<UploadFileLayersResponse> {
        const uploadsApi = await this.sessionService.api(UploadsApi);

        return uploadsApi.listUploadFileLayersHandler({uploadId, fileName});
    }
}
