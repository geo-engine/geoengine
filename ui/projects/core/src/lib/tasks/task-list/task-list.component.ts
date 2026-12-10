import {JsonPipe, TitleCasePipe} from '@angular/common';
import {Component, ChangeDetectionStrategy, Injectable, inject, linkedSignal, resource, signal} from '@angular/core';
import {MatOption} from '@angular/material/autocomplete';
import {MatMiniFabButton, MatButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatLabel} from '@angular/material/input';
import {MatPaginator, MatPaginatorIntl, PageEvent} from '@angular/material/paginator';
import {MatProgressSpinner} from '@angular/material/progress-spinner';
import {MatSelect} from '@angular/material/select';
import {
    MatTable,
    MatColumnDef,
    MatHeaderCellDef,
    MatHeaderCell,
    MatCellDef,
    MatCell,
    MatHeaderRowDef,
    MatHeaderRow,
    MatRowDef,
    MatRow,
} from '@angular/material/table';
import {MatTooltip} from '@angular/material/tooltip';
import {Subject} from 'rxjs';
import {HTTPQuery, TaskFilter, TasksApi, TaskStatusWithId, TaskStatusWithIdFromJSON} from '@geoengine/api-client';
import {NotificationService, UserService, UUID, GeoEngineError} from '@geoengine/common';
import {PanelHeaderComponent} from '../../panel/panel-header/panel-header.component';

/**
 * The `TasksApi` with the list parameters in the query: the OpenAPI spec declares them as path parameters,
 * so the generated client neither sends them nor accepts a missing filter.
 *
 * TODO: remove it, once the backend declares them as query parameters.
 */
class TaskListApi extends TasksApi {
    async listTasks(
        {filter, offset, limit}: {filter?: TaskFilter; offset: number; limit: number},
        initOverrides?: RequestInit,
    ): Promise<Array<TaskStatusWithId>> {
        const query: HTTPQuery = {offset, limit};
        if (filter) {
            query['filter'] = filter;
        }
        const headers: Record<string, string> = {};
        const sessionToken = await this.configuration.accessToken?.('session_token', []);
        if (sessionToken) {
            headers['Authorization'] = `Bearer ${sessionToken}`;
        }
        const response = await this.request({path: '/tasks/list', method: 'GET', headers, query}, initOverrides);
        const tasks = (await response.json()) as Array<unknown>;
        return tasks.map(TaskStatusWithIdFromJSON);
    }
}

@Injectable()
export class MyCustomPaginatorIntl implements MatPaginatorIntl {
    /** Required by `MatPaginatorIntl`; the labels never change. */
    changes = new Subject<void>();
    // For internationalization, the `$localize` function from
    // the `@angular/localize` package can be used.
    firstPageLabel = `First page`;
    itemsPerPageLabel = `Items per page:`;
    lastPageLabel = `Last page`;

    // You can set labels to an arbitrary string too, or dynamically compute
    // it through other third-party internationalization libraries.
    nextPageLabel = 'Next page';
    previousPageLabel = 'Previous page';

    getRangeLabel(page: number, pageSize: number, length: number): string {
        if (length === 0) {
            return `Page 1 of 1`;
        }
        const amountPages = Math.ceil(length / pageSize);
        const plusPages = Number.isInteger(length) ? '' : '+';
        return `Page ${page + 1} of ${amountPages}${plusPages}`;
    }
}

@Component({
    selector: 'geoengine-task-list',
    templateUrl: './task-list.component.html',
    styleUrls: ['./task-list.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    providers: [{provide: MatPaginatorIntl, useClass: MyCustomPaginatorIntl}],
    imports: [
        PanelHeaderComponent,
        MatFormField,
        MatLabel,
        MatSelect,
        MatOption,
        MatMiniFabButton,
        MatIcon,
        MatProgressSpinner,
        MatTable,
        MatColumnDef,
        MatHeaderCellDef,
        MatHeaderCell,
        MatCellDef,
        MatCell,
        MatTooltip,
        MatButton,
        MatHeaderRowDef,
        MatHeaderRow,
        MatRowDef,
        MatRow,
        MatPaginator,
        JsonPipe,
        TitleCasePipe,
    ],
})
export class TaskListComponent {
    protected readonly userService = inject(UserService);
    protected readonly notificationService = inject(NotificationService);

    readonly taskStatusOptions: Array<TaskFilter> = Object.values(TaskFilter);
    /** The backend does not allow more than 20 and we query one more for the check for a next page. */
    readonly pageSize = 15;

    readonly displayedColumns: string[] = ['status', 'timeStarted', 'time', 'info', 'cleanUp', 'actions'];

    readonly filter = signal<TaskFilter | undefined>(undefined);
    readonly pageIndex = signal(0);
    /** Counts the refreshes, so that a refresh loads the page again. */
    private readonly refreshes = signal(0);

    private readonly tasksResource = resource({
        params: () =>
            this.userService.sessionToken() ? {filter: this.filter(), pageIndex: this.pageIndex(), refresh: this.refreshes()} : undefined,
        loader: async ({params: {filter, pageIndex}, abortSignal}): Promise<TaskPage> => {
            const tasksApi = await this.userService.api(TaskListApi);
            const tasks = await tasksApi.listTasks(
                // we query one more to check if there is a next page
                {filter, offset: pageIndex * this.pageSize, limit: this.pageSize + 1},
                {signal: abortSignal},
            );
            return {
                tasks: tasks.slice(0, this.pageSize),
                estimatedLength: estimateTaskCount(pageIndex, this.pageSize, tasks.length),
            };
        },
    });

    readonly isLoading = this.tasksResource.isLoading;
    readonly tasks = linkedSignal<TaskPage | undefined, Array<TaskStatusWithId>>({
        source: () => this.tasksResource.value(),
        computation: (page, previous) => page?.tasks ?? previous?.value ?? [],
    });

    /** The paginator keeps the largest known length, until the filter changes. */
    readonly length = linkedSignal<{filter?: TaskFilter; page?: TaskPage}, number>({
        source: () => ({filter: this.filter(), page: this.tasksResource.value()}),
        computation: ({filter, page}, previous) => {
            const known = previous && previous.source.filter === filter ? previous.value : 0;
            return Math.max(known, page?.estimatedLength ?? 0);
        },
    });

    setFilter(taskStatus?: TaskFilter): void {
        this.filter.set(taskStatus);
        this.pageIndex.set(0);
    }

    changePage(event: PageEvent): void {
        this.pageIndex.set(event.pageIndex);
    }

    refreshPage(): void {
        this.refreshes.update((count) => count + 1);
    }

    async abortTask(taskId: UUID): Promise<void> {
        try {
            const tasksApi = await this.userService.api(TasksApi);
            await tasksApi.abortHandler({id: taskId});
        } catch (error) {
            const message = await GeoEngineError.toText(error, '');
            if (message) {
                this.notificationService.error(message);
            }
        }
        this.refreshPage();
    }

    localTime(time: string): string {
        return new Date(time).toLocaleString();
    }
}

interface TaskPage {
    tasks: Array<TaskStatusWithId>;
    /** The length for the paginator, see `estimateTaskCount`. */
    estimatedLength: number;
}

/**
 * Estimates the number of tasks for the paginator from a page that was queried with one more task than the page size.
 *
 * If there is a next page, it subtracts a half, so that the paginator shows a `+` and allows to go on.
 */
export function estimateTaskCount(pageIndex: number, pageSize: number, fetched: number): number {
    const count = pageSize * pageIndex + fetched;
    return fetched > pageSize ? count - 0.5 : count;
}
