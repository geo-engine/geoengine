import {Injectable, Injector, Signal, computed, effect, inject, signal} from '@angular/core';
import {ProcessingGraphReadStatus} from '@geoengine/api-client';
import {UserService, UUID} from '@geoengine/common';
import {CoreConfig} from '../config.service';

/**
 * Tells whether a loading layer waits for reads that its data source rate limits, e.g. with
 * HTTP 429. The backend retries such reads until they succeed, so the tiles of the layer arrive
 * late, not never, and the layer can say why instead of looking stuck.
 */
@Injectable({
    providedIn: 'root',
})
export class ReadStatusService {
    private readonly userService = inject(UserService);
    private readonly config = inject(CoreConfig);

    /**
     * The rate limited processing graphs of the session. All layers share one poll, which only runs
     * while at least one of them waits for it.
     */
    private readonly statuses = signal<ReadonlyArray<ProcessingGraphReadStatus>>([]);
    /** The number of layers that wait for the poll */
    private pollers = 0;
    private pollTimeout?: ReturnType<typeof setTimeout>;
    /** Changes when the poll stops, so that a request of the poll before is dropped */
    private pollGeneration = 0;

    /**
     * Whether the reads of the processing graph are rate limited. Asks the backend only once
     * `loading` has been `true` for `DELAYS.READ_STATUS.AFTER_LOADING` and as long as it stays so,
     * so a layer that loads fast costs nothing. `false` while the processing graph is unknown, also
     * if it becomes unknown again: the layer then stops waiting for the poll.
     *
     * Call it in an injection context, e.g. a field initializer, or pass an `injector`: the signal
     * lives as long as that context.
     */
    throttled(loading: Signal<boolean>, processingGraphId: Signal<UUID | undefined>, injector = inject(Injector)): Signal<boolean> {
        const isLoadingLong = signal(false);
        effect(
            (onCleanup) => {
                if (!loading()) {
                    return;
                }
                const timeout = setTimeout(() => isLoadingLong.set(true), this.config.DELAYS.READ_STATUS.AFTER_LOADING);
                onCleanup(() => {
                    clearTimeout(timeout);
                    isLoadingLong.set(false);
                });
            },
            {injector},
        );

        const waitsFor = computed(() => (isLoadingLong() ? processingGraphId() : undefined));
        effect(
            (onCleanup) => {
                if (waitsFor() !== undefined) {
                    onCleanup(this.startPolling());
                }
            },
            {injector},
        );

        return computed(() => {
            const id = waitsFor();
            return id !== undefined && this.statuses().some((status) => status.processingGraphId === id);
        });
    }

    /** Polls while a layer waits for it, and returns a function that ends the wait */
    private startPolling(): () => void {
        if (this.pollers++ === 0) {
            this.schedulePoll(0);
        }
        return (): void => {
            if (--this.pollers > 0) {
                return;
            }
            clearTimeout(this.pollTimeout);
            this.pollGeneration++;
            this.statuses.set([]);
        };
    }

    private schedulePoll(delay: number): void {
        const generation = this.pollGeneration;
        this.pollTimeout = setTimeout(() => void this.poll(generation), delay);
    }

    private async poll(generation: number): Promise<void> {
        const statuses = await this.fetchStatuses();
        if (generation !== this.pollGeneration) {
            return;
        }
        this.statuses.set(statuses);
        this.schedulePoll(this.config.DELAYS.READ_STATUS.POLL_INTERVAL);
    }

    /** A failed request only means that there is no hint to show, so it counts as no rate limit. */
    private async fetchStatuses(): Promise<ReadonlyArray<ProcessingGraphReadStatus>> {
        try {
            return await this.userService.sessionApi().readStatusHandler();
        } catch {
            return [];
        }
    }
}
