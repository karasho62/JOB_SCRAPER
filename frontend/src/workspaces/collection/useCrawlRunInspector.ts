import { useEffect, useRef } from 'react';
import { isActiveOrCancellingStatus, type CrawlTaskListItem } from './types';
import { useCrawlJobEventsQuery, useCrawlTaskDetailQuery } from './useCollectionQueries';

/**
 * A run can change between three independent reads. Wait for in-flight reads
 * to settle, then catch up once per observed version, even after polling stops.
 */
export function useCrawlRunInspector(
  runId: string | null,
  task: CrawlTaskListItem | null,
) {
  const listActive = isActiveOrCancellingStatus(task?.status ?? task?.persisted_status);
  const detailQuery = useCrawlTaskDetailQuery(runId, listActive);
  const detail = detailQuery.data?.data;
  const detailActive = detail ? isActiveOrCancellingStatus(detail.run.status) : listActive;
  const listSequence = task?.latest_event_sequence;
  const detailSequence = detail?.latest_event_sequence;

  // Another operator can resume a paused task while its detail is cached.
  const listAhead = task && detail && (
    (listSequence ?? 0) > (detailSequence ?? 0) ||
    Date.parse(task.updated_at ?? '') > Date.parse(detail.updated_at)
  );
  const statusChanged = Boolean(listAhead && task.persisted_status !== detail.persisted_status);
  const active = statusChanged ? listActive : detailActive;
  const refreshVersion = listAhead && (!detailActive || statusChanged)
    ? [runId, listSequence, task.updated_at, task.persisted_status].join('/')
    : null;
  const lastRefresh = useRef<string | null>(null);
  const { isFetching: readingDetail, isError: detailFailed, refetch: refreshDetail } = detailQuery;
  useEffect(() => {
    if (!refreshVersion) {
      lastRefresh.current = null;
    } else if (!readingDetail && !detailFailed && lastRefresh.current !== refreshVersion) {
      lastRefresh.current = refreshVersion;
      void refreshDetail({ cancelRefetch: false });
    }
  }, [refreshVersion, readingDetail, detailFailed, refreshDetail]);

  const latest = listSequence == null && detailSequence == null
    ? null
    : Math.max(listSequence ?? 0, detailSequence ?? 0);
  const eventsQuery = useCrawlJobEventsQuery(runId, active, latest);
  const { isFetching: readingEvents, isError: failed, refetch: refreshEvents } = eventsQuery;
  const seen = eventsQuery.data?.events.at(-1)?.sequence_no ?? 0;
  const lastRead = useRef<{ id: string | null; active: boolean; target: number | null }>({
    id: null, active: false, target: null,
  });
  useEffect(() => {
    const previous = lastRead.current;
    const sameRun = previous.id === runId;
    if (readingEvents) {
      // Preserve an active → paused/terminal edge until the old request returns.
      if (!sameRun || active) {
        lastRead.current = { id: runId, active, target: sameRun ? previous.target : null };
      }
      return;
    }
    const behind = latest != null && latest > seen;
    const stopped = sameRun && previous.active && !active;
    const newTarget = behind && (!sameRun || previous.target !== latest);
    lastRead.current = { id: runId, active, target: behind ? latest : null };
    // Preserve backoff while active. Once stopped there is no next poll.
    if (runId && ((stopped && (latest == null || behind)) || (!failed && newTarget))) {
      void refreshEvents({ cancelRefetch: false });
    }
  }, [runId, active, latest, seen, failed, readingEvents, refreshEvents]);

  // Do not offer a stale resume action while a newer status is loading.
  return { detailQuery, eventsQuery, detail: statusChanged ? null : detail ?? null };
}
