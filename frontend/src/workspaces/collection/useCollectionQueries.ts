import {
  keepPreviousData,
  type QueryClient,
  useIsMutating,
  useMutation,
  useQuery,
  useQueryClient,
} from '@tanstack/react-query';
import { apiPath } from '@/api/base';
import {
  HEAVY_API_TIMEOUT_MS,
  apiFetchBlobResponse,
  apiFetchJson,
  apiFetchJsonResponse,
} from '@/api/client';
import { resourceKeys } from '@/api/workspaceQueries';
export { useProxyPolicyQuery } from '@/api/workspaceQueries';
import {
  hasActiveOrCancellingRuns,
  isActiveOrCancellingStatus,
  MANUAL_ACTION_HELPER_URL,
  type AutomationCreateRequest,
  type AutomationDeleteImpact,
  type AutomationDeleteReviewGrant,
  type AutomationProjection,
  type AutomationReview,
  type AutomationReviewRequest,
  type AutomationUpdateRequest,
  type BrowserReuseStatusResponse,
  type CloseProfileWindowsResponse,
  type CrawlJobEventsResponse,
  type CrawlJobRecord,
  type CrawlTaskDetailProjection,
  type CrawlTaskListResponse,
  type DismissFailedAttentionResponse,
  type DispatchPlanDispatchResponse,
  type DispatchPlanPreparation,
  type GlobalBrowserWorkerBudgetResponse,
  type GlobalBrowserWorkerBudgetUpdate,
  type KeywordCsvConfirm,
  type KeywordCsvPreview,
  type KeywordEntryCreateRequest,
  type KeywordEntryUpdateRequest,
  type KeywordInlineMutation,
  type KeywordPackList,
  type KeywordSourceSite,
  type ManualActionHelperHealthResponse,
  type ManualActionHelperHealthState,
  type ManualActionHelperRequest,
  type MultiSourceBacklogSummaryResponseV1,
  type MultiSourceLaunchDispatchRequestV1,
  type MultiSourceLaunchDispatchResponseV1,
  type MultiSourceLaunchPreviewRequestV1,
  type MultiSourceLaunchPreviewResponseV1,
  type OneOffRunRequest,
  type OpenVerificationBrowserResponse,
  type QueryWithRequestId,
  type ResumeStrategy,
  type SavedAutomationRunRequest,
  type ScraperPacingSettings,
  type ScraperPacingSettingsListResponse,
  type ScraperPacingSettingsUpdate,
  type SourceClassificationsResponse,
  type TaskControlBoardProjection,
} from './types';

export const ACTIVE_COLLECTION_POLL_INTERVAL_MS = 5_000;
export const ERROR_COLLECTION_POLL_BACKOFF_BASE_MS = 15_000;
export const ERROR_COLLECTION_POLL_BACKOFF_MAX_MS = 30_000;

export function resolveCollectionPollInterval(
  isActive: boolean,
  status: 'pending' | 'error' | 'success',
  errorUpdateCount: number,
  activePollIntervalMs = ACTIVE_COLLECTION_POLL_INTERVAL_MS,
): number | false {
  if (!isActive) return false;
  if (status === 'error') {
    const step = Math.max(0, Math.min(errorUpdateCount - 1, 1));
    return Math.min(
      ERROR_COLLECTION_POLL_BACKOFF_MAX_MS,
      Math.max(
        activePollIntervalMs,
        ERROR_COLLECTION_POLL_BACKOFF_BASE_MS * 2 ** step,
      ),
    );
  }
  return activePollIntervalMs;
}

function jsonRequestInit(
  body: unknown,
  method: 'POST' | 'PUT' | 'PATCH' | 'DELETE' = 'POST',
  timeoutMs?: number,
): RequestInit & { timeoutMs?: number } {
  return {
    method,
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
    ...(timeoutMs !== undefined ? { timeoutMs } : {}),
  };
}

export function keywordPackBasePath(source: KeywordSourceSite): string {
  return source === 'linkedin'
    ? '/linkedin-keyword-packs'
    : '/offertoday-keyword-packs';
}

// ---------------------------------------------------------------------------
// Tab 1: Automations & Task Control Board
// ---------------------------------------------------------------------------

export function useTaskControlBoardQuery(sourceSite: string) {
  return useQuery<QueryWithRequestId<TaskControlBoardProjection>>({
    queryKey: ['collection', 'board', sourceSite],
    queryFn: async ({ signal }) => {
      const params = new URLSearchParams({ source_site: sourceSite });
      const response = (await apiFetchJsonResponse(
        apiPath(`/task-control-board?${params.toString()}`),
        { signal },
      )) as { data: TaskControlBoardProjection; requestId?: string | null };
      return {
        data: response.data,
        requestId: response.requestId ?? null,
      };
    },
    placeholderData: keepPreviousData,
    retry: false,
  });
}

export function useSourceClassificationsQuery(
  sourceSite: string,
  enabled = true,
) {
  return useQuery<SourceClassificationsResponse>({
    queryKey: ['collection', 'source-classifications', sourceSite],
    enabled,
    queryFn: async ({ signal }) => {
      return (await apiFetchJson(
        apiPath(`/source-classifications/${encodeURIComponent(sourceSite)}`),
        { signal },
      )) as SourceClassificationsResponse;
    },
    staleTime: 5 * 60_000,
    retry: false,
  });
}

export function useAutomationDetailQuery(automationId: string | null) {
  return useQuery<AutomationProjection>({
    queryKey: ['collection', 'automation', automationId],
    enabled: Boolean(automationId),
    queryFn: async ({ signal }) => {
      return (await apiFetchJson(
        apiPath(`/automations/${encodeURIComponent(automationId as string)}`),
        { signal },
      )) as AutomationProjection;
    },
    retry: false,
  });
}

export function useReviewAutomationMutation() {
  return useMutation<AutomationReview, unknown, AutomationReviewRequest>({
    mutationFn: async (request) => {
      return (await apiFetchJson(
        apiPath('/automations/reviews'),
        jsonRequestInit(request, 'POST', HEAVY_API_TIMEOUT_MS),
      )) as AutomationReview;
    },
  });
}

export function useCreateAutomationMutation() {
  const queryClient = useQueryClient();
  return useMutation<AutomationProjection, unknown, AutomationCreateRequest>({
    mutationFn: async (request) => {
      return (await apiFetchJson(
        apiPath('/automations'),
        jsonRequestInit(request, 'POST'),
      )) as AutomationProjection;
    },
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ['collection', 'board'] });
    },
  });
}

export function useUpdateAutomationMutation() {
  const queryClient = useQueryClient();
  return useMutation<
    AutomationProjection,
    unknown,
    { automationId: string; payload: AutomationUpdateRequest }
  >({
    mutationFn: async ({ automationId, payload }) => {
      return (await apiFetchJson(
        apiPath(`/automations/${encodeURIComponent(automationId)}`),
        jsonRequestInit(payload, 'PUT'),
      )) as AutomationProjection;
    },
    onSuccess: (_data, variables) => {
      void queryClient.invalidateQueries({ queryKey: ['collection', 'board'] });
      void queryClient.invalidateQueries({
        queryKey: ['collection', 'automation', variables.automationId],
      });
    },
  });
}

export type AutomationLifecycleAction =
  | 'pause'
  | 'resume'
  | 'archive'
  | 'restore';

export function useAutomationLifecycleMutation() {
  const queryClient = useQueryClient();
  return useMutation<
    AutomationProjection,
    unknown,
    { automationId: string; action: AutomationLifecycleAction; activate?: boolean }
  >({
    mutationFn: async ({ automationId, action, activate = false }) => {
      const body = action === 'restore' ? { activate } : {};
      return (await apiFetchJson(
        apiPath(`/automations/${encodeURIComponent(automationId)}/${action}`),
        jsonRequestInit(body, 'POST'),
      )) as AutomationProjection;
    },
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ['collection', 'board'] });
    },
  });
}

export function useReviewAutomationDeleteMutation() {
  return useMutation<AutomationDeleteReviewGrant, unknown, string>({
    mutationFn: async (automationId) => {
      return (await apiFetchJson(
        apiPath(
          `/automations/${encodeURIComponent(automationId)}/delete-reviews`,
        ),
        jsonRequestInit({}, 'POST', HEAVY_API_TIMEOUT_MS),
      )) as AutomationDeleteReviewGrant;
    },
  });
}

export function useDeleteAutomationMutation() {
  const queryClient = useQueryClient();
  return useMutation<
    AutomationDeleteImpact,
    unknown,
    { automationId: string; reviewToken: string }
  >({
    mutationFn: async ({ automationId, reviewToken }) => {
      return (await apiFetchJson(
        apiPath(`/automations/${encodeURIComponent(automationId)}`),
        jsonRequestInit({ review_token: reviewToken }, 'DELETE'),
      )) as AutomationDeleteImpact;
    },
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ['collection', 'board'] });
    },
  });
}

export function usePrepareDispatchPlanMutation() {
  return useMutation<
    DispatchPlanPreparation,
    unknown,
    OneOffRunRequest | SavedAutomationRunRequest
  >({
    gcTime: 0,
    mutationFn: async (request) => {
      return (await apiFetchJson(
        apiPath('/dispatch-plans'),
        jsonRequestInit(request, 'POST', HEAVY_API_TIMEOUT_MS),
      )) as DispatchPlanPreparation;
    },
  });
}

function invalidateCrawlState(client: QueryClient) {
  for (const key of ['runs', 'board', 'multi-source-backlog-summary', 'scraper-pacing']) {
    void client.invalidateQueries({ queryKey: ['collection', key] });
  }
  void client.invalidateQueries({ queryKey: resourceKeys.manualCrawlTasks() });
}

export function useDispatchPlanMutation() {
  const queryClient = useQueryClient();
  return useMutation<
    DispatchPlanDispatchResponse,
    unknown,
    {
      planId: string;
      expectedPlanFingerprint: string;
      confirmationToken?: string | null;
    }
  >({
    gcTime: 0,
    retry: false,
    mutationFn: async ({
      planId,
      expectedPlanFingerprint,
      confirmationToken = null,
    }) => {
      return (await apiFetchJson(
        apiPath(`/dispatch-plans/${encodeURIComponent(planId)}/dispatch`),
        jsonRequestInit(
          {
            expected_plan_fingerprint: expectedPlanFingerprint,
            confirmation_token: confirmationToken,
          },
          'POST',
          HEAVY_API_TIMEOUT_MS,
        ),
      )) as DispatchPlanDispatchResponse;
    },
    onSettled: () => {
      invalidateCrawlState(queryClient);
    },
  });
}

export function useMultiSourceBacklogSummaryQuery(enabled = true) {
  return useQuery<MultiSourceBacklogSummaryResponseV1>({
    queryKey: ['collection', 'multi-source-backlog-summary'],
    enabled,
    queryFn: async ({ signal }) => {
      return (await apiFetchJson(
        apiPath('/dispatch-plans/multi-source/backlog-summary'),
        { signal, timeoutMs: HEAVY_API_TIMEOUT_MS },
      )) as MultiSourceBacklogSummaryResponseV1;
    },
    retry: false,
  });
}

export function useMultiSourceLaunchPreviewMutation() {
  return useMutation<
    MultiSourceLaunchPreviewResponseV1,
    unknown,
    MultiSourceLaunchPreviewRequestV1
  >({
    gcTime: 0,
    mutationFn: async (request) => {
      return (await apiFetchJson(
        apiPath('/dispatch-plans/multi-source/preview'),
        jsonRequestInit(request, 'POST', HEAVY_API_TIMEOUT_MS),
      )) as MultiSourceLaunchPreviewResponseV1;
    },
  });
}

const multiSourceDispatchKey = ['collection', 'multi-source-dispatch'] as const;

export function useMultiSourceDispatchPending() {
  return useIsMutating({ mutationKey: multiSourceDispatchKey }) > 0;
}

export function useMultiSourceLaunchDispatchMutation() {
  const queryClient = useQueryClient();
  return useMutation<
    MultiSourceLaunchDispatchResponseV1,
    unknown,
    MultiSourceLaunchDispatchRequestV1
  >({
    mutationKey: multiSourceDispatchKey,
    gcTime: 0,
    retry: false,
    mutationFn: async (request) => {
      return (await apiFetchJson(
        apiPath('/dispatch-plans/multi-source/dispatch'),
        jsonRequestInit(request, 'POST', HEAVY_API_TIMEOUT_MS),
      )) as MultiSourceLaunchDispatchResponseV1;
    },
    onSettled: () => {
      invalidateCrawlState(queryClient);
    },
  });
}

// ---------------------------------------------------------------------------
// Tab 2: Crawl Runs
// ---------------------------------------------------------------------------

export interface CrawlTasksFilter {
  page: number;
  pageSize: number;
  sourceSite: string;
  status: string;
  timeRange: string;
}

export function useCrawlTasksQuery(filters: CrawlTasksFilter) {
  return useQuery<QueryWithRequestId<CrawlTaskListResponse>>({
    queryKey: ['collection', 'runs', 'list', filters],
    queryFn: async ({ signal }) => {
      const params = new URLSearchParams({
        page: String(filters.page),
        page_size: String(filters.pageSize),
        time_range: filters.timeRange || 'all',
      });
      if (filters.sourceSite && filters.sourceSite !== 'all') {
        params.set('source_site', filters.sourceSite);
      }
      if (filters.status && filters.status !== 'all') {
        params.set('status', filters.status);
      }
      const response = (await apiFetchJsonResponse(
        apiPath(`/crawl-jobs/tasks?${params.toString()}`),
        { signal },
      )) as { data: CrawlTaskListResponse; requestId?: string | null };
      return {
        data: response.data,
        requestId: response.requestId ?? null,
      };
    },
    refetchInterval: (query) => {
      const items = query.state.data?.data?.items ?? [];
      return resolveCollectionPollInterval(
        hasActiveOrCancellingRuns(items),
        query.state.status,
        query.state.errorUpdateCount,
      );
    },
    placeholderData: keepPreviousData,
    refetchOnWindowFocus: true,
    retry: false,
  });
}

export function useCrawlTaskDetailQuery(
  crawlJobId: string | null,
  pollActive: boolean,
) {
  return useQuery<QueryWithRequestId<CrawlTaskDetailProjection>>({
    queryKey: ['collection', 'runs', 'detail', crawlJobId],
    enabled: Boolean(crawlJobId),
    queryFn: async ({ signal }) => {
      const response = (await apiFetchJsonResponse(
        apiPath(`/crawl-jobs/tasks/${encodeURIComponent(crawlJobId as string)}`),
        { signal },
      )) as { data: CrawlTaskDetailProjection; requestId?: string | null };
      return {
        data: response.data,
        requestId: response.requestId ?? null,
      };
    },
    refetchInterval: (query) => {
      const detailStatus = query.state.data?.data?.run?.status;
      const isActive = isActiveOrCancellingStatus(detailStatus) ||
        (pollActive && (!detailStatus || query.state.status === 'error'));
      return resolveCollectionPollInterval(
        isActive,
        query.state.status,
        query.state.errorUpdateCount,
      );
    },
    refetchOnWindowFocus: true,
    retry: false,
  });
}

export function useCrawlJobEventsQuery(
  crawlJobId: string | null,
  pollActive: boolean,
  latestSequence: number | null,
) {
  return useQuery<CrawlJobEventsResponse>({
    queryKey: ['collection', 'runs', 'events', crawlJobId],
    enabled: Boolean(crawlJobId),
    queryFn: async ({ signal }) => {
      return (await apiFetchJson(
        apiPath(
          `/crawl-jobs/${encodeURIComponent(crawlJobId as string)}/events?limit=100&view=summary`,
        ),
        { signal },
      )) as CrawlJobEventsResponse;
    },
    refetchInterval: (query) =>
      resolveCollectionPollInterval(
        pollActive && (
          latestSequence == null ||
          query.state.status === 'error' ||
          (query.state.data?.events.at(-1)?.sequence_no ?? 0) < latestSequence
        ),
        query.state.status,
        query.state.errorUpdateCount,
      ),
    retry: false,
  });
}

export function useCrawlJobMetaQuery(
  crawlJobId: string | null,
  enabled: boolean,
) {
  return useQuery<CrawlJobRecord | null>({
    queryKey: ['collection', 'runs', 'meta', crawlJobId],
    enabled: Boolean(crawlJobId) && enabled,
    queryFn: async ({ signal }) => {
      try {
        return (await apiFetchJson(
          apiPath(`/crawl-jobs/${encodeURIComponent(crawlJobId as string)}`),
          { signal },
        )) as CrawlJobRecord;
      } catch {
        return null;
      }
    },
    retry: false,
  });
}

export function useCancelCrawlJobMutation() {
  const queryClient = useQueryClient();
  return useMutation<CrawlJobRecord, unknown, string>({
    mutationFn: async (crawlJobId) => {
      return (await apiFetchJson(
        apiPath(`/crawl-jobs/${encodeURIComponent(crawlJobId)}/cancel`),
        jsonRequestInit({}, 'POST'),
      )) as CrawlJobRecord;
    },
    onSuccess: () => {
      invalidateCrawlState(queryClient);
    },
  });
}

export function useResumeCrawlJobMutation() {
  const queryClient = useQueryClient();
  return useMutation<
    CrawlJobRecord,
    unknown,
    { crawlJobId: string; strategy: ResumeStrategy }
  >({
    mutationFn: async ({ crawlJobId, strategy }) => {
      return (await apiFetchJson(
        apiPath(`/crawl-jobs/${encodeURIComponent(crawlJobId)}/resume`),
        jsonRequestInit({ strategy }, 'POST', HEAVY_API_TIMEOUT_MS),
      )) as CrawlJobRecord;
    },
    onSuccess: () => {
      invalidateCrawlState(queryClient);
    },
  });
}

export function useResetBrowserProfileMutation() {
  const queryClient = useQueryClient();
  return useMutation<Record<string, unknown>, unknown, string>({
    mutationFn: async (crawlJobId) => {
      return (await apiFetchJson(
        apiPath(
          `/crawl-jobs/${encodeURIComponent(crawlJobId)}/reset-browser-profile`,
        ),
        jsonRequestInit({}, 'POST'),
      )) as Record<string, unknown>;
    },
    onSuccess: () => {
      invalidateCrawlState(queryClient);
    },
  });
}

export function useDismissFailedAttentionMutation() {
  const queryClient = useQueryClient();
  return useMutation<
    DismissFailedAttentionResponse,
    unknown,
    { crawlJobId: string; expectedFailureEventSequence: number }
  >({
    mutationFn: async ({ crawlJobId, expectedFailureEventSequence }) => {
      return (await apiFetchJson(
        apiPath(
          `/crawl-jobs/${encodeURIComponent(crawlJobId)}/dismiss-failed-attention`,
        ),
        jsonRequestInit(
          { expected_failure_event_sequence: expectedFailureEventSequence },
          'POST',
        ),
      )) as DismissFailedAttentionResponse;
    },
    onSuccess: () => {
      invalidateCrawlState(queryClient);
    },
  });
}

// ---------------------------------------------------------------------------
// Host Manual Action Helper (local desktop verification browser controls)
// ---------------------------------------------------------------------------

const MANUAL_ACTION_HELPER_HEALTH_TIMEOUT_MS = 2500;
const MANUAL_ACTION_HELPER_ACTION_TIMEOUT_MS = 30_000;

async function postManualActionHelper<T>(
  path: string,
  input: ManualActionHelperRequest,
): Promise<T> {
  const crawlJobId = typeof input === 'string' ? input : input.crawlJobId;
  const workerCount =
    typeof input === 'string' ? undefined : input.workerCount;
  const bodyPayload: Record<string, unknown> = { crawl_job_id: crawlJobId };
  if (typeof workerCount === 'number' && workerCount > 1) {
    bodyPayload.worker_count = workerCount;
  }

  const timeoutController = new AbortController();
  const timeoutId = setTimeout(
    () => timeoutController.abort(),
    MANUAL_ACTION_HELPER_ACTION_TIMEOUT_MS,
  );

  let response: Response;
  try {
    response = await fetch(`${MANUAL_ACTION_HELPER_URL}${path}`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(bodyPayload),
      signal: timeoutController.signal,
    });
  } catch (error) {
    if (
      timeoutController.signal.aborted ||
      (error instanceof DOMException && error.name === 'AbortError')
    ) {
      throw new Error(
        `Host helper request timed out after ${MANUAL_ACTION_HELPER_ACTION_TIMEOUT_MS / 1000}s. Check the helper terminal and retry.`,
      );
    }
    throw new Error(
      `Could not reach local host helper at ${MANUAL_ACTION_HELPER_URL}. Start it and retry.`,
    );
  } finally {
    clearTimeout(timeoutId);
  }

  const data = (await response.json().catch(() => null)) as {
    detail?: unknown;
    message?: unknown;
  } | null;

  if (!response.ok) {
    const detailText =
      typeof data?.detail === 'string' && data.detail.trim()
        ? data.detail.trim()
        : typeof data?.message === 'string' && data.message.trim()
          ? data.message.trim()
          : `Host helper request failed (HTTP ${response.status}).`;
    throw new Error(detailText);
  }

  return data as T;
}

export function useManualActionHelperHealthQuery(enabled: boolean) {
  return useQuery<ManualActionHelperHealthState>({
    queryKey: ['collection', 'manual-action-helper', 'health'],
    enabled,
    retry: false,
    queryFn: async ({ signal }) => {
      const timeoutController = new AbortController();
      const timeoutId = setTimeout(
        () => timeoutController.abort(),
        MANUAL_ACTION_HELPER_HEALTH_TIMEOUT_MS,
      );
      const onCallerAbort = () => timeoutController.abort();
      if (signal) {
        if (signal.aborted) {
          timeoutController.abort();
        } else {
          signal.addEventListener('abort', onCallerAbort, { once: true });
        }
      }

      try {
        const response = await fetch(`${MANUAL_ACTION_HELPER_URL}/health`, {
          method: 'GET',
          signal: timeoutController.signal,
        });
        if (!response.ok) {
          return { online: false };
        }
        const data = (await response.json().catch(() => null)) as
          | ManualActionHelperHealthResponse
          | null;
        if (!data || typeof data !== 'object' || data.status !== 'ok') {
          return { online: false };
        }
        return { online: true, data };
      } catch {
        return { online: false };
      } finally {
        clearTimeout(timeoutId);
        signal?.removeEventListener('abort', onCallerAbort);
      }
    },
  });
}

export function useOpenVerificationBrowserMutation() {
  const queryClient = useQueryClient();
  return useMutation<
    OpenVerificationBrowserResponse,
    unknown,
    ManualActionHelperRequest
  >({
    mutationFn: async (request) => {
      return await postManualActionHelper<OpenVerificationBrowserResponse>(
        '/manual-actions/open-browser',
        request,
      );
    },
    onSuccess: () => {
      void queryClient.invalidateQueries({
        queryKey: ['collection', 'manual-action-helper', 'health'],
      });
    },
  });
}

export function useCheckBrowserReuseStatusMutation() {
  return useMutation<
    BrowserReuseStatusResponse,
    unknown,
    ManualActionHelperRequest
  >({
    mutationFn: async (request) => {
      return await postManualActionHelper<BrowserReuseStatusResponse>(
        '/manual-actions/reuse-status',
        request,
      );
    },
  });
}

export function useCloseProfileWindowsMutation() {
  const queryClient = useQueryClient();
  return useMutation<
    CloseProfileWindowsResponse,
    unknown,
    ManualActionHelperRequest
  >({
    mutationFn: async (request) => {
      return await postManualActionHelper<CloseProfileWindowsResponse>(
        '/manual-actions/close-profile-windows',
        request,
      );
    },
    onSuccess: () => {
      void queryClient.invalidateQueries({
        queryKey: ['collection', 'manual-action-helper', 'health'],
      });
    },
  });
}

// ---------------------------------------------------------------------------
// Tab 3: Keywords (OfferToday & LinkedIn)
// ---------------------------------------------------------------------------

const keywordPackKey = (source: KeywordSourceSite) => ['collection', 'keywords', source] as const;

async function refreshKeywordPack(client: QueryClient, source: KeywordSourceSite) {
  await Promise.all([
    client.invalidateQueries({ queryKey: keywordPackKey(source) }),
    client.invalidateQueries({ queryKey: ['collection', 'board', source] }),
  ]);
}

export function useKeywordPacksQuery(source: KeywordSourceSite) {
  return useQuery<KeywordPackList>({
    queryKey: keywordPackKey(source),
    queryFn: async ({ signal }) => {
      return (await apiFetchJson(apiPath(keywordPackBasePath(source)), {
        signal,
      })) as KeywordPackList;
    },
    retry: false,
  });
}

export function useCreateKeywordEntryMutation(source: KeywordSourceSite) {
  const queryClient = useQueryClient();
  return useMutation<KeywordInlineMutation, unknown, KeywordEntryCreateRequest>({
    mutationFn: async (payload) => {
      return (await apiFetchJson(
        apiPath(`${keywordPackBasePath(source)}/entries`),
        jsonRequestInit(payload, 'POST'),
      )) as KeywordInlineMutation;
    },
    onSuccess: () => refreshKeywordPack(queryClient, source),
  });
}

export function useUpdateKeywordEntryMutation(source: KeywordSourceSite) {
  const queryClient = useQueryClient();
  return useMutation<
    KeywordInlineMutation,
    unknown,
    { entryId: string; payload: KeywordEntryUpdateRequest }
  >({
    mutationFn: async ({ entryId, payload }) => {
      return (await apiFetchJson(
        apiPath(
          `${keywordPackBasePath(source)}/entries/${encodeURIComponent(entryId)}`,
        ),
        jsonRequestInit(payload, 'PATCH'),
      )) as KeywordInlineMutation;
    },
    onSuccess: () => refreshKeywordPack(queryClient, source),
  });
}

export function useDeleteKeywordEntryMutation(source: KeywordSourceSite) {
  const queryClient = useQueryClient();
  return useMutation<KeywordInlineMutation, unknown, string>({
    mutationFn: async (entryId) => {
      return (await apiFetchJson(
        apiPath(
          `${keywordPackBasePath(source)}/entries/${encodeURIComponent(entryId)}`,
        ),
        { method: 'DELETE' },
      )) as KeywordInlineMutation;
    },
    onSuccess: () => refreshKeywordPack(queryClient, source),
  });
}

export async function downloadKeywordPackCsv(
  source: KeywordSourceSite,
): Promise<string> {
  const { blob, headers } = (await apiFetchBlobResponse(
    apiPath(`${keywordPackBasePath(source)}/csv`),
    { timeoutMs: 60000 },
  )) as { blob: Blob; headers: Headers };
  const disposition = headers.get('Content-Disposition') ?? '';
  const match = disposition.match(/filename="?([^";]+)"?/i);
  const filename =
    match?.[1] ??
    (source === 'linkedin'
      ? 'linkedin-keyword-packs.csv'
      : 'offertoday-keyword-packs.csv');

  if (typeof URL !== 'undefined' && typeof URL.createObjectURL === 'function') {
    const objectUrl = URL.createObjectURL(blob);
    const link = document.createElement('a');
    link.href = objectUrl;
    link.download = filename;
    document.body.appendChild(link);
    link.click();
    link.remove();
    setTimeout(() => URL.revokeObjectURL(objectUrl), 1000);
  }
  return filename;
}

export function usePreviewKeywordCsvMutation(source: KeywordSourceSite) {
  return useMutation<KeywordCsvPreview, unknown, string>({
    gcTime: 0,
    mutationFn: async (csvContent) => {
      return (await apiFetchJson(
        apiPath(`${keywordPackBasePath(source)}/csv/preview`),
        jsonRequestInit({ csv_content: csvContent }, 'POST', HEAVY_API_TIMEOUT_MS),
      )) as KeywordCsvPreview;
    },
  });
}

export function useConfirmKeywordCsvMutation(source: KeywordSourceSite) {
  const queryClient = useQueryClient();
  return useMutation<
    KeywordCsvConfirm,
    unknown,
    { confirmationToken: string; csvHash: string }
  >({
    gcTime: 0,
    mutationFn: async ({ confirmationToken, csvHash }) => {
      return (await apiFetchJson(
        apiPath(`${keywordPackBasePath(source)}/csv/confirm`),
        {
          ...jsonRequestInit(
            {
              confirmation_token: confirmationToken,
              csv_hash: csvHash,
            },
            'POST',
            HEAVY_API_TIMEOUT_MS,
          ),
          retryTransient: false,
        } as RequestInit,
      )) as KeywordCsvConfirm;
    },
    onSuccess: () => refreshKeywordPack(queryClient, source),
  });
}

// ---------------------------------------------------------------------------
// Tab 4: Pacing & Proxy Policy
// ---------------------------------------------------------------------------

const pacingKey = ['collection', 'scraper-pacing'] as const;

function updatePacingCache(
  client: QueryClient,
  saved: ScraperPacingSettingsListResponse | ScraperPacingSettings | GlobalBrowserWorkerBudgetResponse,
) {
  client.setQueryData<ScraperPacingSettingsListResponse>(pacingKey, (current) => {
    if ('items' in saved) return saved;
    if (!current) return current;
    if (!('source_site' in saved)) return { ...current, ...saved };
    const items = current.items.filter((row) => row.source_site !== saved.source_site);
    return { ...current, items: [...items, saved] };
  });
  void client.invalidateQueries({ queryKey: pacingKey });
  void client.invalidateQueries({ queryKey: ['collection', 'multi-source-backlog-summary'] });
}

export function useScraperPacingQuery() {
  return useQuery<ScraperPacingSettingsListResponse>({
    queryKey: pacingKey,
    queryFn: async ({ signal }) => {
      return (await apiFetchJson(apiPath('/settings/scraper-pacing'), {
        signal,
      })) as ScraperPacingSettingsListResponse;
    },
    retry: false,
  });
}

export function useUpdateScraperPacingMutation() {
  const queryClient = useQueryClient();
  return useMutation<
    ScraperPacingSettings,
    unknown,
    { sourceSite: string; payload: ScraperPacingSettingsUpdate }
  >({
    mutationFn: async ({ sourceSite, payload }) => {
      return (await apiFetchJson(
        apiPath(`/settings/scraper-pacing/${encodeURIComponent(sourceSite)}`),
        jsonRequestInit(payload, 'PUT'),
      )) as ScraperPacingSettings;
    },
    onSuccess: (saved) => updatePacingCache(queryClient, saved),
  });
}

export function useResetScraperPacingMutation() {
  const queryClient = useQueryClient();
  return useMutation<ScraperPacingSettings, unknown, string>({
    mutationFn: async (sourceSite) => {
      return (await apiFetchJson(
        apiPath(
          `/settings/scraper-pacing/${encodeURIComponent(sourceSite)}/reset`,
        ),
        jsonRequestInit({}, 'POST'),
      )) as ScraperPacingSettings;
    },
    onSuccess: (saved) => updatePacingCache(queryClient, saved),
  });
}

export function useUpdateGlobalBrowserBudgetMutation() {
  const queryClient = useQueryClient();
  return useMutation<
    GlobalBrowserWorkerBudgetResponse,
    unknown,
    GlobalBrowserWorkerBudgetUpdate
  >({
    mutationFn: async (payload) => {
      return (await apiFetchJson(
        apiPath('/settings/scraper-pacing/browser-budget'),
        jsonRequestInit(payload, 'PUT'),
      )) as GlobalBrowserWorkerBudgetResponse;
    },
    onSuccess: (saved) => updatePacingCache(queryClient, saved),
  });
}

export function useApplyAllPolitePacingMutation() {
  const queryClient = useQueryClient();
  return useMutation<ScraperPacingSettingsListResponse, unknown, void>({
    mutationFn: async () => {
      return (await apiFetchJson(
        apiPath('/settings/scraper-pacing/polite-preset'),
        jsonRequestInit({}, 'POST'),
      )) as ScraperPacingSettingsListResponse;
    },
    onSuccess: (saved) => updatePacingCache(queryClient, saved),
  });
}

export function useApplySourcePolitePacingMutation() {
  const queryClient = useQueryClient();
  return useMutation<ScraperPacingSettings, unknown, string>({
    mutationFn: async (sourceSite) => {
      return (await apiFetchJson(
        apiPath(
          `/settings/scraper-pacing/${encodeURIComponent(sourceSite)}/polite-preset`,
        ),
        jsonRequestInit({}, 'POST'),
      )) as ScraperPacingSettings;
    },
    onSuccess: (saved) => updatePacingCache(queryClient, saved),
  });
}

export function useApplyAllBalancedPacingMutation() {
  const queryClient = useQueryClient();
  return useMutation<ScraperPacingSettingsListResponse, unknown, void>({
    mutationFn: async () => {
      return (await apiFetchJson(
        apiPath('/settings/scraper-pacing/balanced-preset'),
        jsonRequestInit({}, 'POST'),
      )) as ScraperPacingSettingsListResponse;
    },
    onSuccess: (saved) => updatePacingCache(queryClient, saved),
  });
}

export function useApplySourceBalancedPacingMutation() {
  const queryClient = useQueryClient();
  return useMutation<ScraperPacingSettings, unknown, string>({
    mutationFn: async (sourceSite) => {
      return (await apiFetchJson(
        apiPath(
          `/settings/scraper-pacing/${encodeURIComponent(sourceSite)}/balanced-preset`,
        ),
        jsonRequestInit({}, 'POST'),
      )) as ScraperPacingSettings;
    },
    onSuccess: (saved) => updatePacingCache(queryClient, saved),
  });
}
