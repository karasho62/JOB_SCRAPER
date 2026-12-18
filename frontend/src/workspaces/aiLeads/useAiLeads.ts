import {
  fetchAiOverview,
  fetchCurrentEnrichmentRun,
  fetchLeadPage,
  invalidateCompanyCatalog,
  invalidateJobCatalog,
  resourceKeys,
} from '@/api/workspaceQueries';
import * as React from 'react';
import {
  keepPreviousData,
  useMutation,
  useQuery,
  useQueryClient,
} from '@tanstack/react-query';
import { apiPath } from '@/api/base';
import { apiFetchTyped, type OpenApiResponse } from '@/api/openapiClient';
import { HEAVY_API_TIMEOUT_MS, apiFetchJson } from '@/api/client';
import {
  CAPABILITIES_QUERY_KEY,
  useRuntimeCapabilitiesQuery as useSharedRuntimeCapabilitiesQuery,
  type RuntimeCapabilitiesPayload,
} from '@/lib/sourceCatalog';
import { MANUAL_ACTION_HELPER_URL } from '@/workspaces/collection/types';
import type { AiSettingsResponse } from '@/workspaces/settings/types';
import type {
  AiCapabilitiesPayload,
  AiOverviewResponse,
  AiPendingFilterOptionsResponse,
  AiPendingPreviewResponse,
  CompanyEnrichmentRunItemsResponse,
  CompanyEnrichmentRunRecord,
  CompanyEnrichmentRunRequest,
  EmployerSearchMatch,
  ExecutionMode,
  JobEnrichmentRun,
  JobEnrichmentRunItemsResponse,
  LaunchAiRunResponse,
  LaunchCompanyEnrichmentRunResponse,
  LeadDiscoveryProvidersResponse,
  LeadDismissResponse,
  LeadListResponse,
  LeadPromoteRequest,
  LeadPromoteResponse,
  LeadStatus,
  LeadTriageTriggerRequest,
  LeadTriageTriggerResponse,
  LinkedInSocialBrowserStatus,
  ManualSocialPostIngestRequest,
  ManualSocialPostIngestResponse,
  PendingSelectionScope,
  SocialCaptureConfig,
  SocialCaptureConfigUpdate,
  SocialCaptureRun,
  SocialCaptureRunListResponse,
  SocialCaptureTriggerRequest,
  SocialCaptureTriggerResponse,
} from './types';

export const DEFAULT_AI_POLL_INTERVAL_MS = 5000;
export const ERROR_AI_POLL_BACKOFF_BASE_MS = 15_000;
export const ERROR_AI_POLL_BACKOFF_MAX_MS = 30_000;

export function resolveAiPollInterval(
  isActive: boolean,
  status: 'pending' | 'error' | 'success',
  errorUpdateCount: number,
  activePollIntervalMs = DEFAULT_AI_POLL_INTERVAL_MS,
): number | false {
  if (!isActive) return false;
  if (status === 'error') {
    const step = Math.max(0, Math.min(errorUpdateCount - 1, 1));
    return Math.min(
      ERROR_AI_POLL_BACKOFF_MAX_MS,
      Math.max(activePollIntervalMs, ERROR_AI_POLL_BACKOFF_BASE_MS * 2 ** step),
    );
  }
  return activePollIntervalMs;
}

export const aiLeadsKeys = {
  all: ['ai-leads'] as const,
  overview: resourceKeys.aiOverview,
  pendingFilters: () => ['ai-leads', 'pending-filters'] as const,
  jobRuns: (status?: string, limit?: number) =>
    status === undefined && limit === undefined
      ? resourceKeys.aiJobRuns()
      : ([...resourceKeys.aiJobRuns(), status ?? 'all', limit ?? 20] as const),
  jobRunItems: (runId: string, status?: string) =>
    ['ai-leads', 'job-run-items', runId, status ?? 'all'] as const,
  capabilities: () => CAPABILITIES_QUERY_KEY,
  companyCurrentRun: resourceKeys.companyCurrentRun,
  companyRunItems: (runId: string) =>
    ['ai-leads', 'company-run-items', runId] as const,
  leads: resourceKeys.leads,
  leadsRoot: resourceKeys.leadsRoot,
  leadProviders: () => ['ai-leads', 'lead-providers'] as const,
  socialBrowserSession: () => ['ai-leads', 'social-browser-session'] as const,
  socialCaptureConfig: () => ['ai-leads', 'social-capture-config'] as const,
  socialCaptureRuns: () => ['ai-leads', 'social-capture-runs'] as const,
  aiSettings: resourceKeys.aiSettings,
  employerSearch: (query: string) =>
    [...resourceKeys.employerSearchRoot(), query] as const,
};

const ACTIVE_JOB_RUN_STATUSES = new Set([
  'pending',
  'running',
  'stopping',
  'waiting',
]);

const ACTIVE_COMPANY_RUN_STATUSES = new Set(['pending', 'running']);

export function isActiveJobRun(
  run: Pick<JobEnrichmentRun, 'status'> | null | undefined,
): boolean {
  if (!run) return false;
  return ACTIVE_JOB_RUN_STATUSES.has(String(run.status || '').toLowerCase());
}

export function hasActiveJobRuns(
  runs: JobEnrichmentRun[] | null | undefined,
): boolean {
  if (!Array.isArray(runs)) return false;
  return runs.some((run) => isActiveJobRun(run));
}

export function isActiveCompanyRun(
  run: Pick<CompanyEnrichmentRunRecord, 'status'> | null | undefined,
): boolean {
  if (!run) return false;
  return ACTIVE_COMPANY_RUN_STATUSES.has(
    String(run.status || '').toLowerCase(),
  );
}

export function useAiOverviewQuery(options?: {
  pollIntervalMs?: number;
  hasActiveRuns?: boolean;
}) {
  const pollIntervalMs =
    options?.pollIntervalMs ?? DEFAULT_AI_POLL_INTERVAL_MS;

  return useQuery<AiOverviewResponse>({
    queryKey: aiLeadsKeys.overview(),
    queryFn: ({ signal }) => fetchAiOverview(signal),
    refetchInterval: (query) => {
      const activeCount = Number(query.state.data?.active_runs ?? 0);
      const isActive = activeCount > 0 || Boolean(options?.hasActiveRuns);
      return resolveAiPollInterval(
        isActive,
        query.state.status,
        query.state.errorUpdateCount,
        pollIntervalMs,
      );
    },
    retry: false,
  });
}

export function useAiPendingFilterOptionsQuery() {
  return useQuery<AiPendingFilterOptionsResponse>({
    queryKey: aiLeadsKeys.pendingFilters(),
    queryFn: async ({ signal }) => {
      const payload = await apiFetchTyped('/api/ai/pending/filter-options', {
        signal,
        timeoutMs: HEAVY_API_TIMEOUT_MS,
      });
      return {
        sources: Array.isArray(payload?.sources) ? payload.sources : [],
      };
    },
    staleTime: 60_000,
    retry: false,
  });
}

export function useAiRunsQuery(options?: {
  pollIntervalMs?: number;
  status?: string;
  limit?: number;
}) {
  const pollIntervalMs =
    options?.pollIntervalMs ?? DEFAULT_AI_POLL_INTERVAL_MS;
  const statusFilter = options?.status;
  const limit = options?.limit ?? 20;

  return useQuery<JobEnrichmentRun[]>({
    queryKey: aiLeadsKeys.jobRuns(
      statusFilter,
      options?.limit !== undefined || statusFilter !== undefined
        ? limit
        : undefined,
    ),
    queryFn: async ({ signal }) => {
      const payload = await apiFetchTyped('/api/ai/runs', {
        query: {
          limit,
          ...(statusFilter ? { status: statusFilter } : {}),
          include_job_ids: false,
          include_excluded_job_ids: false,
        },
        signal,
        timeoutMs: HEAVY_API_TIMEOUT_MS,
      });
      return Array.isArray(payload?.runs) ? payload.runs : [];
    },
    refetchInterval: (query) =>
      resolveAiPollInterval(
        hasActiveJobRuns(query.state.data),
        query.state.status,
        query.state.errorUpdateCount,
        pollIntervalMs,
      ),
    retry: false,
  });
}

export function useAiRunItemsQuery(
  runId: string | null,
  options?: {
    status?: string;
    enabled?: boolean;
    isRunActive?: boolean;
    pollIntervalMs?: number;
  },
) {
  const queryClient = useQueryClient();
  const enabled = Boolean(runId) && (options?.enabled ?? true);
  const pollIntervalMs =
    options?.pollIntervalMs ?? DEFAULT_AI_POLL_INTERVAL_MS;
  const runsData = queryClient
    .getQueriesData<JobEnrichmentRun[]>({ queryKey: aiLeadsKeys.jobRuns() })
    .flatMap(([, rows]) => (Array.isArray(rows) ? rows : []));
  const parentRun = runId
    ? runsData?.find((item) => item.id === runId) ?? null
    : null;
  const isParentActive =
    options?.isRunActive ?? (parentRun ? isActiveJobRun(parentRun) : false);

  const wasActiveRef = React.useRef(isParentActive);
  React.useEffect(() => {
    if (wasActiveRef.current && !isParentActive && runId && enabled) {
      void queryClient.invalidateQueries({
        queryKey: ['ai-leads', 'job-run-items', runId],
      });
    }
    wasActiveRef.current = isParentActive;
  }, [enabled, isParentActive, queryClient, runId]);

  return useQuery<JobEnrichmentRunItemsResponse>({
    queryKey: aiLeadsKeys.jobRunItems(runId ?? '', options?.status),
    enabled,
    queryFn: async ({ signal }) => {
      const payload = await apiFetchTyped('/api/ai/runs/{run_id}/items', {
        pathParams: { run_id: runId! },
        query:
          options?.status && options.status !== 'all'
            ? { status: options.status }
            : undefined,
        signal,
        timeoutMs: HEAVY_API_TIMEOUT_MS,
      });
      return {
        items: Array.isArray(payload?.items) ? payload.items : [],
        total:
          payload && 'total' in payload && typeof payload.total === 'number'
            ? payload.total
            : undefined,
        page:
          payload && 'page' in payload && typeof payload.page === 'number'
            ? payload.page
            : undefined,
        page_size:
          payload &&
          'page_size' in payload &&
          typeof payload.page_size === 'number'
            ? payload.page_size
            : undefined,
      };
    },
    refetchInterval: (query) =>
      resolveAiPollInterval(
        isParentActive,
        query.state.status,
        query.state.errorUpdateCount,
        pollIntervalMs,
      ),
    retry: false,
  });
}

export function useAiPendingPreviewMutation() {
  return useMutation<
    AiPendingPreviewResponse,
    unknown,
    { filters: PendingSelectionScope; limit: number }
  >({
    mutationFn: ({ filters, limit }) =>
      apiFetchTyped('/api/ai/pending/preview', {
        method: 'post',
        timeoutMs: HEAVY_API_TIMEOUT_MS,
        body: {
          filters,
          limit,
          all_pending_acknowledged: true,
        },
      }),
  });
}

export function useLaunchAiRunMutation() {
  const queryClient = useQueryClient();
  return useMutation<
    LaunchAiRunResponse,
    unknown,
    {
      filters: PendingSelectionScope;
      limit: number;
      executionMode: ExecutionMode;
    }
  >({
    mutationFn: ({ filters, limit, executionMode }) =>
      apiFetchTyped('/api/ai/runs', {
        method: 'post',
        timeoutMs: HEAVY_API_TIMEOUT_MS,
        body: {
          filters,
          limit,
          all_pending_acknowledged: true,
          execution_mode: executionMode,
        },
      }),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: aiLeadsKeys.jobRuns() });
      void queryClient.invalidateQueries({ queryKey: aiLeadsKeys.overview() });
    },
  });
}

export function useStopAiRunMutation() {
  const queryClient = useQueryClient();
  return useMutation<JobEnrichmentRun, unknown, string>({
    mutationFn: (runId) =>
      apiFetchTyped('/api/ai/runs/{run_id}/stop', {
        method: 'post',
        pathParams: { run_id: runId },
        timeoutMs: HEAVY_API_TIMEOUT_MS,
      }),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: aiLeadsKeys.jobRuns() });
      void queryClient.invalidateQueries({ queryKey: aiLeadsKeys.overview() });
    },
  });
}

export function useRetryFailedAiRunMutation() {
  const queryClient = useQueryClient();
  return useMutation<JobEnrichmentRun, unknown, string>({
    mutationFn: (runId) =>
      apiFetchTyped('/api/ai/runs/{run_id}/retry-failed', {
        method: 'post',
        pathParams: { run_id: runId },
        timeoutMs: HEAVY_API_TIMEOUT_MS,
      }),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: aiLeadsKeys.jobRuns() });
      void queryClient.invalidateQueries({ queryKey: aiLeadsKeys.overview() });
    },
  });
}

const selectAiCapabilities = (
  payload: RuntimeCapabilitiesPayload,
): AiCapabilitiesPayload => ({
  ai: payload.ai,
});

export function useAiCapabilitiesQuery() {
  return useSharedRuntimeCapabilitiesQuery({
    select: selectAiCapabilities,
  });
}

export function useCurrentCompanyRunQuery(options?: {
  pollIntervalMs?: number;
}) {
  const queryClient = useQueryClient();
  const pollIntervalMs =
    options?.pollIntervalMs ?? DEFAULT_AI_POLL_INTERVAL_MS;
  const previousActiveRunIdRef = React.useRef<string | null>(null);

  const query = useQuery<CompanyEnrichmentRunRecord | null>({
    queryKey: aiLeadsKeys.companyCurrentRun(),
    queryFn: ({ signal }) => fetchCurrentEnrichmentRun(signal),
    refetchInterval: (q) =>
      resolveAiPollInterval(
        isActiveCompanyRun(q.state.data),
        q.state.status,
        q.state.errorUpdateCount,
        pollIntervalMs,
      ),
    retry: false,
  });

  React.useEffect(() => {
    const run = query.data;
    if (isActiveCompanyRun(run)) {
      previousActiveRunIdRef.current = run?.id ?? null;
      return;
    }
    if (previousActiveRunIdRef.current) {
      previousActiveRunIdRef.current = null;
      invalidateCompanyCatalog(queryClient);
    }
  }, [query.data, queryClient]);

  return query;
}

export function useCompanyRunItemsQuery(
  runId: string | null,
  enabledOrOptions:
    | boolean
    | {
        enabled?: boolean;
        isRunActive?: boolean;
        pollIntervalMs?: number;
      },
) {
  const queryClient = useQueryClient();
  const options =
    typeof enabledOrOptions === 'boolean'
      ? { enabled: enabledOrOptions }
      : enabledOrOptions;
  const enabled = Boolean(runId) && (options.enabled ?? true);
  const pollIntervalMs =
    options.pollIntervalMs ?? DEFAULT_AI_POLL_INTERVAL_MS;
  const isRunActive = options.isRunActive ?? false;

  const wasActiveRef = React.useRef(isRunActive);
  React.useEffect(() => {
    if (wasActiveRef.current && !isRunActive && runId) {
      void queryClient.invalidateQueries({
        queryKey: aiLeadsKeys.companyRunItems(runId),
      });
    }
    wasActiveRef.current = isRunActive;
  }, [isRunActive, queryClient, runId]);

  return useQuery<CompanyEnrichmentRunItemsResponse>({
    queryKey: aiLeadsKeys.companyRunItems(runId ?? ''),
    enabled,
    queryFn: async ({ signal }) => {
      const payload = await apiFetchTyped(
        '/api/companies/enrichment-runs/{run_id}/items',
        {
          pathParams: { run_id: runId! },
          signal,
          timeoutMs: HEAVY_API_TIMEOUT_MS,
        },
      );
      return {
        items: Array.isArray(payload?.items) ? payload.items : [],
      };
    },
    refetchInterval: (query) =>
      resolveAiPollInterval(
        isRunActive,
        query.state.status,
        query.state.errorUpdateCount,
        pollIntervalMs,
      ),
    retry: false,
  });
}

export function useLaunchCompanyRunMutation() {
  const queryClient = useQueryClient();
  return useMutation<
    LaunchCompanyEnrichmentRunResponse,
    unknown,
    CompanyEnrichmentRunRequest
  >({
    mutationFn: (payload) =>
      apiFetchTyped('/api/companies/enrichment-runs', {
        method: 'post',
        timeoutMs: HEAVY_API_TIMEOUT_MS,
        body: payload,
      }),
    onSuccess: (data) => {
      if (data && 'id' in data && data.id) {
        queryClient.setQueryData(aiLeadsKeys.companyCurrentRun(), data);
      }
      void queryClient.invalidateQueries({
        queryKey: aiLeadsKeys.companyCurrentRun(),
      });
    },
  });
}

export function useRetryFailedCompanyRunMutation() {
  const queryClient = useQueryClient();
  return useMutation<CompanyEnrichmentRunRecord, unknown, string>({
    mutationFn: (runId) =>
      apiFetchTyped('/api/companies/enrichment-runs/{run_id}/retry-failed', {
        method: 'post',
        pathParams: { run_id: runId },
        timeoutMs: HEAVY_API_TIMEOUT_MS,
      }),
    onSuccess: (data) => {
      if (data?.id) {
        queryClient.setQueryData(aiLeadsKeys.companyCurrentRun(), data);
      }
      void queryClient.invalidateQueries({
        queryKey: aiLeadsKeys.companyCurrentRun(),
      });
    },
  });
}

export function useLeadsQuery(params: {
  status: LeadStatus;
  page?: number;
  pageSize?: number;
}) {
  const page = params.page ?? 1;
  const pageSize = params.pageSize ?? 20;

  return useQuery<LeadListResponse>({
    queryKey: aiLeadsKeys.leads(params.status, page, pageSize),
    queryFn: ({ signal }) => fetchLeadPage(params.status, page, pageSize, signal),
    placeholderData: keepPreviousData,
    retry: false,
  });
}

type AiSettingsCacheRecord = Partial<AiSettingsResponse> & {
  auto_promote_high_confidence_leads?: boolean | null;
};

export function useLeadAutoPromoteQuery() {
  return useQuery<AiSettingsCacheRecord, unknown, boolean>({
    queryKey: aiLeadsKeys.aiSettings(),
    queryFn: async ({ signal }) => {
      const payload = await apiFetchTyped('/api/settings/ai', { signal });
      return payload ?? {};
    },
    select: (data) =>
      Boolean(
        data?.effective_config?.auto_promote_high_confidence_leads ??
          data?.persisted_config?.auto_promote_high_confidence_leads ??
          data?.auto_promote_high_confidence_leads ??
          false,
      ),
    retry: false,
  });
}

export function useUpdateLeadAutoPromoteMutation() {
  const queryClient = useQueryClient();
  return useMutation<AiSettingsCacheRecord, unknown, boolean>({
    scope: { id: 'ai-settings' },
    mutationFn: async (enabled) => {
      const payload = await apiFetchTyped('/api/settings/ai', {
        method: 'put',
        body: {
          auto_promote_high_confidence_leads: enabled,
        },
      });
      if (payload && typeof payload === 'object') {
        return payload;
      }
      return {
        persisted_config: {
          auto_promote_high_confidence_leads: enabled,
        } as AiSettingsResponse['persisted_config'],
        effective_config: {
          auto_promote_high_confidence_leads: enabled,
        } as AiSettingsResponse['effective_config'],
      };
    },
    onSuccess: async (updated) => {
      await queryClient.cancelQueries({ queryKey: aiLeadsKeys.aiSettings() });
      queryClient.setQueryData(aiLeadsKeys.aiSettings(), updated);
      void queryClient.invalidateQueries({ queryKey: aiLeadsKeys.leadsRoot() });
      void queryClient.invalidateQueries({
        queryKey: aiLeadsKeys.capabilities(),
      });
    },
  });
}

function isAbortOrCancelled(error: unknown, signal?: AbortSignal): boolean {
  return (
    Boolean(signal?.aborted) ||
    (error instanceof DOMException && error.name === 'AbortError') ||
    (typeof error === 'object' &&
      error !== null &&
      'name' in error &&
      (error as { name?: unknown }).name === 'AbortError')
  );
}

export function useLeadDiscoveryProvidersQuery() {
  return useQuery<LeadDiscoveryProvidersResponse | null>({
    queryKey: aiLeadsKeys.leadProviders(),
    queryFn: async ({ signal }) => {
      try {
        const payload = await apiFetchTyped('/api/leads/providers', { signal });
        if (
          payload &&
          typeof payload === 'object' &&
          Array.isArray(payload.configured_providers) &&
          payload.providers &&
          typeof payload.providers === 'object'
        ) {
          return payload;
        }
        return null;
      } catch (error) {
        if (isAbortOrCancelled(error, signal)) {
          throw error;
        }
        return null;
      }
    },
    staleTime: 60_000,
    retry: false,
  });
}

export function useTriggerLeadTriageMutation() {
  const queryClient = useQueryClient();
  return useMutation<
    LeadTriageTriggerResponse,
    unknown,
    LeadTriageTriggerRequest
  >({
    mutationFn: (request) =>
      apiFetchJson<OpenApiResponse<'/api/leads/triage', 'post'>>(
        apiPath('/leads/triage'),
        {
          method: 'POST',
          timeoutMs: 60_000,
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(request),
        },
      ),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: aiLeadsKeys.leadsRoot() });
      void queryClient.invalidateQueries({
        queryKey: aiLeadsKeys.socialCaptureRuns(),
      });
    },
  });
}

export function useIngestSocialPostsMutation() {
  const queryClient = useQueryClient();
  return useMutation<
    ManualSocialPostIngestResponse,
    unknown,
    ManualSocialPostIngestRequest
  >({
    mutationFn: (request) =>
      apiFetchTyped('/api/leads/ingest-posts', {
        method: 'post',
        timeoutMs: 60_000,
        body: request,
      }),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: aiLeadsKeys.leadsRoot() });
      void queryClient.invalidateQueries({
        queryKey: aiLeadsKeys.socialCaptureRuns(),
      });
    },
  });
}

export function usePromoteLeadMutation() {
  const queryClient = useQueryClient();
  return useMutation<
    LeadPromoteResponse,
    unknown,
    { leadId: string; overrides?: LeadPromoteRequest }
  >({
    mutationFn: ({ leadId, overrides }) => {
      const body =
        overrides && Object.keys(overrides).length > 0 ? overrides : {};
      return apiFetchTyped('/api/leads/{lead_id}/promote', {
        method: 'post',
        pathParams: { lead_id: leadId },
        body,
      });
    },
    onSuccess: () => {
      invalidateJobCatalog(queryClient);
      void queryClient.invalidateQueries({ queryKey: aiLeadsKeys.leadsRoot() });
      void queryClient.invalidateQueries({
        queryKey: aiLeadsKeys.socialCaptureRuns(),
      });
    },
  });
}

export function useDismissLeadMutation() {
  const queryClient = useQueryClient();
  return useMutation<
    LeadDismissResponse,
    unknown,
    { leadId: string; reason?: string }
  >({
    mutationFn: ({ leadId, reason }) =>
      apiFetchTyped('/api/leads/{lead_id}/dismiss', {
        method: 'post',
        pathParams: { lead_id: leadId },
        body: reason ? { reason } : {},
      }),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: aiLeadsKeys.leadsRoot() });
      void queryClient.invalidateQueries({
        queryKey: aiLeadsKeys.socialCaptureRuns(),
      });
    },
  });
}

export function useMatchEmployerSearchQuery(
  searchTerm: string,
  enabled: boolean,
) {
  const trimmed = searchTerm.trim();

  return useQuery<EmployerSearchMatch[]>({
    queryKey: aiLeadsKeys.employerSearch(trimmed),
    enabled: enabled && trimmed.length > 0,
    queryFn: async ({ signal }) => {
      const payload = await apiFetchTyped('/api/companies', {
        query: {
          status: 'all',
          q: trimmed,
          page: 1,
          page_size: 15,
        },
        signal,
      });
      return Array.isArray(payload?.items) ? payload.items : [];
    },
    staleTime: 30_000,
    retry: false,
  });
}

const ACTIVE_SOCIAL_CAPTURE_STATUSES = new Set(['queued', 'running']);

export function isActiveSocialCaptureRun(
  run: Pick<SocialCaptureRun, 'status'> | null | undefined,
): boolean {
  if (!run) return false;
  return ACTIVE_SOCIAL_CAPTURE_STATUSES.has(
    String(run.status || '').toLowerCase(),
  );
}

async function callLinkedInSocialHelper<T>(
  path: string,
  method: 'GET' | 'POST',
  body?: Record<string, unknown>,
): Promise<T> {
  let response: Response;
  try {
    response = await fetch(`${MANUAL_ACTION_HELPER_URL}${path}`, {
      method,
      headers: body
        ? { Accept: 'application/json', 'Content-Type': 'application/json' }
        : { Accept: 'application/json' },
      ...(body ? { body: JSON.stringify(body) } : {}),
    });
  } catch {
    throw new Error(
      `Could not reach local host helper at ${MANUAL_ACTION_HELPER_URL}. Start host_manual_action_helper and retry.`,
    );
  }
  const text = await response.text();
  let parsed: unknown = null;
  if (text) {
    try {
      parsed = JSON.parse(text);
    } catch {
      parsed = text;
    }
  }
  if (!response.ok) {
    const detail =
      parsed && typeof parsed === 'object' && 'detail' in parsed
        ? (parsed as { detail?: unknown }).detail
        : null;
    const message =
      typeof detail === 'string' && detail.trim()
        ? detail
        : `Host helper request failed (${response.status}).`;
    throw new Error(message);
  }
  return parsed as T;
}

export function useLinkedInSocialBrowserStatusQuery() {
  return useQuery<LinkedInSocialBrowserStatus | null>({
    queryKey: aiLeadsKeys.socialBrowserSession(),
    queryFn: async ({ signal }) => {
      try {
        const payload = await apiFetchTyped('/api/leads/browser-session', {
          signal,
        });
        if (payload && typeof payload === 'object' && typeof payload.status === 'string') {
          return payload;
        }
        return null;
      } catch (error) {
        if (isAbortOrCancelled(error, signal)) {
          throw error;
        }
        return null;
      }
    },
    staleTime: 15_000,
    retry: false,
  });
}

export function useOpenLinkedInSocialBrowserMutation() {
  const queryClient = useQueryClient();
  return useMutation<
    LinkedInSocialBrowserStatus,
    unknown,
    { browser_profile_path?: string | null; browser_channel?: string | null } | void
  >({
    mutationFn: async (request) => {
      const payload =
        request && (request.browser_profile_path || request.browser_channel)
          ? {
              browser_profile_path: request.browser_profile_path ?? null,
              browser_channel: request.browser_channel ?? null,
            }
          : undefined;
      return await callLinkedInSocialHelper<LinkedInSocialBrowserStatus>(
        '/manual-actions/linkedin-social/open-browser',
        'POST',
        payload,
      );
    },
    onSuccess: (status) => {
      if (status && typeof status.status === 'string') {
        queryClient.setQueryData(aiLeadsKeys.socialBrowserSession(), status);
      }
      void queryClient.invalidateQueries({
        queryKey: aiLeadsKeys.socialBrowserSession(),
      });
      void queryClient.invalidateQueries({
        queryKey: aiLeadsKeys.leadProviders(),
      });
    },
  });
}

export function useCloseLinkedInSocialBrowserMutation() {
  const queryClient = useQueryClient();
  return useMutation<
    { matched_processes?: number; closed_processes?: number },
    unknown,
    { browser_profile_path?: string | null; browser_channel?: string | null } | void
  >({
    mutationFn: async (request) => {
      const payload =
        request && (request.browser_profile_path || request.browser_channel)
          ? {
              browser_profile_path: request.browser_profile_path ?? null,
              browser_channel: request.browser_channel ?? null,
            }
          : undefined;
      return await callLinkedInSocialHelper<{
        matched_processes?: number;
        closed_processes?: number;
      }>('/manual-actions/linkedin-social/close-windows', 'POST', payload);
    },
    onSuccess: () => {
      void queryClient.invalidateQueries({
        queryKey: aiLeadsKeys.socialBrowserSession(),
      });
      void queryClient.invalidateQueries({
        queryKey: aiLeadsKeys.leadProviders(),
      });
    },
  });
}

export function useSocialCaptureConfigQuery() {
  return useQuery<SocialCaptureConfig | null>({
    queryKey: aiLeadsKeys.socialCaptureConfig(),
    queryFn: async ({ signal }) => {
      try {
        const payload = await apiFetchTyped('/api/leads/capture-config', {
          signal,
        });
        if (
          payload &&
          typeof payload === 'object' &&
          typeof payload.provider === 'string'
        ) {
          return payload;
        }
        return null;
      } catch (error) {
        if (isAbortOrCancelled(error, signal)) {
          throw error;
        }
        return null;
      }
    },
    staleTime: 30_000,
    retry: false,
  });
}

export function useUpdateSocialCaptureConfigMutation() {
  const queryClient = useQueryClient();
  return useMutation<SocialCaptureConfig, unknown, SocialCaptureConfigUpdate>({
    mutationFn: (patch) =>
      apiFetchTyped('/api/leads/capture-config', {
        method: 'put',
        body: patch,
      }),
    onSuccess: (updated) => {
      queryClient.setQueryData(aiLeadsKeys.socialCaptureConfig(), updated);
      void queryClient.invalidateQueries({
        queryKey: aiLeadsKeys.socialCaptureRuns(),
      });
    },
  });
}

export function useSocialCaptureRunsQuery(options?: {
  pollIntervalMs?: number;
}) {
  const pollIntervalMs =
    options?.pollIntervalMs ?? DEFAULT_AI_POLL_INTERVAL_MS;

  return useQuery<SocialCaptureRunListResponse | null>({
    queryKey: aiLeadsKeys.socialCaptureRuns(),
    queryFn: async ({ signal }) => {
      try {
        const payload = await apiFetchTyped('/api/leads/capture-runs', {
          query: { limit: 5 },
          signal,
        });
        if (payload && typeof payload === 'object' && Array.isArray(payload.items)) {
          return payload;
        }
        return null;
      } catch (error) {
        if (isAbortOrCancelled(error, signal)) {
          throw error;
        }
        return null;
      }
    },
    refetchInterval: (query) => {
      const items = query.state.data?.items ?? [];
      return resolveAiPollInterval(
        items.some((run) => isActiveSocialCaptureRun(run)),
        query.state.status,
        query.state.errorUpdateCount,
        pollIntervalMs,
      );
    },
    retry: false,
  });
}

export function useTriggerSocialCaptureRunMutation() {
  const queryClient = useQueryClient();
  return useMutation<
    SocialCaptureTriggerResponse,
    unknown,
    SocialCaptureTriggerRequest | undefined
  >({
    mutationFn: (request) =>
      apiFetchJson<OpenApiResponse<'/api/leads/capture-runs', 'post'>>(
        apiPath('/leads/capture-runs'),
        {
          method: 'POST',
          timeoutMs: 60_000,
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(request ?? {}),
        },
      ),
    onSuccess: () => {
      void queryClient.invalidateQueries({
        queryKey: aiLeadsKeys.socialCaptureRuns(),
      });
      void queryClient.invalidateQueries({
        queryKey: aiLeadsKeys.socialCaptureConfig(),
      });
      void queryClient.invalidateQueries({
        queryKey: aiLeadsKeys.leadsRoot(),
      });
    },
  });
}
