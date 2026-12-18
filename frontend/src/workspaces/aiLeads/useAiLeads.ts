import {
  fetchAiOverview,
  fetchCurrentEnrichmentRun,
  fetchLeadPage,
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
  JobEnrichmentRunsResponse,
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
  jobRuns: () => ['ai-leads', 'job-runs'] as const,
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
  aiSettings: () => ['settings', 'ai'] as const,
  employerSearch: (query: string) =>
    ['ai-leads', 'employer-search', query] as const,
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
      const payload = (await apiFetchJson(
        apiPath('/ai/pending/filter-options'),
        { signal, timeoutMs: HEAVY_API_TIMEOUT_MS },
      )) as AiPendingFilterOptionsResponse | null;
      return {
        sources: Array.isArray(payload?.sources) ? payload.sources : [],
      };
    },
    staleTime: 60_000,
    retry: false,
  });
}

export function useAiRunsQuery(options?: { pollIntervalMs?: number }) {
  const pollIntervalMs =
    options?.pollIntervalMs ?? DEFAULT_AI_POLL_INTERVAL_MS;

  return useQuery<JobEnrichmentRun[]>({
    queryKey: aiLeadsKeys.jobRuns(),
    queryFn: async ({ signal }) => {
      const payload = (await apiFetchJson(
        apiPath(
          '/ai/runs?limit=20&include_job_ids=false&include_excluded_job_ids=false',
        ),
        { signal, timeoutMs: HEAVY_API_TIMEOUT_MS },
      )) as JobEnrichmentRunsResponse | null;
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
  const runsData = queryClient.getQueryData<JobEnrichmentRun[]>(
    aiLeadsKeys.jobRuns(),
  );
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
      const params = new URLSearchParams();
      if (options?.status && options.status !== 'all') {
        params.set('status', options.status);
      }
      const queryStr = params.toString();
      const suffix = queryStr ? `?${queryStr}` : '';
      const payload = (await apiFetchJson(
        apiPath(`/ai/runs/${encodeURIComponent(runId!)}/items${suffix}`),
        { signal, timeoutMs: HEAVY_API_TIMEOUT_MS },
      )) as JobEnrichmentRunItemsResponse | null;
      return {
        items: Array.isArray(payload?.items) ? payload.items : [],
        total: payload?.total,
        page: payload?.page,
        page_size: payload?.page_size,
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
    mutationFn: async ({ filters, limit }) => {
      return (await apiFetchJson(apiPath('/ai/pending/preview'), {
        method: 'POST',
        timeoutMs: HEAVY_API_TIMEOUT_MS,
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          filters,
          limit,
          all_pending_acknowledged: true,
        }),
      })) as AiPendingPreviewResponse;
    },
  });
}

export function useLaunchAiRunMutation() {
  const queryClient = useQueryClient();
  return useMutation<
    JobEnrichmentRun | { status: 'empty'; run: null },
    unknown,
    {
      filters: PendingSelectionScope;
      limit: number;
      executionMode: ExecutionMode;
    }
  >({
    mutationFn: async ({ filters, limit, executionMode }) => {
      return (await apiFetchJson(apiPath('/ai/runs'), {
        method: 'POST',
        timeoutMs: HEAVY_API_TIMEOUT_MS,
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          filters,
          limit,
          all_pending_acknowledged: true,
          execution_mode: executionMode,
        }),
      })) as JobEnrichmentRun | { status: 'empty'; run: null };
    },
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: aiLeadsKeys.jobRuns() });
      void queryClient.invalidateQueries({ queryKey: aiLeadsKeys.overview() });
    },
  });
}

export function useStopAiRunMutation() {
  const queryClient = useQueryClient();
  return useMutation<JobEnrichmentRun, unknown, string>({
    mutationFn: async (runId) => {
      return (await apiFetchJson(
        apiPath(`/ai/runs/${encodeURIComponent(runId)}/stop`),
        { method: 'POST', timeoutMs: HEAVY_API_TIMEOUT_MS },
      )) as JobEnrichmentRun;
    },
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: aiLeadsKeys.jobRuns() });
      void queryClient.invalidateQueries({ queryKey: aiLeadsKeys.overview() });
    },
  });
}

export function useRetryFailedAiRunMutation() {
  const queryClient = useQueryClient();
  return useMutation<JobEnrichmentRun, unknown, string>({
    mutationFn: async (runId) => {
      return (await apiFetchJson(
        apiPath(`/ai/runs/${encodeURIComponent(runId)}/retry-failed`),
        { method: 'POST', timeoutMs: HEAVY_API_TIMEOUT_MS },
      )) as JobEnrichmentRun;
    },
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: aiLeadsKeys.jobRuns() });
      void queryClient.invalidateQueries({ queryKey: aiLeadsKeys.overview() });
    },
  });
}

const selectAiCapabilities = (
  payload: RuntimeCapabilitiesPayload,
): AiCapabilitiesPayload => ({
  ai: (payload as AiCapabilitiesPayload).ai,
});

export function useAiCapabilitiesQuery() {
  return useSharedRuntimeCapabilitiesQuery({
    select: selectAiCapabilities,
  });
}

export function useCurrentCompanyRunQuery(options?: {
  pollIntervalMs?: number;
}) {
  const pollIntervalMs =
    options?.pollIntervalMs ?? DEFAULT_AI_POLL_INTERVAL_MS;

  return useQuery<CompanyEnrichmentRunRecord | null>({
    queryKey: aiLeadsKeys.companyCurrentRun(),
    queryFn: ({ signal }) => fetchCurrentEnrichmentRun(signal),
    refetchInterval: (query) =>
      resolveAiPollInterval(
        isActiveCompanyRun(query.state.data),
        query.state.status,
        query.state.errorUpdateCount,
        pollIntervalMs,
      ),
    retry: false,
  });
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
      const payload = (await apiFetchJson(
        apiPath(
          `/companies/enrichment-runs/${encodeURIComponent(runId!)}/items`,
        ),
        { signal, timeoutMs: HEAVY_API_TIMEOUT_MS },
      )) as CompanyEnrichmentRunItemsResponse | null;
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
    CompanyEnrichmentRunRecord | { status: 'empty'; run: null },
    unknown,
    CompanyEnrichmentRunRequest
  >({
    mutationFn: async (payload) => {
      return (await apiFetchJson(apiPath('/companies/enrichment-runs'), {
        method: 'POST',
        timeoutMs: HEAVY_API_TIMEOUT_MS,
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
      })) as CompanyEnrichmentRunRecord | { status: 'empty'; run: null };
    },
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
    mutationFn: async (runId) => {
      return (await apiFetchJson(
        apiPath(
          `/companies/enrichment-runs/${encodeURIComponent(runId)}/retry-failed`,
        ),
        { method: 'POST', timeoutMs: HEAVY_API_TIMEOUT_MS },
      )) as CompanyEnrichmentRunRecord;
    },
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

type AiSettingsCacheRecord = AiSettingsResponse & {
  auto_promote_high_confidence_leads?: boolean | null;
};

export function useLeadAutoPromoteQuery() {
  return useQuery<AiSettingsCacheRecord, unknown, boolean>({
    queryKey: aiLeadsKeys.aiSettings(),
    queryFn: async ({ signal }) => {
      const payload = (await apiFetchJson(apiPath('/settings/ai'), {
        signal,
      })) as AiSettingsCacheRecord | null;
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
    mutationFn: async (enabled) => {
      const payload = (await apiFetchJson(apiPath('/settings/ai'), {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          auto_promote_high_confidence_leads: enabled,
        }),
      })) as AiSettingsCacheRecord | null;
      if (payload && typeof payload === 'object') {
        return payload;
      }
      return {
        persisted_config: { auto_promote_high_confidence_leads: enabled },
        effective_config: { auto_promote_high_confidence_leads: enabled },
      };
    },
    onSuccess: (updated) => {
      queryClient.setQueryData(aiLeadsKeys.aiSettings(), updated);
      void queryClient.invalidateQueries({ queryKey: aiLeadsKeys.leadsRoot() });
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
        const payload = (await apiFetchJson(apiPath('/leads/providers'), {
          signal,
        })) as Partial<LeadDiscoveryProvidersResponse> | null;
        if (
          payload &&
          typeof payload === 'object' &&
          Array.isArray(payload.configured_providers) &&
          payload.providers &&
          typeof payload.providers === 'object'
        ) {
          return payload as LeadDiscoveryProvidersResponse;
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
    mutationFn: async (request) => {
      return (await apiFetchJson(apiPath('/leads/triage'), {
        method: 'POST',
        timeoutMs: 60_000,
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(request),
      })) as LeadTriageTriggerResponse;
    },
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
    mutationFn: async (request) => {
      return (await apiFetchJson(apiPath('/leads/ingest-posts'), {
        method: 'POST',
        timeoutMs: 60_000,
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(request),
      })) as ManualSocialPostIngestResponse;
    },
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
    mutationFn: async ({ leadId, overrides }) => {
      const body =
        overrides && Object.keys(overrides).length > 0 ? overrides : {};
      return (await apiFetchJson(
        apiPath(`/leads/${encodeURIComponent(leadId)}/promote`),
        {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(body),
        },
      )) as LeadPromoteResponse;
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
    mutationFn: async ({ leadId, reason }) => {
      return (await apiFetchJson(
        apiPath(`/leads/${encodeURIComponent(leadId)}/dismiss`),
        {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(reason ? { reason } : {}),
        },
      )) as LeadDismissResponse;
    },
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
      const params = new URLSearchParams({
        status: 'all',
        q: trimmed,
        search: trimmed,
        page: '1',
        page_size: '15',
      });
      const payload = (await apiFetchJson(
        apiPath(`/companies?${params.toString()}`),
        { signal },
      )) as { items?: EmployerSearchMatch[] } | null;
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
        const payload = (await apiFetchJson(
          apiPath('/leads/browser-session'),
          { signal },
        )) as Partial<LinkedInSocialBrowserStatus> | null;
        if (payload && typeof payload === 'object' && typeof payload.status === 'string') {
          return payload as LinkedInSocialBrowserStatus;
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
        const payload = (await apiFetchJson(apiPath('/leads/capture-config'), {
          signal,
        })) as Partial<SocialCaptureConfig> | null;
        if (
          payload &&
          typeof payload === 'object' &&
          typeof payload.provider === 'string'
        ) {
          return payload as SocialCaptureConfig;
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
    mutationFn: async (patch) => {
      return (await apiFetchJson(apiPath('/leads/capture-config'), {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(patch),
      })) as SocialCaptureConfig;
    },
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
        const payload = (await apiFetchJson(
          apiPath('/leads/capture-runs?limit=5'),
          { signal },
        )) as Partial<SocialCaptureRunListResponse> | null;
        if (payload && typeof payload === 'object' && Array.isArray(payload.items)) {
          return payload as SocialCaptureRunListResponse;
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
    mutationFn: async (request) => {
      return (await apiFetchJson(apiPath('/leads/capture-runs'), {
        method: 'POST',
        timeoutMs: 60_000,
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(request ?? {}),
      })) as SocialCaptureTriggerResponse;
    },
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
