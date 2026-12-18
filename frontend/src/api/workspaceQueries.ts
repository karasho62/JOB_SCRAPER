import { useQuery, useQueryClient, type QueryClient } from '@tanstack/react-query';
import { HEAVY_API_TIMEOUT_MS } from '@/api/client';
import {
  apiFetchTyped,
  type OpenApiResponse,
} from '@/api/openapiClient';
import type { LeadStatus } from '@/workspaces/aiLeads/types';
import type { ProxyPolicyResponse } from '@/workspaces/settings/types';
import {
  CAPABILITIES_QUERY_KEY,
  CAPABILITIES_STALE_TIME_MS,
  fetchRuntimeCapabilities,
} from '@/lib/sourceCatalog';

export type AiOverviewPayload = OpenApiResponse<'/api/ai/overview', 'get'>;
export type LeadListPayload = OpenApiResponse<'/api/leads', 'get'>;
export type CurrentCompanyEnrichmentRunSchema = NonNullable<
  OpenApiResponse<'/api/companies/enrichment-runs/current', 'get'>
>;
export type CurrentCompanyEnrichmentRunPayload =
  | (CurrentCompanyEnrichmentRunSchema & {
      started_at: string | null;
      completed_at: string | null;
      current_company_id: string | null;
      current_company_name: string | null;
      error_message: string | null;
      created_at: string | null;
    })
  | null;

// The same resource must have the same key and response shape in every workspace.
export const resourceKeys = {
  aiJobRuns: () => ['ai-leads', 'job-runs'] as const,
  aiOverview: () => ['ai-leads', 'overview'] as const,
  aiSettings: () => ['settings', 'ai'] as const,
  companyCurrentRun: () => ['companies', 'enrichment-run', 'current'] as const,
  companyDetails: () => ['companies', 'detail'] as const,
  companyLists: () => ['companies', 'list'] as const,
  employerSearchRoot: () => ['ai-leads', 'employer-search'] as const,
  leadsRoot: () => ['ai-leads', 'leads'] as const,
  leads: (status: LeadStatus, page: number, pageSize: number) =>
    [...resourceKeys.leadsRoot(), status, page, pageSize] as const,
  overviewRoot: () => ['overview'] as const,
  proxyPolicy: () => ['settings', 'proxy-policy'] as const,
  manualCrawlTasks: () => ['overview', 'manual-crawl-tasks'] as const,
};

export function invalidateJobCatalog(client: QueryClient) {
  for (const key of ['search', 'filters-meta', 'company-lookup', 'similar']) {
    void client.invalidateQueries({ queryKey: ['jobs', key] });
  }
  void client.invalidateQueries({ queryKey: resourceKeys.overviewRoot() });
  void client.invalidateQueries({ queryKey: resourceKeys.aiOverview() });
  void client.invalidateQueries({ queryKey: resourceKeys.companyLists() });
  void client.invalidateQueries({ queryKey: resourceKeys.employerSearchRoot() });
}

export function invalidateCompanyCatalog(client: QueryClient) {
  void client.invalidateQueries({ queryKey: resourceKeys.companyLists() });
  void client.invalidateQueries({ queryKey: resourceKeys.companyDetails() });
  void client.invalidateQueries({ queryKey: resourceKeys.aiOverview() });
  void client.invalidateQueries({ queryKey: resourceKeys.overviewRoot() });
  void client.invalidateQueries({ queryKey: ['jobs', 'search'] });
  void client.invalidateQueries({ queryKey: ['jobs', 'detail'] });
  void client.invalidateQueries({ queryKey: resourceKeys.employerSearchRoot() });
}

export async function fetchAiOverview(
  signal: AbortSignal,
): Promise<AiOverviewPayload> {
  return await apiFetchTyped('/api/ai/overview', {
    query: { include_excluded_job_ids: false },
    signal,
    timeoutMs: HEAVY_API_TIMEOUT_MS,
  });
}

export async function fetchLeadPage(
  status: LeadStatus,
  page: number,
  pageSize: number,
  signal: AbortSignal,
): Promise<LeadListPayload> {
  const payload = await apiFetchTyped('/api/leads', {
    query: { status, page_size: pageSize, page },
    signal,
  });
  const items = Array.isArray(payload?.items) ? payload.items : [];
  return {
    items,
    total: typeof payload?.total === 'number' ? payload.total : items.length,
    page: typeof payload?.page === 'number' ? payload.page : page,
    page_size:
      typeof payload?.page_size === 'number' ? payload.page_size : pageSize,
    counts_by_status: payload?.counts_by_status ?? {
      pending_review: 0,
      promoted: 0,
      dismissed: 0,
      [status]: items.length,
    },
    auto_promote_high_confidence_leads: Boolean(
      payload?.auto_promote_high_confidence_leads,
    ),
  };
}

export async function fetchCurrentEnrichmentRun(
  signal?: AbortSignal,
): Promise<CurrentCompanyEnrichmentRunPayload> {
  try {
    const payload = await apiFetchTyped(
      '/api/companies/enrichment-runs/current',
      { signal, timeoutMs: HEAVY_API_TIMEOUT_MS },
    );
    if (!payload || typeof payload !== 'object' || !payload.id) {
      return null;
    }
    return {
      ...payload,
      started_at: payload.started_at ?? null,
      completed_at: payload.completed_at ?? null,
      current_company_id: payload.current_company_id ?? null,
      current_company_name: payload.current_company_name ?? null,
      error_message: payload.error_message ?? null,
      created_at: payload.created_at ?? null,
    };
  } catch (error) {
    const status =
      error && typeof error === 'object' && 'status' in error
        ? Number((error as { status?: unknown }).status)
        : null;
    if (status === 404) {
      return null;
    }
    throw error;
  }
}

function mergeOptionalSignals(
  outerSignal?: AbortSignal,
  innerSignal?: AbortSignal,
): { signal?: AbortSignal; cleanup: () => void } {
  if (!outerSignal) return { signal: innerSignal, cleanup: () => {} };
  if (!innerSignal) return { signal: outerSignal, cleanup: () => {} };
  if (typeof AbortSignal !== 'undefined' && typeof AbortSignal.any === 'function') {
    return { signal: AbortSignal.any([outerSignal, innerSignal]), cleanup: () => {} };
  }
  const controller = new AbortController();
  const forwardAbort = (source: AbortSignal) => {
    if (!controller.signal.aborted) {
      controller.abort(source.reason);
    }
  };
  const onOuter = () => forwardAbort(outerSignal);
  const onInner = () => forwardAbort(innerSignal);
  if (outerSignal.aborted) {
    onOuter();
  } else if (innerSignal.aborted) {
    onInner();
  } else {
    outerSignal.addEventListener('abort', onOuter, { once: true });
    innerSignal.addEventListener('abort', onInner, { once: true });
  }
  return {
    signal: controller.signal,
    cleanup: () => {
      outerSignal.removeEventListener('abort', onOuter);
      innerSignal.removeEventListener('abort', onInner);
    },
  };
}

export function useProxyPolicyQuery() {
  const queryClient = useQueryClient();

  return useQuery<ProxyPolicyResponse>({
    queryKey: resourceKeys.proxyPolicy(),
    queryFn: async ({ signal }) => {
      try {
        const direct = await apiFetchTyped('/api/settings/proxy-policy', {
          signal,
        });
        if (direct && typeof direct === 'object' && direct.sources) {
          return direct;
        }
      } catch (error) {
        if (
          signal.aborted ||
          (error && typeof error === 'object' && (error as { name?: string }).name === 'AbortError')
        ) {
          throw error;
        }
        const status =
          error && typeof error === 'object' && 'status' in error
            ? Number((error as { status?: unknown }).status)
            : null;
        // Only fall back to /api/capabilities when /api/settings/proxy-policy is absent/unimplemented.
        if (status !== 404 && status !== 501) {
          throw error;
        }
      }
      const capabilities = await queryClient.fetchQuery({
        queryKey: CAPABILITIES_QUERY_KEY,
        queryFn: async ({ signal: capSignal }) => {
          const { signal: combinedSignal, cleanup } = mergeOptionalSignals(
            signal,
            capSignal,
          );
          try {
            return await fetchRuntimeCapabilities(combinedSignal);
          } finally {
            cleanup();
          }
        },
        staleTime: CAPABILITIES_STALE_TIME_MS,
      });
      if (capabilities?.proxy_policy && capabilities.proxy_policy.sources) {
        return capabilities.proxy_policy;
      }
      throw new Error('Proxy policy information is unavailable.');
    },
    retry: false,
  });
}
