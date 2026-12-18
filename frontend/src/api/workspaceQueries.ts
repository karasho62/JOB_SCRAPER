import { useQuery, useQueryClient, type QueryClient } from '@tanstack/react-query';
import { apiPath } from '@/api/base';
import { HEAVY_API_TIMEOUT_MS, apiFetchJson } from '@/api/client';
import type { AiOverviewResponse, LeadListResponse, LeadStatus } from '@/workspaces/aiLeads/types';
import type { CapabilitiesFallbackResponse, ProxyPolicyResponse } from '@/workspaces/collection/types';
import type { CompanyEnrichmentRun } from '@/workspaces/companies/types';
import {
  CAPABILITIES_QUERY_KEY,
  CAPABILITIES_STALE_TIME_MS,
  fetchRuntimeCapabilities,
} from '@/lib/sourceCatalog';

// The same resource must have the same key and response shape in every workspace.
export const resourceKeys = {
  aiOverview: () => ['ai-leads', 'overview'] as const,
  companyCurrentRun: () => ['companies', 'enrichment-run', 'current'] as const,
  companyLists: () => ['companies', 'list'] as const,
  leadsRoot: () => ['ai-leads', 'leads'] as const,
  leads: (status: LeadStatus, page: number, pageSize: number) =>
    [...resourceKeys.leadsRoot(), status, page, pageSize] as const,
  proxyPolicy: () => ['settings', 'proxy-policy'] as const,
  manualCrawlTasks: () => ['overview', 'manual-crawl-tasks'] as const,
};

export function invalidateJobCatalog(client: QueryClient) {
  for (const key of ['search', 'filters-meta', 'company-lookup', 'similar']) {
    void client.invalidateQueries({ queryKey: ['jobs', key] });
  }
  void client.invalidateQueries({ queryKey: ['overview'] });
  void client.invalidateQueries({ queryKey: resourceKeys.aiOverview() });
  void client.invalidateQueries({ queryKey: resourceKeys.companyLists() });
  void client.invalidateQueries({ queryKey: ['ai-leads', 'employer-search'] });
}

export async function fetchAiOverview(signal: AbortSignal): Promise<AiOverviewResponse> {
  return (await apiFetchJson(
    apiPath('/ai/overview?include_excluded_job_ids=false'),
    { signal, timeoutMs: HEAVY_API_TIMEOUT_MS },
  )) as AiOverviewResponse;
}

export async function fetchLeadPage(
  status: LeadStatus,
  page: number,
  pageSize: number,
  signal: AbortSignal,
): Promise<LeadListResponse> {
  const params = new URLSearchParams({ status, page_size: String(pageSize), page: String(page) });
  const payload = (await apiFetchJson(
    apiPath('/leads?' + params.toString()),
    { signal },
  )) as LeadListResponse | null;
  const items = Array.isArray(payload?.items) ? payload.items : [];
  return {
    items,
    total: typeof payload?.total === 'number' ? payload.total : items.length,
    page: typeof payload?.page === 'number' ? payload.page : page,
    page_size: typeof payload?.page_size === 'number' ? payload.page_size : pageSize,
    counts_by_status: payload?.counts_by_status ?? {
      pending_review: 0, promoted: 0, dismissed: 0, [status]: items.length,
    },
    auto_promote_high_confidence_leads: Boolean(payload?.auto_promote_high_confidence_leads),
  };
}

export async function fetchCurrentEnrichmentRun(
  signal?: AbortSignal,
): Promise<CompanyEnrichmentRun | null> {
  try {
    const payload = (await apiFetchJson(
      apiPath('/companies/enrichment-runs/current'),
      { signal, timeoutMs: HEAVY_API_TIMEOUT_MS },
    )) as CompanyEnrichmentRun | null;
    if (!payload || typeof payload !== 'object' || !payload.id) {
      return null;
    }
    return payload;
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
        const direct = (await apiFetchJson(
          apiPath('/settings/proxy-policy'),
          { signal },
        )) as ProxyPolicyResponse | null;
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
      const capabilities = (await queryClient.fetchQuery({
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
      })) as CapabilitiesFallbackResponse | null;
      if (capabilities?.proxy_policy && capabilities.proxy_policy.sources) {
        return capabilities.proxy_policy;
      }
      throw new Error('Proxy policy information is unavailable.');
    },
    retry: false,
  });
}
