import { fetchCurrentEnrichmentRun, resourceKeys } from '@/api/workspaceQueries';
import { useEffect, useRef } from 'react';
import {
  keepPreviousData,
  useMutation,
  useQuery,
  useQueryClient,
} from '@tanstack/react-query';
import { apiPath } from '@/api/base';
import { HEAVY_API_TIMEOUT_MS, apiFetchJson } from '@/api/client';
import {
  DEFAULT_INDUSTRY_CATALOG,
  normalizeIndustryCatalog,
  resolveIndustry,
} from './industryCatalog';
import type {
  CanonicalEmployerView,
  CompaniesDirectoryQueryParams,
  CompaniesListResponse,
  CompanyClassificationPayload,
  CompanyClassificationResponse,
  CompanyEnrichmentDescriptionResult,
  CompanyEnrichmentRun,
  CompanyEnrichmentStartResult,
  CompanyIndustryGroup,
  RawCompanyRecord,
} from './types';

export const DEFAULT_ENRICHMENT_POLL_INTERVAL_MS = 2500;

export const companiesKeys = {
  all: ['companies'] as const,
  lists: resourceKeys.companyLists,
  list: (params: CompaniesDirectoryQueryParams) =>
    [...resourceKeys.companyLists(), params] as const,
  details: () => ['companies', 'detail'] as const,
  detail: (companyId: string) => ['companies', 'detail', companyId] as const,
  industries: () => ['companies', 'industries'] as const,
  currentRun: resourceKeys.companyCurrentRun,
};

export function isActiveEnrichmentRun(
  run: CompanyEnrichmentRun | null | undefined,
): boolean {
  if (!run) return false;
  const status = String(run.status || '').toLowerCase();
  return status === 'pending' || status === 'running';
}

export function isFailedEnrichmentRun(
  run: CompanyEnrichmentRun | null | undefined,
): boolean {
  if (!run) return false;
  const status = String(run.status || '').toLowerCase();
  if (status === 'failed' || status === 'completed_with_failures') {
    return true;
  }
  return !isActiveEnrichmentRun(run) && Number(run.failed_items || 0) > 0;
}

async function fetchCompaniesList(
  params: CompaniesDirectoryQueryParams,
  signal?: AbortSignal,
): Promise<CompaniesListResponse> {
  const searchParams = new URLSearchParams();
  searchParams.set('status', params.status);
  searchParams.set('page', String(params.page));
  searchParams.set('page_size', String(params.pageSize));
  if (params.q.trim()) {
    searchParams.set('q', params.q.trim());
  }
  if (params.employerKind !== 'all') {
    searchParams.set('employer_kind', params.employerKind);
  }
  if (params.country !== 'all') {
    searchParams.set('country_code', params.country);
  }
  const industryFilter = params.industryL2 || params.industryL1;
  if (industryFilter) {
    searchParams.set('industry_code', industryFilter);
  }

  const data = (await apiFetchJson(
    apiPath(`/companies?${searchParams.toString()}`),
    { signal },
  )) as CompaniesListResponse | null;

  return {
    items: Array.isArray(data?.items) ? data.items : [],
    total: typeof data?.total === 'number' ? data.total : 0,
    page: typeof data?.page === 'number' ? data.page : params.page,
    page_size:
      typeof data?.page_size === 'number' ? data.page_size : params.pageSize,
    total_pages: typeof data?.total_pages === 'number' ? data.total_pages : 0,
  };
}

async function fetchCompanyDetail(
  companyId: string,
  signal?: AbortSignal,
): Promise<RawCompanyRecord> {
  return (await apiFetchJson(
    apiPath(`/companies/${encodeURIComponent(companyId)}`),
    { signal },
  )) as RawCompanyRecord;
}

async function fetchCompanyIndustries(
  signal?: AbortSignal,
): Promise<CompanyIndustryGroup[]> {
  try {
    const response = await fetch(apiPath('/companies/industries'), {
      method: 'GET',
      headers: { Accept: 'application/json' },
      signal,
    });
    if (!response.ok) {
      return [...DEFAULT_INDUSTRY_CATALOG];
    }
    const payload: unknown = await response.json().catch(() => null);
    return normalizeIndustryCatalog(payload);
  } catch (error) {
    if (error instanceof DOMException && error.name === 'AbortError') {
      throw error;
    }
    return [...DEFAULT_INDUSTRY_CATALOG];
  }
}

export function useCompanyIndustriesQuery() {
  return useQuery({
    queryKey: companiesKeys.industries(),
    queryFn: ({ signal }) => fetchCompanyIndustries(signal),
    initialData: () => [...DEFAULT_INDUSTRY_CATALOG],
    initialDataUpdatedAt: 0,
    staleTime: 10 * 60_000,
    retry: false,
  });
}

export function useCompaniesListQuery(params: CompaniesDirectoryQueryParams) {
  return useQuery({
    queryKey: companiesKeys.list(params),
    queryFn: ({ signal }) => fetchCompaniesList(params, signal),
    placeholderData: keepPreviousData,
  });
}

export function useCompanyDetailQuery(companyId: string | null) {
  return useQuery({
    queryKey: companiesKeys.detail(companyId ?? ''),
    queryFn: ({ signal }) => fetchCompanyDetail(companyId!, signal),
    enabled: Boolean(companyId),
  });
}

export function useCompanyEnrichmentRunQuery(options?: {
  pollIntervalMs?: number;
}) {
  const queryClient = useQueryClient();
  const pollIntervalMs =
    options?.pollIntervalMs ?? DEFAULT_ENRICHMENT_POLL_INTERVAL_MS;

  const query = useQuery({
    queryKey: companiesKeys.currentRun(),
    queryFn: ({ signal }) => fetchCurrentEnrichmentRun(signal),
    refetchInterval: (currentQuery) => {
      if (!isActiveEnrichmentRun(currentQuery.state.data)) return false;
      if (currentQuery.state.status === 'error') {
        const failures = currentQuery.state.fetchFailureCount;
        return failures >= 2 ? 30_000 : 15_000;
      }
      return pollIntervalMs;
    },
    retry: false,
  });

  const previousActiveRunIdRef = useRef<string | null>(null);

  useEffect(() => {
    const run = query.data;
    if (isActiveEnrichmentRun(run)) {
      previousActiveRunIdRef.current = run?.id ?? null;
      return;
    }
    if (previousActiveRunIdRef.current) {
      previousActiveRunIdRef.current = null;
      void queryClient.invalidateQueries({ queryKey: companiesKeys.lists() });
      void queryClient.invalidateQueries({ queryKey: companiesKeys.details() });
    }
  }, [query.data, queryClient]);

  return query;
}

export function useStartCompanyEnrichmentMutation() {
  const queryClient = useQueryClient();

  return useMutation<CompanyEnrichmentStartResult, unknown, number | undefined>({
    mutationFn: async (
      requestedLimit = 50,
    ): Promise<CompanyEnrichmentStartResult> => {
      return (await apiFetchJson(apiPath('/companies/enrichment-runs'), {
        method: 'POST',
        timeoutMs: HEAVY_API_TIMEOUT_MS,
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          mode: 'generate_missing',
          requested_limit: requestedLimit,
          web_search_enabled: false,
          regenerate_confirmed: false,
        }),
      })) as CompanyEnrichmentStartResult;
    },
    onSuccess: (result) => {
      if (result && result.id && result.status !== 'empty') {
        queryClient.setQueryData<CompanyEnrichmentRun>(
          companiesKeys.currentRun(),
          result as CompanyEnrichmentRun,
        );
      } else {
        void queryClient.invalidateQueries({
          queryKey: companiesKeys.currentRun(),
        });
      }
    },
  });
}

export function useRetryFailedCompanyEnrichmentMutation() {
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: async (runId: string): Promise<CompanyEnrichmentRun> => {
      return (await apiFetchJson(
        apiPath(
          `/companies/enrichment-runs/${encodeURIComponent(runId)}/retry-failed`,
        ),
        {
          method: 'POST',
          timeoutMs: HEAVY_API_TIMEOUT_MS,
        },
      )) as CompanyEnrichmentRun;
    },
    onSuccess: (run) => {
      if (run?.id) {
        queryClient.setQueryData<CompanyEnrichmentRun>(
          companiesKeys.currentRun(),
          run,
        );
      }
    },
  });
}

export function useEnrichSingleCompanyMutation() {
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: async ({
      companyId,
      force = false,
    }: {
      companyId: string;
      force?: boolean;
    }): Promise<CompanyEnrichmentDescriptionResult> => {
      const suffix = force ? '?force=true' : '';
      return (await apiFetchJson(
        apiPath(
          `/companies/${encodeURIComponent(companyId)}/enrich-description${suffix}`,
        ),
        { method: 'POST', timeoutMs: 60000 },
      )) as CompanyEnrichmentDescriptionResult;
    },
    onSuccess: (result, variables) => {
      const updatedAt =
        result.ai_description_updated_at ?? new Date().toISOString();
      const targetId = result.company_id || variables.companyId;

      const patchRecord = (record: RawCompanyRecord): RawCompanyRecord =>
        record.id === targetId
          ? {
              ...record,
              ai_description: result.ai_description,
              ai_description_updated_at: updatedAt,
            }
          : record;

      queryClient.setQueriesData<CompaniesListResponse>(
        { queryKey: companiesKeys.lists() },
        (previous) => {
          if (!previous) return previous;
          return {
            ...previous,
            items: previous.items.map(patchRecord),
          };
        },
      );

      queryClient.setQueryData<RawCompanyRecord>(
        companiesKeys.detail(targetId),
        (previous) => (previous ? patchRecord(previous) : previous),
      );

      void queryClient.invalidateQueries({ queryKey: companiesKeys.lists() });
      void queryClient.invalidateQueries({ queryKey: companiesKeys.details() });
    },
  });
}

export function useUpdateCompanyClassificationMutation(
  catalog: readonly CompanyIndustryGroup[],
) {
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: async ({
      employer,
      payload,
    }: {
      employer: CanonicalEmployerView;
      payload: CompanyClassificationPayload;
    }): Promise<CompanyClassificationResponse | null> => {
      // Matches CompanyClassificationUpdateSchema (extra="forbid") strictly — send ONLY modified fields.
      const requestBody: CompanyClassificationPayload = {};
      if (payload.employer_kind !== undefined) {
        requestBody.employer_kind = payload.employer_kind;
      }
      if (payload.primary_industry_code !== undefined) {
        requestBody.primary_industry_code = payload.primary_industry_code;
      }
      return (await apiFetchJson(
        apiPath(
          `/companies/${encodeURIComponent(employer.primaryCompanyId)}/classification`,
        ),
        {
          method: 'PATCH',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(requestBody),
        },
      )) as CompanyClassificationResponse | null;
    },
    onSuccess: (serverResponse, { employer, payload }) => {
      const kindWasUpdated = payload.employer_kind !== undefined;
      const industryWasUpdated = payload.primary_industry_code !== undefined;
      const effectiveKind =
        serverResponse?.employer_kind ??
        (kindWasUpdated ? payload.employer_kind : employer.employerKind);
      const effectivePrimaryCode =
        serverResponse?.primary_industry_code !== undefined
          ? serverResponse.primary_industry_code
          : industryWasUpdated
            ? payload.primary_industry_code
            : employer.primaryIndustryCode;
      const resolved = resolveIndustry(catalog, {
        primaryCode: effectivePrimaryCode,
        l1Code: serverResponse?.industry_l1_code,
        l2Code: serverResponse?.industry_l2_code,
        l1Label: serverResponse?.industry_l1_label,
        l2Label: serverResponse?.industry_l2_label,
        primaryLabel: serverResponse?.primary_industry_label,
      });

      const matchesEmployer = (record: RawCompanyRecord): boolean => {
        if (record.id === employer.primaryCompanyId) return true;
        if (
          employer.canonicalEmployerId &&
          record.canonical_employer_id === employer.canonicalEmployerId
        ) {
          return true;
        }
        return employer.linkedCompanies.some((link) => link.id === record.id);
      };

      const patchRecord = (record: RawCompanyRecord): RawCompanyRecord => {
        if (!matchesEmployer(record)) return record;
        return {
          ...record,
          employer_kind: effectiveKind,
          primary_industry_code: resolved.primaryIndustryCode,
          primary_industry_label:
            resolved.l2Label ??
            resolved.l1Label ??
            serverResponse?.primary_industry_label ??
            null,
          primary_industry_label_zh_hk:
            serverResponse?.primary_industry_label_zh_hk ??
            record.primary_industry_label_zh_hk ??
            null,
          industry_l1_code: resolved.l1Code,
          industry_l1_label: resolved.l1Label,
          industry_l2_code: resolved.l2Code,
          industry_l2_label: resolved.l2Label,
          industry:
            resolved.l2Label && resolved.l1Label
              ? `${resolved.l1Label} › ${resolved.l2Label}`
              : resolved.l1Label ?? resolved.l2Label ?? null,
          industry_override_by_operator:
            serverResponse?.industry_override_by_operator ??
            (industryWasUpdated
              ? Boolean(resolved.primaryIndustryCode)
              : record.industry_override_by_operator),
          employer_kind_override_by_operator:
            serverResponse?.employer_kind_override_by_operator ??
            (kindWasUpdated
              ? true
              : record.employer_kind_override_by_operator),
          ...(Array.isArray(serverResponse?.grouped_sources)
            ? { grouped_sources: serverResponse.grouped_sources }
            : {}),
          ...(Array.isArray(serverResponse?.countries)
            ? { countries: serverResponse.countries }
            : {}),
          updated_at: serverResponse?.updated_at ?? new Date().toISOString(),
        };
      };

      queryClient.setQueriesData<CompaniesListResponse>(
        { queryKey: companiesKeys.lists() },
        (previous) => {
          if (!previous) return previous;
          return {
            ...previous,
            items: previous.items.map(patchRecord),
          };
        },
      );

      queryClient.setQueriesData<RawCompanyRecord>(
        { queryKey: companiesKeys.details() },
        (previous) => (previous ? patchRecord(previous) : previous),
      );

      // A classification change can move the employer between filtered pages.
      void queryClient.invalidateQueries({ queryKey: companiesKeys.lists() });
      void queryClient.invalidateQueries({ queryKey: ['jobs', 'filters-meta'] });
      void queryClient.invalidateQueries({ queryKey: ['jobs', 'search'] });
      void queryClient.invalidateQueries({ queryKey: ['jobs', 'detail'] });
      void queryClient.invalidateQueries({ queryKey: ['overview', 'facets'] });
    },
  });
}
