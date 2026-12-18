import type { components } from '@/api/generated/schema';
import { invalidateJobCatalog } from '@/api/workspaceQueries';
import {
  keepPreviousData,
  useMutation,
  useQuery,
  useQueryClient,
} from '@tanstack/react-query';
import { apiPath } from '@/api/base';
import {
  ApiRequestError,
  CSV_EXPORT_TIMEOUT_MS,
  apiFetchBlobResponse,
  apiFetchJson,
  apiFetchJsonResponse,
} from '@/api/client';
import { useCompanyIndustriesQuery } from '@/workspaces/companies/useCompanies';
import { buildJobSearchRequest } from './jobsModel';
import type {
  CompanyOption,
  ExtendedFilterOptionsResponse,
  ExtendedJobSearchResponse,
  JobDetailQueryResult,
  JobDetailRecord,
  JobRecommendationsResponse,
  JobSearchQueryResult,
  JobsFilterState,
  ManualJobCreatePayload,
  SkillOption,
} from './types';

export { useCompanyIndustriesQuery };

interface TaxonomyTreeNode {
  code?: string;
  level?: string;
  is_assignable?: boolean;
  parent_code?: string | null;
  labels?: Record<string, string>;
}

interface TaxonomyTreePayload {
  nodes?: TaxonomyTreeNode[];
}

type CompanyLookupPayload = components['schemas']['CompanyLookupListResponse'];

export type EnrichJobResult =
  | components['schemas']['AIEnrichQueuedResponse']
  | components['schemas']['AIEnrichNoJobsResponse']
  | components['schemas']['AICreateRunCreatedCompactResponse']
  | components['schemas']['AICreateRunEmptyResponse'];

function isNonNegativeSafeInt(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0;
}

function isPositiveSafeInt(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 1;
}

function invalidJobSearchResponse(
  message: string,
  requestId: string | null = null,
): ApiRequestError {
  return new ApiRequestError(message, {
    code: 'INVALID_JOB_SEARCH_RESPONSE',
    requestId,
  });
}

/**
 * Validates pagination and ranked-result bounds on POST /api/jobs/search
 * responses before React Query commits them, preserving original row objects.
 */
export function decodeJobSearchResponse(
  payload: unknown,
  fallback: { page: number; pageSize: number },
  requestId: string | null = null,
): ExtendedJobSearchResponse {
  if (!payload || typeof payload !== 'object' || Array.isArray(payload)) {
    throw invalidJobSearchResponse(
      'Invalid job search response payload.',
      requestId,
    );
  }

  const record = payload as Record<string, unknown>;
  if (!Array.isArray(record.jobs)) {
    throw invalidJobSearchResponse(
      'Invalid job search response: jobs must be an array.',
      requestId,
    );
  }

  const seenIds = new Set<string>();
  for (const row of record.jobs) {
    if (row && typeof row === 'object' && 'id' in row) {
      const id = (row as { id?: unknown }).id;
      if (typeof id === 'string' || typeof id === 'number') {
        const key = String(id);
        if (seenIds.has(key)) {
          throw invalidJobSearchResponse(
            'Invalid job search response: duplicate job ID in results.',
            requestId,
          );
        }
        seenIds.add(key);
      }
    }
  }

  if (!isNonNegativeSafeInt(record.total)) {
    throw invalidJobSearchResponse(
      'Invalid job search response: total must be a non-negative integer.',
      requestId,
    );
  }

  const page =
    record.page === undefined
      ? fallback.page
      : isPositiveSafeInt(record.page)
        ? record.page
        : null;
  if (page === null) {
    throw invalidJobSearchResponse(
      'Invalid job search response: page must be a positive integer.',
      requestId,
    );
  }

  const pageSize =
    record.page_size === undefined
      ? fallback.pageSize
      : isPositiveSafeInt(record.page_size)
        ? record.page_size
        : null;
  if (pageSize === null) {
    throw invalidJobSearchResponse(
      'Invalid job search response: page_size must be a positive integer.',
      requestId,
    );
  }

  const total = record.total;
  if (record.jobs.length > pageSize || record.jobs.length > total) {
    throw invalidJobSearchResponse(
      'Invalid job search response: result rows exceed total or page_size.',
      requestId,
    );
  }

  const expectedTotalPages =
    total === 0
      ? 0
      : Math.floor(total / pageSize) + (total % pageSize !== 0 ? 1 : 0);

  let totalPages: number;
  if (record.total_pages === undefined) {
    totalPages = expectedTotalPages;
  } else if (!isNonNegativeSafeInt(record.total_pages)) {
    throw invalidJobSearchResponse(
      'Invalid job search response: total_pages must be a non-negative integer.',
      requestId,
    );
  } else if (total === 0) {
    // Legacy/mock empty responses sometimes report total_pages: 1 with total: 0.
    if (record.total_pages !== 0 && record.total_pages !== 1) {
      throw invalidJobSearchResponse(
        'Invalid job search response: empty result cannot have multiple pages.',
        requestId,
      );
    }
    totalPages = record.total_pages;
  } else if (record.total_pages !== expectedTotalPages) {
    throw invalidJobSearchResponse(
      'Invalid job search response: total_pages contradicts total and page_size.',
      requestId,
    );
  } else {
    totalPages = record.total_pages;
  }

  if (record.jobs.length > 0 && page > expectedTotalPages) {
    throw invalidJobSearchResponse(
      'Invalid job search response: non-empty page exceeds total_pages.',
      requestId,
    );
  }

  const resultKind = record.result_kind ?? 'exhaustive';
  if (resultKind !== 'exhaustive' && resultKind !== 'ranked') {
    throw invalidJobSearchResponse(
      'Invalid job search response: unsupported result_kind.',
      requestId,
    );
  }

  if (
    record.result_limit !== undefined &&
    record.result_limit !== null &&
    !isPositiveSafeInt(record.result_limit)
  ) {
    throw invalidJobSearchResponse(
      'Invalid job search response: result_limit must be a positive integer.',
      requestId,
    );
  }

  if (
    record.ranked_candidate_count !== undefined &&
    record.ranked_candidate_count !== null &&
    !isNonNegativeSafeInt(record.ranked_candidate_count)
  ) {
    throw invalidJobSearchResponse(
      'Invalid job search response: ranked_candidate_count must be a non-negative integer.',
      requestId,
    );
  }

  if (
    record.export_max_rows !== undefined &&
    record.export_max_rows !== null &&
    !isPositiveSafeInt(record.export_max_rows)
  ) {
    throw invalidJobSearchResponse(
      'Invalid job search response: export_max_rows must be a positive integer.',
      requestId,
    );
  }

  if (resultKind === 'ranked') {
    if (
      typeof record.result_limit === 'number' &&
      total > record.result_limit
    ) {
      throw invalidJobSearchResponse(
        'Invalid job search response: ranked total exceeds result_limit.',
        requestId,
      );
    }
    if (
      typeof record.ranked_candidate_count === 'number' &&
      total > record.ranked_candidate_count
    ) {
      throw invalidJobSearchResponse(
        'Invalid job search response: ranked total exceeds ranked_candidate_count.',
        requestId,
      );
    }
  }

  return {
    ...(record as unknown as ExtendedJobSearchResponse),
    jobs: record.jobs as ExtendedJobSearchResponse['jobs'],
    total,
    page,
    page_size: pageSize,
    total_pages: totalPages,
  };
}

export function useJobsSearchQuery(
  filters: JobsFilterState,
  page: number,
  pageSize: number,
) {
  const payload = buildJobSearchRequest(filters, page, pageSize);

  return useQuery<JobSearchQueryResult>({
    queryKey: ['jobs', 'search', payload],
    queryFn: async ({ signal }) => {
      const response = (await apiFetchJsonResponse(apiPath('/jobs/search'), {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
        signal,
      })) as { data: unknown; requestId?: string | null };

      const requestId = response.requestId ?? null;
      return {
        data: decodeJobSearchResponse(
          response.data,
          { page, pageSize },
          requestId,
        ),
        requestId,
      };
    },
    placeholderData: keepPreviousData,
    retry: false,
  });
}

export function useJobFiltersMetaQuery() {
  return useQuery<ExtendedFilterOptionsResponse>({
    queryKey: ['jobs', 'filters-meta'],
    queryFn: async ({ signal }) => {
      return (await apiFetchJson(
        apiPath(
          '/jobs/filters?include_source_classifications=true&include_all_employment_types=true',
        ),
        { signal },
      )) as ExtendedFilterOptionsResponse;
    },
    staleTime: 5 * 60_000,
    retry: false,
  });
}

export function useSkillTreeQuery() {
  return useQuery<SkillOption[]>({
    queryKey: ['jobs', 'skill-tree'],
    queryFn: async ({ signal }) => {
      try {
        const tree = (await apiFetchJson(
          apiPath('/job-intelligence/skills/tree'),
          { signal },
        )) as TaxonomyTreePayload | null;
        const nodes = Array.isArray(tree?.nodes) ? tree.nodes : [];
        const categoryNames = new Map<string, string>();
        for (const node of nodes) {
          if (node.code && node.level !== 'skill') {
            const label =
              node.labels?.en ||
              (node.labels ? Object.values(node.labels)[0] : '') ||
              node.code;
            categoryNames.set(node.code, label);
          }
        }
        return nodes
          .filter(
            (node) =>
              Boolean(node.code) &&
              (node.is_assignable || node.level === 'skill'),
          )
          .map((node) => {
            const code = node.code as string;
            const name =
              node.labels?.en ||
              (node.labels ? Object.values(node.labels)[0] : '') ||
              code;
            return {
              id: code,
              code,
              name,
              category: node.parent_code
                ? (categoryNames.get(node.parent_code) ?? node.parent_code)
                : null,
            };
          });
      } catch {
        return [];
      }
    },
    staleTime: 10 * 60_000,
    retry: false,
  });
}

export function useCompanyLookupQuery(queryText: string, enabled: boolean) {
  const trimmed = queryText.trim();

  return useQuery<CompanyOption[]>({
    queryKey: ['jobs', 'company-lookup', trimmed],
    enabled,
    queryFn: async ({ signal }) => {
      const params = new URLSearchParams({
        projection: 'lookup',
        status: 'all',
        page: '1',
        page_size: '25',
      });
      if (trimmed) {
        params.set('q', trimmed);
      }
      const response = (await apiFetchJson(
        apiPath(`/companies?${params.toString()}`),
        { signal },
      )) as CompanyLookupPayload | null;

      return (response?.items ?? []).map((item) => ({
        id: item.id,
        name: item.name,
        location: item.location ?? null,
      }));
    },
    staleTime: 60_000,
    retry: false,
  });
}

const JOB_DETAIL_STALE_TIME_MS = 3 * 60_000;

export function useJobDetailQuery(jobId: string | null) {
  return useQuery<JobDetailQueryResult>({
    queryKey: ['jobs', 'detail', jobId],
    enabled: Boolean(jobId),
    queryFn: async ({ signal }) => {
      const response = (await apiFetchJsonResponse(
        apiPath(`/jobs/${encodeURIComponent(jobId as string)}`),
        { signal },
      )) as { data: JobDetailRecord; requestId?: string | null };

      return {
        data: response.data,
        requestId: response.requestId ?? null,
      };
    },
    staleTime: JOB_DETAIL_STALE_TIME_MS,
    retry: false,
  });
}

export function useSimilarJobsQuery(jobId: string | null) {
  return useQuery<JobRecommendationsResponse>({
    queryKey: ['jobs', 'similar', jobId],
    enabled: Boolean(jobId),
    queryFn: async ({ signal }) => {
      return (await apiFetchJson(
        apiPath(`/jobs/${encodeURIComponent(jobId as string)}/similar?limit=5`),
        { signal },
      )) as JobRecommendationsResponse;
    },
    staleTime: JOB_DETAIL_STALE_TIME_MS,
    retry: false,
  });
}

export function useEnrichJobMutation() {
  const queryClient = useQueryClient();

  return useMutation<EnrichJobResult, unknown, { jobId: string }>({
    mutationFn: async ({ jobId }) => {
      try {
        return (await apiFetchJson(apiPath('/ai/enrich'), {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            job_id: jobId,
            job_ids: [jobId],
            limit: 1,
          }),
        })) as EnrichJobResult;
      } catch (error) {
        const status =
          error instanceof ApiRequestError
            ? (error as { status?: number }).status
            : (error as { status?: number } | null)?.status;
        if (status === 404 || status === 405 || status === 422) {
          return (await apiFetchJson(apiPath('/ai/runs'), {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
              limit: 1,
              all_pending_acknowledged: true,
              filters: { job_ids: [jobId] },
            }),
          })) as EnrichJobResult;
        }
        throw error;
      }
    },
    onSuccess: (_data, variables) => {
      void queryClient.invalidateQueries({ queryKey: ['jobs', 'detail', variables.jobId] });
      void queryClient.invalidateQueries({ queryKey: ['jobs', 'search'] });
    },
  });
}

export interface ManualJobMutationInput {
  mode: 'add' | 'edit';
  jobId?: string;
  idempotencyKey: string;
  payload: ManualJobCreatePayload;
}

export function useSaveManualJobMutation() {
  const queryClient = useQueryClient();

  return useMutation<JobDetailRecord, unknown, ManualJobMutationInput>({
    mutationFn: async ({ mode, jobId, idempotencyKey, payload }) => {
      const endpoint =
        mode === 'edit' && jobId
          ? `/jobs/manual/${encodeURIComponent(jobId)}`
          : '/jobs/manual';
      const method = mode === 'edit' ? 'PATCH' : 'POST';

      return (await apiFetchJson(apiPath(endpoint), {
        method,
        headers: {
          'Content-Type': 'application/json',
          'Idempotency-Key': idempotencyKey,
        },
        body: JSON.stringify(payload),
      })) as JobDetailRecord;
    },
    onSuccess: (savedJob) => {
      invalidateJobCatalog(queryClient);
      if (savedJob?.id) {
        void queryClient.invalidateQueries({
          queryKey: ['jobs', 'detail', savedJob.id],
        });
      }
    },
  });
}

function parseCsvFilename(headers: Headers): string {
  const disposition = headers.get('content-disposition') ?? '';
  const utf8Match = disposition.match(/filename\*=UTF-8''([^;]+)/i);
  if (utf8Match?.[1]) {
    try {
      return decodeURIComponent(utf8Match[1]);
    } catch {
      return utf8Match[1];
    }
  }
  const plainMatch = disposition.match(/filename="?([^";]+)"?/i);
  if (plainMatch?.[1]) return plainMatch[1];
  return 'jobs-export.csv';
}

export async function exportJobsCsv(filters: JobsFilterState): Promise<string> {
  const payload = buildJobSearchRequest(filters, 1, 25);
  const { blob, headers } = (await apiFetchBlobResponse(
    apiPath('/jobs/search/export'),
    {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
      timeoutMs: CSV_EXPORT_TIMEOUT_MS,
    },
  )) as { blob: Blob; headers: Headers };

  const filename = parseCsvFilename(headers);
  if (typeof URL !== 'undefined' && typeof URL.createObjectURL === 'function') {
    const objectUrl = URL.createObjectURL(blob);
    const link = document.createElement('a');
    link.href = objectUrl;
    link.download = filename;
    document.body.appendChild(link);
    link.click();
    link.remove();
    URL.revokeObjectURL(objectUrl);
  }
  return filename;
}
