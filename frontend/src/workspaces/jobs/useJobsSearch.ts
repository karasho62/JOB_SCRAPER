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

interface CompanyLookupPayload {
  items?: Array<{
    id: string;
    name: string;
    location?: string | null;
  }>;
}

export interface EnrichJobResult {
  run_id?: string | null;
  task_id?: string | null;
  status?: string | null;
  run_status?: string | null;
  total_items?: number | null;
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
      })) as { data: ExtendedJobSearchResponse; requestId?: string | null };

      return {
        data: response.data,
        requestId: response.requestId ?? null,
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
