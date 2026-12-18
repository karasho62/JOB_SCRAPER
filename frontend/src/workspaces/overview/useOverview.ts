import { useQuery } from '@tanstack/react-query';
import { apiFetchTyped } from '@/api/openapiClient';
import { fetchAiOverview, fetchLeadPage, resourceKeys } from '@/api/workspaceQueries';
import type {
  DashboardSkillStats,
  JobSearchFacets,
  LeadListSummary,
  ManualActionCrawlTasksResponse,
  OverviewAiSummary,
  StatsOverviewResponse,
} from './types';

export const overviewKeys = {
  all: ['overview'] as const,
  stats: () => ['overview', 'stats'] as const,
  ai: resourceKeys.aiOverview,
  skills: () => ['overview', 'skills'] as const,
  facets: () => ['overview', 'facets'] as const,
  manualCrawlTasks: resourceKeys.manualCrawlTasks,
  pendingLeads: () => resourceKeys.leads('pending_review', 1, 5),
};

export function useOverviewStatsQuery() {
  return useQuery<StatsOverviewResponse>({
    queryKey: overviewKeys.stats(),
    queryFn: ({ signal }) => apiFetchTyped('/api/stats/overview', { signal }),
    retry: false,
  });
}

export function useOverviewAiQuery() {
  return useQuery<OverviewAiSummary>({
    queryKey: overviewKeys.ai(),
    queryFn: ({ signal }) => fetchAiOverview(signal),
    retry: false,
  });
}

export function useOverviewSkillsQuery() {
  return useQuery<DashboardSkillStats>({
    queryKey: overviewKeys.skills(),
    queryFn: async ({ signal }) => {
      const payload = await apiFetchTyped('/api/stats/skills', {
        query: { limit: 20 },
        signal,
      });
      return {
        processed_total: Number(payload?.processed_total ?? 0),
        matched_job_total: Number(payload?.matched_job_total ?? 0),
        match_coverage: Number(payload?.match_coverage ?? 0),
        skills: Array.isArray(payload?.skills) ? payload.skills : [],
      };
    },
    retry: false,
  });
}

export function useOverviewFacetsQuery() {
  return useQuery<JobSearchFacets>({
    queryKey: overviewKeys.facets(),
    queryFn: async ({ signal }) => {
      const payload = await apiFetchTyped('/api/jobs/search/facets', {
        method: 'post',
        body: {
          retrieval_mode: 'lexical',
          scope: { layers: [] },
        },
        signal,
      });
      return {
        sources: Array.isArray(payload?.sources) ? payload.sources : [],
        countries: Array.isArray(payload?.countries) ? payload.countries : [],
        employer_kinds: Array.isArray(payload?.employer_kinds)
          ? payload.employer_kinds
          : [],
        company_industries: Array.isArray(payload?.company_industries)
          ? payload.company_industries
          : [],
        employment_types: Array.isArray(payload?.employment_types)
          ? payload.employment_types
          : [],
        source_classifications: Array.isArray(payload?.source_classifications)
          ? payload.source_classifications
          : [],
      };
    },
    retry: false,
  });
}

export function useManualActionCrawlTasksQuery() {
  return useQuery<ManualActionCrawlTasksResponse>({
    queryKey: overviewKeys.manualCrawlTasks(),
    queryFn: async ({ signal }) => {
      const payload = await apiFetchTyped('/api/crawl-jobs/tasks', {
        query: { status: 'manual_action_required', page_size: 5 },
        signal,
      });
      const items = Array.isArray(payload?.items) ? payload.items : [];
      return {
        ...payload,
        items,
        total:
          typeof payload?.total === 'number' ? payload.total : items.length,
      };
    },
    retry: false,
  });
}

export function usePendingLeadsSummaryQuery() {
  return useQuery<LeadListSummary>({
    queryKey: overviewKeys.pendingLeads(),
    queryFn: ({ signal }) => fetchLeadPage('pending_review', 1, 5, signal),
    retry: false,
  });
}
