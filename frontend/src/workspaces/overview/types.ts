import type { components, OpenApiResponse } from '@/api/openapiClient';
import {
  FALLBACK_SOURCE_CATALOG,
  buildSourceLabelMap,
  formatSourceDisplayLabel,
} from '@/lib/sourceCatalog';

export type DashboardSkillStats =
  components['schemas']['DashboardSkillStatsSchema'];
export type JobSearchFacets = components['schemas']['JobSearchFacetsSchema'];
export type JobSearchFacetOption =
  components['schemas']['JobSearchFacetOptionSchema'];
export type LeadListSummary = OpenApiResponse<'/api/leads', 'get'>;

export type StatsOverviewResponse = OpenApiResponse<
  '/api/stats/overview',
  'get'
>;

export type OverviewAiSummary = OpenApiResponse<'/api/ai/overview', 'get'>;

export type ManualActionCrawlTasksResponse = OpenApiResponse<
  '/api/crawl-jobs/tasks',
  'get'
>;

export type ManualActionCrawlTaskItem =
  ManualActionCrawlTasksResponse['items'][number];

export interface SourceChartDatum {
  id: string;
  label: string;
  count: number;
}

export interface RegionChartDatum {
  id: string;
  label: string;
  count: number;
  share: number;
}

export interface SkillChartDatum {
  code: string;
  name: string;
  category: string;
  count: number;
  prevalence: number;
}

export const SOURCE_DISPLAY_LABELS: Record<string, string> =
  buildSourceLabelMap(FALLBACK_SOURCE_CATALOG, {
    includeNonSourceOrigins: true,
    pluralSocialPost: true,
  });

export const REGION_DISPLAY_LABELS: Record<string, string> = {
  HK: 'Hong Kong (HK)',
  SG: 'Singapore (SG)',
};

export function formatSourceLabel(id: string, fallback?: string): string {
  return formatSourceDisplayLabel(id, FALLBACK_SOURCE_CATALOG, {
    pluralSocialPost: true,
    fallback,
  });
}

export function formatRegionLabel(id: string, fallback?: string): string {
  const key = id.trim().toUpperCase();
  return REGION_DISPLAY_LABELS[key] ?? fallback ?? id;
}

export function extractOverviewErrorMessage(error: unknown): string {
  if (error && typeof error === 'object' && 'message' in error) {
    const msg = (error as { message?: unknown }).message;
    if (typeof msg === 'string' && msg.trim()) {
      return msg.trim();
    }
  }
  return 'Unable to load overview data. Please try again.';
}

export interface OverviewChartLayout {
  skillsAxisWidth: number;
  sourcesAxisWidth: number;
  skillsMaxTickChars: number;
  sourcesMaxTickChars: number;
  axisFontSize: number;
  skillsMargin: { top: number; right: number; bottom: number; left: number };
  sourcesMargin: { top: number; right: number; bottom: number; left: number };
}

export function resolveOverviewChartLayout(
  isCompactViewport: boolean,
): OverviewChartLayout {
  if (isCompactViewport) {
    return {
      skillsAxisWidth: 104,
      sourcesAxisWidth: 112,
      skillsMaxTickChars: 14,
      sourcesMaxTickChars: 15,
      axisFontSize: 11,
      skillsMargin: { top: 4, right: 12, bottom: 4, left: 4 },
      sourcesMargin: { top: 8, right: 12, bottom: 8, left: 4 },
    };
  }
  return {
    skillsAxisWidth: 145,
    sourcesAxisWidth: 165,
    skillsMaxTickChars: 24,
    sourcesMaxTickChars: 26,
    axisFontSize: 12,
    skillsMargin: { top: 4, right: 20, bottom: 4, left: 16 },
    sourcesMargin: { top: 8, right: 20, bottom: 8, left: 16 },
  };
}

export function formatCompactAxisLabel(
  value: unknown,
  maxChars: number,
): string {
  const label = String(value ?? '');
  if (label.length <= maxChars) return label;
  return `${label.slice(0, Math.max(1, maxChars - 1))}…`;
}
