import type { components, OpenApiResponse } from '@/api/openapiClient';
import {
  FALLBACK_SOURCE_CATALOG,
  formatSourceDisplayLabel,
} from '@/lib/sourceCatalog';

export type AiLeadsTab = 'jobs' | 'employers' | 'leads';
export type ExecutionMode = 'interactive' | 'batch';
export type LeadStatus = 'pending_review' | 'promoted' | 'dismissed';

export type SocialHiringLead =
  components['schemas']['SocialHiringLeadItemSchema'];
export type OutboundJobMatch =
  components['schemas']['OutboundJobMatchSchema'];
export type LinkedInSocialBrowserStatus =
  components['schemas']['LinkedInSocialBrowserStatusSchema'];
export type SocialCaptureConfig =
  components['schemas']['SocialCaptureConfigSchema'];
export type SocialCaptureConfigUpdate =
  components['schemas']['SocialCaptureConfigUpdateSchema'];
export type SocialCaptureRun =
  components['schemas']['SocialCaptureRunSchema'];
export type SocialCaptureRunListResponse =
  components['schemas']['SocialCaptureRunListResponseSchema'];
export type SocialCaptureTriggerRequest = Partial<
  components['schemas']['SocialCaptureTriggerRequestSchema']
>;
export type SocialCaptureTriggerResponse =
  components['schemas']['SocialCaptureTriggerResponseSchema'];
export type LeadListResponse = components['schemas']['LeadListResponseSchema'];
export type LeadPromoteRequest =
  components['schemas']['LeadPromoteRequestSchema'];
export type LeadPromoteResponse =
  components['schemas']['LeadPromoteResponseSchema'];
export type LeadDismissResponse =
  components['schemas']['LeadDismissResponseSchema'];
export type HiringContactEvidence =
  components['schemas']['HiringContactEvidenceSchema'];
export type PendingSelectionScope =
  components['schemas']['PendingSelectionScopeSchema'];
export type CompanyEnrichmentRunRequest =
  components['schemas']['CompanyEnrichmentRunRequest'];

export type AiOverviewResponse = OpenApiResponse<'/api/ai/overview', 'get'>;

export type JobEnrichmentRunsResponse = OpenApiResponse<'/api/ai/runs', 'get'>;
export type JobEnrichmentRun = JobEnrichmentRunsResponse['runs'][number];
export type LaunchAiRunResponse = OpenApiResponse<'/api/ai/runs', 'post'>;
export type AiExcludedDetail = NonNullable<
  JobEnrichmentRun['excluded_details']
>[number];

export type JobEnrichmentRunItem =
  components['schemas']['AIEnrichmentRunItemResponse'];

export interface JobEnrichmentRunItemsResponse {
  items: JobEnrichmentRunItem[];
  total?: number;
  page?: number;
  page_size?: number;
}

export type AiPendingFilterOptionsResponse = OpenApiResponse<
  '/api/ai/pending/filter-options',
  'get'
>;
export type PendingSourceFilterOption =
  AiPendingFilterOptionsResponse['sources'][number];
export type PendingClassificationOption =
  PendingSourceFilterOption['classifications'][number];
export type PendingSubclassificationOption =
  components['schemas']['AIPendingSubclassificationOptionResponse'];

export type AiPendingPreviewResponse = OpenApiResponse<
  '/api/ai/pending/preview',
  'post'
>;

export type CompanyEnrichmentRunRecord =
  components['schemas']['CompanyEnrichmentRunSchema'];
export type LaunchCompanyEnrichmentRunResponse = OpenApiResponse<
  '/api/companies/enrichment-runs',
  'post'
>;
export type CompanyEnrichmentRunItemRecord =
  components['schemas']['CompanyEnrichmentRunItemSchema'];
export type CompanyEnrichmentRunItemsResponse = OpenApiResponse<
  '/api/companies/enrichment-runs/{run_id}/items',
  'get'
>;

export type AiCapabilitiesPayload = Pick<
  OpenApiResponse<'/api/capabilities', 'get'>,
  'ai'
>;

export type EmployerSearchMatch =
  | components['schemas']['CompanyProductSchema']
  | components['schemas']['CompanyLookupItem'];

export type LeadDiscoveryProviderName =
  | 'linkedin_cdp'
  | 'serper'
  | 'brave'
  | 'apify';

export type LeadDiscoveryProvidersResponse = OpenApiResponse<
  '/api/leads/providers',
  'get'
>;
export type LeadDiscoveryProviderInfo =
  LeadDiscoveryProvidersResponse['providers'][string];

export type LeadTriageTriggerRequest = Partial<
  components['schemas']['LeadTriageTriggerRequest']
>;
export type LeadTriageTriggerResponse = OpenApiResponse<
  '/api/leads/triage',
  'post'
>;

export type ManualSocialPostIngestItem =
  components['schemas']['ManualSocialPostIngestItem'];
export type ManualSocialPostIngestRequest =
  components['schemas']['ManualSocialPostIngestRequest'];
export type ManualSocialPostIngestResponse = OpenApiResponse<
  '/api/leads/ingest-posts',
  'post'
>;
export type ManualSocialPostIngestSkipped =
  ManualSocialPostIngestResponse['skipped'][number];

export interface ApiErrorSummary {
  message: string;
  status: number | null;
  requestId: string | null;
}

export function extractApiError(error: unknown): ApiErrorSummary {
  if (error && typeof error === 'object') {
    const record = error as {
      message?: unknown;
      status?: unknown;
      requestId?: unknown;
    };
    return {
      message:
        typeof record.message === 'string' && record.message.trim()
          ? record.message.trim()
          : 'Request failed. Please try again.',
      status:
        typeof record.status === 'number' && Number.isFinite(record.status)
          ? record.status
          : null,
      requestId:
        typeof record.requestId === 'string' && record.requestId.trim()
          ? record.requestId.trim()
          : null,
    };
  }
  return {
    message:
      typeof error === 'string' && error.trim()
        ? error.trim()
        : 'Request failed. Please try again.',
    status: null,
    requestId: null,
  };
}

export function formatSourceSiteLabel(sourceSite?: string | null): string {
  return formatSourceDisplayLabel(sourceSite, FALLBACK_SOURCE_CATALOG, {
    pluralSocialPost: true,
    emptyFallback: 'Unknown',
  });
}
