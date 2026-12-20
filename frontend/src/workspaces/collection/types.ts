import { getSafeHttpUrl } from '@/lib/externalUrl';
import { ApiRequestError } from '@/api/client';
import type { components } from '@/api/generated/schema';
import {
  FALLBACK_SOURCE_CATALOG,
  formatSourceDisplayLabel,
  getFallbackAllowedProxyModes,
  getFallbackPacingPresets,
  getSourceEntry,
  isBrowserBackedSourceKey,
  type SourceCatalog,
  type SourceCatalogEntry,
  type SourceGroupKey,
} from '@/lib/sourceCatalog';

export type CollectionTab = 'automations' | 'runs' | 'keywords' | 'pacing';

export type ActiveSourceSite =
  components['schemas']['AuthoredCrawlScopeV1']['source_site'];

export type DynamicSourceSite = ActiveSourceSite | (string & {});

export type KeywordSourceSite = 'offertoday' | 'linkedin';

export interface SourceMetadata {
  value: DynamicSourceSite;
  label: string;
  market: string;
  group: SourceGroupKey;
  groupLabel: string;
  isBrowserBacked: boolean;
  isAgency: boolean;
  payloadHydratesDetail: boolean;
  defaultCrawlMode: 'headless' | 'headed';
  supportedCrawlModes: readonly ('headless' | 'headed')[];
  defaultPageDepth: number;
  defaultRunPageCap: number;
  requiresSingleClassification?: boolean;
}

export function toSourceMetadata(entry: SourceCatalogEntry): SourceMetadata {
  return {
    value: entry.key,
    label: entry.label,
    market: entry.key === 'linkedin' ? 'HK / SG' : entry.countryCode,
    group: entry.group,
    groupLabel: entry.groupLabel,
    isBrowserBacked: entry.isBrowserBacked,
    isAgency: entry.isAgency,
    payloadHydratesDetail: entry.payloadHydratesDetail,
    defaultCrawlMode: entry.defaultCrawlMode,
    supportedCrawlModes: entry.supportedCrawlModes,
    defaultPageDepth: entry.defaultMaxPages,
    defaultRunPageCap: entry.defaultRunPageCap,
    ...(entry.requiresSingleClassification
      ? { requiresSingleClassification: true }
      : {}),
  };
}

export const ACTIVE_SOURCES: readonly SourceMetadata[] =
  FALLBACK_SOURCE_CATALOG.sources.map(toSourceMetadata);

export const KEYWORD_ENABLED_LIMIT = 150;
export const MAX_WORKER_CONCURRENCY = 10;
export const HIGH_CONCURRENCY_WARNING_THRESHOLD = 4;
export const MIN_GLOBAL_BROWSER_WORKER_BUDGET = 1;
export const MAX_GLOBAL_BROWSER_WORKER_BUDGET = 16;
export const DEFAULT_GLOBAL_BROWSER_WORKER_BUDGET = 6;

export function isBrowserBackedSource(
  source: string,
  catalog: SourceCatalog = FALLBACK_SOURCE_CATALOG,
): boolean {
  return isBrowserBackedSourceKey(source, catalog);
}

export const DEFAULT_PACING_VALUES: ScraperPacingValues = {
  interval_min_seconds: 1,
  interval_max_seconds: 3,
  burst_size: 20,
  burst_pause_seconds: 30,
  listing_interval_min_seconds: 3,
  listing_interval_max_seconds: 6,
  listing_burst_size: 15,
  listing_burst_pause_seconds: 30,
  listing_concurrency: 1,
  detail_concurrency: 1,
  lightweight_page_mode: false,
};

export const POLITE_PACING_PRESETS: Record<
  ActiveSourceSite,
  ScraperPacingValues
> &
  Record<string, ScraperPacingValues> = getFallbackPacingPresets(
  'polite',
) as Record<ActiveSourceSite, ScraperPacingValues> &
  Record<string, ScraperPacingValues>;

export const BALANCED_PACING_PRESETS: Record<
  ActiveSourceSite,
  ScraperPacingValues
> &
  Record<string, ScraperPacingValues> = getFallbackPacingPresets(
  'balanced',
) as Record<ActiveSourceSite, ScraperPacingValues> &
  Record<string, ScraperPacingValues>;

export function formatPacingPresetSummary(
  preset: ScraperPacingValues,
): string {
  return `${preset.interval_min_seconds}-${preset.interval_max_seconds}s / ${preset.burst_size} / ${preset.burst_pause_seconds}s`;
}

export function formatListingPacingPresetSummary(
  preset: ScraperPacingValues,
): string {
  return `${preset.listing_interval_min_seconds}-${preset.listing_interval_max_seconds}s / ${preset.listing_burst_size} / ${preset.listing_burst_pause_seconds}s`;
}

export const MANUAL_ACTION_HELPER_URL = (
  import.meta.env?.VITE_MANUAL_ACTION_HELPER_URL?.trim() ||
  'http://127.0.0.1:47652'
).replace(/\/+$/, '');

export const MANUAL_ACTION_HELPER_COMMANDS = {
  windows: 'py -3 backend\\scripts\\prepare_headed_crawl_worker_host.py --serve',
  unix: 'python3 backend/scripts/prepare_headed_crawl_worker_host.py --serve',
} as const;

export const DEFAULT_ALLOWED_PROXY_MODES: Record<ActiveSourceSite, string[]> &
  Record<string, string[]> = getFallbackAllowedProxyModes() as Record<
  ActiveSourceSite,
  string[]
> &
  Record<string, string[]>;

// Generated OpenAPI schema aliases
export type TaskControlBoardProjection =
  components['schemas']['TaskControlBoardProjectionV2'];
export type BoardSourceSummary = components['schemas']['BoardSourceSummaryV2'];
export type BoardActiveRun = components['schemas']['BoardActiveRunV2'];
export type BoardAttentionItem = components['schemas']['BoardAttentionItemV2'];
export type BoardAction = components['schemas']['BoardActionV1'];
export type AutomationRow = components['schemas']['AutomationRowProjectionV2'];
export type AutomationProjection = components['schemas']['AutomationProjectionV1'];
export type AutomationConfiguration =
  components['schemas']['AutomationConfigurationV1'];
export type AutomationReviewRequest =
  components['schemas']['AutomationReviewRequestV1'];
export type AutomationReview = components['schemas']['AutomationReviewV1'];
export type AutomationCreateRequest =
  components['schemas']['AutomationCreateRequestV1'];
export type AutomationUpdateRequest =
  components['schemas']['AutomationUpdateRequestV1'];
export type AutomationDeleteReviewGrant =
  components['schemas']['AutomationDeleteReviewGrantV1'];
export type AutomationDeleteImpact =
  components['schemas']['AutomationDeleteImpactV1'];
export type AuthoredCrawlScope = components['schemas']['AuthoredCrawlScopeV1'];
export type ListingSettings = components['schemas']['ListingSettingsV1'];
export type DetailSettings = components['schemas']['DetailSettingsV1'];
export type OneOffRunRequest = components['schemas']['OneOffRunV1'];
export type SavedAutomationRunRequest =
  components['schemas']['SavedAutomationRunV1'];
export type DispatchPlanPreparation =
  components['schemas']['DispatchPlanPreparationV1'];
export type DispatchPlanDispatchResponse =
  components['schemas']['DispatchPlanDispatchResponseV1'];
export type MultiSourceBacklogSummaryResponseV1 =
  components['schemas']['MultiSourceBacklogSummaryResponseV1'];
export type MultiSourceBacklogSummaryRowV1 =
  components['schemas']['MultiSourceBacklogSummaryRowV1'];
export type MultiSourceLaunchPreviewRequestV1 =
  components['schemas']['MultiSourceLaunchPreviewRequestV1'];
export type MultiSourceLaunchPreviewResponseV1 =
  components['schemas']['MultiSourceLaunchPreviewResponseV1'];
export type MultiSourceLaunchPreviewRowV1 =
  components['schemas']['MultiSourceLaunchPreviewRowV1'];
export type MultiSourceLaunchSourceSpecV1 =
  components['schemas']['MultiSourceLaunchSourceSpecV1'];
export type MultiSourceLaunchDispatchRequestV1 =
  components['schemas']['MultiSourceLaunchDispatchRequestV1'];
export type MultiSourceLaunchDispatchItemV1 =
  components['schemas']['MultiSourceLaunchDispatchItemV1'];
export type MultiSourceLaunchDispatchResponseV1 =
  components['schemas']['MultiSourceLaunchDispatchResponseV1'];
export type MultiSourceLaunchDispatchResultRowV1 =
  components['schemas']['MultiSourceLaunchDispatchResultRowV1'];

export type CrawlTaskListResponse =
  components['schemas']['CrawlTaskListResponse'];
export type CrawlJobEvent = components['schemas']['CrawlJobEventSchema'];
export type CrawlJobEventsResponse =
  components['schemas']['CrawlJobEventsResponse'];
export type CrawlJobRecord = components['schemas']['CrawlJobSchema'];
export type ManualActionGuidance =
  components['schemas']['ManualActionGuidanceProjectionV1'];
export type ResumeStrategy = components['schemas']['ResumeStrategy'];
export type DismissFailedAttentionResponse =
  components['schemas']['DismissFailedAttentionResponseV1'];

export type CrawlTaskListItem =
  components['schemas']['CrawlTaskListItemSchema'] & {
    prefect_flow_run_id?: string | null;
    prefect_ui_url?: string | null;
    queued_at?: string | null;
    started_at?: string | null;
    completed_at?: string | null;
    category_name?: string | null;
    failure_event_sequence?: number | null;
    jobs_scraped?: number | null;
    jobs_saved?: number | null;
    job_ids_collected?: number | null;
    total_jobs?: number | null;
  };

export function listingPageLimit(
  workload: Pick<NonNullable<CrawlTaskListItem['listing_workload']>, 'estimated_max_pages' | 'run_page_cap'>,
) {
  return Math.min(workload.estimated_max_pages, workload.run_page_cap);
}

export type CrawlTaskDetailProjection =
  components['schemas']['CrawlTaskDetailProjectionV1'] & {
    failure_event_sequence?: number | null;
  };

export type SourceClassificationItem =
  components['schemas']['SourceClassificationItemSchema'];

export type SourceClassificationsResponse =
  components['schemas']['SourceClassificationListResponseSchema'];

export type BrowserProfileResetResponse =
  components['schemas']['BrowserProfileResetResponseV1'];

export type KeywordEntry =
  | components['schemas']['OfferTodayKeywordEntryV1']
  | components['schemas']['LinkedInKeywordEntryV1'];

export type KeywordPackList =
  | components['schemas']['OfferTodayKeywordPackListV1']
  | components['schemas']['LinkedInKeywordPackListV1'];

export type KeywordEntryCreateRequest =
  | components['schemas']['OfferTodayKeywordEntryCreateRequestV1']
  | components['schemas']['LinkedInKeywordEntryCreateRequestV1'];

export type KeywordEntryUpdateRequest =
  | components['schemas']['OfferTodayKeywordEntryUpdateRequestV1']
  | components['schemas']['LinkedInKeywordEntryUpdateRequestV1'];

export type KeywordInlineMutation =
  | components['schemas']['OfferTodayKeywordInlineMutationV1']
  | components['schemas']['LinkedInKeywordInlineMutationV1'];

export type KeywordCsvPreview =
  | components['schemas']['OfferTodayKeywordCsvPreviewV1']
  | components['schemas']['LinkedInKeywordCsvPreviewV1'];

export type KeywordCsvConfirm =
  | components['schemas']['OfferTodayKeywordCsvConfirmV1']
  | components['schemas']['LinkedInKeywordCsvConfirmV1'];

export type ScraperPacingSettings =
  components['schemas']['ScraperPacingSettingsResponse'];
export type ScraperPacingValues = Omit<ScraperPacingSettings, 'source_site'>;
export type ScraperPacingSettingsListResponse =
  components['schemas']['ScraperPacingSettingsListResponse'];
export type ScraperPacingSettingsUpdate =
  components['schemas']['ScraperPacingSettingsUpdate'];
export type GlobalBrowserWorkerBudgetResponse =
  components['schemas']['GlobalBrowserBudgetResponse'];
export type GlobalBrowserWorkerBudgetUpdate =
  components['schemas']['GlobalBrowserBudgetUpdate'];

export interface ProxySourcePolicy {
  source_site?: string;
  mode: string;
  allowed_modes?: string[];
  configured: boolean;
  endpoint?: string | null;
  active_lease_count?: number;
  quarantined_lease_count?: number;
  quarantined_total?: number;
  rotating_pool_forbidden?: boolean;
}

export interface ProxyPolicyResponse {
  residential_gateway_configured?: boolean;
  sticky_ttl_minutes?: number;
  quarantine_minutes_challenge?: number;
  quarantine_minutes_network?: number;
  sources: Record<string, ProxySourcePolicy>;
}

export interface CapabilitiesFallbackResponse {
  proxy_policy?: ProxyPolicyResponse | null;
}

export interface ManualActionHelperHealthResponse {
  recovery_protocol?: number;
  status: string;
  total_sessions?: number;
  live_sessions?: number;
  stale_sessions?: number;
  checked_at?: string;
  cdp_bridge_enabled?: boolean;
  cdp_bridge_host?: string | null;
  cdp_bridge_active_ports?: number[];
  cdp_bridge_errors?: Record<string, string>;
}

export type ManualActionHelperHealthState =
  | { online: true; data: ManualActionHelperHealthResponse }
  | { online: false };

export type ManualActionHelperRequest =
  | string
  | {
      crawlJobId: string;
      workerCount?: number;
    };

export interface ManualActionHelperSessionSummary {
  worker_index?: number | null;
  debug_port?: number | null;
  browser_profile_path?: string | null;
  status?: string | null;
  bridge_ready?: boolean;
  bridge_error?: string | null;
}

export interface OpenVerificationBrowserResponse {
  browser_channel?: string | null;
  browser_profile_path?: string | null;
  blocked_url?: string | null;
  debug_port?: number | null;
  status?: string | null;
  requested_workers?: number;
  ready_workers?: number;
  bridge_ready?: boolean;
  bridge_error?: string | null;
  sessions?: ManualActionHelperSessionSummary[];
}

export interface BrowserReuseStatusResponse {
  available: boolean;
  reason?: string | null;
  debug_port?: number | null;
  browser_profile_path?: string | null;
  blocked_url?: string | null;
  status?: string | null;
  requested_workers?: number;
  ready_workers?: number;
  bridge_ready?: boolean | null;
  bridge_error?: string | null;
  sessions?: ManualActionHelperSessionSummary[];
}

export interface CloseProfileWindowsResponse {
  matched_processes: number;
  closed_processes: number;
}

export interface QueryWithRequestId<T> {
  data: T;
  requestId: string | null;
}

export interface RequestErrorInfo {
  message: string;
  code: string | null;
  status: number | null;
  requestId: string | null;
}

export function extractErrorInfo(error: unknown): RequestErrorInfo {
  if (error instanceof ApiRequestError) {
    return {
      message: error.message || 'Request failed',
      code: error.code ?? null,
      status: typeof error.status === 'number' ? error.status : null,
      requestId: error.requestId ?? null,
    };
  }
  if (error instanceof Error) {
    return {
      message: error.message || 'Request failed',
      code: null,
      status: null,
      requestId: null,
    };
  }
  return {
    message: 'An unexpected error occurred.',
    code: null,
    status: null,
    requestId: null,
  };
}

export function getSourceMetadata(
  sourceSite: string,
  catalog: SourceCatalog = FALLBACK_SOURCE_CATALOG,
): SourceMetadata {
  const entry = getSourceEntry(sourceSite, catalog);
  if (entry) {
    return toSourceMetadata(entry);
  }
  const normalized = sourceSite.trim().toLowerCase();
  return {
    value: normalized || 'jobsdb',
    label: formatSourceDisplayLabel(sourceSite, catalog),
    market: 'HK',
    group: 'boards',
    groupLabel: catalog.groupLabels.boards ?? 'Job Boards',
    isBrowserBacked: false,
    isAgency: false,
    payloadHydratesDetail: false,
    defaultCrawlMode: 'headless',
    supportedCrawlModes: ['headless'],
    defaultPageDepth: 5,
    defaultRunPageCap: 200,
  };
}

export function formatSourceLabel(
  sourceSite: string,
  catalog: SourceCatalog = FALLBACK_SOURCE_CATALOG,
): string {
  return formatSourceDisplayLabel(sourceSite, catalog);
}

const ACTIVE_CRAWL_STATUSES = new Set([
  'queued',
  'dispatching',
  'running',
  'cancelling',
  'pending',
  'in_progress',
]);

export function isActiveOrCancellingStatus(
  status: string | null | undefined,
): boolean {
  if (!status) return false;
  return ACTIVE_CRAWL_STATUSES.has(status.trim().toLowerCase());
}

export function hasActiveOrCancellingRuns(
  items: readonly Pick<CrawlTaskListItem, 'status' | 'persisted_status'>[],
): boolean {
  return items.some(
    (item) =>
      isActiveOrCancellingStatus(item.status) ||
      isActiveOrCancellingStatus(item.persisted_status),
  );
}

export function resolvePrefectUrl(
  prefectUiUrl: string | null | undefined,
  prefectFlowRunId: string | null | undefined,
  configuredBaseUiUrl?: string | null,
): string | null {
  const trimmedUrl = getSafeHttpUrl(prefectUiUrl);
  if (trimmedUrl) return trimmedUrl;
  const trimmedId = prefectFlowRunId?.trim();
  if (!trimmedId) return null;

  const configuredBase =
    getSafeHttpUrl(configuredBaseUiUrl) ??
    getSafeHttpUrl(import.meta.env?.VITE_PREFECT_UI_URL);
  if (configuredBase) {
    return `${configuredBase.replace(/\/+$/, '')}/runs/flow-run/${encodeURIComponent(trimmedId)}`;
  }

  if (typeof window !== 'undefined' && window.location?.hostname) {
    const { protocol, hostname } = window.location;
    const safeProtocol = protocol === 'https:' ? 'https:' : 'http:';
    const host = hostname === 'localhost' ? '127.0.0.1' : hostname;
    return `${safeProtocol}//${host}:4200/runs/flow-run/${encodeURIComponent(trimmedId)}`;
  }
  return null;
}

function readOptionalString(value: unknown): string | null {
  return typeof value === 'string' && value.trim().length > 0
    ? value.trim()
    : null;
}

function readOptionalObjectStringField(
  obj: unknown,
  key: string,
): string | null {
  if (typeof obj !== 'object' || obj === null) return null;
  const entry = Object.entries(obj).find(([entryKey]) => entryKey === key);
  return entry ? readOptionalString(entry[1]) : null;
}

export function extractPrefectLinkInfo(
  task: CrawlTaskListItem | null | undefined,
  detail: CrawlTaskDetailProjection | null | undefined,
  jobRecord: CrawlJobRecord | null | undefined,
  configuredBaseUiUrl?: string | null,
): {
  prefectFlowRunId: string | null;
  prefectUiUrl: string | null;
  resolvedUrl: string | null;
} {
  const prefectFlowRunId =
    readOptionalString(detail?.prefect_flow_run_id) ??
    readOptionalObjectStringField(detail?.run, 'prefect_flow_run_id') ??
    readOptionalString(task?.prefect_flow_run_id) ??
    readOptionalString(jobRecord?.prefect_flow_run_id) ??
    null;

  const prefectUiUrl =
    readOptionalString(detail?.prefect_ui_url) ??
    readOptionalObjectStringField(detail?.run, 'prefect_ui_url') ??
    readOptionalString(task?.prefect_ui_url) ??
    readOptionalString(jobRecord?.prefect_ui_url) ??
    null;

  return {
    prefectFlowRunId,
    prefectUiUrl,
    resolvedUrl: resolvePrefectUrl(
      prefectUiUrl,
      prefectFlowRunId,
      configuredBaseUiUrl,
    ),
  };
}

export function extractFailedAttentionState(
  events: readonly CrawlJobEvent[] | undefined,
  fallbackSequence?: number | null,
): {
  failureEventSequence: number | null;
  dismissed: boolean;
} {
  let latestFailureSeq: number | null = null;
  const dismissedSeqs = new Set<number>();

  for (const event of events ?? []) {
    if (event.event_type === 'crawl.failed') {
      latestFailureSeq = event.sequence_no;
    } else if (event.event_type === 'crawl.failed_attention_dismissed') {
      const seq = Number(event.payload?.failure_event_sequence);
      if (Number.isSafeInteger(seq) && seq >= 1) {
        dismissedSeqs.add(seq);
      }
    }
  }

  const effectiveSeq =
    latestFailureSeq ??
    (typeof fallbackSequence === 'number' && fallbackSequence >= 1
      ? fallbackSequence
      : null);

  return {
    failureEventSequence: effectiveSeq,
    dismissed: effectiveSeq !== null && dismissedSeqs.has(effectiveSeq),
  };
}

export function formatDateTime(value: string | null | undefined): string {
  if (!value) return '—';
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return value;
  return date.toLocaleString(undefined, {
    month: 'short',
    day: 'numeric',
    hour: '2-digit',
    minute: '2-digit',
  });
}

export function formatStatusLabel(status: string | null | undefined): string {
  if (!status) return 'Unknown';
  return status
    .trim()
    .replace(/_/g, ' ')
    .replace(/\b\w/g, (char) => char.toUpperCase());
}

export type StatusBadgeVariant =
  | 'default'
  | 'secondary'
  | 'success'
  | 'warning'
  | 'danger'
  | 'outline';

export function getStatusBadgeVariant(
  status: string | null | undefined,
): StatusBadgeVariant {
  const normalized = (status ?? '').trim().toLowerCase();
  if (
    normalized === 'completed' ||
    normalized === 'active' ||
    normalized === 'ready' ||
    normalized === 'dispatched' ||
    normalized === 'all_clear'
  ) {
    return 'success';
  }
  if (
    normalized === 'running' ||
    normalized === 'queued' ||
    normalized === 'dispatching' ||
    normalized === 'pending' ||
    normalized === 'in_progress'
  ) {
    return 'default';
  }
  if (
    normalized === 'manual_action_required' ||
    normalized === 'cancelling' ||
    normalized === 'paused' ||
    normalized === 'scope_review_required' ||
    normalized === 'attention'
  ) {
    return 'warning';
  }
  if (
    normalized === 'failed' ||
    normalized === 'blocked' ||
    normalized === 'error'
  ) {
    return 'danger';
  }
  return 'secondary';
}

export function formatProxyModeLabel(mode: string): string {
  switch (mode) {
    case 'sticky_session':
      return 'Sticky Session';
    case 'rotating_request':
      return 'Rotating Request';
    case 'direct_or_static_only':
      return 'Direct / Static Only';
    case 'direct':
      return 'Direct';
    default:
      return formatStatusLabel(mode);
  }
}

export function getProxyModeBadgeVariant(mode: string): StatusBadgeVariant {
  switch (mode) {
    case 'sticky_session':
      return 'default';
    case 'rotating_request':
      return 'success';
    case 'direct_or_static_only':
      return 'warning';
    default:
      return 'secondary';
  }
}
