import { useQuery } from '@tanstack/react-query';
import { apiFetchTyped, type OpenApiResponse } from '@/api/openapiClient';
import type { components } from '@/api/generated/schema';

export type SourceGroupKey = 'boards' | 'ecosystems' | 'agencies';
export type SourceOriginGroupKey = SourceGroupKey | 'other';
export type SourceTransport = 'http' | 'browser';
export type CrawlMode = 'headless' | 'headed';
export type ProxyMode =
  | 'direct'
  | 'sticky_session'
  | 'rotating_request'
  | 'direct_or_static_only';

export type KnownActiveSourceSite =
  components['schemas']['AuthoredCrawlScopeV1']['source_site'];
export type NonSourceOriginKey = 'manual' | 'social_post';
export type KnownSourceOriginKey = KnownActiveSourceSite | NonSourceOriginKey;

export const SOURCE_GROUP_ORDER: readonly SourceGroupKey[] = [
  'boards',
  'ecosystems',
  'agencies',
] as const;

export const SOURCE_GROUP_LABELS: Record<SourceGroupKey, string> = {
  boards: 'Job Boards',
  ecosystems: 'HK Public & Tech Ecosystems',
  agencies: 'Recruitment Agencies',
};

export const OTHER_ORIGINS_GROUP_KEY = 'other' as const;
export const OTHER_ORIGINS_GROUP_LABEL = 'Other Origins';

export interface PacingPresetValues {
  interval_min_seconds: number;
  interval_max_seconds: number;
  burst_size: number;
  burst_pause_seconds: number;
  listing_interval_min_seconds: number;
  listing_interval_max_seconds: number;
  listing_burst_size: number;
  listing_burst_pause_seconds: number;
  listing_concurrency: number;
  detail_concurrency: number;
  lightweight_page_mode: boolean;
}

export interface SourceCatalogEntry {
  key: string;
  label: string;
  originLabel: string;
  group: SourceGroupKey;
  groupLabel: string;
  countryCode: string;
  transport: SourceTransport;
  isBrowserBacked: boolean;
  isAgency: boolean;
  canonicalAgencyName: string | null;
  payloadHydratesDetail: boolean;
  requiresSingleClassification: boolean;
  categoryIdType: 'integer' | 'string';
  defaultCrawlMode: CrawlMode;
  supportedCrawlModes: readonly CrawlMode[];
  defaultMaxPages: number;
  defaultRunPageCap: number;
  allowedProxyModes: readonly string[];
  defaultProxyMode: string;
  politePacing: PacingPresetValues;
  balancedPacing: PacingPresetValues;
}

export interface NonSourceOriginEntry {
  key: NonSourceOriginKey;
  label: string;
  pluralLabel?: string;
  group: typeof OTHER_ORIGINS_GROUP_KEY;
  groupLabel: string;
}

export interface SourceGroupMeta {
  key: string;
  label: string;
}

export interface SourceCatalog {
  sources: readonly SourceCatalogEntry[];
  byKey: Readonly<Record<string, SourceCatalogEntry>>;
  groups: readonly SourceGroupMeta[];
  groupLabels: Readonly<Record<string, string>>;
  nonSourceOrigins: readonly NonSourceOriginEntry[];
  isLive: boolean;
}

export interface CapabilitiesSourcePayload {
  key?: string;
  label?: string;
  origin_label?: string;
  group?: string;
  group_label?: string;
  country_code?: string;
  transport?: string;
  is_browser_backed?: boolean;
  is_agency?: boolean;
  canonical_agency_name?: string | null;
  payload_hydrates_detail?: boolean;
  requires_single_classification?: boolean;
  category_id_type?: string;
  default_crawl_mode?: string;
  supported_crawl_modes?: string[];
  headless_supported?: boolean;
  headed_supported?: boolean;
  default_max_pages?: number;
  default_run_page_cap?: number;
  allowed_proxy_modes?: string[];
  default_proxy_mode?: string;
  polite_pacing?: Partial<PacingPresetValues> | Record<string, unknown>;
  balanced_pacing?: Partial<PacingPresetValues> | Record<string, unknown>;
  balanced_listing_concurrency?: number;
  balanced_detail_concurrency?: number;
  available?: boolean;
}

export interface CapabilitiesSourceCatalogResponse {
  sources?: Record<string, CapabilitiesSourcePayload> | null;
  source_groups?: Array<{ key?: string; label?: string }> | null;
}

type PacingTuple = readonly [number, number, number, number];

// Reusable pacing profiles mirrored verbatim from backend/app/sources/registry.py
const OPENDATA_POLITE_DETAIL: PacingTuple = [0.5, 1.0, 30, 10.0];
const OPENDATA_POLITE_LISTING: PacingTuple = [0.5, 1.0, 30, 10.0];
const OPENDATA_BALANCED_DETAIL: PacingTuple = [0.2, 0.5, 50, 5.0];
const OPENDATA_BALANCED_LISTING: PacingTuple = [0.2, 0.5, 50, 5.0];

const JOBSPY_POLITE_DETAIL: PacingTuple = [0.5, 1.0, 30, 10.0];
const JOBSPY_POLITE_LISTING: PacingTuple = [4.0, 8.0, 6, 60.0];
const JOBSPY_BALANCED_DETAIL: PacingTuple = [0.2, 0.5, 50, 5.0];
const JOBSPY_BALANCED_LISTING: PacingTuple = [2.5, 5.0, 8, 30.0];

const HTTP_BOARD_POLITE_DETAIL: PacingTuple = [1.5, 3.0, 15, 30.0];
const HTTP_BOARD_POLITE_LISTING: PacingTuple = [2.0, 4.0, 12, 30.0];
const HTTP_BOARD_BALANCED_DETAIL: PacingTuple = [0.8, 1.8, 25, 15.0];
const HTTP_BOARD_BALANCED_LISTING: PacingTuple = [1.2, 2.5, 18, 20.0];

const HTTP_AGENCY_POLITE_DETAIL: PacingTuple = [1.5, 3.0, 15, 30.0];
const HTTP_AGENCY_POLITE_LISTING: PacingTuple = [2.0, 4.0, 12, 30.0];
const HTTP_AGENCY_BALANCED_DETAIL: PacingTuple = [0.8, 1.8, 25, 15.0];
const HTTP_AGENCY_BALANCED_LISTING: PacingTuple = [1.2, 2.5, 18, 20.0];

const BROWSER_WAF_POLITE_DETAIL: PacingTuple = [3.5, 7.0, 10, 60.0];
const BROWSER_WAF_POLITE_LISTING: PacingTuple = [5.0, 10.0, 6, 60.0];
const BROWSER_WAF_BALANCED_DETAIL: PacingTuple = [2.0, 4.0, 15, 30.0];
const BROWSER_WAF_BALANCED_LISTING: PacingTuple = [3.0, 6.0, 10, 45.0];

function buildPacingPreset(
  detail: PacingTuple,
  listing: PacingTuple,
  listingConcurrency: number,
  detailConcurrency: number,
): PacingPresetValues {
  return {
    interval_min_seconds: detail[0],
    interval_max_seconds: detail[1],
    burst_size: detail[2],
    burst_pause_seconds: detail[3],
    listing_interval_min_seconds: listing[0],
    listing_interval_max_seconds: listing[1],
    listing_burst_size: listing[2],
    listing_burst_pause_seconds: listing[3],
    listing_concurrency: listingConcurrency,
    detail_concurrency: detailConcurrency,
    lightweight_page_mode: false,
  };
}

interface SourceSpecSeed {
  key: KnownActiveSourceSite;
  label: string;
  originLabel?: string;
  group: SourceGroupKey;
  countryCode?: string;
  transport?: SourceTransport;
  categoryIdType?: 'integer' | 'string';
  defaultMaxPages?: number;
  defaultRunPageCap?: number;
  defaultCrawlMode?: CrawlMode;
  supportedCrawlModes?: readonly CrawlMode[];
  allowedProxyModes?: readonly ProxyMode[];
  defaultProxyMode?: ProxyMode;
  politeDetail?: PacingTuple;
  politeListing?: PacingTuple;
  balancedDetail?: PacingTuple;
  balancedListing?: PacingTuple;
  balancedListingConcurrency?: number;
  balancedDetailConcurrency?: number;
  isAgency?: boolean;
  canonicalAgencyName?: string | null;
  payloadHydratesDetail?: boolean;
  requiresSingleClassification?: boolean;
}

function makeSourceEntry(seed: SourceSpecSeed): SourceCatalogEntry {
  const transport: SourceTransport = seed.transport ?? 'http';
  const isBrowserBacked = transport === 'browser';
  const supportedCrawlModes: readonly CrawlMode[] =
    seed.supportedCrawlModes ??
    (isBrowserBacked ? ['headless', 'headed'] : ['headless']);
  const allowedProxyModes: readonly string[] =
    seed.allowedProxyModes ??
    (isBrowserBacked
      ? ['direct', 'sticky_session']
      : ['direct', 'rotating_request']);
  const politeDetail = seed.politeDetail ?? HTTP_BOARD_POLITE_DETAIL;
  const politeListing = seed.politeListing ?? HTTP_BOARD_POLITE_LISTING;
  const balancedDetail = seed.balancedDetail ?? HTTP_BOARD_BALANCED_DETAIL;
  const balancedListing = seed.balancedListing ?? HTTP_BOARD_BALANCED_LISTING;
  const balancedListingConcurrency = seed.balancedListingConcurrency ?? 2;
  const balancedDetailConcurrency = seed.balancedDetailConcurrency ?? 4;

  return {
    key: seed.key,
    label: seed.label,
    originLabel: seed.originLabel ?? seed.label,
    group: seed.group,
    groupLabel: SOURCE_GROUP_LABELS[seed.group],
    countryCode: seed.countryCode ?? 'HK',
    transport,
    isBrowserBacked,
    isAgency: seed.isAgency ?? false,
    canonicalAgencyName: seed.canonicalAgencyName ?? null,
    payloadHydratesDetail: seed.payloadHydratesDetail ?? false,
    requiresSingleClassification: seed.requiresSingleClassification ?? false,
    categoryIdType: seed.categoryIdType ?? 'string',
    defaultCrawlMode: seed.defaultCrawlMode ?? 'headless',
    supportedCrawlModes,
    defaultMaxPages: seed.defaultMaxPages ?? 5,
    defaultRunPageCap: seed.defaultRunPageCap ?? 200,
    allowedProxyModes,
    defaultProxyMode: seed.defaultProxyMode ?? 'direct',
    politePacing: buildPacingPreset(politeDetail, politeListing, 1, 1),
    balancedPacing: buildPacingPreset(
      balancedDetail,
      balancedListing,
      balancedListingConcurrency,
      balancedDetailConcurrency,
    ),
  };
}

/**
 * Authoritative fallback source entries matching backend/app/sources/registry.py verbatim
 * (30 external Sources across Job Boards, HK Public & Tech Ecosystems, and Recruitment Agencies).
 */
export const FALLBACK_SOURCE_ENTRIES: readonly SourceCatalogEntry[] = [
  // Legacy Sources (5)
  makeSourceEntry({
    key: 'jobsdb',
    label: 'JobsDB',
    group: 'boards',
    countryCode: 'HK',
    transport: 'browser',
    categoryIdType: 'integer',
    defaultMaxPages: 3,
    defaultRunPageCap: 500,
    defaultCrawlMode: 'headless',
    supportedCrawlModes: ['headless', 'headed'],
    allowedProxyModes: ['direct', 'sticky_session'],
    defaultProxyMode: 'direct',
    politeDetail: [4.0, 8.0, 10, 60.0],
    politeListing: [15.0, 25.0, 5, 60.0],
    balancedDetail: [2.0, 4.0, 25, 20.0],
    balancedListing: [12.0, 20.0, 6, 45.0],
    balancedListingConcurrency: 2,
    balancedDetailConcurrency: 3,
  }),
  makeSourceEntry({
    key: 'ctgoodjobs',
    label: 'CTgoodjobs',
    originLabel: 'CTGoodJobs',
    group: 'boards',
    countryCode: 'HK',
    transport: 'browser',
    categoryIdType: 'string',
    defaultMaxPages: 3,
    defaultRunPageCap: 500,
    defaultCrawlMode: 'headless',
    supportedCrawlModes: ['headless', 'headed'],
    allowedProxyModes: ['direct', 'rotating_request'],
    defaultProxyMode: 'rotating_request',
    politeDetail: [3.5, 7.0, 12, 60.0],
    politeListing: [4.0, 8.0, 10, 60.0],
    balancedDetail: [2.0, 4.0, 20, 30.0],
    balancedListing: [3.0, 6.0, 12, 45.0],
    balancedListingConcurrency: 2,
    balancedDetailConcurrency: 2,
  }),
  makeSourceEntry({
    key: 'offertoday',
    label: 'OfferToday',
    group: 'boards',
    countryCode: 'HK',
    transport: 'browser',
    categoryIdType: 'integer',
    defaultMaxPages: 100,
    defaultRunPageCap: 300,
    defaultCrawlMode: 'headless',
    supportedCrawlModes: ['headless', 'headed'],
    allowedProxyModes: ['direct', 'direct_or_static_only'],
    defaultProxyMode: 'direct_or_static_only',
    politeDetail: [2.5, 5.0, 15, 45.0],
    politeListing: [3.0, 6.0, 15, 45.0],
    balancedDetail: [2.0, 4.0, 20, 30.0],
    balancedListing: [2.5, 5.0, 15, 45.0],
    balancedListingConcurrency: 1,
    balancedDetailConcurrency: 2,
    requiresSingleClassification: true,
  }),
  makeSourceEntry({
    key: 'jobstreet_sg',
    label: 'JobStreet SG',
    group: 'boards',
    countryCode: 'SG',
    transport: 'browser',
    categoryIdType: 'integer',
    defaultMaxPages: 3,
    defaultRunPageCap: 500,
    defaultCrawlMode: 'headless',
    supportedCrawlModes: ['headless', 'headed'],
    allowedProxyModes: ['direct', 'sticky_session'],
    defaultProxyMode: 'direct',
    politeDetail: [4.0, 8.0, 10, 60.0],
    politeListing: [15.0, 25.0, 5, 60.0],
    balancedDetail: [2.0, 4.0, 25, 20.0],
    balancedListing: [12.0, 20.0, 6, 45.0],
    balancedListingConcurrency: 2,
    balancedDetailConcurrency: 3,
  }),
  makeSourceEntry({
    key: 'linkedin',
    label: 'LinkedIn',
    group: 'boards',
    countryCode: 'HK',
    transport: 'http',
    categoryIdType: 'string',
    defaultMaxPages: 39,
    defaultRunPageCap: 1500,
    defaultCrawlMode: 'headless',
    supportedCrawlModes: ['headless'],
    allowedProxyModes: ['direct', 'rotating_request'],
    defaultProxyMode: 'rotating_request',
    politeDetail: [5.0, 10.0, 8, 90.0],
    politeListing: [6.0, 12.0, 6, 90.0],
    balancedDetail: [3.0, 6.0, 12, 45.0],
    balancedListing: [4.0, 8.0, 8, 60.0],
    balancedListingConcurrency: 2,
    balancedDetailConcurrency: 4,
  }),

  // New Job Boards (10)
  makeSourceEntry({
    key: 'indeed_hk',
    label: 'Indeed HK',
    group: 'boards',
    transport: 'http',
    defaultMaxPages: 3,
    defaultRunPageCap: 120,
    politeDetail: JOBSPY_POLITE_DETAIL,
    politeListing: JOBSPY_POLITE_LISTING,
    balancedDetail: JOBSPY_BALANCED_DETAIL,
    balancedListing: JOBSPY_BALANCED_LISTING,
    balancedListingConcurrency: 2,
    balancedDetailConcurrency: 4,
    payloadHydratesDetail: true,
  }),
  makeSourceEntry({
    key: 'glassdoor_hk',
    label: 'Glassdoor HK',
    group: 'boards',
    transport: 'http',
    defaultMaxPages: 3,
    defaultRunPageCap: 120,
    politeDetail: JOBSPY_POLITE_DETAIL,
    politeListing: JOBSPY_POLITE_LISTING,
    balancedDetail: JOBSPY_BALANCED_DETAIL,
    balancedListing: JOBSPY_BALANCED_LISTING,
    balancedListingConcurrency: 2,
    balancedDetailConcurrency: 4,
    payloadHydratesDetail: true,
  }),
  makeSourceEntry({
    key: 'efinancialcareers',
    label: 'eFinancialCareers',
    group: 'boards',
    transport: 'http',
    defaultMaxPages: 5,
    defaultRunPageCap: 200,
    payloadHydratesDetail: false,
  }),
  makeSourceEntry({
    key: 'cpjobs',
    label: 'cpjobs',
    group: 'boards',
    transport: 'http',
    defaultMaxPages: 5,
    defaultRunPageCap: 250,
  }),
  makeSourceEntry({
    key: 'jobmarket_hk',
    label: 'JobMarket HK',
    group: 'boards',
    transport: 'http',
    defaultMaxPages: 5,
    defaultRunPageCap: 200,
  }),
  makeSourceEntry({
    key: 'recruit_hk',
    label: 'Recruit.com.hk',
    group: 'boards',
    transport: 'http',
    defaultMaxPages: 5,
    defaultRunPageCap: 200,
  }),
  makeSourceEntry({
    key: 'moovup',
    label: 'Moovup',
    group: 'boards',
    transport: 'http',
    defaultMaxPages: 5,
    defaultRunPageCap: 200,
  }),
  makeSourceEntry({
    key: 'wantedly',
    label: 'Wantedly HK',
    group: 'boards',
    transport: 'http',
    defaultMaxPages: 5,
    defaultRunPageCap: 150,
  }),
  makeSourceEntry({
    key: 'jump_mingpao',
    label: 'JUMP (Ming Pao)',
    group: 'boards',
    transport: 'browser',
    defaultMaxPages: 5,
    defaultRunPageCap: 150,
    politeDetail: BROWSER_WAF_POLITE_DETAIL,
    politeListing: BROWSER_WAF_POLITE_LISTING,
    balancedDetail: BROWSER_WAF_BALANCED_DETAIL,
    balancedListing: BROWSER_WAF_BALANCED_LISTING,
    balancedListingConcurrency: 1,
    balancedDetailConcurrency: 2,
  }),
  makeSourceEntry({
    key: 'wellfound',
    label: 'Wellfound',
    group: 'boards',
    transport: 'browser',
    defaultMaxPages: 5,
    defaultRunPageCap: 150,
    politeDetail: BROWSER_WAF_POLITE_DETAIL,
    politeListing: BROWSER_WAF_POLITE_LISTING,
    balancedDetail: BROWSER_WAF_BALANCED_DETAIL,
    balancedListing: BROWSER_WAF_BALANCED_LISTING,
    balancedListingConcurrency: 1,
    balancedDetailConcurrency: 2,
  }),

  // HK Public, Government & Tech Ecosystems (5)
  makeSourceEntry({
    key: 'hkstp',
    label: 'HKSTP Park Companies',
    group: 'ecosystems',
    transport: 'http',
    defaultMaxPages: 1,
    defaultRunPageCap: 50,
    politeDetail: OPENDATA_POLITE_DETAIL,
    politeListing: OPENDATA_POLITE_LISTING,
    balancedDetail: OPENDATA_BALANCED_DETAIL,
    balancedListing: OPENDATA_BALANCED_LISTING,
    balancedListingConcurrency: 2,
    balancedDetailConcurrency: 4,
    payloadHydratesDetail: true,
  }),
  makeSourceEntry({
    key: 'hkstp_careers',
    label: 'HKSTP Corporate',
    group: 'ecosystems',
    transport: 'http',
    defaultMaxPages: 5,
    defaultRunPageCap: 50,
  }),
  makeSourceEntry({
    key: 'jobs_gov_hk',
    label: 'Labour Dept (jobs.gov.hk)',
    group: 'ecosystems',
    transport: 'http',
    defaultMaxPages: 5,
    defaultRunPageCap: 250,
  }),
  makeSourceEntry({
    key: 'gov_csb',
    label: 'HKSAR Civil Service (CSB)',
    group: 'ecosystems',
    transport: 'http',
    defaultMaxPages: 1,
    defaultRunPageCap: 20,
    politeDetail: OPENDATA_POLITE_DETAIL,
    politeListing: OPENDATA_POLITE_LISTING,
    balancedDetail: OPENDATA_BALANCED_DETAIL,
    balancedListing: OPENDATA_BALANCED_LISTING,
    balancedListingConcurrency: 2,
    balancedDetailConcurrency: 4,
    payloadHydratesDetail: true,
  }),
  makeSourceEntry({
    key: 'cyberport',
    label: 'Cyberport Careers',
    group: 'ecosystems',
    transport: 'browser',
    defaultMaxPages: 3,
    defaultRunPageCap: 50,
    politeDetail: BROWSER_WAF_POLITE_DETAIL,
    politeListing: BROWSER_WAF_POLITE_LISTING,
    balancedDetail: BROWSER_WAF_BALANCED_DETAIL,
    balancedListing: BROWSER_WAF_BALANCED_LISTING,
    balancedListingConcurrency: 1,
    balancedDetailConcurrency: 2,
  }),

  // Recruitment Agencies / Headhunters (10)
  makeSourceEntry({
    key: 'michael_page',
    label: 'Michael Page HK',
    group: 'agencies',
    transport: 'http',
    defaultMaxPages: 5,
    defaultRunPageCap: 200,
    politeDetail: HTTP_AGENCY_POLITE_DETAIL,
    politeListing: HTTP_AGENCY_POLITE_LISTING,
    balancedDetail: HTTP_AGENCY_BALANCED_DETAIL,
    balancedListing: HTTP_AGENCY_BALANCED_LISTING,
    isAgency: true,
    canonicalAgencyName: 'Michael Page',
  }),
  makeSourceEntry({
    key: 'hays',
    label: 'Hays HK',
    group: 'agencies',
    transport: 'http',
    defaultMaxPages: 5,
    defaultRunPageCap: 200,
    politeDetail: HTTP_AGENCY_POLITE_DETAIL,
    politeListing: HTTP_AGENCY_POLITE_LISTING,
    balancedDetail: HTTP_AGENCY_BALANCED_DETAIL,
    balancedListing: HTTP_AGENCY_BALANCED_LISTING,
    isAgency: true,
    canonicalAgencyName: 'Hays',
  }),
  makeSourceEntry({
    key: 'randstad',
    label: 'Randstad HK',
    group: 'agencies',
    transport: 'http',
    defaultMaxPages: 5,
    defaultRunPageCap: 200,
    politeDetail: HTTP_AGENCY_POLITE_DETAIL,
    politeListing: HTTP_AGENCY_POLITE_LISTING,
    balancedDetail: HTTP_AGENCY_BALANCED_DETAIL,
    balancedListing: HTTP_AGENCY_BALANCED_LISTING,
    isAgency: true,
    canonicalAgencyName: 'Randstad',
  }),
  makeSourceEntry({
    key: 'robert_half',
    label: 'Robert Half HK',
    group: 'agencies',
    transport: 'http',
    defaultMaxPages: 5,
    defaultRunPageCap: 200,
    politeDetail: HTTP_AGENCY_POLITE_DETAIL,
    politeListing: HTTP_AGENCY_POLITE_LISTING,
    balancedDetail: HTTP_AGENCY_BALANCED_DETAIL,
    balancedListing: HTTP_AGENCY_BALANCED_LISTING,
    isAgency: true,
    canonicalAgencyName: 'Robert Half',
  }),
  makeSourceEntry({
    key: 'robert_walters',
    label: 'Robert Walters HK',
    group: 'agencies',
    transport: 'browser',
    defaultMaxPages: 5,
    defaultRunPageCap: 150,
    politeDetail: BROWSER_WAF_POLITE_DETAIL,
    politeListing: BROWSER_WAF_POLITE_LISTING,
    balancedDetail: BROWSER_WAF_BALANCED_DETAIL,
    balancedListing: BROWSER_WAF_BALANCED_LISTING,
    balancedListingConcurrency: 1,
    balancedDetailConcurrency: 2,
    isAgency: true,
    canonicalAgencyName: 'Robert Walters',
  }),
  makeSourceEntry({
    key: 'adecco_hk',
    label: 'Adecco HK',
    group: 'agencies',
    transport: 'http',
    defaultMaxPages: 5,
    defaultRunPageCap: 200,
    politeDetail: HTTP_AGENCY_POLITE_DETAIL,
    politeListing: HTTP_AGENCY_POLITE_LISTING,
    balancedDetail: HTTP_AGENCY_BALANCED_DETAIL,
    balancedListing: HTTP_AGENCY_BALANCED_LISTING,
    isAgency: true,
    canonicalAgencyName: 'Adecco',
  }),
  makeSourceEntry({
    key: 'ambition_hk',
    label: 'Ambition HK',
    group: 'agencies',
    transport: 'browser',
    defaultMaxPages: 5,
    defaultRunPageCap: 150,
    politeDetail: BROWSER_WAF_POLITE_DETAIL,
    politeListing: BROWSER_WAF_POLITE_LISTING,
    balancedDetail: BROWSER_WAF_BALANCED_DETAIL,
    balancedListing: BROWSER_WAF_BALANCED_LISTING,
    balancedListingConcurrency: 1,
    balancedDetailConcurrency: 2,
    isAgency: true,
    canonicalAgencyName: 'Ambition',
  }),
  makeSourceEntry({
    key: 'morgan_mckinley',
    label: 'Morgan McKinley HK',
    group: 'agencies',
    transport: 'http',
    defaultMaxPages: 5,
    defaultRunPageCap: 200,
    politeDetail: HTTP_AGENCY_POLITE_DETAIL,
    politeListing: HTTP_AGENCY_POLITE_LISTING,
    balancedDetail: HTTP_AGENCY_BALANCED_DETAIL,
    balancedListing: HTTP_AGENCY_BALANCED_LISTING,
    isAgency: true,
    canonicalAgencyName: 'Morgan McKinley',
  }),
  makeSourceEntry({
    key: 'morgan_philips',
    label: 'Morgan Philips HK',
    group: 'agencies',
    transport: 'http',
    defaultMaxPages: 5,
    defaultRunPageCap: 200,
    politeDetail: HTTP_AGENCY_POLITE_DETAIL,
    politeListing: HTTP_AGENCY_POLITE_LISTING,
    balancedDetail: HTTP_AGENCY_BALANCED_DETAIL,
    balancedListing: HTTP_AGENCY_BALANCED_LISTING,
    isAgency: true,
    canonicalAgencyName: 'Morgan Philips',
  }),
  makeSourceEntry({
    key: 'links_international',
    label: 'Links International',
    group: 'agencies',
    transport: 'http',
    defaultMaxPages: 5,
    defaultRunPageCap: 200,
    politeDetail: HTTP_AGENCY_POLITE_DETAIL,
    politeListing: HTTP_AGENCY_POLITE_LISTING,
    balancedDetail: HTTP_AGENCY_BALANCED_DETAIL,
    balancedListing: HTTP_AGENCY_BALANCED_LISTING,
    isAgency: true,
    canonicalAgencyName: 'Links International',
  }),
];

export const NON_SOURCE_ORIGINS: readonly NonSourceOriginEntry[] = [
  {
    key: 'manual',
    label: 'Manual',
    group: OTHER_ORIGINS_GROUP_KEY,
    groupLabel: OTHER_ORIGINS_GROUP_LABEL,
  },
  {
    key: 'social_post',
    label: 'Social Post',
    pluralLabel: 'Social Posts',
    group: OTHER_ORIGINS_GROUP_KEY,
    groupLabel: OTHER_ORIGINS_GROUP_LABEL,
  },
] as const;

function buildCatalogObject(
  sources: readonly SourceCatalogEntry[],
  groups: readonly SourceGroupMeta[],
  isLive: boolean,
): SourceCatalog {
  const byKey: Record<string, SourceCatalogEntry> = {};
  for (const entry of sources) {
    byKey[entry.key] = entry;
  }
  const groupLabels: Record<string, string> = {};
  for (const group of groups) {
    groupLabels[group.key] = group.label;
  }
  return {
    sources,
    byKey,
    groups,
    groupLabels,
    nonSourceOrigins: NON_SOURCE_ORIGINS,
    isLive,
  };
}

const DEFAULT_GROUPS: readonly SourceGroupMeta[] = SOURCE_GROUP_ORDER.map(
  (key) => ({
    key,
    label: SOURCE_GROUP_LABELS[key],
  }),
);

export const FALLBACK_SOURCE_CATALOG: SourceCatalog = buildCatalogObject(
  FALLBACK_SOURCE_ENTRIES,
  DEFAULT_GROUPS,
  false,
);

function humanizeSlug(slug: string): string {
  return slug
    .trim()
    .replace(/[_-]+/g, ' ')
    .replace(/\b\w/g, (ch) => ch.toUpperCase());
}

function normalizeGroupKey(raw?: string | null, isAgency?: boolean): SourceGroupKey {
  const normalized = String(raw ?? '')
    .trim()
    .toLowerCase();
  if (
    normalized === 'boards' ||
    normalized === 'ecosystems' ||
    normalized === 'agencies'
  ) {
    return normalized;
  }
  if (isAgency) return 'agencies';
  return 'boards';
}

function normalizeCrawlModes(
  rawModes: readonly string[] | undefined,
  fallbackModes: readonly CrawlMode[],
): readonly CrawlMode[] {
  if (!Array.isArray(rawModes) || rawModes.length === 0) {
    return fallbackModes;
  }
  const filtered = rawModes.filter(
    (mode): mode is CrawlMode => mode === 'headless' || mode === 'headed',
  );
  return filtered.length > 0 ? filtered : fallbackModes;
}

function mergePacingPreset(
  fallback: PacingPresetValues,
  override?: Partial<PacingPresetValues> | Record<string, unknown>,
): PacingPresetValues {
  if (!override || typeof override !== 'object') return fallback;
  return {
    interval_min_seconds:
      typeof override.interval_min_seconds === 'number'
        ? override.interval_min_seconds
        : fallback.interval_min_seconds,
    interval_max_seconds:
      typeof override.interval_max_seconds === 'number'
        ? override.interval_max_seconds
        : fallback.interval_max_seconds,
    burst_size:
      typeof override.burst_size === 'number'
        ? override.burst_size
        : fallback.burst_size,
    burst_pause_seconds:
      typeof override.burst_pause_seconds === 'number'
        ? override.burst_pause_seconds
        : fallback.burst_pause_seconds,
    listing_interval_min_seconds:
      typeof override.listing_interval_min_seconds === 'number'
        ? override.listing_interval_min_seconds
        : fallback.listing_interval_min_seconds,
    listing_interval_max_seconds:
      typeof override.listing_interval_max_seconds === 'number'
        ? override.listing_interval_max_seconds
        : fallback.listing_interval_max_seconds,
    listing_burst_size:
      typeof override.listing_burst_size === 'number'
        ? override.listing_burst_size
        : fallback.listing_burst_size,
    listing_burst_pause_seconds:
      typeof override.listing_burst_pause_seconds === 'number'
        ? override.listing_burst_pause_seconds
        : fallback.listing_burst_pause_seconds,
    listing_concurrency:
      typeof override.listing_concurrency === 'number'
        ? override.listing_concurrency
        : fallback.listing_concurrency,
    detail_concurrency:
      typeof override.detail_concurrency === 'number'
        ? override.detail_concurrency
        : fallback.detail_concurrency,
    lightweight_page_mode:
      typeof override.lightweight_page_mode === 'boolean'
        ? override.lightweight_page_mode
        : fallback.lightweight_page_mode,
  };
}

function buildDefaultTransportFallbacks(
  isBrowserBacked: boolean,
  balancedListingConcurrency?: number,
  balancedDetailConcurrency?: number,
): {
  supportedCrawlModes: readonly CrawlMode[];
  allowedProxyModes: readonly ProxyMode[];
  politePacing: PacingPresetValues;
  balancedPacing: PacingPresetValues;
} {
  return {
    supportedCrawlModes: isBrowserBacked ? ['headless', 'headed'] : ['headless'],
    allowedProxyModes: isBrowserBacked
      ? ['direct', 'sticky_session']
      : ['direct', 'rotating_request'],
    politePacing: isBrowserBacked
      ? buildPacingPreset(BROWSER_WAF_POLITE_DETAIL, BROWSER_WAF_POLITE_LISTING, 1, 1)
      : buildPacingPreset(HTTP_BOARD_POLITE_DETAIL, HTTP_BOARD_POLITE_LISTING, 1, 1),
    balancedPacing: isBrowserBacked
      ? buildPacingPreset(
          BROWSER_WAF_BALANCED_DETAIL,
          BROWSER_WAF_BALANCED_LISTING,
          balancedListingConcurrency ?? 1,
          balancedDetailConcurrency ?? 2,
        )
      : buildPacingPreset(
          HTTP_BOARD_BALANCED_DETAIL,
          HTTP_BOARD_BALANCED_LISTING,
          balancedListingConcurrency ?? 2,
          balancedDetailConcurrency ?? 4,
        ),
  };
}

function mergeEntry(
  key: string,
  live: CapabilitiesSourcePayload,
  existing: SourceCatalogEntry | undefined,
  groupLabels: Record<string, string>,
): SourceCatalogEntry {
  const normalizedKey = key.trim().toLowerCase();

  if (existing) {
    const isAgency =
      typeof live.is_agency === 'boolean' ? live.is_agency : existing.isAgency;
    const group = live.group
      ? normalizeGroupKey(live.group, isAgency)
      : existing.group;
    const groupLabel =
      (typeof live.group_label === 'string' && live.group_label.trim()) ||
      groupLabels[group] ||
      existing.groupLabel;

    const inferredBrowser =
      typeof live.is_browser_backed === 'boolean'
        ? live.is_browser_backed
        : live.transport === 'browser'
          ? true
          : live.transport === 'http'
            ? false
            : existing.isBrowserBacked;

    const transport: SourceTransport =
      live.transport === 'browser' || live.transport === 'http'
        ? live.transport
        : inferredBrowser
          ? 'browser'
          : 'http';

    const transportChanged = transport !== existing.transport;
    const transportDefaults = buildDefaultTransportFallbacks(
      inferredBrowser,
      live.balanced_listing_concurrency,
      live.balanced_detail_concurrency,
    );

    const supportedCrawlModes = normalizeCrawlModes(
      live.supported_crawl_modes,
      transportChanged
        ? transportDefaults.supportedCrawlModes
        : existing.supportedCrawlModes,
    );
    const rawDefaultMode = live.default_crawl_mode;
    const defaultCrawlMode: CrawlMode =
      (rawDefaultMode === 'headless' || rawDefaultMode === 'headed') &&
      supportedCrawlModes.includes(rawDefaultMode)
        ? rawDefaultMode
        : supportedCrawlModes.includes(existing.defaultCrawlMode)
          ? existing.defaultCrawlMode
          : supportedCrawlModes[0];

    const allowedProxyModes =
      Array.isArray(live.allowed_proxy_modes) &&
      live.allowed_proxy_modes.length > 0
        ? [...live.allowed_proxy_modes]
        : transportChanged
          ? [...transportDefaults.allowedProxyModes]
          : existing.allowedProxyModes;
    const defaultProxyMode =
      (typeof live.default_proxy_mode === 'string' &&
        live.default_proxy_mode.trim()) ||
      (allowedProxyModes.includes(existing.defaultProxyMode)
        ? existing.defaultProxyMode
        : allowedProxyModes[0] ?? 'direct');

    const label =
      (typeof live.label === 'string' && live.label.trim()) || existing.label;
    const originLabel =
      (typeof live.origin_label === 'string' && live.origin_label.trim()) ||
      existing.originLabel;

    return {
      ...existing,
      label,
      originLabel,
      group,
      groupLabel,
      countryCode:
        (typeof live.country_code === 'string' && live.country_code.trim()
          ? live.country_code.trim().toUpperCase()
          : existing.countryCode),
      transport,
      isBrowserBacked: inferredBrowser,
      isAgency,
      canonicalAgencyName:
        live.canonical_agency_name !== undefined
          ? live.canonical_agency_name
          : existing.canonicalAgencyName,
      payloadHydratesDetail:
        typeof live.payload_hydrates_detail === 'boolean'
          ? live.payload_hydrates_detail
          : existing.payloadHydratesDetail,
      requiresSingleClassification:
        typeof live.requires_single_classification === 'boolean'
          ? live.requires_single_classification
          : existing.requiresSingleClassification,
      categoryIdType:
        live.category_id_type === 'integer' || live.category_id_type === 'string'
          ? live.category_id_type
          : existing.categoryIdType,
      defaultCrawlMode,
      supportedCrawlModes,
      defaultMaxPages:
        typeof live.default_max_pages === 'number' && live.default_max_pages > 0
          ? live.default_max_pages
          : existing.defaultMaxPages,
      defaultRunPageCap:
        typeof live.default_run_page_cap === 'number' &&
        live.default_run_page_cap > 0
          ? live.default_run_page_cap
          : existing.defaultRunPageCap,
      allowedProxyModes,
      defaultProxyMode,
      politePacing: mergePacingPreset(
        transportChanged
          ? transportDefaults.politePacing
          : existing.politePacing,
        live.polite_pacing,
      ),
      balancedPacing: mergePacingPreset(
        transportChanged
          ? transportDefaults.balancedPacing
          : existing.balancedPacing,
        live.balanced_pacing,
      ),
    };
  }

  // Synthesize a complete entry for a future 31st+ backend source
  const isAgency = Boolean(live.is_agency);
  const group = normalizeGroupKey(live.group, isAgency);
  const groupLabel =
    (typeof live.group_label === 'string' && live.group_label.trim()) ||
    groupLabels[group] ||
    SOURCE_GROUP_LABELS[group];

  const isBrowserBacked =
    typeof live.is_browser_backed === 'boolean'
      ? live.is_browser_backed
      : live.transport === 'browser'
        ? true
        : live.transport === 'http'
          ? false
          : typeof live.headed_supported === 'boolean'
            ? live.headed_supported
            : Array.isArray(live.supported_crawl_modes)
              ? live.supported_crawl_modes.includes('headed')
              : false;

  const transport: SourceTransport =
    live.transport === 'browser' || live.transport === 'http'
      ? live.transport
      : isBrowserBacked
        ? 'browser'
        : 'http';

  const transportDefaults = buildDefaultTransportFallbacks(
    isBrowserBacked,
    live.balanced_listing_concurrency,
    live.balanced_detail_concurrency,
  );
  const supportedCrawlModes = normalizeCrawlModes(
    live.supported_crawl_modes,
    transportDefaults.supportedCrawlModes,
  );
  const defaultCrawlMode: CrawlMode =
    (live.default_crawl_mode === 'headless' ||
      live.default_crawl_mode === 'headed') &&
    supportedCrawlModes.includes(live.default_crawl_mode)
      ? live.default_crawl_mode
      : supportedCrawlModes[0];

  const label =
    (typeof live.label === 'string' && live.label.trim()) ||
    humanizeSlug(normalizedKey);
  const originLabel =
    (typeof live.origin_label === 'string' && live.origin_label.trim()) || label;

  return {
    key: normalizedKey,
    label,
    originLabel,
    group,
    groupLabel,
    countryCode:
      typeof live.country_code === 'string' && live.country_code.trim()
        ? live.country_code.trim().toUpperCase()
        : 'HK',
    transport,
    isBrowserBacked,
    isAgency: isAgency || group === 'agencies',
    canonicalAgencyName: live.canonical_agency_name ?? null,
    payloadHydratesDetail: Boolean(live.payload_hydrates_detail),
    requiresSingleClassification: Boolean(live.requires_single_classification),
    categoryIdType: live.category_id_type === 'integer' ? 'integer' : 'string',
    defaultCrawlMode,
    supportedCrawlModes,
    defaultMaxPages:
      typeof live.default_max_pages === 'number' && live.default_max_pages > 0
        ? live.default_max_pages
        : 5,
    defaultRunPageCap:
      typeof live.default_run_page_cap === 'number' &&
      live.default_run_page_cap > 0
        ? live.default_run_page_cap
        : 200,
    allowedProxyModes:
      Array.isArray(live.allowed_proxy_modes) &&
      live.allowed_proxy_modes.length > 0
        ? [...live.allowed_proxy_modes]
        : [...transportDefaults.allowedProxyModes],
    defaultProxyMode:
      (typeof live.default_proxy_mode === 'string' &&
        live.default_proxy_mode.trim()) ||
      'direct',
    politePacing: mergePacingPreset(
      transportDefaults.politePacing,
      live.polite_pacing,
    ),
    balancedPacing: mergePacingPreset(
      transportDefaults.balancedPacing,
      live.balanced_pacing,
    ),
  };
}

/**
 * Merge live GET /api/capabilities `sources` and `source_groups` into the fallback catalog.
 * Existing sources inherit rich fallback metadata while accepting live overrides;
 * any newly-added backend source (31st+) appears automatically with zero frontend changes.
 */
export function mergeCapabilitiesIntoSourceCatalog(
  payload: CapabilitiesSourceCatalogResponse | null | undefined,
  fallback: SourceCatalog = FALLBACK_SOURCE_CATALOG,
): SourceCatalog {
  const rawSources = payload?.sources;
  const rawGroups = payload?.source_groups;

  const hasLiveSources =
    rawSources !== null &&
    rawSources !== undefined &&
    typeof rawSources === 'object' &&
    !Array.isArray(rawSources) &&
    Object.keys(rawSources).length > 0;
  const hasLiveGroups = Array.isArray(rawGroups) && rawGroups.length > 0;

  if (!hasLiveSources && !hasLiveGroups) {
    return fallback;
  }

  // Merge group metadata while preserving canonical order
  const groupLabels: Record<string, string> = { ...fallback.groupLabels };
  const groupOrder: string[] = fallback.groups.map((g) => g.key);

  if (hasLiveGroups && rawGroups) {
    for (const rawGroup of rawGroups) {
      const key = String(rawGroup?.key ?? '')
        .trim()
        .toLowerCase();
      if (!key) continue;
      const label =
        (typeof rawGroup?.label === 'string' && rawGroup.label.trim()) ||
        groupLabels[key] ||
        humanizeSlug(key);
      groupLabels[key] = label;
      if (!groupOrder.includes(key)) {
        groupOrder.push(key);
      }
    }
  }

  const groups: SourceGroupMeta[] = groupOrder.map((key) => ({
    key,
    label: groupLabels[key] ?? humanizeSlug(key),
  }));

  if (!hasLiveSources || !rawSources) {
    return buildCatalogObject(fallback.sources, groups, true);
  }

  const normalizedLiveByKey = new Map<string, CapabilitiesSourcePayload>();
  for (const [rawKey, rawEntry] of Object.entries(rawSources)) {
    const key = rawKey.trim().toLowerCase();
    if (!key || !rawEntry || typeof rawEntry !== 'object') continue;
    normalizedLiveByKey.set(key, rawEntry);
  }

  const mergedEntries: SourceCatalogEntry[] = [];
  const seenKeys = new Set<string>();

  for (const fallbackEntry of fallback.sources) {
    seenKeys.add(fallbackEntry.key);
    const liveEntry = normalizedLiveByKey.get(fallbackEntry.key);
    if (liveEntry) {
      mergedEntries.push(
        mergeEntry(fallbackEntry.key, liveEntry, fallbackEntry, groupLabels),
      );
    } else {
      mergedEntries.push({
        ...fallbackEntry,
        groupLabel: groupLabels[fallbackEntry.group] ?? fallbackEntry.groupLabel,
      });
    }
  }

  for (const [key, liveEntry] of normalizedLiveByKey.entries()) {
    if (seenKeys.has(key)) continue;
    seenKeys.add(key);
    mergedEntries.push(mergeEntry(key, liveEntry, undefined, groupLabels));
  }

  return buildCatalogObject(mergedEntries, groups, true);
}

export const CAPABILITIES_QUERY_KEY = ['capabilities'] as const;
export const CAPABILITIES_STALE_TIME_MS = 60_000;
export const SOURCE_CATALOG_QUERY_KEY = CAPABILITIES_QUERY_KEY;

export type RuntimeCapabilitiesPayload = OpenApiResponse<
  '/api/capabilities',
  'get'
>;

export async function fetchRuntimeCapabilities(
  signal?: AbortSignal,
): Promise<RuntimeCapabilitiesPayload> {
  const payload = await apiFetchTyped('/api/capabilities', { signal });
  return payload && typeof payload === 'object' ? payload : {};
}

export function useRuntimeCapabilitiesQuery<
  TSelected = RuntimeCapabilitiesPayload,
>(options?: {
  select?: (data: RuntimeCapabilitiesPayload) => TSelected;
}) {
  return useQuery<RuntimeCapabilitiesPayload, unknown, TSelected>({
    queryKey: CAPABILITIES_QUERY_KEY,
    queryFn: ({ signal }) => fetchRuntimeCapabilities(signal),
    staleTime: CAPABILITIES_STALE_TIME_MS,
    retry: false,
    select: options?.select,
  });
}

const selectSourceCatalog = (
  payload: RuntimeCapabilitiesPayload,
): SourceCatalog =>
  mergeCapabilitiesIntoSourceCatalog(payload, FALLBACK_SOURCE_CATALOG);

export interface UseSourceCatalogResult extends SourceCatalog {
  isLoading: boolean;
  isFetching: boolean;
  refetch: () => Promise<unknown>;
}

/**
 * Queries GET /api/capabilities via the shared capabilities cache and dynamically
 * merges backend sources & source_groups over FALLBACK_SOURCE_CATALOG so initial
 * render is synchronous with zero flash.
 */
export function useSourceCatalog(): UseSourceCatalogResult {
  const query = useRuntimeCapabilitiesQuery({ select: selectSourceCatalog });

  const catalog = query.data ?? FALLBACK_SOURCE_CATALOG;
  return {
    ...catalog,
    isLoading: query.isLoading,
    isFetching: query.isFetching,
    refetch: query.refetch,
  };
}

export function getSourceEntry(
  sourceSite: string | null | undefined,
  catalog: SourceCatalog = FALLBACK_SOURCE_CATALOG,
): SourceCatalogEntry | undefined {
  const key = String(sourceSite ?? '')
    .trim()
    .toLowerCase();
  if (!key) return undefined;
  return catalog.byKey[key];
}

export function getSourceCountryCode(
  sourceSite: string | null | undefined,
  catalog: SourceCatalog = FALLBACK_SOURCE_CATALOG,
): string | null {
  const entry = getSourceEntry(sourceSite, catalog);
  return entry ? entry.countryCode : null;
}

export interface FormatSourceLabelOptions {
  useOriginLabel?: boolean;
  pluralSocialPost?: boolean;
  fallback?: string;
  emptyFallback?: string;
}

export function formatSourceDisplayLabel(
  sourceSite: string | null | undefined,
  catalog: SourceCatalog = FALLBACK_SOURCE_CATALOG,
  options?: FormatSourceLabelOptions,
): string {
  const raw = typeof sourceSite === 'string' ? sourceSite.trim() : '';
  if (!raw) {
    return options?.emptyFallback ?? options?.fallback ?? '';
  }

  const normalized = raw.toLowerCase();
  const entry = catalog.byKey[normalized];
  if (entry) {
    return options?.useOriginLabel ? entry.originLabel : entry.label;
  }

  const nonSource = catalog.nonSourceOrigins.find(
    (origin) => origin.key === normalized,
  );
  if (nonSource) {
    return options?.pluralSocialPost && nonSource.pluralLabel
      ? nonSource.pluralLabel
      : nonSource.label;
  }

  return options?.fallback ?? raw;
}

export function isBrowserBackedSourceKey(
  sourceSite: string,
  catalog: SourceCatalog = FALLBACK_SOURCE_CATALOG,
): boolean {
  const entry = getSourceEntry(sourceSite, catalog);
  return entry ? entry.isBrowserBacked : false;
}

export interface GroupedSourcesBucket<T> {
  key: string;
  label: string;
  items: T[];
}

export interface GroupSourcesOptions {
  includeEmptyGroups?: boolean;
  includeOtherGroup?: boolean;
}

export function groupSources<
  T extends {
    source_site?: string;
    value?: string;
    id?: string;
    key?: string;
    group?: string;
    group_label?: string;
  },
>(
  items: readonly T[],
  catalog: SourceCatalog = FALLBACK_SOURCE_CATALOG,
  options?: GroupSourcesOptions,
): GroupedSourcesBucket<T>[] {
  const buckets = new Map<string, GroupedSourcesBucket<T>>();
  const orderedKeys: string[] = [];

  for (const group of catalog.groups) {
    orderedKeys.push(group.key);
    buckets.set(group.key, {
      key: group.key,
      label: group.label,
      items: [],
    });
  }

  if (options?.includeOtherGroup) {
    orderedKeys.push(OTHER_ORIGINS_GROUP_KEY);
    buckets.set(OTHER_ORIGINS_GROUP_KEY, {
      key: OTHER_ORIGINS_GROUP_KEY,
      label: OTHER_ORIGINS_GROUP_LABEL,
      items: [],
    });
  }

  for (const item of items) {
    const rawKey = (
      item.source_site ??
      item.value ??
      item.id ??
      item.key ??
      ''
    )
      .trim()
      .toLowerCase();
    const catalogEntry = rawKey ? catalog.byKey[rawKey] : undefined;
    const isNonSourceOrigin = catalog.nonSourceOrigins.some(
      (origin) => origin.key === rawKey,
    );

    const explicitGroup = item.group?.trim().toLowerCase();
    const resolvedGroup =
      explicitGroup ||
      catalogEntry?.group ||
      (isNonSourceOrigin ? OTHER_ORIGINS_GROUP_KEY : 'boards');

    const resolvedLabel =
      item.group_label?.trim() ||
      catalog.groupLabels[resolvedGroup] ||
      (resolvedGroup === OTHER_ORIGINS_GROUP_KEY
        ? OTHER_ORIGINS_GROUP_LABEL
        : Object.entries(SOURCE_GROUP_LABELS).find(
            ([key]) => key === resolvedGroup,
          )?.[1] ?? humanizeSlug(resolvedGroup));

    let bucket = buckets.get(resolvedGroup);
    if (!bucket) {
      bucket = {
        key: resolvedGroup,
        label: resolvedLabel,
        items: [],
      };
      buckets.set(resolvedGroup, bucket);
      orderedKeys.push(resolvedGroup);
    }
    bucket.items.push(item);
  }

  const result: GroupedSourcesBucket<T>[] = [];
  for (const key of orderedKeys) {
    const bucket = buckets.get(key);
    if (!bucket) continue;
    if (bucket.items.length > 0 || options?.includeEmptyGroups) {
      result.push(bucket);
    }
  }
  return result;
}

export function getFallbackPacingPresets(
  profile: 'polite' | 'balanced',
  catalog: SourceCatalog = FALLBACK_SOURCE_CATALOG,
): Record<string, PacingPresetValues> {
  const map: Record<string, PacingPresetValues> = {};
  for (const entry of catalog.sources) {
    map[entry.key] =
      profile === 'polite' ? { ...entry.politePacing } : { ...entry.balancedPacing };
  }
  return map;
}

export function getFallbackAllowedProxyModes(
  catalog: SourceCatalog = FALLBACK_SOURCE_CATALOG,
): Record<string, string[]> {
  const map: Record<string, string[]> = {};
  for (const entry of catalog.sources) {
    map[entry.key] = [...entry.allowedProxyModes];
  }
  return map;
}

export function buildSourceLabelMap(
  catalog: SourceCatalog = FALLBACK_SOURCE_CATALOG,
  options?: {
    includeNonSourceOrigins?: boolean;
    useOriginLabel?: boolean;
    pluralSocialPost?: boolean;
  },
): Record<string, string> {
  const map: Record<string, string> = {};
  for (const entry of catalog.sources) {
    map[entry.key] = options?.useOriginLabel ? entry.originLabel : entry.label;
  }
  if (options?.includeNonSourceOrigins) {
    for (const origin of catalog.nonSourceOrigins) {
      map[origin.key] =
        options?.pluralSocialPost && origin.pluralLabel
          ? origin.pluralLabel
          : origin.label;
    }
  }
  return map;
}
