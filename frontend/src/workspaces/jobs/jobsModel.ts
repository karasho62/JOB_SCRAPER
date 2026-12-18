import type { JobsRouteSearch } from '@/router';
import {
  FALLBACK_SOURCE_CATALOG,
  NON_SOURCE_ORIGINS,
  buildSourceLabelMap,
  formatSourceDisplayLabel,
  getSourceCountryCode,
  type SourceCatalog,
  type SourceOriginGroupKey,
} from '@/lib/sourceCatalog';
import {
  DEFAULT_INDUSTRY_CATALOG,
  findIndustryByCode,
} from '@/workspaces/companies/industryCatalog';
import type { CompanyIndustryGroup } from '@/workspaces/companies/types';
import type {
  AlternateSourceItem,
  BackendSourceSite,
  BaseJobSearchFilters,
  BaseJobSearchRequest,
  CountryCode,
  EffectiveCurrency,
  ExtendedFilterOptionsResponse,
  ExtendedJobSearchFacets,
  IndustryFacetEntry,
  IndustryOption,
  JobDetailRecord,
  JobListItem,
  JobSearchFacetOption,
  JobsFilterState,
  JobsSortBy,
  RecentSearchEntry,
  RequestErrorInfo,
  RetrievalMode,
  SavedSearchEntry,
  SkillOption,
  SourceSiteKey,
} from './types';

export interface SourceFacetOption {
  id: SourceSiteKey;
  label: string;
  group: SourceOriginGroupKey;
  groupLabel: string;
}

export function buildSourceFacetOptions(
  catalog: SourceCatalog = FALLBACK_SOURCE_CATALOG,
): SourceFacetOption[] {
  return [
    ...catalog.sources.map((entry) => ({
      id: entry.key as SourceSiteKey,
      label: entry.originLabel,
      group: entry.group as SourceOriginGroupKey,
      groupLabel: entry.groupLabel,
    })),
    ...catalog.nonSourceOrigins.map((origin) => ({
      id: origin.key as SourceSiteKey,
      label: origin.label,
      group: origin.group as SourceOriginGroupKey,
      groupLabel: origin.groupLabel,
    })),
  ];
}

export const SOURCE_OPTIONS: ReadonlyArray<SourceFacetOption> =
  buildSourceFacetOptions(FALLBACK_SOURCE_CATALOG);

export const RETRIEVAL_MODE_OPTIONS: ReadonlyArray<{
  value: RetrievalMode;
  label: string;
}> = [
  { value: 'hybrid', label: 'Hybrid' },
  { value: 'lexical', label: 'Lexical' },
  { value: 'semantic', label: 'Semantic' },
];

export const SORT_BY_OPTIONS: ReadonlyArray<{
  value: JobsSortBy;
  label: string;
}> = [
  { value: 'relevance', label: 'Relevance' },
  { value: 'posted_date_desc', label: 'Newest Posted' },
  { value: 'posted_date_asc', label: 'Oldest Posted' },
  { value: 'salary_desc', label: 'Salary: High to Low' },
  { value: 'salary_asc', label: 'Salary: Low to High' },
  { value: 'created_at_desc', label: 'Recently Added' },
  { value: 'experience_asc', label: 'Experience: Low to High' },
  { value: 'experience_desc', label: 'Experience: High to Low' },
];

const VALID_SORT_BY_VALUES = new Set<string>(
  SORT_BY_OPTIONS.map((option) => option.value),
);

export function normalizeSortBy(raw?: string | null): JobsSortBy {
  const normalized = String(raw ?? '').trim().toLowerCase();
  if (VALID_SORT_BY_VALUES.has(normalized)) {
    return normalized as JobsSortBy;
  }
  return 'relevance';
}

export const COUNTRY_OPTIONS: ReadonlyArray<{ value: CountryCode; label: string }> = [
  { value: 'ALL', label: 'All' },
  { value: 'HK', label: 'HK' },
  { value: 'SG', label: 'SG' },
];

export const CURRENCY_OPTIONS: ReadonlyArray<{
  value: EffectiveCurrency;
  label: string;
}> = [
  { value: '', label: 'Any currency' },
  { value: 'HKD', label: 'HKD' },
  { value: 'SGD', label: 'SGD' },
  { value: 'USD', label: 'USD' },
];

export const SOURCE_LABEL_MAP: Record<string, string> = buildSourceLabelMap(
  FALLBACK_SOURCE_CATALOG,
  { includeNonSourceOrigins: true, useOriginLabel: true },
);

const VALID_SOURCE_KEYS = new Set<string>(SOURCE_OPTIONS.map((item) => item.id));
export const BACKEND_SOURCE_SITES = new Set<BackendSourceSite>([
  ...(FALLBACK_SOURCE_CATALOG.sources.map(
    (entry) => entry.key,
  ) as BackendSourceSite[]),
  ...(NON_SOURCE_ORIGINS.map((origin) => origin.key) as BackendSourceSite[]),
]);
const SOURCE_SLUG_PATTERN = /^[a-z][a-z0-9_]{1,31}$/;

export const DEFAULT_JOBS_FILTERS: JobsFilterState = {
  q: '',
  retrievalMode: 'hybrid',
  sortBy: 'relevance',
  country: 'ALL',
  directOnly: false,
  foldDuplicates: true,
  industryL1: '',
  industryL2: '',
  sources: [],
  skillIds: [],
  companyId: '',
  companyName: '',
  categoryIds: [],
  currency: '',
  salaryMin: '',
  salaryMax: '',
  experienceMin: '',
  experienceMax: '',
  postedDateFrom: '',
  postedDateTo: '',
};

export const SAVED_SEARCHES_STORAGE_KEY = 'job_intelligence.jobs.saved_searches.v1';
export const RECENT_SEARCHES_STORAGE_KEY = 'job_intelligence.jobs.recent_searches.v1';
const MAX_SAVED_SEARCHES = 20;
const MAX_RECENT_SEARCHES = 8;

function splitCsvParam(raw?: string): string[] {
  if (!raw) return [];
  return Array.from(
    new Set(
      raw
        .split(',')
        .map((item) => item.trim())
        .filter(Boolean),
    ),
  );
}

export function normalizeCountry(raw?: string | null): CountryCode {
  const upper = String(raw ?? '').trim().toUpperCase();
  if (upper === 'HK' || upper === 'SG') return upper;
  return 'ALL';
}

export function normalizeCurrency(raw?: string | null): EffectiveCurrency {
  const upper = String(raw ?? '').trim().toUpperCase();
  if (upper === 'HKD' || upper === 'SGD' || upper === 'USD') return upper;
  return '';
}

export function filtersFromRouteSearch(search: JobsRouteSearch): JobsFilterState {
  const sources = splitCsvParam(search.source_site).filter(
    (value): value is SourceSiteKey => {
      const normalized = value.toLowerCase();
      return (
        VALID_SOURCE_KEYS.has(normalized) || SOURCE_SLUG_PATTERN.test(normalized)
      );
    },
  );
  const rawIndustry = search.industry?.trim() ?? '';
  const rawSubIndustry = search.sub_industry?.trim() ?? '';
  const resolved =
    !rawSubIndustry && rawIndustry
      ? findIndustryByCode(DEFAULT_INDUSTRY_CATALOG, rawIndustry)
      : null;
  const rawRetrievalMode = search.retrieval_mode?.trim().toLowerCase();
  const retrievalMode: RetrievalMode =
    rawRetrievalMode === 'lexical' ||
    rawRetrievalMode === 'semantic' ||
    rawRetrievalMode === 'hybrid'
      ? rawRetrievalMode
      : 'hybrid';

  return {
    ...DEFAULT_JOBS_FILTERS,
    q: search.q?.trim() ?? '',
    retrievalMode,
    sortBy: normalizeSortBy(search.sort_by),
    country: normalizeCountry(search.country),
    directOnly: Boolean(search.direct_only),
    foldDuplicates:
      search.fold_duplicates !== undefined
        ? Boolean(search.fold_duplicates)
        : true,
    industryL1: resolved ? resolved.l1Code : rawIndustry,
    industryL2: resolved?.l2Code ?? rawSubIndustry,
    sources: sources.map((item) => item.toLowerCase() as SourceSiteKey),
    skillIds: splitCsvParam(search.skill_ids),
    companyId: search.company_id?.trim() ?? '',
    companyName: search.company_name?.trim() ?? '',
    categoryIds: splitCsvParam(search.category),
    currency: normalizeCurrency(search.currency),
    salaryMin:
      typeof search.min_salary === 'number' &&
      Number.isFinite(search.min_salary) &&
      search.min_salary >= 0
        ? String(Math.floor(search.min_salary))
        : '',
    salaryMax:
      typeof search.max_salary === 'number' &&
      Number.isFinite(search.max_salary) &&
      search.max_salary >= 0
        ? String(Math.floor(search.max_salary))
        : '',
  };
}

export function routeSearchFromFilters(
  filters: JobsFilterState,
  extras?: { drawer?: 'add' | 'edit'; intake?: string; job_id?: string },
): JobsRouteSearch {
  const next: JobsRouteSearch = {};
  if (filters.q.trim()) next.q = filters.q.trim();
  if (filters.retrievalMode !== 'hybrid') {
    next.retrieval_mode = filters.retrievalMode;
  }
  if (filters.sortBy !== 'relevance') {
    next.sort_by = filters.sortBy;
  }
  if (filters.country !== 'ALL') next.country = filters.country;
  if (filters.directOnly) next.direct_only = true;
  if (!filters.foldDuplicates) next.fold_duplicates = false;
  if (filters.industryL1) next.industry = filters.industryL1;
  if (filters.industryL2) next.sub_industry = filters.industryL2;
  if (filters.sources.length > 0) next.source_site = filters.sources.join(',');
  if (filters.skillIds.length > 0) next.skill_ids = filters.skillIds.join(',');
  if (filters.companyId) {
    next.company_id = filters.companyId;
    if (filters.companyName.trim()) {
      next.company_name = filters.companyName.trim();
    }
  }
  if (filters.categoryIds.length > 0) next.category = filters.categoryIds.join(',');
  if (filters.currency) next.currency = filters.currency;

  const parsedMin = parseOptionalNonNegativeInt(filters.salaryMin);
  if (parsedMin !== null) next.min_salary = parsedMin;
  const parsedMax = parseOptionalNonNegativeInt(filters.salaryMax);
  if (parsedMax !== null) next.max_salary = parsedMax;

  if (extras?.drawer) next.drawer = extras.drawer;
  if (extras?.intake) next.intake = extras.intake;
  if (extras?.job_id) next.job_id = extras.job_id;
  return next;
}

export function parseOptionalNonNegativeInt(raw: string): number | null {
  const trimmed = raw.trim();
  if (!trimmed) return null;
  const value = Number(trimmed);
  if (!Number.isFinite(value) || value < 0) return null;
  return Math.floor(value);
}

export function parseStrictOptionalNonNegativeInt(raw: string): {
  valid: boolean;
  value: number | null;
} {
  const trimmed = raw.trim();
  if (!trimmed) return { valid: true, value: null };
  if (!/^\d+$/.test(trimmed)) return { valid: false, value: null };
  const parsed = Number(trimmed);
  if (!Number.isSafeInteger(parsed) || parsed < 0) {
    return { valid: false, value: null };
  }
  return { valid: true, value: parsed };
}

export type JobSearchRequestPayload = Omit<BaseJobSearchRequest, 'scope'> & {
  scope: {
    layers: NonNullable<BaseJobSearchRequest['scope']['layers']>;
  };
};

export function buildJobSearchRequest(
  filters: JobsFilterState,
  page: number,
  pageSize: number,
): JobSearchRequestPayload {
  const structuredFilters: BaseJobSearchFilters = {};

  if (filters.country !== 'ALL') {
    structuredFilters.country_code = filters.country;
  }
  if (filters.directOnly) {
    structuredFilters.direct_employers_only = true;
    structuredFilters.employer_kind = 'direct';
  }
  const selectedIndustryCode = (
    filters.industryL2 || filters.industryL1
  ).trim();
  if (selectedIndustryCode) {
    structuredFilters.company_industry_code = selectedIndustryCode;
    structuredFilters.company_industry_codes = [selectedIndustryCode];
  }
  if (filters.sources.length > 0) {
    if (
      filters.sources.length === 1 &&
      (BACKEND_SOURCE_SITES.has(filters.sources[0] as BackendSourceSite) ||
        SOURCE_SLUG_PATTERN.test(filters.sources[0]))
    ) {
      structuredFilters.source_site =
        filters.sources[0] as BaseJobSearchFilters['source_site'];
    } else {
      structuredFilters.source_sites =
        filters.sources as BaseJobSearchFilters['source_sites'];
    }
  }
  if (filters.skillIds.length > 0) {
    structuredFilters.skill_ids = filters.skillIds;
  }
  if (filters.companyId) {
    structuredFilters.company_id = filters.companyId;
  }
  if (filters.categoryIds.length > 0) {
    structuredFilters.source_classification_ids = filters.categoryIds;
  }
  if (filters.currency) {
    structuredFilters.effective_salary_currency = filters.currency;
  }

  const salaryMin = parseOptionalNonNegativeInt(filters.salaryMin);
  const salaryMax = parseOptionalNonNegativeInt(filters.salaryMax);
  if (salaryMin !== null) {
    structuredFilters.salary_min = salaryMin;
  }
  if (salaryMax !== null) {
    structuredFilters.salary_max = salaryMax;
  }

  const expMin = parseOptionalNonNegativeInt(filters.experienceMin);
  const expMax = parseOptionalNonNegativeInt(filters.experienceMax);
  if (expMin !== null) {
    structuredFilters.experience_years_from = expMin;
  }
  if (expMax !== null) {
    structuredFilters.experience_years_to = expMax;
  }

  if (filters.postedDateFrom.trim()) {
    structuredFilters.posted_date_from = filters.postedDateFrom.trim();
  }
  if (filters.postedDateTo.trim()) {
    structuredFilters.posted_date_to = filters.postedDateTo.trim();
  }

  const textExpression = filters.q.trim();
  const hasFilters =
    Boolean(textExpression) || Object.keys(structuredFilters).length > 0;

  return {
    scope: {
      layers: hasFilters
        ? [
            {
              client_id: 'primary',
              text_expression: textExpression,
              structured_filters: structuredFilters,
            },
          ]
        : [],
    },
    retrieval_mode: filters.retrievalMode,
    sort_by: filters.sortBy,
    page,
    page_size: pageSize,
    include_facets: true,
    fold_duplicates: filters.foldDuplicates,
  };
}

function normalizedSetSignature(
  values: readonly string[],
  caseInsensitive = false,
): string {
  return Array.from(
    new Set(
      values
        .map((item) => {
          const trimmed = item.trim();
          return caseInsensitive ? trimmed.toLowerCase() : trimmed;
        })
        .filter(Boolean),
    ),
  )
    .sort()
    .join('\u001f');
}

export function countUnappliedFilterChanges(
  draft: JobsFilterState,
  applied: JobsFilterState,
): number {
  let changes = 0;
  if (draft.q.trim() !== applied.q.trim()) changes += 1;
  if (draft.retrievalMode !== applied.retrievalMode) changes += 1;
  if (draft.sortBy !== applied.sortBy) changes += 1;
  if (draft.country !== applied.country) changes += 1;
  if (draft.directOnly !== applied.directOnly) changes += 1;
  if (draft.foldDuplicates !== applied.foldDuplicates) changes += 1;
  if (
    draft.industryL1.trim() !== applied.industryL1.trim() ||
    draft.industryL2.trim() !== applied.industryL2.trim()
  ) {
    changes += 1;
  }
  if (
    normalizedSetSignature(draft.sources, true) !==
    normalizedSetSignature(applied.sources, true)
  ) {
    changes += 1;
  }
  if (
    normalizedSetSignature(draft.skillIds, true) !==
    normalizedSetSignature(applied.skillIds, true)
  ) {
    changes += 1;
  }
  if (draft.companyId.trim() !== applied.companyId.trim()) changes += 1;
  if (
    normalizedSetSignature(draft.categoryIds, false) !==
    normalizedSetSignature(applied.categoryIds, false)
  ) {
    changes += 1;
  }
  if (draft.currency !== applied.currency) changes += 1;
  if (
    draft.salaryMin.trim() !== applied.salaryMin.trim() ||
    draft.salaryMax.trim() !== applied.salaryMax.trim()
  ) {
    changes += 1;
  }
  if (
    draft.experienceMin.trim() !== applied.experienceMin.trim() ||
    draft.experienceMax.trim() !== applied.experienceMax.trim()
  ) {
    changes += 1;
  }
  if (
    draft.postedDateFrom.trim() !== applied.postedDateFrom.trim() ||
    draft.postedDateTo.trim() !== applied.postedDateTo.trim()
  ) {
    changes += 1;
  }
  return changes;
}

export function areFiltersEqual(
  a: JobsFilterState,
  b: JobsFilterState,
): boolean {
  return countUnappliedFilterChanges(a, b) === 0;
}

export function hasActiveFilters(filters: JobsFilterState): boolean {
  return (
    Boolean(filters.q.trim()) ||
    filters.country !== 'ALL' ||
    filters.directOnly ||
    !filters.foldDuplicates ||
    Boolean(filters.industryL1) ||
    Boolean(filters.industryL2) ||
    filters.sources.length > 0 ||
    filters.skillIds.length > 0 ||
    Boolean(filters.companyId) ||
    filters.categoryIds.length > 0 ||
    Boolean(filters.currency) ||
    Boolean(filters.salaryMin.trim()) ||
    Boolean(filters.salaryMax.trim()) ||
    Boolean(filters.experienceMin.trim()) ||
    Boolean(filters.experienceMax.trim()) ||
    Boolean(filters.postedDateFrom.trim()) ||
    Boolean(filters.postedDateTo.trim())
  );
}

export function countActiveFacetFilters(filters: JobsFilterState): number {
  let count = 0;
  if (filters.country !== 'ALL') count += 1;
  if (filters.directOnly) count += 1;
  if (!filters.foldDuplicates) count += 1;
  if (filters.industryL1 || filters.industryL2) count += 1;
  count += filters.sources.length;
  count += filters.skillIds.length;
  if (filters.companyId) count += 1;
  count += filters.categoryIds.length;
  if (filters.currency || filters.salaryMin.trim() || filters.salaryMax.trim()) {
    count += 1;
  }
  if (filters.experienceMin.trim() || filters.experienceMax.trim()) count += 1;
  if (filters.postedDateFrom.trim() || filters.postedDateTo.trim()) count += 1;
  return count;
}

export function formatSourceLabel(
  raw?: string | null,
  catalog: SourceCatalog = FALLBACK_SOURCE_CATALOG,
): string {
  return formatSourceDisplayLabel(raw, catalog, {
    useOriginLabel: true,
    emptyFallback: 'Source',
  });
}

export function resolveJobSourceKey(job: JobListItem | JobDetailRecord): string | null {
  const normalizedJobOrigin = job.job_origin?.trim().toLowerCase() ?? '';
  const normalizedOrigin = job.origin?.trim().toLowerCase() ?? '';
  if (normalizedJobOrigin === 'social_post' || normalizedOrigin === 'social_post') {
    return 'social_post';
  }
  if (job.source_site) return job.source_site.toLowerCase();
  if (
    normalizedOrigin === 'manual' ||
    normalizedOrigin === 'manual_entry' ||
    normalizedJobOrigin === 'manual' ||
    normalizedJobOrigin === 'manual_entry'
  ) {
    return 'manual';
  }
  if (normalizedJobOrigin && normalizedJobOrigin !== 'source') {
    return normalizedJobOrigin;
  }
  if (normalizedOrigin && normalizedOrigin !== 'source') {
    return normalizedOrigin;
  }
  const pathSource = job.source_classification_paths?.[0]?.source_site;
  if (pathSource) return pathSource.toLowerCase();
  const jobIdPrefix = job.job_id?.split(':')[0]?.toLowerCase();
  if (jobIdPrefix && SOURCE_LABEL_MAP[jobIdPrefix]) return jobIdPrefix;
  return null;
}

export function resolveJobCountry(job: JobListItem | JobDetailRecord): string | null {
  if (job.country_code) return job.country_code.trim().toUpperCase();
  if (job.country) return job.country.trim().toUpperCase();
  const source = resolveJobSourceKey(job);
  if (source === 'jobstreet_sg') return 'SG';
  const loc = (job.location ?? '').toLowerCase();
  if (loc.includes('singapore')) return 'SG';
  if (loc.includes('hong kong') || loc.includes('kowloon') || loc.includes('central')) {
    return 'HK';
  }
  if (source && source !== 'linkedin') {
    return getSourceCountryCode(source);
  }
  return null;
}

export interface FormattedSalary {
  text: string;
  currency: string | null;
  inferred: boolean;
  inferredBadge: string | null;
  isNormalizedMonthly: boolean;
  rawSalaryEvidence: string | null;
}

function parseFiniteNonNegativeNumber(value: unknown): number | null {
  return typeof value === 'number' && Number.isFinite(value) && value >= 0
    ? value
    : null;
}

function formatCompactMoney(amount: number): string {
  if (amount >= 1000 && amount % 1000 === 0) {
    return `${amount / 1000}k`;
  }
  return amount.toLocaleString('en-US');
}

function formatNumericSalaryBounds(
  minVal: number | null,
  maxVal: number | null,
  currency: string | null,
  suffix = '',
): string {
  const [lo, hi] =
    minVal !== null && maxVal !== null && minVal > maxVal
      ? [maxVal, minVal]
      : [minVal, maxVal];
  const rangeText =
    lo !== null && lo === hi
      ? formatCompactMoney(lo)
      : lo !== null && hi !== null
        ? `${formatCompactMoney(lo)}–${formatCompactMoney(hi)}`
        : lo !== null
          ? `${formatCompactMoney(lo)}+`
          : `Up to ${formatCompactMoney(hi as number)}`;
  const prefix = currency ? `${currency} ` : '';
  return `${prefix}${rangeText}${suffix}`;
}

export function formatJobSalary(
  job: JobListItem | JobDetailRecord,
): FormattedSalary | null {
  const rawCurrency = job.salary_currency?.trim().toUpperCase() || null;
  const currency =
    (
      job.effective_salary_currency ??
      job.effective_currency ??
      job.salary_currency ??
      ''
    )
      .trim()
      .toUpperCase() || null;
  const inferred = Boolean(job.currency_inferred);

  const normMin = parseFiniteNonNegativeNumber(job.normalized_monthly_salary_min);
  const normMax = parseFiniteNonNegativeNumber(job.normalized_monthly_salary_max);
  const rawMin = parseFiniteNonNegativeNumber(job.salary_min);
  const rawMax = parseFiniteNonNegativeNumber(job.salary_max);
  const trimmedRawSalary = job.salary_range?.trim() ?? '';
  const usableRawSalary =
    trimmedRawSalary && !/^(?:n\/?a|none|null|-{1,2}|—)$/i.test(trimmedRawSalary)
      ? trimmedRawSalary
      : null;

  // Never combine monthly and raw (possibly annual or hourly) bounds.
  const monthly = normMin !== null || normMax !== null;
  const minVal = monthly ? normMin : rawMin;
  const maxVal = monthly ? normMax : rawMax;

  if (minVal !== null || maxVal !== null) {
    const text = formatNumericSalaryBounds(
      minVal,
      maxVal,
      currency,
      monthly ? '/mo' : '',
    );
    let rawSalaryEvidence: string | null = null;
    if (monthly) {
      if (usableRawSalary) {
        rawSalaryEvidence = usableRawSalary;
      } else if (
        (rawMin !== null || rawMax !== null) &&
        (rawMin !== normMin ||
          rawMax !== normMax ||
          Boolean(job.salary_period && job.salary_period !== 'month'))
      ) {
        const periodSuffix = job.salary_period ? `/${job.salary_period}` : '';
        rawSalaryEvidence = formatNumericSalaryBounds(
          rawMin,
          rawMax,
          rawCurrency,
          periodSuffix,
        );
      }
    }
    return {
      text,
      currency,
      inferred,
      inferredBadge: inferred && currency ? `~${currency}` : inferred ? '~inferred' : null,
      isNormalizedMonthly: monthly,
      rawSalaryEvidence,
    };
  }

  if (usableRawSalary) {
    return {
      text: usableRawSalary,
      currency,
      inferred,
      inferredBadge: inferred && currency ? `~${currency}` : inferred ? '~inferred' : null,
      isNormalizedMonthly: false,
      rawSalaryEvidence: null,
    };
  }

  return null;
}

export function getAlternateSources(
  job: JobListItem | JobDetailRecord,
): AlternateSourceItem[] {
  const combined = [
    ...(job.alternate_sources ?? []),
    ...(job.suspected_duplicates ?? []),
  ];
  const seen = new Set<string>();
  const result: AlternateSourceItem[] = [];
  for (const item of combined) {
    const key =
      item.id ||
      item.job_id ||
      item.original_job_url ||
      item.url ||
      `${item.source_site ?? ''}:${item.title ?? ''}`;
    if (!key || seen.has(key)) continue;
    seen.add(key);
    result.push(item);
  }
  return result;
}

export interface JobSkillChip {
  id: string;
  label: string;
}

export function getJobSkillChips(job: JobListItem | JobDetailRecord): JobSkillChip[] {
  const chips: JobSkillChip[] = [];
  const seen = new Set<string>();
  const structuredSkills = job.skill_state?.skills ?? [];

  if (structuredSkills.length > 0) {
    for (const item of structuredSkills) {
      const code = String(item.code ?? '').trim();
      const name = String(item.name ?? '').trim();
      if (!code) continue;
      const codeKey = code.toLowerCase();
      const nameKey = name.toLowerCase();
      if (seen.has(codeKey) || (nameKey && seen.has(nameKey))) continue;
      seen.add(codeKey);
      if (nameKey) seen.add(nameKey);
      chips.push({ id: code, label: name || code });
    }
    return chips;
  }

  for (const rawSkill of job.skills ?? []) {
    const trimmed = String(rawSkill ?? '').trim();
    if (!trimmed || seen.has(trimmed.toLowerCase())) continue;
    seen.add(trimmed.toLowerCase());
    chips.push({ id: trimmed.toLowerCase(), label: trimmed });
  }

  return chips;
}

export function isSocialPostJob(job: JobListItem | JobDetailRecord): boolean {
  return (
    job.job_origin === 'social_post' ||
    job.origin === 'social_post' ||
    job.source_site === 'social_post' ||
    Boolean(job.hiring_contact_evidence)
  );
}

export function isManualEditableJob(job: JobListItem | JobDetailRecord): boolean {
  return (
    Boolean(job.manual_editable) ||
    job.origin === 'manual' ||
    job.origin === 'manual_entry' ||
    job.job_origin === 'manual' ||
    job.job_origin === 'manual_entry' ||
    job.source_site === 'manual'
  );
}

export { getSafeHttpUrl } from '@/lib/externalUrl';

export function formatExperienceRange(
  minYears?: number | null,
  maxYears?: number | null,
): string | null {
  const minVal = parseFiniteNonNegativeNumber(minYears);
  const maxVal = parseFiniteNonNegativeNumber(maxYears);
  if (minVal !== null && maxVal !== null) {
    const [lo, hi] = minVal <= maxVal ? [minVal, maxVal] : [maxVal, minVal];
    return lo === hi ? `${lo} yr${lo === 1 ? '' : 's'}` : `${lo}–${hi} yrs`;
  }
  if (minVal !== null) return `${minVal}+ yrs`;
  if (maxVal !== null) return `Up to ${maxVal} yrs`;
  return null;
}

export function formatShortDate(raw?: string | null): string | null {
  if (typeof raw !== 'string') return null;
  const trimmed = raw.trim();
  if (!trimmed) return null;
  const parsed = new Date(trimmed);
  if (Number.isNaN(parsed.getTime())) return null;
  return parsed.toLocaleDateString('en-US', {
    year: 'numeric',
    month: 'short',
    day: 'numeric',
  });
}

export function resolveIndustryFilterLabel(
  industryL1: string,
  industryL2: string,
  catalog: readonly CompanyIndustryGroup[] = DEFAULT_INDUSTRY_CATALOG,
): string | null {
  const code = (industryL2 || industryL1).trim();
  if (!code) return null;
  const resolved = findIndustryByCode(catalog, code);
  if (resolved) {
    return resolved.l2Label
      ? `${resolved.l1Label} › ${resolved.l2Label}`
      : resolved.l1Label;
  }
  if (industryL2 && industryL1) return `${industryL1} › ${industryL2}`;
  return industryL2 || industryL1;
}

export function resolveJobIndustryLabel(
  job: Pick<
    JobListItem,
    'company_industry_code' | 'company_industry_l1' | 'company_industry_l2'
  >,
  catalog: readonly CompanyIndustryGroup[] = DEFAULT_INDUSTRY_CATALOG,
): string | null {
  if (job.company_industry_code) {
    const resolved = findIndustryByCode(catalog, job.company_industry_code);
    if (resolved) {
      return resolved.l2Label
        ? `${resolved.l1Label} › ${resolved.l2Label}`
        : resolved.l1Label;
    }
  }
  if (job.company_industry_l1) {
    return job.company_industry_l2
      ? `${job.company_industry_l1} › ${job.company_industry_l2}`
      : job.company_industry_l1;
  }
  return job.company_industry_code ?? null;
}

export function buildIndustryOptions(
  industryCatalog: readonly CompanyIndustryGroup[] = DEFAULT_INDUSTRY_CATALOG,
  facets?: ExtendedJobSearchFacets | null,
  filterMeta?: ExtendedFilterOptionsResponse | null,
): IndustryOption[] {
  const facetCountsByCode = new Map<string, number>();
  const extraFacets: Array<JobSearchFacetOption | IndustryFacetEntry | string> = [];

  for (const item of facets?.company_industries ?? []) {
    if (typeof item === 'string') {
      extraFacets.push(item);
      continue;
    }
    const facetLike = item as JobSearchFacetOption & IndustryFacetEntry;
    if (facetLike.id && typeof facetLike.count === 'number') {
      facetCountsByCode.set(facetLike.id.trim(), facetLike.count);
    }
    extraFacets.push(item);
  }

  const byKey = new Map<string, IndustryOption>();
  const knownCodes = new Set<string>();

  for (const group of industryCatalog) {
    knownCodes.add(group.code);
    const l1Count = facetCountsByCode.get(group.code);
    const l1Key = `${group.code}::`;
    byKey.set(l1Key, {
      key: l1Key,
      code: group.code,
      parentCode: null,
      level: 1,
      l1: group.code,
      l1Label: group.label,
      l2: null,
      l2Label: null,
      label: group.label,
      labelZh: group.labelZh,
      count: l1Count,
    });

    for (const sub of group.subSectors) {
      knownCodes.add(sub.code);
      const subKey = `${group.code}::${sub.code}`;
      byKey.set(subKey, {
        key: subKey,
        code: sub.code,
        parentCode: group.code,
        level: 2,
        l1: group.code,
        l1Label: group.label,
        l2: sub.code,
        l2Label: sub.label,
        label: `${group.label} › ${sub.label}`,
        labelZh: sub.labelZh,
        count: facetCountsByCode.get(sub.code),
      });
    }
  }

  // Merge any facet/filter entries whose codes are not in the catalog
  const ingestExtra = (
    items?: Array<JobSearchFacetOption | IndustryFacetEntry | string> | null,
  ) => {
    for (const item of items ?? []) {
      if (typeof item === 'string') {
        const parts = item.split(/\s*(?:>|›|\/)\s*/).filter(Boolean);
        if (parts.length === 0) continue;
        const l1 = parts[0].trim();
        const l2 = parts.length >= 2 ? parts.slice(1).join(' / ').trim() : null;
        if (knownCodes.has(l2 ?? l1)) continue;
        const key = l2 ? `${l1}::${l2}` : `${l1}::`;
        if (!byKey.has(key)) {
          byKey.set(key, {
            key,
            code: l2 ?? l1,
            parentCode: l2 ? l1 : null,
            level: l2 ? 2 : 1,
            l1,
            l1Label: l1,
            l2,
            l2Label: l2,
            label: l2 ? `${l1} › ${l2}` : l1,
          });
        }
        continue;
      }

      const facetLike = item as JobSearchFacetOption & IndustryFacetEntry;
      if (facetLike.id && knownCodes.has(facetLike.id.trim())) {
        continue;
      }
      if (facetLike.id && facetLike.label) {
        const code = facetLike.id.trim();
        const parentCode = facetLike.parent_id?.trim() || null;
        const parentResolved = parentCode
          ? findIndustryByCode(industryCatalog, parentCode)
          : null;
        const l1 = parentCode ?? code;
        const l1Label = parentResolved?.l1Label ?? parentCode ?? facetLike.label;
        const l2 = parentCode ? code : null;
        const l2Label = parentCode ? facetLike.label : null;
        const key = l2 ? `${l1}::${l2}` : `${l1}::`;
        byKey.set(key, {
          key,
          code,
          parentCode,
          level: parentCode ? 2 : 1,
          l1,
          l1Label,
          l2,
          l2Label,
          label: l2Label ? `${l1Label} › ${l2Label}` : l1Label,
          count: facetLike.count,
        });
        continue;
      }
      if (facetLike.l1) {
        const l1 = facetLike.l1.trim();
        const l2 = facetLike.l2?.trim() || null;
        const key = l2 ? `${l1}::${l2}` : `${l1}::`;
        if (!byKey.has(key)) {
          byKey.set(key, {
            key,
            code: l2 ?? l1,
            parentCode: l2 ? l1 : null,
            level: l2 ? 2 : 1,
            l1,
            l1Label: l1,
            l2,
            l2Label: l2,
            label: l2 ? `${l1} › ${l2}` : l1,
            count: facetLike.count,
          });
        }
      }
    }
  };

  ingestExtra(extraFacets);
  ingestExtra(facets?.industries);
  ingestExtra(filterMeta?.company_industries);

  return Array.from(byKey.values());
}

export function mergeSkillOptions(
  treeSkills: SkillOption[],
  facetSkills?: JobSearchFacetOption[] | null,
  filterMetaSkills?: ExtendedFilterOptionsResponse['skills'],
): SkillOption[] {
  const byId = new Map<string, SkillOption>();

  for (const item of treeSkills) {
    byId.set(item.id.toLowerCase(), item);
  }
  for (const item of filterMetaSkills ?? []) {
    const id = (item.code ?? item.id ?? item.name ?? '').trim();
    if (!id) continue;
    const key = id.toLowerCase();
    if (!byId.has(key)) {
      byId.set(key, {
        id,
        code: id,
        name: (item.name ?? id).trim(),
        category: item.category ?? null,
      });
    }
  }
  for (const facet of facetSkills ?? []) {
    const id = facet.id.trim();
    if (!id) continue;
    const key = id.toLowerCase();
    const existing = byId.get(key);
    byId.set(key, {
      id: existing?.id ?? id,
      code: existing?.code ?? id,
      name: existing?.name ?? facet.label,
      category: existing?.category ?? null,
      count: facet.count,
    });
  }

  return Array.from(byId.values()).sort((a, b) => {
    if (typeof b.count === 'number' && typeof a.count === 'number' && b.count !== a.count) {
      return b.count - a.count;
    }
    return a.name.localeCompare(b.name);
  });
}

export function summarizeFilterState(filters: JobsFilterState): string {
  const parts: string[] = [];
  if (filters.q.trim()) parts.push(`“${filters.q.trim()}”`);
  if (filters.country !== 'ALL') parts.push(filters.country);
  if (filters.directOnly) parts.push('Direct only');
  if (!filters.foldDuplicates) parts.push('Unfolded');
  const industryLabel = resolveIndustryFilterLabel(
    filters.industryL1,
    filters.industryL2,
  );
  if (industryLabel) {
    parts.push(industryLabel);
  }
  if (filters.sources.length > 0) {
    parts.push(filters.sources.map((src) => formatSourceLabel(src)).join(', '));
  }
  if (filters.skillIds.length > 0) {
    parts.push(`Skills: ${filters.skillIds.join(', ')}`);
  }
  if (filters.companyName || filters.companyId) {
    parts.push(`Company: ${filters.companyName || filters.companyId}`);
  }
  if (filters.currency || filters.salaryMin || filters.salaryMax) {
    const curr = filters.currency || 'Any';
    const range = [filters.salaryMin, filters.salaryMax].filter(Boolean).join('–');
    parts.push(range ? `${curr} ${range}/mo` : curr);
  }
  return parts.length > 0 ? parts.join(' · ') : 'All jobs';
}

export function readSavedSearches(): SavedSearchEntry[] {
  try {
    const raw = window.localStorage.getItem(SAVED_SEARCHES_STORAGE_KEY);
    if (!raw) return [];
    const parsed = JSON.parse(raw);
    if (!Array.isArray(parsed)) return [];
    return parsed
      .filter(
        (entry): entry is SavedSearchEntry =>
          Boolean(entry) &&
          typeof entry.id === 'string' &&
          typeof entry.name === 'string' &&
          Boolean(entry.filters),
      )
      .map((entry) => ({
        ...entry,
        filters: { ...DEFAULT_JOBS_FILTERS, ...entry.filters },
      }));
  } catch {
    return [];
  }
}

export function writeSavedSearches(entries: SavedSearchEntry[]): SavedSearchEntry[] {
  const trimmed = entries.slice(0, MAX_SAVED_SEARCHES);
  try {
    window.localStorage.setItem(SAVED_SEARCHES_STORAGE_KEY, JSON.stringify(trimmed));
  } catch {
    // Graceful degradation when localStorage is unavailable or full.
  }
  return trimmed;
}

export function readRecentSearches(): RecentSearchEntry[] {
  try {
    const raw = window.localStorage.getItem(RECENT_SEARCHES_STORAGE_KEY);
    if (!raw) return [];
    const parsed = JSON.parse(raw);
    if (!Array.isArray(parsed)) return [];
    return parsed
      .filter(
        (entry): entry is RecentSearchEntry =>
          Boolean(entry) &&
          typeof entry.id === 'string' &&
          typeof entry.label === 'string' &&
          Boolean(entry.filters),
      )
      .map((entry) => ({
        ...entry,
        filters: { ...DEFAULT_JOBS_FILTERS, ...entry.filters },
      }));
  } catch {
    return [];
  }
}

export function recordRecentSearch(filters: JobsFilterState): RecentSearchEntry[] {
  if (!hasActiveFilters(filters)) return readRecentSearches();
  const label = summarizeFilterState(filters);
  const current = readRecentSearches();
  const {
    retrievalMode: _ignoredMode,
    sortBy: _ignoredSortBy,
    ...comparableFilters
  } = filters;
  const signature = JSON.stringify(comparableFilters);
  const deduped = current.filter((entry) => {
    const {
      retrievalMode: _entryMode,
      sortBy: _entrySortBy,
      ...entryComparable
    } = entry.filters;
    return JSON.stringify(entryComparable) !== signature;
  });
  const next: RecentSearchEntry[] = [
    {
      id: `recent-${Date.now()}-${Math.random().toString(16).slice(2, 8)}`,
      label,
      filters: { ...filters },
      executedAt: new Date().toISOString(),
    },
    ...deduped,
  ].slice(0, MAX_RECENT_SEARCHES);

  try {
    window.localStorage.setItem(RECENT_SEARCHES_STORAGE_KEY, JSON.stringify(next));
  } catch {
    // Ignore storage quota issues.
  }
  return next;
}

export function extractRequestError(
  error: unknown,
  fallbackMessage = 'Unable to load job data right now.',
): RequestErrorInfo {
  if (!error || typeof error !== 'object') {
    return {
      message: fallbackMessage,
      requestId: null,
      status: null,
      code: null,
    };
  }

  const candidate = error as {
    message?: unknown;
    requestId?: unknown;
    status?: unknown;
    code?: unknown;
  };
  const message =
    typeof candidate.message === 'string' && candidate.message.trim()
      ? candidate.message.trim()
      : fallbackMessage;
  const requestId =
    typeof candidate.requestId === 'string' && candidate.requestId.trim()
      ? candidate.requestId.trim()
      : null;
  const status = typeof candidate.status === 'number' ? candidate.status : null;
  const code =
    typeof candidate.code === 'string' && candidate.code.trim()
      ? candidate.code.trim()
      : null;

  return { message, requestId, status, code };
}


/** The API total counts source postings, including folded alternates. */
export function jobPageSummary(
  jobs: JobListItem[],
  total: number,
  page: number,
  pageSize: number,
  totalPages: number,
) {
  if (!total) return { label: '0 jobs', pageCount: 1 };
  const represented = new Set<string>();
  for (const job of jobs) {
    if (job.job_id) represented.add(job.job_id);
    for (const alt of job.alternate_sources ?? []) {
      if (alt.job_id) represented.add(alt.job_id);
    }
  }
  const pageCount = page === 1 && represented.size === total ? 1 : Math.max(1, totalPages);
  const formattedTotal = total.toLocaleString('en-US');
  if (
    jobs.length === 0 ||
    page > pageCount ||
    represented.size > jobs.length ||
    jobs.length < Math.min(pageSize, total - (page - 1) * pageSize)
  ) {
    const cards = jobs.length === 1 ? '1 card' : jobs.length + ' cards';
    return { label: cards + ' on this page · ' + formattedTotal + ' source postings', pageCount };
  }
  const start = (page - 1) * pageSize + 1;
  const end = Math.min(page * pageSize, total);
  return { label: 'Showing ' + start + '–' + end + ' of ' + formattedTotal + ' jobs', pageCount };
}
