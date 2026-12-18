import * as React from 'react';
import { useNavigate, useSearch } from '@tanstack/react-router';
import {
  AlertCircle,
  Briefcase,
  Building2,
  ChevronLeft,
  ChevronRight,
  Loader2,
  MapPin,
  RefreshCw,
  Search,
  SlidersHorizontal,
  Sparkles,
  UserCheck,
  X,
} from 'lucide-react';
import type { CompaniesRouteSearch } from '@/router';
import {
  Badge,
  Button,
  Input,
  NativeSelect,
  Tabs,
  TabsList,
  TabsTrigger,
  TechnicalDetails,
} from '@/components/ui';
import { EmployerDetailSheet } from './EmployerDetailSheet';
import {
  extractErrorInfo,
  filterCanonicalEmployers,
  findIndustryByCode,
  formatIndustryDisplay,
  formatSourceSiteLabel,
  normalizeCanonicalEmployers,
} from './industryCatalog';
import {
  isActiveEnrichmentRun,
  isFailedEnrichmentRun,
  useCompaniesListQuery,
  useCompanyDetailQuery,
  useCompanyEnrichmentRunQuery,
  useCompanyIndustriesQuery,
  useEnrichSingleCompanyMutation,
  useRetryFailedCompanyEnrichmentMutation,
  useStartCompanyEnrichmentMutation,
  useUpdateCompanyClassificationMutation,
} from './useCompanies';
import type {
  CanonicalEmployerView,
  CompaniesListResponse,
  CompanyClassificationPayload,
  CompanyStatusFilter,
  CountryFilter,
  EmployerKindFilter,
} from './types';

const PAGE_SIZE = 25;
const SEARCH_DEBOUNCE_MS = 200;
const DEFAULT_ENRICH_BATCH_SIZE = 10;
const MIN_ENRICH_BATCH_SIZE = 1;
const MAX_ENRICH_BATCH_SIZE = 50;

export interface CompaniesWorkspaceProps {
  /** Optional override for enrichment run polling interval (defaults to 2500ms). */
  enrichmentPollIntervalMs?: number;
}

function normalizeCountryParam(value: string | undefined): CountryFilter {
  const upper = (value ?? '').trim().toUpperCase();
  if (upper === 'HK' || upper === 'SG') return upper;
  return 'all';
}

function normalizeKindParam(value: string | undefined): EmployerKindFilter {
  const lower = (value ?? '').trim().toLowerCase();
  if (lower === 'direct' || lower === 'agency') return lower;
  return 'all';
}

function buildJobsHref(employer: CanonicalEmployerView): string {
  const params = new URLSearchParams();
  params.set('company_id', employer.primaryCompanyId);
  params.set('company_name', employer.name);
  return `#/jobs?${params.toString()}`;
}

export function CompaniesWorkspace({
  enrichmentPollIntervalMs,
}: CompaniesWorkspaceProps = {}) {
  const routeSearch = useSearch({ strict: false }) as CompaniesRouteSearch;
  const navigate = useNavigate();

  const industriesQuery = useCompanyIndustriesQuery();
  const industryCatalog = industriesQuery.data;

  // Derive initial industry L1/L2 from route search param (?industry=...)
  const resolvedRouteIndustry = React.useMemo(
    () => findIndustryByCode(industryCatalog, routeSearch.industry),
    [industryCatalog, routeSearch.industry],
  );

  const [searchInput, setSearchInput] = React.useState(routeSearch.q ?? '');
  const [debouncedQuery, setDebouncedQuery] = React.useState(
    routeSearch.q ?? '',
  );
  const [statusFilter, setStatusFilter] =
    React.useState<CompanyStatusFilter>('all');
  const [employerKindFilter, setEmployerKindFilter] =
    React.useState<EmployerKindFilter>(() =>
      normalizeKindParam(routeSearch.employer_kind),
    );
  const [countryFilter, setCountryFilter] = React.useState<CountryFilter>(() =>
    normalizeCountryParam(routeSearch.country),
  );
  const [industryL1, setIndustryL1] = React.useState<string>(
    () => resolvedRouteIndustry?.l1Code ?? '',
  );
  const [industryL2, setIndustryL2] = React.useState<string>(
    () => resolvedRouteIndustry?.l2Code ?? '',
  );
  const [page, setPage] = React.useState(1);
  const [selectedEmployerKey, setSelectedEmployerKey] = React.useState<
    string | null
  >(routeSearch.company_id ?? null);
  const [emptyRunNotice, setEmptyRunNotice] = React.useState(false);
  const [enrichBatchSize, setEnrichBatchSize] = React.useState(
    String(DEFAULT_ENRICH_BATCH_SIZE),
  );
  const [enrichingCompanyIds, setEnrichingCompanyIds] = React.useState<
    Set<string>
  >(() => new Set());
  const enrichingCompanyIdsRef = React.useRef<Set<string>>(new Set());
  const runActionLockRef = React.useRef(false);
  const [cardEnrichErrors, setCardEnrichErrors] = React.useState<
    Record<string, ReturnType<typeof extractErrorInfo>>
  >({});

  const updateRouteSearch = React.useCallback(
    (patch: Partial<CompaniesRouteSearch>) => {
      void navigate({
        to: '/companies',
        replace: true,
        search: (prev) => {
          const next: CompaniesRouteSearch = {
            ...(prev as CompaniesRouteSearch),
            ...patch,
          };
          if (!next.q) delete next.q;
          if (!next.company_id) delete next.company_id;
          if (!next.country) delete next.country;
          if (!next.employer_kind) delete next.employer_kind;
          if (!next.industry) delete next.industry;
          return next;
        },
      });
    },
    [navigate],
  );

  // Sync external URL navigation (including browser Back/Forward clearing params) into local state
  const prevRouteQRef = React.useRef(routeSearch.q ?? '');
  React.useEffect(() => {
    const nextQ = routeSearch.q ?? '';
    if (nextQ !== prevRouteQRef.current) {
      prevRouteQRef.current = nextQ;
      setSearchInput(nextQ);
      setDebouncedQuery(nextQ);
      setPage(1);
    }
  }, [routeSearch.q]);

  const prevRouteCompanyIdRef = React.useRef<string | null>(
    routeSearch.company_id ?? null,
  );
  React.useEffect(() => {
    const nextCompanyId = routeSearch.company_id ?? null;
    if (nextCompanyId !== prevRouteCompanyIdRef.current) {
      prevRouteCompanyIdRef.current = nextCompanyId;
      setSelectedEmployerKey(nextCompanyId);
    }
  }, [routeSearch.company_id]);

  const prevRouteCountryRef = React.useRef<CountryFilter>(
    normalizeCountryParam(routeSearch.country),
  );
  React.useEffect(() => {
    const nextCountry = normalizeCountryParam(routeSearch.country);
    if (nextCountry !== prevRouteCountryRef.current) {
      prevRouteCountryRef.current = nextCountry;
      setCountryFilter(nextCountry);
      setPage(1);
    }
  }, [routeSearch.country]);

  const prevRouteKindRef = React.useRef<EmployerKindFilter>(
    normalizeKindParam(routeSearch.employer_kind),
  );
  React.useEffect(() => {
    const nextKind = normalizeKindParam(routeSearch.employer_kind);
    if (nextKind !== prevRouteKindRef.current) {
      prevRouteKindRef.current = nextKind;
      setEmployerKindFilter(nextKind);
      setPage(1);
    }
  }, [routeSearch.employer_kind]);

  // Sync ?industry=... once async taxonomy loads and when cleared on browser Back
  const syncedRouteIndustryRef = React.useRef<string>(
    resolvedRouteIndustry ? (routeSearch.industry ?? '') : '',
  );
  React.useEffect(() => {
    const nextIndustry = routeSearch.industry ?? '';
    if (!nextIndustry) {
      if (syncedRouteIndustryRef.current !== '') {
        syncedRouteIndustryRef.current = '';
        setIndustryL1('');
        setIndustryL2('');
        setPage(1);
      }
      return;
    }
    if (
      resolvedRouteIndustry &&
      syncedRouteIndustryRef.current !== nextIndustry
    ) {
      syncedRouteIndustryRef.current = nextIndustry;
      setIndustryL1(resolvedRouteIndustry.l1Code);
      setIndustryL2(resolvedRouteIndustry.l2Code ?? '');
      setPage(1);
    }
  }, [routeSearch.industry, resolvedRouteIndustry]);

  // Debounce search query and sync to URL without ever locking input
  React.useEffect(() => {
    const trimmed = searchInput.trim();
    if (trimmed === debouncedQuery) return undefined;
    const timer = window.setTimeout(() => {
      setDebouncedQuery(trimmed);
      setPage(1);
      if ((trimmed || undefined) !== routeSearch.q) {
        prevRouteQRef.current = trimmed;
        updateRouteSearch({ q: trimmed || undefined });
      }
    }, SEARCH_DEBOUNCE_MS);
    return () => window.clearTimeout(timer);
  }, [searchInput, debouncedQuery, routeSearch.q, updateRouteSearch]);

  const queryParams = React.useMemo(
    () => ({
      q: debouncedQuery,
      status: statusFilter,
      employerKind: employerKindFilter,
      country: countryFilter,
      industryL1,
      industryL2,
      page,
      pageSize: PAGE_SIZE,
    }),
    [
      debouncedQuery,
      statusFilter,
      employerKindFilter,
      countryFilter,
      industryL1,
      industryL2,
      page,
    ],
  );

  const companiesQuery = useCompaniesListQuery(queryParams);
  const [lastAcceptedList, setLastAcceptedList] =
    React.useState<CompaniesListResponse | null>(null);
  React.useEffect(() => {
    if (companiesQuery.data && !companiesQuery.isPlaceholderData) {
      setLastAcceptedList(companiesQuery.data);
    }
  }, [companiesQuery.data, companiesQuery.isPlaceholderData]);
  const effectiveListData = companiesQuery.data ?? lastAcceptedList;

  const enrichmentRunQuery = useCompanyEnrichmentRunQuery({
    pollIntervalMs: enrichmentPollIntervalMs,
  });

  const startEnrichmentMutation = useStartCompanyEnrichmentMutation();
  const retryEnrichmentMutation = useRetryFailedCompanyEnrichmentMutation();
  const enrichSingleMutation = useEnrichSingleCompanyMutation();
  const updateClassificationMutation =
    useUpdateCompanyClassificationMutation(industryCatalog);
  const lastEmployerTriggerRef = React.useRef<HTMLElement | null>(null);

  const normalizedEmployers = React.useMemo(
    () =>
      normalizeCanonicalEmployers(
        effectiveListData?.items ?? [],
        industryCatalog,
      ),
    [effectiveListData?.items, industryCatalog],
  );

  const visibleEmployers = React.useMemo(
    () =>
      filterCanonicalEmployers(normalizedEmployers, {
        employerKind: employerKindFilter,
        country: countryFilter,
        industryL1,
        industryL2,
      }),
    [
      normalizedEmployers,
      employerKindFilter,
      countryFilter,
      industryL1,
      industryL2,
    ],
  );

  const selectedFromList = React.useMemo(() => {
    if (!selectedEmployerKey) return null;
    return (
      normalizedEmployers.find(
        (item) =>
          item.key === selectedEmployerKey ||
          item.primaryCompanyId === selectedEmployerKey ||
          item.canonicalEmployerId === selectedEmployerKey ||
          item.linkedCompanies.some((link) => link.id === selectedEmployerKey),
      ) ?? null
    );
  }, [normalizedEmployers, selectedEmployerKey]);

  const missingDetailId =
    selectedEmployerKey && !selectedFromList ? selectedEmployerKey : null;
  const companyDetailQuery = useCompanyDetailQuery(missingDetailId);

  const selectedEmployer = React.useMemo(() => {
    if (selectedFromList) return selectedFromList;
    if (companyDetailQuery.data) {
      return (
        normalizeCanonicalEmployers(
          [companyDetailQuery.data],
          industryCatalog,
        )[0] ?? null
      );
    }
    return null;
  }, [selectedFromList, companyDetailQuery.data, industryCatalog]);

  const activeL1Group = React.useMemo(
    () => industryCatalog.find((group) => group.code === industryL1) ?? null,
    [industryCatalog, industryL1],
  );

  const currentRun = enrichmentRunQuery.data ?? null;
  const runIsActive = isActiveEnrichmentRun(currentRun);
  const runHasFailed = isFailedEnrichmentRun(currentRun);

  const hasActiveFilters = Boolean(
    searchInput.trim() ||
      statusFilter !== 'all' ||
      employerKindFilter !== 'all' ||
      countryFilter !== 'all' ||
      industryL1 ||
      industryL2,
  );

  const handleOpenEmployer = (employer: CanonicalEmployerView) => {
    lastEmployerTriggerRef.current =
      document.activeElement instanceof HTMLElement
        ? document.activeElement
        : null;
    updateClassificationMutation.reset();
    enrichSingleMutation.reset();
    prevRouteCompanyIdRef.current = employer.primaryCompanyId;
    setSelectedEmployerKey(employer.key);
    updateRouteSearch({ company_id: employer.primaryCompanyId });
  };

  const handleSheetOpenChange = (open: boolean) => {
    if (!open) {
      prevRouteCompanyIdRef.current = null;
      setSelectedEmployerKey(null);
      updateRouteSearch({ company_id: undefined });
    }
  };

  const handleViewJobs = (employer: CanonicalEmployerView) => {
    void navigate({
      to: '/jobs',
      search: {
        company_id: employer.primaryCompanyId,
        company_name: employer.name,
      },
    });
  };

  const handleCardJobsLinkClick = (
    event: React.MouseEvent<HTMLAnchorElement>,
    employer: CanonicalEmployerView,
  ) => {
    if (
      event.defaultPrevented ||
      event.button !== 0 ||
      event.metaKey ||
      event.ctrlKey ||
      event.shiftKey ||
      event.altKey
    ) {
      return;
    }
    event.preventDefault();
    handleViewJobs(employer);
  };

  const handleEmployerKindChange = (value: EmployerKindFilter) => {
    prevRouteKindRef.current = value;
    setEmployerKindFilter(value);
    setPage(1);
    updateRouteSearch({
      employer_kind: value === 'all' ? undefined : value,
    });
  };

  const handleCountryChange = (value: CountryFilter) => {
    prevRouteCountryRef.current = value;
    setCountryFilter(value);
    setPage(1);
    updateRouteSearch({
      country: value === 'all' ? undefined : value,
    });
  };

  const handleIndustryL1Change = (value: string) => {
    syncedRouteIndustryRef.current = value;
    setIndustryL1(value);
    setIndustryL2('');
    setPage(1);
    updateRouteSearch({ industry: value || undefined });
  };

  const handleIndustryL2Change = (value: string) => {
    syncedRouteIndustryRef.current = value || industryL1;
    setIndustryL2(value);
    setPage(1);
    updateRouteSearch({ industry: value || industryL1 || undefined });
  };

  const handleClearFilters = () => {
    setSearchInput('');
    setDebouncedQuery('');
    prevRouteQRef.current = '';
    prevRouteCountryRef.current = 'all';
    prevRouteKindRef.current = 'all';
    syncedRouteIndustryRef.current = '';
    setStatusFilter('all');
    setEmployerKindFilter('all');
    setCountryFilter('all');
    setIndustryL1('');
    setIndustryL2('');
    setPage(1);
    updateRouteSearch({
      q: undefined,
      country: undefined,
      employer_kind: undefined,
      industry: undefined,
    });
  };

  const parsedBatchSize = Number.parseInt(enrichBatchSize, 10);
  const resolvedBatchLimit = Number.isFinite(parsedBatchSize)
    ? Math.min(
        MAX_ENRICH_BATCH_SIZE,
        Math.max(MIN_ENRICH_BATCH_SIZE, parsedBatchSize),
      )
    : DEFAULT_ENRICH_BATCH_SIZE;

  const handleStartEnrichmentRun = async () => {
    if (runActionLockRef.current || startEnrichmentMutation.isPending) return;
    runActionLockRef.current = true;
    retryEnrichmentMutation.reset();
    setEmptyRunNotice(false);
    setEnrichBatchSize(String(resolvedBatchLimit));
    try {
      const result =
        await startEnrichmentMutation.mutateAsync(resolvedBatchLimit);
      if (result.status === 'empty') {
        setEmptyRunNotice(true);
      }
    } catch {
      // Rendered inline via startEnrichmentMutation.error
    } finally {
      runActionLockRef.current = false;
    }
  };

  const handleRetryFailedRun = async () => {
    if (
      !currentRun?.id ||
      runActionLockRef.current ||
      retryEnrichmentMutation.isPending
    ) {
      return;
    }
    runActionLockRef.current = true;
    startEnrichmentMutation.reset();
    setEmptyRunNotice(false);
    try {
      await retryEnrichmentMutation.mutateAsync(currentRun.id);
    } catch {
      // Rendered inline via retryEnrichmentMutation.error
    } finally {
      runActionLockRef.current = false;
    }
  };

  const handleEnrichSingleCompany = async (
    companyId: string,
    force = false,
  ) => {
    if (enrichingCompanyIdsRef.current.has(companyId)) return;
    enrichingCompanyIdsRef.current.add(companyId);
    setEnrichingCompanyIds((prev) => new Set(prev).add(companyId));
    setCardEnrichErrors((prev) => {
      if (!(companyId in prev)) return prev;
      const next = { ...prev };
      delete next[companyId];
      return next;
    });
    try {
      await enrichSingleMutation.mutateAsync({ companyId, force });
    } catch (error) {
      setCardEnrichErrors((prev) => ({
        ...prev,
        [companyId]: extractErrorInfo(error),
      }));
    } finally {
      enrichingCompanyIdsRef.current.delete(companyId);
      setEnrichingCompanyIds((prev) => {
        if (!prev.has(companyId)) return prev;
        const next = new Set(prev);
        next.delete(companyId);
        return next;
      });
    }
  };

  const handleSaveClassification = async (
    employer: CanonicalEmployerView,
    payload: CompanyClassificationPayload,
  ) => {
    await updateClassificationMutation.mutateAsync({ employer, payload });
  };

  const listError = companiesQuery.isError
    ? extractErrorInfo(companiesQuery.error)
    : null;
  const detailError =
    missingDetailId && companyDetailQuery.isError
      ? extractErrorInfo(companyDetailQuery.error)
      : null;
  const runActionError = startEnrichmentMutation.isError
    ? extractErrorInfo(startEnrichmentMutation.error)
    : retryEnrichmentMutation.isError
      ? extractErrorInfo(retryEnrichmentMutation.error)
      : null;

  const totalPages = effectiveListData?.total_pages ?? 0;
  const totalCount = effectiveListData?.total ?? 0;
  const hasListData = Boolean(effectiveListData);

  return (
    <section className="flex flex-col gap-5">
      {/* Workspace Header */}
      <header className="flex flex-col gap-3 border-b border-border-subtle pb-4 lg:flex-row lg:items-center lg:justify-between">
        <div>
          <h1 className="text-2xl font-bold tracking-tight text-ink-primary">
            Companies
          </h1>
          <p className="mt-1 text-sm text-ink-secondary">
            Canonical employers across Hong Kong and Singapore sources.
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2.5">
          {/* Inline AI status pill: shown ONLY when active or failed (Quiet Health) */}
          {runIsActive && currentRun && (
            <div
              role="status"
              aria-live="polite"
              className="inline-flex max-w-full items-center gap-2 rounded-xl border border-brand/35 wrap-anywhere bg-brand/15 px-3 py-1.5 text-xs font-medium text-brand"
            >
              <Loader2
                className="h-3.5 w-3.5 animate-spin shrink-0"
                aria-hidden="true"
              />
              <span>
                Enriching companies · {currentRun.completed_items}/
                {currentRun.total_items}
                {currentRun.current_company_name
                  ? ` (${currentRun.current_company_name})`
                  : ''}
              </span>
            </div>
          )}

          {runHasFailed && currentRun && (
            <div
              role="alert"
              className="inline-flex flex-wrap items-center gap-2 rounded-lg border border-status-danger/40 bg-status-danger/10 px-3 py-1.5 text-xs text-ink-primary"
            >
              <AlertCircle
                className="h-3.5 w-3.5 shrink-0 text-status-danger"
                aria-hidden="true"
              />
              <span>
                {currentRun.failed_items > 0
                  ? `Enrichment finished with ${currentRun.failed_items} failed ${currentRun.failed_items === 1 ? 'company' : 'companies'}`
                  : currentRun.error_message || 'Company enrichment run failed'}
              </span>
              <Button
                variant="danger"
                size="sm"
                disabled={retryEnrichmentMutation.isPending}
                onClick={() => void handleRetryFailedRun()}
              >
                {retryEnrichmentMutation.isPending ? (
                  <Loader2
                    className="h-3 w-3 animate-spin"
                    aria-hidden="true"
                  />
                ) : (
                  <RefreshCw className="h-3 w-3" aria-hidden="true" />
                )}
                Retry Failed
              </Button>
            </div>
          )}

          {emptyRunNotice && !runIsActive && (
            <span
              role="status"
              aria-live="polite"
              className="text-xs text-ink-secondary"
            >
              All companies already have descriptions.
            </span>
          )}

          <div className="flex w-full flex-wrap items-center gap-1.5 sm:w-auto">
            <label
              htmlFor="companies-enrich-batch-size"
              className="text-xs font-medium text-ink-secondary"
            >
              Batch
            </label>
            <Input
              id="companies-enrich-batch-size"
              type="number"
              min={MIN_ENRICH_BATCH_SIZE}
              max={MAX_ENRICH_BATCH_SIZE}
              step={1}
              aria-label="Company enrichment batch size"
              title="Number of missing companies to enrich (1–50)"
              value={enrichBatchSize}
              disabled={runIsActive || startEnrichmentMutation.isPending}
              onChange={(event) => setEnrichBatchSize(event.target.value)}
              onBlur={() => setEnrichBatchSize(String(resolvedBatchLimit))}
              className="h-9 w-16 px-2 text-center text-xs tabular-nums"
            />
            <Button
              variant="primary"
              size="md"
              className="h-auto min-h-10 flex-1 whitespace-normal sm:min-h-9 sm:flex-none"
              disabled={runIsActive || startEnrichmentMutation.isPending}
              onClick={() => void handleStartEnrichmentRun()}
            >
              {startEnrichmentMutation.isPending ? (
                <Loader2
                  className="h-4 w-4 animate-spin"
                  aria-hidden="true"
                />
              ) : (
                <Sparkles className="h-4 w-4" aria-hidden="true" />
              )}
              Enrich Missing Companies
            </Button>
          </div>
        </div>
      </header>

      {/* Exception-only AI Run Error Alert */}
      {runActionError && (
        <div
          role="alert"
          className="flex flex-col gap-2 rounded-lg border border-status-danger/40 bg-status-danger/10 p-3.5 text-sm text-ink-primary"
        >
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div className="flex min-w-0 flex-1 items-center gap-2">
              <AlertCircle
                className="h-4 w-4 shrink-0 text-status-danger"
                aria-hidden="true"
              />
              <span className="min-w-0 break-words">{runActionError.message}</span>
            </div>
            <Button
              variant="danger"
              size="sm"
              className="shrink-0"
              disabled={
                startEnrichmentMutation.isPending ||
                retryEnrichmentMutation.isPending
              }
              onClick={() =>
                void (startEnrichmentMutation.isError
                  ? handleStartEnrichmentRun()
                  : handleRetryFailedRun())
              }
            >
              {startEnrichmentMutation.isPending ||
              retryEnrichmentMutation.isPending
                ? 'Retrying...'
                : 'Retry'}
            </Button>
          </div>
          {(runActionError.requestId || runActionError.status) && (
            <TechnicalDetails label="Technical Details">
              <dl className="grid grid-cols-[auto_1fr] gap-x-3 gap-y-1">
                {runActionError.requestId && (
                  <>
                    <dt className="text-ink-muted">Diagnostic ID</dt>
                    <dd className="min-w-0 break-all font-mono text-ink-primary">
                      {runActionError.requestId}
                    </dd>
                  </>
                )}
                {runActionError.status && (
                  <>
                    <dt className="text-ink-muted">HTTP Status</dt>
                    <dd className="min-w-0 break-all font-mono text-ink-primary">
                      {runActionError.status}
                    </dd>
                  </>
                )}
              </dl>
            </TechnicalDetails>
          )}
        </div>
      )}

      {/* Non-Blocking Search & Filter Bar (always unlocked, even during active AI runs) */}
      <div className="flex flex-col gap-3 rounded-xl border border-border-subtle bg-surface-1 p-4">
        <div className="flex flex-col gap-3 lg:flex-row lg:items-center lg:justify-between">
          <div className="relative flex-1 max-w-md">
            <Search
              className="pointer-events-none absolute top-1/2 left-3 h-4 w-4 -translate-y-1/2 text-ink-muted"
              aria-hidden="true"
            />
            <Input
              aria-label="Search employers"
              placeholder="Search canonical employers..."
              value={searchInput}
              onChange={(event) => setSearchInput(event.target.value)}
              onKeyDown={(event) => {
                if (event.key === 'Enter') {
                  const trimmed = searchInput.trim();
                  setDebouncedQuery(trimmed);
                  setPage(1);
                  prevRouteQRef.current = trimmed;
                  updateRouteSearch({ q: trimmed || undefined });
                }
              }}
              className="pr-8 pl-9"
            />
            {searchInput && (
              <button
                type="button"
                aria-label="Clear search"
                onClick={() => {
                  setSearchInput('');
                  setDebouncedQuery('');
                  setPage(1);
                  prevRouteQRef.current = '';
                  updateRouteSearch({ q: undefined });
                }}
                className="absolute top-1/2 right-2 -translate-y-1/2 rounded p-1 text-ink-muted hover:bg-surface-2 hover:text-ink-primary cursor-pointer"
              >
                <X className="h-3.5 w-3.5" aria-hidden="true" />
              </button>
            )}
          </div>

          <Tabs
            value={statusFilter}
            onValueChange={(value) => {
              setStatusFilter(value as CompanyStatusFilter);
              setPage(1);
            }}
          >
            <TabsList
              aria-label="Description status"
              className="grid w-full grid-cols-[auto_auto_1fr] items-stretch sm:inline-flex sm:w-fit"
            >
              <TabsTrigger value="all">All</TabsTrigger>
              <TabsTrigger value="ready">Enriched</TabsTrigger>
              <TabsTrigger value="pending">Needs Description</TabsTrigger>
            </TabsList>
          </Tabs>
        </div>

        <div className="grid grid-cols-1 gap-2.5 sm:grid-cols-2 lg:grid-cols-4">
          <div className="flex flex-col gap-1">
            <label
              htmlFor="companies-filter-kind"
              className="text-[11px] font-medium uppercase tracking-wider text-ink-muted"
            >
              Employer Kind
            </label>
            <NativeSelect
              id="companies-filter-kind"
              aria-label="Filter by employer kind"
              value={employerKindFilter}
              onChange={(event) =>
                handleEmployerKindChange(
                  event.target.value as EmployerKindFilter,
                )
              }
            >
              <option value="all">All Employers</option>
              <option value="direct">Direct Employers</option>
              <option value="agency">Recruitment Agencies</option>
            </NativeSelect>
          </div>

          <div className="flex flex-col gap-1">
            <label
              htmlFor="companies-filter-country"
              className="text-[11px] font-medium uppercase tracking-wider text-ink-muted"
            >
              Region
            </label>
            <NativeSelect
              id="companies-filter-country"
              aria-label="Filter by country"
              value={countryFilter}
              onChange={(event) =>
                handleCountryChange(event.target.value as CountryFilter)
              }
            >
              <option value="all">All Regions (HK &amp; SG)</option>
              <option value="HK">Hong Kong (HK)</option>
              <option value="SG">Singapore (SG)</option>
            </NativeSelect>
          </div>

          <div className="flex flex-col gap-1">
            <label
              htmlFor="companies-filter-industry-l1"
              className="text-[11px] font-medium uppercase tracking-wider text-ink-muted"
            >
              Industry Sector
            </label>
            <NativeSelect
              id="companies-filter-industry-l1"
              aria-label="Filter by industry sector"
              value={industryL1}
              onChange={(event) => handleIndustryL1Change(event.target.value)}
            >
              <option value="">All Industries</option>
              {industryCatalog.map((group) => (
                <option key={group.code} value={group.code}>
                  {group.labelZh
                    ? `${group.label} · ${group.labelZh}`
                    : group.label}
                </option>
              ))}
            </NativeSelect>
          </div>

          <div className="flex flex-col gap-1">
            <label
              htmlFor="companies-filter-industry-l2"
              className="text-[11px] font-medium uppercase tracking-wider text-ink-muted"
            >
              Sub-Industry
            </label>
            <NativeSelect
              id="companies-filter-industry-l2"
              aria-label="Filter by sub-industry"
              value={industryL2}
              disabled={!activeL1Group}
              onChange={(event) => handleIndustryL2Change(event.target.value)}
            >
              <option value="">
                {activeL1Group
                  ? `All ${activeL1Group.label}`
                  : 'All Sub-Industries'}
              </option>
              {activeL1Group?.subSectors.map((sub) => (
                <option key={sub.code} value={sub.code}>
                  {sub.labelZh ? `${sub.label} · ${sub.labelZh}` : sub.label}
                </option>
              ))}
            </NativeSelect>
          </div>
        </div>

        {hasActiveFilters && (
          <div className="flex items-center justify-end">
            <Button
              variant="ghost"
              size="sm"
              onClick={handleClearFilters}
            >
              <X className="h-3.5 w-3.5" aria-hidden="true" />
              Clear filters
            </Button>
          </div>
        )}
      </div>

      {/* Deep-Link Company Detail Load Error */}
      {detailError && (
        <div
          role="alert"
          className="flex flex-col gap-3 rounded-xl border border-status-danger/40 bg-status-danger/10 p-4 text-sm text-ink-primary"
        >
          <div className="flex flex-wrap items-start justify-between gap-3">
            <div className="flex min-w-0 flex-1 items-start gap-2.5">
              <AlertCircle
                className="mt-0.5 h-4 w-4 shrink-0 text-status-danger"
                aria-hidden="true"
              />
              <div className="min-w-0 flex-1">
                <h2 className="text-sm font-semibold text-ink-primary">
                  Unable to load selected employer
                </h2>
                <p className="mt-0.5 break-words text-xs text-ink-secondary">
                  {detailError.message}
                </p>
              </div>
            </div>
            <div className="flex shrink-0 flex-wrap items-center gap-2">
              <Button
                variant="danger"
                size="sm"
                disabled={companyDetailQuery.isFetching}
                onClick={() => void companyDetailQuery.refetch()}
              >
                <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
                {companyDetailQuery.isFetching ? 'Retrying...' : 'Retry'}
              </Button>
              <Button
                variant="ghost"
                size="sm"
                onClick={() => handleSheetOpenChange(false)}
              >
                Dismiss
              </Button>
            </div>
          </div>
          {(detailError.requestId || detailError.status || detailError.code) && (
            <TechnicalDetails label="Technical Details">
              <dl className="grid grid-cols-[auto_1fr] gap-x-4 gap-y-1">
                {detailError.requestId && (
                  <>
                    <dt className="text-ink-muted">Diagnostic ID</dt>
                    <dd className="min-w-0 break-all font-mono text-ink-primary">
                      {detailError.requestId}
                    </dd>
                  </>
                )}
                {detailError.status && (
                  <>
                    <dt className="text-ink-muted">HTTP Status</dt>
                    <dd className="min-w-0 break-all font-mono text-ink-primary">
                      {detailError.status}
                    </dd>
                  </>
                )}
                {detailError.code && (
                  <>
                    <dt className="text-ink-muted">Error Code</dt>
                    <dd className="min-w-0 break-all font-mono text-ink-primary">
                      {detailError.code}
                    </dd>
                  </>
                )}
              </dl>
            </TechnicalDetails>
          )}
        </div>
      )}

      {/* Directory Content */}
      {listError && !hasListData ? (
        <div
          role="alert"
          className="flex flex-col gap-3 rounded-xl border border-status-danger/40 bg-status-danger/10 p-5"
        >
          <div className="flex flex-wrap items-start justify-between gap-3">
            <div className="flex items-start gap-2.5">
              <AlertCircle
                className="mt-0.5 h-5 w-5 shrink-0 text-status-danger"
                aria-hidden="true"
              />
              <div>
                <h2 className="text-sm font-semibold text-ink-primary">
                  Unable to load companies
                </h2>
                <p className="mt-0.5 text-sm text-ink-secondary">
                  {listError.message}
                </p>
              </div>
            </div>
            <Button
              variant="danger"
              size="sm"
              disabled={companiesQuery.isFetching}
              onClick={() => void companiesQuery.refetch()}
            >
              <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
              {companiesQuery.isFetching ? 'Retrying...' : 'Retry'}
            </Button>
          </div>

          <TechnicalDetails label="Technical Details">
            <dl className="grid grid-cols-[auto_1fr] gap-x-4 gap-y-1">
              <dt className="text-ink-muted">Diagnostic ID</dt>
              <dd className="min-w-0 break-all font-mono text-ink-primary">
                {listError.requestId ?? 'Unavailable'}
              </dd>
              {listError.status && (
                <>
                  <dt className="text-ink-muted">HTTP Status</dt>
                  <dd className="min-w-0 break-all font-mono text-ink-primary">
                    {listError.status}
                  </dd>
                </>
              )}
              {listError.code && (
                <>
                  <dt className="text-ink-muted">Error Code</dt>
                  <dd className="min-w-0 break-all font-mono text-ink-primary">
                    {listError.code}
                  </dd>
                </>
              )}
            </dl>
          </TechnicalDetails>
        </div>
      ) : companiesQuery.isLoading ? (
        <div
          aria-label="Loading companies"
          className="flex flex-col gap-3"
        >
          {Array.from({ length: 4 }).map((_, index) => (
            <div
              key={index}
              className="h-28 animate-pulse rounded-xl border border-border-subtle bg-surface-1"
            />
          ))}
        </div>
      ) : (
        <>
          {listError && hasListData && (
            <div
              role="alert"
              className="flex flex-col gap-3 rounded-xl border border-status-danger/40 bg-status-danger/10 p-4"
            >
              <div className="flex flex-wrap items-start justify-between gap-3">
                <div className="flex items-start gap-2.5">
                  <AlertCircle
                    className="mt-0.5 h-4 w-4 shrink-0 text-status-danger"
                    aria-hidden="true"
                  />
                  <div>
                    <h2 className="text-sm font-semibold text-ink-primary">
                      Unable to refresh companies
                    </h2>
                    <p className="mt-0.5 text-xs text-ink-secondary">
                      {listError.message}
                    </p>
                  </div>
                </div>
                <Button
                  variant="danger"
                  size="sm"
                  disabled={companiesQuery.isFetching}
                  onClick={() => void companiesQuery.refetch()}
                >
                  <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
                  {companiesQuery.isFetching ? 'Retrying...' : 'Retry'}
                </Button>
              </div>
              <TechnicalDetails label="Technical Details">
                <dl className="grid grid-cols-[auto_1fr] gap-x-4 gap-y-1">
                  <dt className="text-ink-muted">Diagnostic ID</dt>
                  <dd className="min-w-0 break-all font-mono text-ink-primary">
                    {listError.requestId ?? 'Unavailable'}
                  </dd>
                  {listError.status && (
                    <>
                      <dt className="text-ink-muted">HTTP Status</dt>
                      <dd className="min-w-0 break-all font-mono text-ink-primary">
                        {listError.status}
                      </dd>
                    </>
                  )}
                  {listError.code && (
                    <>
                      <dt className="text-ink-muted">Error Code</dt>
                      <dd className="min-w-0 break-all font-mono text-ink-primary">
                        {listError.code}
                      </dd>
                    </>
                  )}
                </dl>
              </TechnicalDetails>
            </div>
          )}

          {visibleEmployers.length === 0 ? (
        <div className="flex flex-col items-center justify-center gap-3 rounded-xl border border-border-subtle bg-surface-1 px-6 py-12 text-center">
          <Building2
            className="h-8 w-8 text-ink-muted"
            aria-hidden="true"
          />
          <div>
            <h2 className="text-base font-semibold text-ink-primary">
              No employers found
            </h2>
            <p className="mt-1 text-sm text-ink-secondary">
              {hasActiveFilters
                ? 'Try broadening your search or clearing active filters.'
                : 'Employers will appear here once jobs are ingested.'}
            </p>
          </div>
          {hasActiveFilters && (
            <Button variant="secondary" size="sm" onClick={handleClearFilters}>
              Clear filters
            </Button>
          )}
        </div>
      ) : (
        <div className="flex flex-col gap-3">
          {visibleEmployers.map((employer) => {
            const industryText = formatIndustryDisplay(employer);
            const isEnrichingCard = enrichingCompanyIds.has(
              employer.primaryCompanyId,
            );
            const cardError = cardEnrichErrors[employer.primaryCompanyId];
            const jobsLinkText =
              employer.jobCount != null
                ? `View ${employer.jobCount} ${employer.jobCount === 1 ? 'Job' : 'Jobs'}`
                : 'View Jobs';

            return (
              <article
                key={employer.key}
                className="flex flex-col gap-3 rounded-xl border border-border-subtle bg-surface-1 p-4 transition-colors hover:border-border-strong"
              >
                <div className="flex flex-col gap-3 lg:flex-row lg:items-start lg:justify-between">
                  <div className="flex min-w-0 flex-1 flex-col gap-2">
                    {/* Title & identity badges */}
                    <div className="flex flex-wrap items-center gap-2">
                      <button
                        type="button"
                        onClick={() => handleOpenEmployer(employer)}
                        className="max-w-full border-0 bg-transparent p-0 text-left text-base font-semibold wrap-anywhere text-ink-primary transition-colors hover:text-brand focus-visible:outline-none focus-visible:underline cursor-pointer"
                      >
                        {employer.name}
                      </button>

                      <Badge
                        variant={
                          employer.employerKind === 'agency'
                            ? 'warning'
                            : 'default'
                        }
                      >
                        {employer.employerKind === 'agency'
                          ? 'Recruitment Agency'
                          : 'Direct Employer'}
                      </Badge>

                      {employer.countries.map((country) => (
                        <Badge key={country} variant="outline">
                          {country}
                        </Badge>
                      ))}

                      {employer.sourceSites.map((site) => (
                        <Badge key={site} variant="secondary">
                          {formatSourceSiteLabel(site)}
                        </Badge>
                      ))}
                    </div>

                    {/* 2-level Industry & location metadata */}
                    <div className="flex flex-wrap items-center gap-2 text-xs text-ink-secondary">
                      {industryText ? (
                        <Badge
                          variant="secondary"
                          className="max-w-full rounded-lg whitespace-normal wrap-anywhere"
                        >
                          {industryText}
                        </Badge>
                      ) : (
                        <span className="text-ink-muted">
                          Unclassified industry
                        </span>
                      )}

                      {(employer.industryOverrideByOperator ||
                        employer.employerKindOverrideByOperator) && (
                        <Badge variant="success">
                          <UserCheck className="h-3 w-3" aria-hidden="true" />
                          Operator override
                        </Badge>
                      )}

                      {employer.jobCount != null && (
                        <Badge variant="secondary">
                          <Briefcase className="h-3 w-3" aria-hidden="true" />
                          {employer.jobCount}{' '}
                          {employer.jobCount === 1 ? 'job' : 'jobs'}
                        </Badge>
                      )}

                      {employer.locations.length > 0 && (
                        <span className="inline-flex max-w-full items-center gap-1 wrap-anywhere text-ink-muted">
                          <MapPin className="h-3 w-3" aria-hidden="true" />
                          {employer.locations.slice(0, 2).join(' · ')}
                        </span>
                      )}
                    </div>

                    {/* AI Description Excerpt */}
                    {employer.aiDescription ? (
                      <p className="line-clamp-2 text-sm leading-relaxed text-ink-secondary">
                        {employer.aiDescription}
                      </p>
                    ) : (
                      <p className="text-xs text-ink-muted">
                        No AI description yet.
                      </p>
                    )}
                  </div>

                  {/* Card Actions */}
                  <div className="flex shrink-0 flex-wrap items-center gap-2">
                    {!employer.aiDescription && (
                      <Button
                        variant="outline"
                        size="sm"
                        disabled={isEnrichingCard}
                        onClick={() =>
                          void handleEnrichSingleCompany(
                            employer.primaryCompanyId,
                            false,
                          )
                        }
                      >
                        {isEnrichingCard ? (
                          <Loader2
                            className="h-3.5 w-3.5 animate-spin"
                            aria-hidden="true"
                          />
                        ) : (
                          <Sparkles
                            className="h-3.5 w-3.5"
                            aria-hidden="true"
                          />
                        )}
                        Enrich Description
                      </Button>
                    )}

                    <Button
                      variant="secondary"
                      size="sm"
                      onClick={() => handleOpenEmployer(employer)}
                    >
                      <SlidersHorizontal
                        className="h-3.5 w-3.5"
                        aria-hidden="true"
                      />
                      Edit Classification
                    </Button>

                    <Button asChild variant="primary" size="sm">
                      <a
                        href={buildJobsHref(employer)}
                        onClick={(event) =>
                          handleCardJobsLinkClick(event, employer)
                        }
                      >
                        <Briefcase className="h-3.5 w-3.5" aria-hidden="true" />
                        {jobsLinkText}
                      </a>
                    </Button>
                  </div>
                </div>

                {cardError && (
                  <div
                    role="alert"
                    className="flex flex-col gap-2 rounded-md border border-status-danger/35 bg-status-danger/10 p-3 text-xs text-ink-primary"
                  >
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <span className="min-w-0 flex-1 break-words">
                        {cardError.message}
                      </span>
                      <Button
                        variant="danger"
                        size="sm"
                        className="shrink-0"
                        disabled={isEnrichingCard}
                        onClick={() =>
                          void handleEnrichSingleCompany(
                            employer.primaryCompanyId,
                            false,
                          )
                        }
                      >
                        Retry
                      </Button>
                    </div>
                    {cardError.requestId && (
                      <TechnicalDetails label="Technical Details">
                        <span className="break-all font-mono">
                          Diagnostic ID: {cardError.requestId}
                        </span>
                      </TechnicalDetails>
                    )}
                  </div>
                )}
              </article>
            );
          })}

        </div>
      )}

          {/* Pagination */}
          {(totalPages > 1 || page > 1) && (
            <nav
              aria-label="Companies pagination"
              className="flex flex-wrap items-center justify-between gap-2 border-t border-border-subtle pt-3 text-sm text-ink-secondary"
            >
              <span>
                Page {page} of {Math.max(1, totalPages)} ({totalCount} total)
              </span>
              <div className="flex items-center gap-2">
                <Button
                  variant="secondary"
                  size="sm"
                  disabled={page <= 1 || companiesQuery.isFetching}
                  onClick={() =>
                    setPage((current) =>
                      Math.max(
                        1,
                        totalPages > 0
                          ? Math.min(totalPages, current - 1)
                          : current - 1,
                      ),
                    )
                  }
                >
                  <ChevronLeft className="h-4 w-4" aria-hidden="true" />
                  Previous
                </Button>
                <Button
                  variant="secondary"
                  size="sm"
                  disabled={page >= totalPages || companiesQuery.isFetching}
                  onClick={() =>
                    setPage((current) => Math.min(totalPages, current + 1))
                  }
                >
                  Next
                  <ChevronRight className="h-4 w-4" aria-hidden="true" />
                </Button>
              </div>
            </nav>
          )}
        </>
      )}

      {/* Canonical Employer Detail & Classification Override Sheet */}
      <EmployerDetailSheet
        employer={selectedEmployer}
        open={Boolean(selectedEmployerKey && selectedEmployer)}
        onOpenChange={handleSheetOpenChange}
        onCloseAutoFocus={(event) => {
          if (lastEmployerTriggerRef.current?.isConnected) {
            event.preventDefault();
            lastEmployerTriggerRef.current.focus({ preventScroll: true });
          }
          lastEmployerTriggerRef.current = null;
        }}
        industryCatalog={industryCatalog}
        onViewJobs={handleViewJobs}
        buildJobsHref={buildJobsHref}
        onEnrichDescription={handleEnrichSingleCompany}
        isEnrichingDescription={Boolean(
          selectedEmployer &&
            enrichingCompanyIds.has(selectedEmployer.primaryCompanyId),
        )}
        enrichError={
          selectedEmployer
            ? (cardEnrichErrors[selectedEmployer.primaryCompanyId] ?? null)
            : null
        }
        onSaveClassification={handleSaveClassification}
        isSavingClassification={updateClassificationMutation.isPending}
        saveError={
          updateClassificationMutation.isError
            ? extractErrorInfo(updateClassificationMutation.error)
            : null
        }
      />
    </section>
  );
}

export default CompaniesWorkspace;
