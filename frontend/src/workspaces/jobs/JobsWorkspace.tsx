import * as React from 'react';
import { useNavigate, useSearch } from '@tanstack/react-router';
import {
  AlertCircle,
  Download,
  Info,
  PanelLeftClose,
  PanelLeftOpen,
  Plus,
  Search,
  X,
} from 'lucide-react';
import {
  Badge, Button, Input, NativeSelect, Sheet, SheetContent, SheetHeader, SheetTitle, TechnicalDetails,
} from '@/components/ui';
import { useMediaQuery } from '@/lib/useMediaQuery';
import { cn } from '@/lib/utils';
import type { JobsRouteSearch } from '@/router';
import { JobDetailPane } from './JobDetailPane';
import { JobIntakeSheet } from './JobIntakeSheet';
import { JobsFacetRail } from './JobsFacetRail';
import { JobsVirtualList } from './JobsVirtualList';
import {
  DEFAULT_JOBS_FILTERS,
  RETRIEVAL_MODE_OPTIONS,
  SORT_BY_OPTIONS,
  buildIndustryOptions,
  countActiveFacetFilters,
  countUnappliedFilterChanges,
  extractRequestError,
  filtersFromRouteSearch,
  formatSourceLabel,
  hasActiveFilters,
  mergeSkillOptions,
  normalizeSortBy,
  readRecentSearches,
  readSavedSearches,
  recordRecentSearch,
  resolveIndustryFilterLabel,
  routeSearchFromFilters,
  writeSavedSearches,
} from './jobsModel';
import {
  exportJobsCsv,
  useCompanyIndustriesQuery,
  useJobFiltersMetaQuery,
  useJobsSearchQuery,
  useSkillTreeQuery,
} from './useJobsSearch';
import type {
  JobDetailRecord,
  JobListItem,
  JobSearchQueryResult,
  JobsFilterState,
  RecentSearchEntry,
  RequestErrorInfo,
  RetrievalMode,
  SavedSearchEntry,
} from './types';

const PAGE_SIZE = 25;

function isTypingTarget(target: EventTarget | null): boolean {
  if (!(target instanceof HTMLElement)) return false;
  const tag = target.tagName;
  if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT') return true;
  if (target.isContentEditable) return true;
  if (target.closest('[role="combobox"], [role="dialog"]')) return true;
  return false;
}

function getRouteFilterSignature(search: JobsRouteSearch): string {
  return JSON.stringify({
    q: search.q ?? '',
    retrieval_mode: search.retrieval_mode ?? 'hybrid',
    sort_by: search.sort_by ?? 'relevance',
    source_site: search.source_site ?? '',
    country: search.country ?? '',
    skill_ids: search.skill_ids ?? '',
    company_id: search.company_id ?? '',
    company_name: search.company_name ?? '',
    industry: search.industry ?? '',
    sub_industry: search.sub_industry ?? '',
    direct_only: Boolean(search.direct_only),
    fold_duplicates: search.fold_duplicates !== false,
    currency: search.currency ?? '',
    min_salary: search.min_salary ?? null,
    max_salary: search.max_salary ?? null,
    category: search.category ?? '',
  });
}

interface ActiveChip {
  key: string;
  label: string;
  onRemove: () => void;
}

export function JobsWorkspace() {
  const routeSearch = useSearch({ strict: false }) as JobsRouteSearch;
  const navigate = useNavigate();

  const initialFilters = React.useMemo(
    () => filtersFromRouteSearch(routeSearch),
    // Initialize once from current route search; external route changes sync below.
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [],
  );

  const [draftFilters, setDraftFilters] =
    React.useState<JobsFilterState>(initialFilters);
  const [appliedFilters, setAppliedFilters] =
    React.useState<JobsFilterState>(initialFilters);
  const draftFiltersRef = React.useRef<JobsFilterState>(initialFilters);
  const appliedFiltersRef = React.useRef<JobsFilterState>(initialFilters);
  const [page, setPage] = React.useState(1);
  const compactFilters = useMediaQuery('(width < 64rem)');
  const compactDetail = useMediaQuery('(width < 80rem)');
  const [desktopRailOpen, setDesktopRailOpen] = React.useState(true);
  const [filterSheetOpen, setFilterSheetOpen] = React.useState(false);
  const railOpen = compactFilters ? filterSheetOpen : desktopRailOpen;
  const [savedPreview, setSavedPreview] = React.useState(false);
  const lastOption = React.useRef<HTMLElement | null>(null);
  const filterButton = React.useRef<HTMLButtonElement | null>(null);
  const lastDrawerTriggerRef = React.useRef<HTMLElement | null>(null);
  const [selectedJobId, setSelectedJobId] = React.useState<string | null>(
    routeSearch.job_id ?? null,
  );
  const [pinnedJobId, setPinnedJobId] = React.useState<string | null>(
    routeSearch.job_id ?? null,
  );
  const [editingJob, setEditingJob] = React.useState<JobDetailRecord | null>(
    null,
  );
  const [savedSearches, setSavedSearches] = React.useState<SavedSearchEntry[]>(
    () => readSavedSearches(),
  );
  const [recentSearches, setRecentSearches] = React.useState<
    RecentSearchEntry[]
  >(() => readRecentSearches());
  const [isExporting, setIsExporting] = React.useState(false);
  const exportLockRef = React.useRef(false);
  const [exportNotice, setExportNotice] = React.useState<string | null>(null);
  const [exportError, setExportError] = React.useState<RequestErrorInfo | null>(
    null,
  );

  const lastRouteSignatureRef = React.useRef<string>(
    getRouteFilterSignature(routeSearch),
  );

  const drawerMode: 'add' | 'edit' = editingJob ? 'edit' : 'add';
  const isDrawerOpen =
    routeSearch.drawer === 'add' ||
    routeSearch.intake === '1' ||
    Boolean(editingJob);

  const syncRouteSearch = React.useCallback(
    (
      nextFilters: JobsFilterState,
      extras?: { drawer?: 'add' | 'edit'; intake?: string; job_id?: string },
      { replace = true }: { replace?: boolean } = {},
    ) => {
      const nextRouteSearch = routeSearchFromFilters(nextFilters, extras);
      const nextSignature = getRouteFilterSignature(nextRouteSearch);
      const extrasChanged =
        (extras?.drawer ?? undefined) !== routeSearch.drawer ||
        (extras?.intake ?? undefined) !== routeSearch.intake ||
        (extras?.job_id ?? undefined) !== routeSearch.job_id;
      if (nextSignature === lastRouteSignatureRef.current && !extrasChanged) {
        return;
      }
      lastRouteSignatureRef.current = nextSignature;
      void navigate({
        to: '/jobs',
        search: nextRouteSearch,
        replace,
        resetScroll: false,
      });
    },
    [navigate, routeSearch.drawer, routeSearch.intake, routeSearch.job_id],
  );

  const commitFilters = React.useCallback(
    (nextFilters: JobsFilterState) => {
      appliedFiltersRef.current = nextFilters;
      setAppliedFilters(nextFilters);
      setFilterSheetOpen(false);
      setSavedPreview(false);
      setExportNotice(null);
      setPage(1);
      setPinnedJobId(null);
      if (hasActiveFilters(nextFilters)) {
        setRecentSearches(recordRecentSearch(nextFilters));
      }
      syncRouteSearch(
        nextFilters,
        {
          drawer: routeSearch.drawer,
          intake: routeSearch.intake,
        },
        { replace: false },
      );
    },
    [routeSearch.drawer, routeSearch.intake, syncRouteSearch],
  );

  const updateDraft = React.useCallback((patch: Partial<JobsFilterState>) => {
    const next = { ...draftFiltersRef.current, ...patch };
    draftFiltersRef.current = next;
    setDraftFilters(next);
  }, []);

  const updateImmediate = React.useCallback(
    (patch: Partial<JobsFilterState>) => {
      const next = { ...draftFiltersRef.current, ...patch };
      draftFiltersRef.current = next;
      setDraftFilters(next);
      commitFilters(next);
    },
    [commitFilters],
  );

  const updateAppliedChip = React.useCallback(
    (patch: Partial<JobsFilterState>) => {
      const nextDraft = { ...draftFiltersRef.current, ...patch };
      const nextApplied = { ...appliedFiltersRef.current, ...patch };
      draftFiltersRef.current = nextDraft;
      setDraftFilters(nextDraft);
      commitFilters(nextApplied);
    },
    [commitFilters],
  );

  const flushSearchNow = React.useCallback(() => {
    commitFilters(draftFiltersRef.current);
  }, [commitFilters]);

  const handleResetFilters = React.useCallback(() => {
    const next: JobsFilterState = {
      ...DEFAULT_JOBS_FILTERS,
      retrievalMode: draftFiltersRef.current.retrievalMode,
    };
    draftFiltersRef.current = next;
    setDraftFilters(next);
    commitFilters(next);
  }, [commitFilters]);

  // Sync external URL navigation (e.g., from Overview or Companies workspace links)
  const incomingSignature = getRouteFilterSignature(routeSearch);
  React.useEffect(() => {
    if (incomingSignature === lastRouteSignatureRef.current) return;
    lastRouteSignatureRef.current = incomingSignature;
    const synced = filtersFromRouteSearch(routeSearch);
    draftFiltersRef.current = synced;
    appliedFiltersRef.current = synced;
    setDraftFilters(synced);
    setAppliedFilters(synced);
    setPage(1);
    if (routeSearch.job_id) {
      setSelectedJobId(routeSearch.job_id);
      setPinnedJobId(routeSearch.job_id);
    }
  }, [incomingSignature, routeSearch]);

  // Sync direct /jobs?job_id=<new> navigation even when filter params are unchanged
  React.useEffect(() => {
    if (!routeSearch.job_id) {
      setPinnedJobId(null);
      return;
    }
    setSavedPreview(false);
    setSelectedJobId(routeSearch.job_id);
    setPinnedJobId(routeSearch.job_id);
  }, [routeSearch.job_id]);

  const searchQuery = useJobsSearchQuery(appliedFilters, page, PAGE_SIZE);
  const [lastAcceptedSearch, setLastAcceptedSearch] =
    React.useState<JobSearchQueryResult | null>(null);
  React.useEffect(() => {
    if (searchQuery.data && !searchQuery.isPlaceholderData) {
      setLastAcceptedSearch(searchQuery.data);
    }
  }, [searchQuery.data, searchQuery.isPlaceholderData]);

  React.useEffect(() => {
    if (
      searchQuery.isFetching ||
      searchQuery.isPlaceholderData ||
      searchQuery.error ||
      !searchQuery.data
    ) {
      return;
    }
    const settled = searchQuery.data.data;
    const effectiveTotalPages = Math.max(1, settled.total_pages ?? 1);
    if (page > effectiveTotalPages && settled.jobs.length === 0) {
      setPage(settled.total === 0 ? 1 : effectiveTotalPages);
    }
  }, [
    page,
    searchQuery.data,
    searchQuery.error,
    searchQuery.isFetching,
    searchQuery.isPlaceholderData,
  ]);

  const filterMetaQuery = useJobFiltersMetaQuery();
  const skillTreeQuery = useSkillTreeQuery();
  const companyIndustriesQuery = useCompanyIndustriesQuery();
  const industryCatalog = companyIndustriesQuery.data;

  const effectiveSearchResult = searchQuery.data ?? lastAcceptedSearch;
  const searchData = effectiveSearchResult?.data ?? null;
  const searchRequestId = effectiveSearchResult?.requestId ?? null;
  const jobs = React.useMemo(() => searchData?.jobs ?? [], [searchData?.jobs]);
  const total = searchData?.total ?? 0;
  const totalPages = searchData?.total_pages ?? 1;
  const facets = searchData?.facets ?? null;

  const industryOptions = React.useMemo(
    () => buildIndustryOptions(industryCatalog, facets, filterMetaQuery.data),
    [facets, filterMetaQuery.data, industryCatalog],
  );
  const skillOptions = React.useMemo(
    () =>
      mergeSkillOptions(
        skillTreeQuery.data ?? [],
        facets?.skills,
        filterMetaQuery.data?.skills,
      ),
    [facets?.skills, filterMetaQuery.data?.skills, skillTreeQuery.data],
  );

  // Keep a valid job selected in the Master-Detail preview pane
  const effectiveSelectedJobId = React.useMemo(() => {
    if (pinnedJobId) return pinnedJobId;
    if (selectedJobId && jobs.some((job) => job.id === selectedJobId)) {
      return selectedJobId;
    }
    return jobs[0]?.id ?? null;
  }, [jobs, pinnedJobId, selectedJobId]);

  const selectedSummary = React.useMemo<JobListItem | null>(
    () => jobs.find((job) => job.id === effectiveSelectedJobId) ?? null,
    [effectiveSelectedJobId, jobs],
  );

  // J / K keyboard stepping across job rows
  React.useEffect(() => {
    if (isDrawerOpen || jobs.length === 0) return undefined;

    const handleKeyDown = (event: KeyboardEvent) => {
      if (
        event.defaultPrevented ||
        event.metaKey ||
        event.ctrlKey ||
        event.altKey ||
        isTypingTarget(event.target)
      ) {
        return;
      }

      const key = event.key.toLowerCase();
      if (key !== 'j' && key !== 'k') return;

      event.preventDefault();
      const currentIndex = jobs.findIndex(
        (job) => job.id === effectiveSelectedJobId,
      );
      if (key === 'j') {
        const nextIndex =
          currentIndex < 0 ? 0 : Math.min(jobs.length - 1, currentIndex + 1);
        const nextJob = jobs[nextIndex];
        if (nextJob) {
          setPinnedJobId(null);
          setSelectedJobId(nextJob.id);
        }
      } else {
        const prevIndex =
          currentIndex <= 0 ? 0 : Math.max(0, currentIndex - 1);
        const prevJob = jobs[prevIndex];
        if (prevJob) {
          setPinnedJobId(null);
          setSelectedJobId(prevJob.id);
        }
      }
    };

    window.addEventListener('keydown', handleKeyDown);
    return () => window.removeEventListener('keydown', handleKeyDown);
  }, [effectiveSelectedJobId, isDrawerOpen, jobs]);

  const handleSelectJob = React.useCallback((job: JobListItem) => {
    setPinnedJobId(null);
    setSelectedJobId(job.id);
    if (compactDetail) {
      lastOption.current = document.activeElement as HTMLElement | null;
      syncRouteSearch(appliedFiltersRef.current, { job_id: job.id }, { replace: false });
    }
  }, [compactDetail, syncRouteSearch]);

  const handleSelectJobById = React.useCallback((jobId: string) => {
    setSelectedJobId(jobId);
    setPinnedJobId(jobId);
    if (compactDetail) {
      syncRouteSearch(appliedFiltersRef.current, { job_id: jobId });
    }
  }, [compactDetail, syncRouteSearch]);

  const handleToggleSkillFilter = React.useCallback(
    (skillId: string) => {
      const currentSkills = appliedFiltersRef.current.skillIds;
      const exists = currentSkills.some(
        (item) => item.toLowerCase() === skillId.toLowerCase(),
      );
      const nextSkills = exists
        ? currentSkills.filter(
            (item) => item.toLowerCase() !== skillId.toLowerCase(),
          )
        : [...currentSkills, skillId];
      updateAppliedChip({ skillIds: nextSkills });
    },
    [updateAppliedChip],
  );

  const handleFilterByCompany = React.useCallback(
    (companyId: string, companyName: string) => {
      updateImmediate({ companyId, companyName });
    },
    [updateImmediate],
  );

  const handleNavigateToCompany = React.useCallback(
    (companyName: string, companyId?: string | null) => {
      void navigate({
        to: '/companies',
        search: {
          q: companyName,
          ...(companyId ? { company_id: companyId } : {}),
        },
        resetScroll: false,
      });
    },
    [navigate],
  );

  const handleOpenAddDrawer = () => {
    lastDrawerTriggerRef.current =
      document.activeElement instanceof HTMLElement
        ? document.activeElement
        : null;
    setEditingJob(null);
    syncRouteSearch(appliedFilters, { drawer: 'add' });
  };

  const handleOpenEditDrawer = (job: JobDetailRecord) => {
    lastDrawerTriggerRef.current =
      document.activeElement instanceof HTMLElement
        ? document.activeElement
        : null;
    setEditingJob(job);
  };

  const handleDrawerOpenChange = (open: boolean) => {
    if (!open) {
      setEditingJob(null);
      if (routeSearch.drawer || routeSearch.intake) {
        syncRouteSearch(appliedFilters);
      }
    } else {
      syncRouteSearch(appliedFilters, { drawer: 'add' });
    }
  };

  const handleManualJobSaved = (savedJob: JobDetailRecord) => {
    setEditingJob(null);
    if (savedJob?.id) {
      setSelectedJobId(savedJob.id);
      setPinnedJobId(savedJob.id);
      if (compactDetail) setSavedPreview(true);
    }
  };

  const handleSaveSearch = (name: string) => {
    const entry: SavedSearchEntry = {
      id: `saved-${Date.now()}-${Math.random().toString(16).slice(2, 8)}`,
      name,
      filters: { ...draftFilters },
      createdAt: new Date().toISOString(),
    };
    setSavedSearches((prev) => writeSavedSearches([entry, ...prev]));
  };

  const handleDeleteSavedSearch = (id: string) => {
    setSavedSearches((prev) =>
      writeSavedSearches(prev.filter((item) => item.id !== id)),
    );
  };

  const handleExecuteSavedSearch = (savedFilters: JobsFilterState) => {
    const next = { ...DEFAULT_JOBS_FILTERS, ...savedFilters };
    draftFiltersRef.current = next;
    setDraftFilters(next);
    commitFilters(next);
  };

  const handleExportCsv = async () => {
    if (exportLockRef.current || isExporting) return;
    exportLockRef.current = true;
    setIsExporting(true);
    setExportNotice(null);
    setExportError(null);
    try {
      const filename = await exportJobsCsv(appliedFilters);
      setExportNotice(
        filename
          ? `CSV prepared (${filename}); download requested.`
          : 'CSV prepared; download requested.',
      );
    } catch (error) {
      setExportError(extractRequestError(error, 'Failed to export CSV.'));
    } finally {
      exportLockRef.current = false;
      setIsExporting(false);
    }
  };

  const pendingChangeCount = React.useMemo(
    () => countUnappliedFilterChanges(draftFilters, appliedFilters),
    [draftFilters, appliedFilters],
  );
  const hasUnappliedChanges = pendingChangeCount > 0;
  const activeFacetCount = countActiveFacetFilters(appliedFilters);
  const showSalarySortCurrencyHint =
    (appliedFilters.sortBy === 'salary_desc' ||
      appliedFilters.sortBy === 'salary_asc') &&
    appliedFilters.currency === '' &&
    appliedFilters.country === 'ALL';
  const searchError = searchQuery.error
    ? extractRequestError(searchQuery.error, 'Could not load job search results.')
    : null;

  const skillNameMap = React.useMemo(() => {
    const map = new Map<string, string>();
    for (const item of skillOptions) {
      map.set(item.id.toLowerCase(), item.name);
    }
    return map;
  }, [skillOptions]);

  const resolvedDraftCompanyName = React.useMemo(() => {
    if (!draftFilters.companyId) return '';
    if (draftFilters.companyName.trim()) {
      return draftFilters.companyName.trim();
    }
    if (appliedFilters.companyId === draftFilters.companyId) {
      const exactMatch = jobs.find(
        (job) =>
          job.company_id === draftFilters.companyId &&
          Boolean(job.company_name?.trim()),
      );
      if (exactMatch?.company_name) return exactMatch.company_name.trim();
      const firstNamed = jobs.find((job) => Boolean(job.company_name?.trim()));
      if (firstNamed?.company_name) return firstNamed.company_name.trim();
    }
    return '';
  }, [
    appliedFilters.companyId,
    draftFilters.companyId,
    draftFilters.companyName,
    jobs,
  ]);

  const resolvedAppliedCompanyName = React.useMemo(() => {
    if (!appliedFilters.companyId) return '';
    if (appliedFilters.companyName.trim()) {
      return appliedFilters.companyName.trim();
    }
    const exactMatch = jobs.find(
      (job) =>
        job.company_id === appliedFilters.companyId &&
        Boolean(job.company_name?.trim()),
    );
    if (exactMatch?.company_name) return exactMatch.company_name.trim();
    const firstNamed = jobs.find((job) => Boolean(job.company_name?.trim()));
    if (firstNamed?.company_name) return firstNamed.company_name.trim();
    return '';
  }, [appliedFilters.companyId, appliedFilters.companyName, jobs]);

  const effectiveFacetFilters = React.useMemo<JobsFilterState>(() => {
    if (
      draftFilters.companyId &&
      !draftFilters.companyName &&
      resolvedDraftCompanyName
    ) {
      return {
        ...draftFilters,
        companyName: resolvedDraftCompanyName,
      };
    }
    return draftFilters;
  }, [draftFilters, resolvedDraftCompanyName]);

  const activeChips = React.useMemo<ActiveChip[]>(() => {
    const chips: ActiveChip[] = [];
    if (appliedFilters.country !== 'ALL') {
      chips.push({
        key: 'country',
        label: `Country: ${appliedFilters.country}`,
        onRemove: () => updateAppliedChip({ country: 'ALL' }),
      });
    }
    if (appliedFilters.directOnly) {
      chips.push({
        key: 'direct-only',
        label: 'Direct Employers Only',
        onRemove: () => updateAppliedChip({ directOnly: false }),
      });
    }
    if (!appliedFilters.foldDuplicates) {
      chips.push({
        key: 'fold-duplicates',
        label: 'Duplicates: Unfolded',
        onRemove: () => updateAppliedChip({ foldDuplicates: true }),
      });
    }
    if (appliedFilters.industryL1 || appliedFilters.industryL2) {
      const industryLabel = resolveIndustryFilterLabel(
        appliedFilters.industryL1,
        appliedFilters.industryL2,
        industryCatalog,
      );
      chips.push({
        key: 'industry',
        label: `Industry: ${industryLabel}`,
        onRemove: () => updateAppliedChip({ industryL1: '', industryL2: '' }),
      });
    }
    for (const source of appliedFilters.sources) {
      chips.push({
        key: `source:${source}`,
        label: `Source: ${formatSourceLabel(source)}`,
        onRemove: () =>
          updateAppliedChip({
            sources: appliedFilters.sources.filter((item) => item !== source),
          }),
      });
    }
    for (const skillId of appliedFilters.skillIds) {
      chips.push({
        key: `skill:${skillId}`,
        label: `Skill: ${skillNameMap.get(skillId.toLowerCase()) ?? skillId}`,
        onRemove: () =>
          updateAppliedChip({
            skillIds: appliedFilters.skillIds.filter(
              (item) => item.toLowerCase() !== skillId.toLowerCase(),
            ),
          }),
      });
    }
    if (appliedFilters.companyId) {
      chips.push({
        key: 'company',
        label: `Company: ${resolvedAppliedCompanyName || appliedFilters.companyId}`,
        onRemove: () => updateAppliedChip({ companyId: '', companyName: '' }),
      });
    }
    if (appliedFilters.categoryIds.length > 0) {
      chips.push({
        key: 'category',
        label: `Category: ${appliedFilters.categoryIds[0]}`,
        onRemove: () => updateAppliedChip({ categoryIds: [] }),
      });
    }
    if (
      appliedFilters.currency ||
      appliedFilters.salaryMin.trim() ||
      appliedFilters.salaryMax.trim()
    ) {
      const currencyPart = appliedFilters.currency || 'Any';
      const rangePart = [
        appliedFilters.salaryMin.trim(),
        appliedFilters.salaryMax.trim(),
      ]
        .filter(Boolean)
        .join('–');
      chips.push({
        key: 'salary',
        label: rangePart
          ? `Salary: ${currencyPart} ${rangePart}/mo`
          : `Currency: ${currencyPart}`,
        onRemove: () =>
          updateAppliedChip({ currency: '', salaryMin: '', salaryMax: '' }),
      });
    }
    if (appliedFilters.experienceMin.trim() || appliedFilters.experienceMax.trim()) {
      chips.push({
        key: 'experience',
        label: `Experience: ${appliedFilters.experienceMin || '0'}–${appliedFilters.experienceMax || '+'} yrs`,
        onRemove: () =>
          updateAppliedChip({ experienceMin: '', experienceMax: '' }),
      });
    }
    if (appliedFilters.postedDateFrom || appliedFilters.postedDateTo) {
      chips.push({
        key: 'posted',
        label: `Posted: ${appliedFilters.postedDateFrom || '...'} to ${appliedFilters.postedDateTo || '...'}`,
        onRemove: () =>
          updateAppliedChip({ postedDateFrom: '', postedDateTo: '' }),
      });
    }
    return chips;
  }, [
    appliedFilters,
    industryCatalog,
    resolvedAppliedCompanyName,
    skillNameMap,
    updateAppliedChip,
  ]);

  const filterRail = (
    <JobsFacetRail
      filters={effectiveFacetFilters}
      facets={facets}
      filterMeta={filterMetaQuery.data}
      industryCatalog={industryCatalog}
      industryOptions={industryOptions}
      skillOptions={skillOptions}
      savedSearches={savedSearches}
      recentSearches={recentSearches}
      hasUnappliedChanges={hasUnappliedChanges}
      pendingChangeCount={pendingChangeCount}
      hasAppliedFilters={hasActiveFilters(appliedFilters)}
      onChangeDraft={updateDraft}
      onApplyFilters={flushSearchNow}
      onResetFilters={handleResetFilters}
      onSaveSearch={handleSaveSearch}
      onDeleteSavedSearch={handleDeleteSavedSearch}
      onExecuteSavedSearch={handleExecuteSavedSearch}
    />
  );

  const detailPane = (
    <JobDetailPane
      selectedJobId={effectiveSelectedJobId}
      selectedSummary={selectedSummary}
      activeSkillIds={appliedFilters.skillIds}
      industryCatalog={industryCatalog}
      searchRequestId={searchRequestId}
      onFilterByCompany={handleFilterByCompany}
      onNavigateToCompany={handleNavigateToCompany}
      onToggleSkillFilter={handleToggleSkillFilter}
      onSelectJobById={handleSelectJobById}
      onEditJob={handleOpenEditDrawer}
    />
  );

  return (
    <div className="flex flex-col gap-3.5">
      <h1 className="sr-only">Jobs</h1>
      {/* Top Sticky Search Bar */}
      <header className="sticky top-0 z-20 flex flex-col gap-2.5 rounded-lg border border-border-subtle bg-surface-1/95 p-3 backdrop-blur">
        <div className="grid grid-cols-[1.12fr_1fr_1fr] items-center gap-2 sm:flex sm:flex-wrap">
          <Button
            variant="secondary"
            size="sm"
            aria-label={railOpen ? 'Collapse filters' : 'Expand filters'}
            aria-expanded={railOpen}
            ref={filterButton}
            onClick={() => {
              if (compactFilters) setFilterSheetOpen(true);
              else setDesktopRailOpen((prev) => !prev);
            }}
            className="h-9 min-h-9 shrink-0 gap-1.5 max-sm:order-last max-sm:px-1"
          >
            {railOpen ? (
              <PanelLeftClose className="hidden h-4 w-4 sm:block" aria-hidden="true" />
            ) : (
              <PanelLeftOpen className="hidden h-4 w-4 sm:block" aria-hidden="true" />
            )}
            <span>Filters</span>
            {activeFacetCount > 0 && (
              <Badge variant="default" className="px-1.5 py-0 text-[11px]">
                {activeFacetCount}
              </Badge>
            )}
          </Button>

          <form
            role="search"
            onSubmit={(event) => {
              event.preventDefault();
              flushSearchNow();
            }}
            className="col-span-3 flex min-w-0 flex-1 basis-[235px] items-center gap-1.5"
          >
            <div className="relative flex min-w-0 flex-1 items-center">
              <Search
                className="pointer-events-none absolute left-3 h-4 w-4 text-ink-muted"
                aria-hidden="true"
              />
              <Input
                aria-label="Search jobs"
                placeholder={compactFilters ? 'Search jobs' : 'Search title, company, or description (EN / 中文)...'}
                value={draftFilters.q}
                onChange={(event) => updateDraft({ q: event.target.value })}
                className="pr-8 pl-9"
              />
              {draftFilters.q && (
                <button
                  type="button"
                  aria-label="Clear search query"
                  onClick={() => {
                    if (appliedFilters.q.trim()) {
                      updateAppliedChip({ q: '' });
                    } else {
                      updateDraft({ q: '' });
                    }
                  }}
                  className="absolute right-2 inline-flex h-6 w-6 min-h-0 items-center justify-center rounded border-0 bg-transparent p-0 text-ink-muted hover:bg-surface-2 hover:text-ink-primary"
                >
                  <X className="h-3.5 w-3.5" aria-hidden="true" />
                </button>
              )}
            </div>
            <Button
              type="submit"
              variant="primary"
              size="md"
              data-dirty={hasUnappliedChanges ? 'true' : 'false'}
              aria-describedby={
                hasUnappliedChanges ? 'jobs-unapplied-changes-hint' : undefined
              }
              title={
                hasUnappliedChanges
                  ? 'Unapplied filter changes — click to update search results'
                  : 'Run search'
              }
              className={cn(
                'shrink-0',
                hasUnappliedChanges &&
                  'ring-2 ring-brand/40 ring-offset-1 ring-offset-surface-1',
              )}
            >
              <span>Search</span>
              {hasUnappliedChanges && (
                <span
                  aria-hidden="true"
                  className="h-2 w-2 rounded-full bg-surface-0"
                />
              )}
            </Button>
            {hasUnappliedChanges && (
              <span id="jobs-unapplied-changes-hint" className="sr-only">
                Unapplied filter changes
              </span>
            )}
          </form>

          <div className="min-w-0 shrink-0 sm:w-[116px]">
            <NativeSelect
              aria-label="Retrieval mode"
              className="max-sm:pl-1.5 max-sm:pr-6 max-sm:text-xs"
              value={draftFilters.retrievalMode}
              onChange={(event) =>
                updateImmediate({
                  retrievalMode: event.target.value as RetrievalMode,
                })
              }
            >
              {RETRIEVAL_MODE_OPTIONS.map((option) => (
                <option key={option.value} value={option.value}>
                  {option.label}
                </option>
              ))}
            </NativeSelect>
          </div>

          <div className="col-span-2 min-w-0 shrink-0 sm:w-[180px]">
            <NativeSelect
              aria-label="Sort by"
              value={draftFilters.sortBy}
              onChange={(event) =>
                updateImmediate({
                  sortBy: normalizeSortBy(event.target.value),
                })
              }
            >
              {SORT_BY_OPTIONS.map((option) => (
                <option key={option.value} value={option.value}>
                  {option.label}
                </option>
              ))}
            </NativeSelect>
          </div>

          <Button
            variant="secondary"
            size="md"
            className="max-sm:order-last max-sm:gap-1 max-sm:px-1 max-sm:text-xs"
            disabled={isExporting}
            onClick={() => void handleExportCsv()}
          >
            <Download className="hidden h-4 w-4 min-[380px]:block" aria-hidden="true" />
            {isExporting ? 'Exporting...' : 'Export CSV'}
          </Button>

          <Button variant="primary" size="md" className="max-sm:order-last max-sm:gap-1 max-sm:px-1 max-sm:text-xs" onClick={handleOpenAddDrawer}>
            <Plus className="h-4 w-4" aria-hidden="true" />
            Add Job
          </Button>
        </div>

        {/* Subtle currency guidance when sorting by salary without currency/country filter */}
        {showSalarySortCurrencyHint && (
          <div
            role="note"
            className="flex items-center gap-1.5 text-xs text-ink-secondary"
          >
            <Info className="h-3.5 w-3.5 shrink-0 text-brand" aria-hidden="true" />
            <span>
              Tip: select HKD/SGD currency for apples-to-apples salary sorting
            </span>
          </div>
        )}

        {/* Active filter chips */}
        {activeChips.length > 0 && (
          <div
            aria-label="Active filters"
            className="flex flex-wrap items-center gap-1.5 border-t border-border-subtle pt-2"
          >
            {activeChips.map((chip) => (
              <Badge
                key={chip.key}
                variant="secondary"
                className="max-w-full min-w-0 gap-1 pr-1"
              >
                <span className="truncate">{chip.label}</span>
                <button
                  type="button"
                  aria-label={`Remove ${chip.label}`}
                  onClick={chip.onRemove}
                  className="inline-flex h-4 w-4 min-h-0 shrink-0 items-center justify-center rounded-full border-0 bg-transparent p-0 text-ink-muted hover:bg-surface-3 hover:text-ink-primary"
                >
                  <X className="h-3 w-3" aria-hidden="true" />
                </button>
              </Badge>
            ))}
            <button
              type="button"
              onClick={handleResetFilters}
              className="ml-1 min-h-6 border-0 bg-transparent px-1.5 py-0 text-xs font-medium text-brand hover:underline"
            >
              Reset filters
            </button>
          </div>
        )}

        {/* CSV export confirmation notice */}
        {exportNotice && !exportError && (
          <div
            role="status"
            aria-live="polite"
            className="flex flex-wrap items-center justify-between gap-2 rounded-md border border-status-success/40 bg-status-success/10 px-3 py-2 text-xs text-ink-primary"
          >
            <span className="min-w-0 flex-1 break-words">{exportNotice}</span>
            <button
              type="button"
              aria-label="Dismiss export notice"
              onClick={() => setExportNotice(null)}
              className="inline-flex h-5 w-5 min-h-0 shrink-0 items-center justify-center rounded border-0 bg-transparent p-0 text-ink-muted hover:bg-surface-2 hover:text-ink-primary"
            >
              <X className="h-3.5 w-3.5" aria-hidden="true" />
            </button>
          </div>
        )}

        {/* Inline CSV export error (only shown on actual failure) */}
        {exportError && (
          <div
            role="alert"
            className="flex flex-col gap-2 rounded-md border border-status-danger/40 bg-status-danger/10 px-3 py-2 text-xs"
          >
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="flex min-w-0 flex-1 items-center gap-1.5 text-ink-primary">
                <AlertCircle
                  className="h-3.5 w-3.5 shrink-0 text-status-danger"
                  aria-hidden="true"
                />
                <span className="min-w-0 break-words">{exportError.message}</span>
              </div>
              <Button
                variant="secondary"
                size="sm"
                className="shrink-0"
                disabled={isExporting}
                onClick={() => void handleExportCsv()}
              >
                Retry
              </Button>
            </div>
            {exportError.requestId && (
              <TechnicalDetails>
                <span className="block break-all font-mono">
                  Diagnostic ID: {exportError.requestId}
                </span>
              </TechnicalDetails>
            )}
          </div>
        )}
      </header>

      {/* Master-Detail Explorer Body */}
      <div className="flex flex-col gap-3.5 lg:flex-row lg:items-start">
        {compactFilters ? (
          <Sheet open={filterSheetOpen} onOpenChange={setFilterSheetOpen}>
            <SheetContent
              side="left"
              aria-describedby={undefined}
              className="gap-2 p-0 pt-5"
              onCloseAutoFocus={(event) => {
                event.preventDefault();
                filterButton.current?.focus({ preventScroll: true });
              }}
            >
              <SheetHeader className="px-4 pb-0">
                <SheetTitle className="text-sm">Job filters</SheetTitle>
              </SheetHeader>
              <div className="min-h-0 flex-1 overflow-y-auto">{filterRail}</div>
            </SheetContent>
          </Sheet>
        ) : railOpen && filterRail}

        <JobsVirtualList
          jobs={jobs}
          total={total}
          page={page}
          pageSize={PAGE_SIZE}
          totalPages={totalPages}
          selectedJobId={effectiveSelectedJobId}
          isLoading={searchQuery.isLoading}
          isFetching={searchQuery.isFetching}
          error={searchError}
          onSelectJob={handleSelectJob}
          onPageChange={setPage}
          onRetry={() => void searchQuery.refetch()}
          onResetFilters={handleResetFilters}
        />

        {compactDetail ? (
          <Sheet
            open={Boolean(routeSearch.job_id || savedPreview) && !isDrawerOpen}
            onOpenChange={(open) => {
              if (!open) {
                setSavedPreview(false);
                setPinnedJobId(null);
                syncRouteSearch(appliedFilters);
              }
            }}
          >
            <SheetContent
              aria-describedby={undefined}
              className="gap-2 p-2 pt-5"
              onCloseAutoFocus={(event) => {
                if (lastOption.current?.isConnected) {
                  event.preventDefault();
                  lastOption.current.focus({ preventScroll: true });
                }
              }}
            >
              <SheetHeader className="px-3 pb-0">
                <SheetTitle className="text-sm">Job details</SheetTitle>
              </SheetHeader>
              <div className="flex min-h-0 flex-1 flex-col overflow-y-auto" key={effectiveSelectedJobId}>
                {detailPane}
              </div>
            </SheetContent>
          </Sheet>
        ) : detailPane}
      </div>

      {/* Slide-over + Add Job / Edit Job Drawer */}
      <JobIntakeSheet
        open={isDrawerOpen}
        mode={drawerMode}
        editingJob={editingJob}
        employmentTypeOptions={filterMetaQuery.data?.employment_types}
        onOpenChange={handleDrawerOpenChange}
        onSaved={handleManualJobSaved}
        onCloseAutoFocus={(event) => {
          if (lastDrawerTriggerRef.current?.isConnected) {
            event.preventDefault();
            lastDrawerTriggerRef.current.focus({ preventScroll: true });
          }
          lastDrawerTriggerRef.current = null;
        }}
      />
    </div>
  );
}

export default JobsWorkspace;
