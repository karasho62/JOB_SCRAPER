import * as React from 'react';
import {
  Bookmark,
  Check,
  ChevronDown,
  ChevronRight,
  ChevronsUpDown,
  Clock,
  RotateCcw,
  Trash2,
  X,
} from 'lucide-react';
import {
  Badge,
  Button,
  Command,
  CommandEmpty,
  CommandGroup,
  CommandInput,
  CommandItem,
  CommandList,
  Input,
  NativeSelect,
  Popover,
  PopoverContent,
  PopoverTrigger,
  Switch,
} from '@/components/ui';
import { cn } from '@/lib/utils';
import {
  OTHER_ORIGINS_GROUP_KEY,
  OTHER_ORIGINS_GROUP_LABEL,
  groupSources,
  useSourceCatalog,
} from '@/lib/sourceCatalog';
import type { CompanyIndustryGroup } from '@/workspaces/companies/types';
import {
  COUNTRY_OPTIONS,
  CURRENCY_OPTIONS,
  buildSourceFacetOptions,
  hasActiveFilters,
  normalizeCurrency,
  resolveIndustryFilterLabel,
  type SourceFacetOption,
} from './jobsModel';
import { useCompanyLookupQuery } from './useJobsSearch';
import type {
  CompanyOption,
  ExtendedFilterOptionsResponse,
  ExtendedJobSearchFacets,
  IndustryOption,
  JobsFilterState,
  RecentSearchEntry,
  SavedSearchEntry,
  SkillOption,
  SourceSiteKey,
} from './types';

export interface JobsFacetRailProps {
  filters: JobsFilterState;
  facets?: ExtendedJobSearchFacets | null;
  filterMeta?: ExtendedFilterOptionsResponse | null;
  industryCatalog?: readonly CompanyIndustryGroup[];
  industryOptions: IndustryOption[];
  skillOptions: SkillOption[];
  savedSearches: SavedSearchEntry[];
  recentSearches: RecentSearchEntry[];
  hasUnappliedChanges: boolean;
  pendingChangeCount: number;
  hasAppliedFilters?: boolean;
  onChangeDraft: (patch: Partial<JobsFilterState>) => void;
  onApplyFilters: () => void;
  onResetFilters: () => void;
  onSaveSearch: (name: string) => void;
  onDeleteSavedSearch: (id: string) => void;
  onExecuteSavedSearch: (filters: JobsFilterState) => void;
}

export function JobsFacetRail({
  filters,
  facets,
  filterMeta,
  industryCatalog,
  industryOptions,
  skillOptions,
  savedSearches,
  recentSearches,
  hasUnappliedChanges,
  pendingChangeCount,
  hasAppliedFilters = false,
  onChangeDraft,
  onApplyFilters,
  onResetFilters,
  onSaveSearch,
  onDeleteSavedSearch,
  onExecuteSavedSearch,
}: JobsFacetRailProps) {
  const sourceCatalog = useSourceCatalog();
  const [industryOpen, setIndustryOpen] = React.useState(false);
  const [skillOpen, setSkillOpen] = React.useState(false);
  const [companyOpen, setCompanyOpen] = React.useState(false);
  const [companySearch, setCompanySearch] = React.useState('');
  const [savedSearchName, setSavedSearchName] = React.useState('');
  const [expandedSourceGroups, setExpandedSourceGroups] = React.useState<
    Record<string, boolean>
  >({
    boards: true,
    ecosystems: false,
    agencies: false,
    [OTHER_ORIGINS_GROUP_KEY]: true,
  });

  const companyLookup = useCompanyLookupQuery(companySearch, companyOpen);

  const sourceCounts = React.useMemo(() => {
    const map = new Map<string, number>();
    for (const item of facets?.sources ?? []) {
      map.set(item.id.toLowerCase(), item.count);
    }
    return map;
  }, [facets?.sources]);

  const groupedSourceOptions = React.useMemo(() => {
    const baseOptions = buildSourceFacetOptions(sourceCatalog);
    const knownIds = new Set<string>(baseOptions.map((item) => item.id));
    const combined: SourceFacetOption[] = [...baseOptions];

    for (const facet of facets?.sources ?? []) {
      const normalizedId = facet.id.trim().toLowerCase();
      if (!normalizedId || knownIds.has(normalizedId)) continue;
      knownIds.add(normalizedId);
      combined.push({
        id: normalizedId,
        label: facet.label || normalizedId,
        group: OTHER_ORIGINS_GROUP_KEY,
        groupLabel: OTHER_ORIGINS_GROUP_LABEL,
      });
    }

    return groupSources(combined, sourceCatalog, { includeOtherGroup: true });
  }, [facets?.sources, sourceCatalog]);

  const toggleSourceGroup = (groupKey: string) => {
    setExpandedSourceGroups((prev) => ({
      ...prev,
      [groupKey]: !(prev[groupKey] ?? false),
    }));
  };

  const countryCounts = React.useMemo(() => {
    const map = new Map<string, number>();
    for (const item of facets?.countries ?? []) {
      map.set(item.id.toUpperCase(), item.count);
    }
    return map;
  }, [facets?.countries]);

  const industryGroups = React.useMemo(() => {
    const groups = new Map<string, { label: string; items: IndustryOption[] }>();
    for (const option of industryOptions) {
      const existing = groups.get(option.l1);
      if (existing) {
        existing.items.push(option);
      } else {
        groups.set(option.l1, { label: option.l1Label, items: [option] });
      }
    }
    return Array.from(groups.entries());
  }, [industryOptions]);

  const categoryOptions = React.useMemo(() => {
    const byId = new Map<string, { id: string; label: string; count?: number }>();
    for (const option of filterMeta?.source_classifications ?? []) {
      byId.set(option.id, {
        id: option.id,
        label: option.path || option.label,
      });
    }
    for (const facet of facets?.source_classifications ?? []) {
      const existing = byId.get(facet.id);
      byId.set(facet.id, {
        id: facet.id,
        label: existing?.label || facet.path || facet.label,
        count: facet.count,
      });
    }
    return Array.from(byId.values()).sort((a, b) => a.label.localeCompare(b.label));
  }, [facets?.source_classifications, filterMeta?.source_classifications]);

  const companyOptions = React.useMemo<CompanyOption[]>(() => {
    const byId = new Map<string, CompanyOption>();
    for (const facet of facets?.companies ?? []) {
      byId.set(facet.id, {
        id: facet.id,
        name: facet.label,
        count: facet.count,
      });
    }
    for (const item of companyLookup.data ?? []) {
      const existing = byId.get(item.id);
      byId.set(item.id, {
        id: item.id,
        name: item.name,
        location: item.location ?? null,
        count: existing?.count,
      });
    }
    const queryLower = companySearch.trim().toLowerCase();
    return Array.from(byId.values()).filter((item) =>
      queryLower ? item.name.toLowerCase().includes(queryLower) : true,
    );
  }, [companyLookup.data, companySearch, facets?.companies]);

  const skillLabelById = React.useMemo(() => {
    const map = new Map<string, string>();
    for (const skill of skillOptions) {
      map.set(skill.id.toLowerCase(), skill.name);
    }
    return map;
  }, [skillOptions]);

  const activeFiltersExist =
    hasActiveFilters(filters) || hasAppliedFilters || hasUnappliedChanges;

  const handleFilterInputKeyDown = (
    event: React.KeyboardEvent<HTMLInputElement>,
  ) => {
    if (event.key === 'Enter') {
      event.preventDefault();
      onApplyFilters();
    }
  };

  const toggleSource = (sourceId: SourceSiteKey) => {
    const exists = filters.sources.includes(sourceId);
    const nextSources = exists
      ? filters.sources.filter((item) => item !== sourceId)
      : [...filters.sources, sourceId];
    onChangeDraft({ sources: nextSources });
  };

  const toggleSkill = (skillId: string) => {
    const exists = filters.skillIds.some(
      (item) => item.toLowerCase() === skillId.toLowerCase(),
    );
    const nextSkills = exists
      ? filters.skillIds.filter((item) => item.toLowerCase() !== skillId.toLowerCase())
      : [...filters.skillIds, skillId];
    onChangeDraft({ skillIds: nextSkills });
  };

  const handleSaveSubmit = (event: React.FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const trimmed = savedSearchName.trim();
    if (!trimmed) return;
    onSaveSearch(trimmed);
    setSavedSearchName('');
  };

  const industryDisplayLabel =
    resolveIndustryFilterLabel(
      filters.industryL1,
      filters.industryL2,
      industryCatalog,
    ) ?? 'All industries';

  const companyDisplayLabel =
    filters.companyName || filters.companyId || 'All companies';

  return (
    <aside
      aria-label="Job filters"
      className="flex w-full shrink-0 flex-col gap-4 rounded-lg border border-border-subtle bg-surface-1 p-3.5 lg:w-[256px]"
    >
      <div className="flex items-center justify-between gap-2 border-b border-border-subtle pb-2.5">
        <div className="flex items-center gap-1.5">
          <span className="text-xs font-semibold uppercase tracking-wider text-ink-muted">
            Filters
          </span>
          {hasUnappliedChanges && (
            <Badge variant="default" className="px-1.5 py-0 text-[10px]">
              {pendingChangeCount} pending
            </Badge>
          )}
        </div>
        {activeFiltersExist && (
          <Button
            variant="ghost"
            size="sm"
            onClick={onResetFilters}
            className="h-7 min-h-7 px-2 text-xs text-ink-secondary hover:text-ink-primary"
          >
            <RotateCcw className="h-3 w-3" aria-hidden="true" />
            Reset filters
          </Button>
        )}
      </div>

      {/* Country pills */}
      <div className="flex flex-col gap-1.5">
        <span className="text-xs font-semibold text-ink-secondary">Country</span>
        <div
          role="group"
          aria-label="Country"
          className="grid grid-cols-3 gap-1 rounded-md border border-border-subtle bg-surface-0 p-1"
        >
          {COUNTRY_OPTIONS.map((option) => {
            const active = filters.country === option.value;
            const count =
              option.value !== 'ALL' ? countryCounts.get(option.value) : undefined;
            return (
              <button
                key={option.value}
                type="button"
                aria-pressed={active}
                onClick={() => onChangeDraft({ country: option.value })}
                className={cn(
                  'inline-flex h-7 min-h-7 items-center justify-center gap-1 rounded border-0 px-2 py-0 text-xs font-semibold transition-colors',
                  active
                    ? 'bg-brand text-surface-0'
                    : 'bg-transparent text-ink-secondary hover:bg-surface-2 hover:text-ink-primary',
                )}
              >
                <span>{option.label}</span>
                {typeof count === 'number' && (
                  <span className="text-[10px] opacity-75">{count}</span>
                )}
              </button>
            );
          })}
        </div>
      </div>

      {/* Direct Employers Only switch */}
      <div className="flex items-center justify-between gap-2 rounded-md border border-border-subtle bg-surface-0/60 px-2.5 py-2">
        <label
          htmlFor="jobs-direct-employers-switch"
          className="cursor-pointer text-xs font-medium text-ink-primary"
        >
          Direct Employers Only
        </label>
        <Switch
          id="jobs-direct-employers-switch"
          aria-label="Direct Employers Only"
          checked={filters.directOnly}
          onCheckedChange={(checked) => onChangeDraft({ directOnly: checked })}
        />
      </div>

      {/* Cross-source duplicate folding switch */}
      <div className="flex items-center justify-between gap-2 rounded-md border border-border-subtle bg-surface-0/60 px-2.5 py-2">
        <label
          htmlFor="jobs-fold-duplicates-switch"
          className="cursor-pointer text-xs font-medium text-ink-primary"
        >
          Fold Duplicate Sources
        </label>
        <Switch
          id="jobs-fold-duplicates-switch"
          aria-label="Fold Duplicate Sources"
          checked={filters.foldDuplicates}
          onCheckedChange={(checked) =>
            onChangeDraft({ foldDuplicates: checked })
          }
        />
      </div>

      {/* 2-level Company Industry Command combobox */}
      <div className="flex flex-col gap-1.5">
        <span className="text-xs font-semibold text-ink-secondary">
          Company Industry
        </span>
        <Popover open={industryOpen} onOpenChange={setIndustryOpen}>
          <PopoverTrigger asChild>
            <Button
              variant="outline"
              size="sm"
              role="combobox"
              aria-label="Company Industry"
              aria-expanded={industryOpen}
              className="w-full justify-between border-border-strong bg-surface-0 px-2.5 font-normal text-ink-primary"
            >
              <span className="truncate">{industryDisplayLabel}</span>
              <ChevronsUpDown
                className="h-3.5 w-3.5 shrink-0 text-ink-muted"
                aria-hidden="true"
              />
            </Button>
          </PopoverTrigger>
          <PopoverContent className="w-[260px] p-0" align="start">
            <Command>
              <CommandInput placeholder="Search industry..." />
              <CommandList>
                <CommandEmpty>
                  {industryOptions.length === 0
                    ? 'No industry taxonomy loaded yet.'
                    : 'No matching industry.'}
                </CommandEmpty>
                {(filters.industryL1 || filters.industryL2) && (
                  <CommandGroup>
                    <CommandItem
                      value="All industries clear"
                      onSelect={() => {
                        onChangeDraft({ industryL1: '', industryL2: '' });
                        setIndustryOpen(false);
                      }}
                    >
                      <X className="h-3.5 w-3.5 text-ink-muted" aria-hidden="true" />
                      <span>All industries</span>
                    </CommandItem>
                  </CommandGroup>
                )}
                {industryGroups.map(([l1Code, group]) => {
                  const hasL1Root = group.items.some((item) => !item.l2);
                  return (
                    <CommandGroup key={l1Code} heading={group.label}>
                      {!hasL1Root && (
                        <CommandItem
                          value={`${group.label} ${l1Code} all`}
                          onSelect={() => {
                            onChangeDraft({ industryL1: l1Code, industryL2: '' });
                            setIndustryOpen(false);
                          }}
                        >
                          <Check
                            className={cn(
                              'h-3.5 w-3.5 text-brand',
                              filters.industryL1 === l1Code && !filters.industryL2
                                ? 'opacity-100'
                                : 'opacity-0',
                            )}
                            aria-hidden="true"
                          />
                          <span className="truncate">All {group.label}</span>
                        </CommandItem>
                      )}
                      {group.items.map((item) => {
                        const selected =
                          filters.industryL1 === item.l1 &&
                          filters.industryL2 === (item.l2 ?? '');
                        return (
                          <CommandItem
                            key={item.key}
                            value={`${item.l1Label} ${item.l2Label ?? 'all'} ${item.code} ${item.labelZh ?? ''}`}
                            onSelect={() => {
                              onChangeDraft({
                                industryL1: item.l1,
                                industryL2: item.l2 ?? '',
                              });
                              setIndustryOpen(false);
                            }}
                          >
                            <Check
                              className={cn(
                                'h-3.5 w-3.5 text-brand',
                                selected ? 'opacity-100' : 'opacity-0',
                              )}
                              aria-hidden="true"
                            />
                            <span className="truncate">
                              {item.l2Label ? item.l2Label : `All ${item.l1Label}`}
                            </span>
                            {typeof item.count === 'number' && (
                              <span className="ml-auto text-xs text-ink-muted">
                                {item.count}
                              </span>
                            )}
                          </CommandItem>
                        );
                      })}
                    </CommandGroup>
                  );
                })}
              </CommandList>
            </Command>
          </PopoverContent>
        </Popover>
      </div>

      {/* Source multi-select grouped badges */}
      <div className="flex flex-col gap-1.5">
        <div className="flex items-center justify-between gap-2">
          <span className="text-xs font-semibold text-ink-secondary">
            Source
          </span>
          {filters.sources.length > 0 && (
            <Badge variant="default" className="text-[10px]">
              {filters.sources.length} selected
            </Badge>
          )}
        </div>
        <div
          role="group"
          aria-label="Job sources"
          className="flex flex-col gap-1.5"
        >
          {groupedSourceOptions.map((group) => {
            const selectedInGroup = group.items.filter((source) =>
              filters.sources.includes(source.id),
            ).length;
            const groupJobCount = group.items.reduce(
              (sum, source) => sum + (sourceCounts.get(source.id) ?? 0),
              0,
            );
            const hasFacetCounts = group.items.some((source) =>
              sourceCounts.has(source.id),
            );
            const isExpanded =
              expandedSourceGroups[group.key] !== undefined
                ? expandedSourceGroups[group.key] || selectedInGroup > 0
                : selectedInGroup > 0;

            return (
              <div
                key={group.key}
                data-source-facet-group={group.key}
                className="rounded-md border border-border-subtle/80 bg-surface-0/50"
              >
                <button
                  type="button"
                  aria-expanded={isExpanded}
                  onClick={() => toggleSourceGroup(group.key)}
                  className="flex w-full cursor-pointer items-center justify-between gap-1.5 px-2 py-1.5 text-left text-[11px] font-semibold text-ink-secondary transition-colors hover:text-ink-primary"
                >
                  <span className="flex min-w-0 items-center gap-1">
                    {isExpanded ? (
                      <ChevronDown
                        className="h-3 w-3 shrink-0 text-ink-muted"
                        aria-hidden="true"
                      />
                    ) : (
                      <ChevronRight
                        className="h-3 w-3 shrink-0 text-ink-muted"
                        aria-hidden="true"
                      />
                    )}
                    <span className="truncate">{group.label}</span>
                  </span>
                  <span className="flex shrink-0 items-center gap-1 text-[10px] font-medium text-ink-muted">
                    {selectedInGroup > 0 && (
                      <span className="rounded-full bg-brand/20 px-1.5 py-0.25 text-brand">
                        {selectedInGroup}
                      </span>
                    )}
                    <span>
                      {hasFacetCounts
                        ? `${groupJobCount}`
                        : `${group.items.length}`}
                    </span>
                  </span>
                </button>
                {isExpanded && (
                  <div className="flex flex-wrap gap-1 border-t border-border-subtle/60 p-1.5">
                    {group.items.map((source) => {
                      const active = filters.sources.includes(source.id);
                      const count = sourceCounts.get(source.id);
                      return (
                        <button
                          key={source.id}
                          type="button"
                          aria-pressed={active}
                          onClick={() => toggleSource(source.id)}
                          className={cn(
                            'inline-flex h-6 min-h-6 cursor-pointer items-center gap-1 rounded-full border px-2 py-0 text-[11px] font-medium transition-colors',
                            active
                              ? 'border-brand/50 bg-brand/20 text-brand'
                              : 'border-border-subtle bg-surface-1 text-ink-secondary hover:border-border-strong hover:text-ink-primary',
                          )}
                        >
                          <span>{source.label}</span>
                          {typeof count === 'number' && (
                            <span className="text-[10px] opacity-75">
                              {count}
                            </span>
                          )}
                        </button>
                      );
                    })}
                  </div>
                )}
              </div>
            );
          })}
        </div>
      </div>

      {/* Skill Command combobox */}
      <div className="flex flex-col gap-1.5">
        <span className="text-xs font-semibold text-ink-secondary">Skill</span>
        <Popover open={skillOpen} onOpenChange={setSkillOpen}>
          <PopoverTrigger asChild>
            <Button
              variant="outline"
              size="sm"
              role="combobox"
              aria-label="Filter by skill"
              aria-expanded={skillOpen}
              className="w-full justify-between border-border-strong bg-surface-0 px-2.5 font-normal text-ink-primary"
            >
              <span className="truncate">
                {filters.skillIds.length > 0
                  ? `${filters.skillIds.length} skill${filters.skillIds.length === 1 ? '' : 's'} selected`
                  : 'Select skills...'}
              </span>
              <ChevronsUpDown
                className="h-3.5 w-3.5 shrink-0 text-ink-muted"
                aria-hidden="true"
              />
            </Button>
          </PopoverTrigger>
          <PopoverContent className="w-[260px] p-0" align="start">
            <Command>
              <CommandInput placeholder="Search skills..." />
              <CommandList>
                <CommandEmpty>No matching skills.</CommandEmpty>
                <CommandGroup>
                  {skillOptions.map((skill) => {
                    const isSelected = filters.skillIds.some(
                      (id) => id.toLowerCase() === skill.id.toLowerCase(),
                    );
                    return (
                      <CommandItem
                        key={skill.id}
                        value={`${skill.name} ${skill.code} ${skill.category ?? ''}`}
                        onSelect={() => toggleSkill(skill.id)}
                      >
                        <Check
                          className={cn(
                            'h-3.5 w-3.5 text-brand',
                            isSelected ? 'opacity-100' : 'opacity-0',
                          )}
                          aria-hidden="true"
                        />
                        <span className="truncate">{skill.name}</span>
                        {typeof skill.count === 'number' && (
                          <span className="ml-auto text-xs text-ink-muted">
                            {skill.count}
                          </span>
                        )}
                      </CommandItem>
                    );
                  })}
                </CommandGroup>
              </CommandList>
            </Command>
          </PopoverContent>
        </Popover>
        {filters.skillIds.length > 0 && (
          <div className="flex flex-wrap gap-1">
            {filters.skillIds.map((skillId) => (
              <Badge key={skillId} variant="default" className="gap-1 pr-1">
                <span>{skillLabelById.get(skillId.toLowerCase()) ?? skillId}</span>
                <button
                  type="button"
                  aria-label={`Remove skill ${skillLabelById.get(skillId.toLowerCase()) ?? skillId}`}
                  onClick={() => toggleSkill(skillId)}
                  className="inline-flex h-4 w-4 min-h-0 items-center justify-center rounded-full border-0 bg-transparent p-0 text-current hover:bg-brand/20"
                >
                  <X className="h-3 w-3" aria-hidden="true" />
                </button>
              </Badge>
            ))}
          </div>
        )}
      </div>

      {/* Company Command combobox */}
      <div className="flex flex-col gap-1.5">
        <span className="text-xs font-semibold text-ink-secondary">Company</span>
        <Popover open={companyOpen} onOpenChange={setCompanyOpen}>
          <PopoverTrigger asChild>
            <Button
              variant="outline"
              size="sm"
              role="combobox"
              aria-label="Filter by company"
              aria-expanded={companyOpen}
              className="w-full justify-between border-border-strong bg-surface-0 px-2.5 font-normal text-ink-primary"
            >
              <span className="truncate">{companyDisplayLabel}</span>
              <ChevronsUpDown
                className="h-3.5 w-3.5 shrink-0 text-ink-muted"
                aria-hidden="true"
              />
            </Button>
          </PopoverTrigger>
          <PopoverContent className="w-[260px] p-0" align="start">
            <Command shouldFilter={false}>
              <CommandInput
                placeholder="Search employers..."
                value={companySearch}
                onValueChange={setCompanySearch}
              />
              <CommandList>
                {companyLookup.isLoading && (
                  <div className="py-4 text-center text-xs text-ink-muted">
                    Searching employers...
                  </div>
                )}
                {!companyLookup.isLoading && companyOptions.length === 0 && (
                  <CommandEmpty>No matching companies.</CommandEmpty>
                )}
                {filters.companyId && (
                  <CommandGroup>
                    <CommandItem
                      value="__clear_company"
                      onSelect={() => {
                        onChangeDraft({ companyId: '', companyName: '' });
                        setCompanyOpen(false);
                      }}
                    >
                      <X className="h-3.5 w-3.5 text-ink-muted" aria-hidden="true" />
                      <span>All companies</span>
                    </CommandItem>
                  </CommandGroup>
                )}
                {companyOptions.length > 0 && (
                  <CommandGroup>
                    {companyOptions.map((company) => {
                      const selected = filters.companyId === company.id;
                      return (
                        <CommandItem
                          key={company.id}
                          value={company.id}
                          onSelect={() => {
                            onChangeDraft({
                              companyId: company.id,
                              companyName: company.name,
                            });
                            setCompanyOpen(false);
                          }}
                        >
                          <Check
                            className={cn(
                              'h-3.5 w-3.5 text-brand',
                              selected ? 'opacity-100' : 'opacity-0',
                            )}
                            aria-hidden="true"
                          />
                          <div className="flex min-w-0 flex-col">
                            <span className="truncate">{company.name}</span>
                            {company.location && (
                              <span className="truncate text-[11px] text-ink-muted">
                                {company.location}
                              </span>
                            )}
                          </div>
                          {typeof company.count === 'number' && (
                            <span className="ml-auto text-xs text-ink-muted">
                              {company.count}
                            </span>
                          )}
                        </CommandItem>
                      );
                    })}
                  </CommandGroup>
                )}
              </CommandList>
            </Command>
          </PopoverContent>
        </Popover>
      </div>

      {/* Source Categories */}
      <div className="flex flex-col gap-1.5">
        <label
          htmlFor="jobs-source-categories"
          className="text-xs font-semibold text-ink-secondary"
        >
          Source Categories
        </label>
        <NativeSelect
          id="jobs-source-categories"
          aria-label="Source Categories"
          value={filters.categoryIds[0] ?? ''}
          onChange={(event) => {
            const value = event.target.value;
            onChangeDraft({ categoryIds: value ? [value] : [] });
          }}
          className="h-8 text-xs"
        >
          <option value="">All categories</option>
          {categoryOptions.map((option) => (
            <option key={option.id} value={option.id}>
              {typeof option.count === 'number'
                ? `${option.label} (${option.count})`
                : option.label}
            </option>
          ))}
        </NativeSelect>
      </div>

      {/* Salary: Effective Currency + Normalized Monthly Salary */}
      <div className="flex flex-col gap-2 border-t border-border-subtle pt-3">
        <div className="flex flex-col gap-1.5">
          <label
            htmlFor="jobs-effective-currency"
            className="text-xs font-semibold text-ink-secondary"
          >
            Effective Currency
          </label>
          <NativeSelect
            id="jobs-effective-currency"
            aria-label="Effective Currency"
            value={filters.currency}
            onChange={(event) =>
              onChangeDraft({
                currency: normalizeCurrency(event.target.value),
              })
            }
            className="h-8 text-xs"
          >
            {CURRENCY_OPTIONS.map((option) => (
              <option key={option.value || 'any'} value={option.value}>
                {option.label}
              </option>
            ))}
          </NativeSelect>
        </div>

        <div className="flex flex-col gap-1.5">
          <span className="text-xs font-semibold text-ink-secondary">
            Normalized Monthly Salary
          </span>
          <div className="grid grid-cols-2 gap-1.5">
            <Input
              type="number"
              min={0}
              inputMode="numeric"
              aria-label="Minimum monthly salary"
              placeholder="Min /mo"
              value={filters.salaryMin}
              onChange={(event) =>
                onChangeDraft({ salaryMin: event.target.value })
              }
              onKeyDown={handleFilterInputKeyDown}
              className="h-8 px-2 text-xs"
            />
            <Input
              type="number"
              min={0}
              inputMode="numeric"
              aria-label="Maximum monthly salary"
              placeholder="Max /mo"
              value={filters.salaryMax}
              onChange={(event) =>
                onChangeDraft({ salaryMax: event.target.value })
              }
              onKeyDown={handleFilterInputKeyDown}
              className="h-8 px-2 text-xs"
            />
          </div>
        </div>
      </div>

      {/* Experience & Posted Date */}
      <div className="flex flex-col gap-2 border-t border-border-subtle pt-3">
        <div className="flex flex-col gap-1.5">
          <span className="text-xs font-semibold text-ink-secondary">
            Experience (years)
          </span>
          <div className="grid grid-cols-2 gap-1.5">
            <Input
              type="number"
              min={0}
              inputMode="numeric"
              aria-label="Minimum experience years"
              placeholder="Min yrs"
              value={filters.experienceMin}
              onChange={(event) =>
                onChangeDraft({ experienceMin: event.target.value })
              }
              onKeyDown={handleFilterInputKeyDown}
              className="h-8 px-2 text-xs"
            />
            <Input
              type="number"
              min={0}
              inputMode="numeric"
              aria-label="Maximum experience years"
              placeholder="Max yrs"
              value={filters.experienceMax}
              onChange={(event) =>
                onChangeDraft({ experienceMax: event.target.value })
              }
              onKeyDown={handleFilterInputKeyDown}
              className="h-8 px-2 text-xs"
            />
          </div>
        </div>

        <div className="flex flex-col gap-1.5">
          <span className="text-xs font-semibold text-ink-secondary">
            Posted Date
          </span>
          <div className="grid grid-cols-2 gap-1.5">
            <Input
              type="date"
              aria-label="Posted date from"
              value={filters.postedDateFrom}
              onChange={(event) =>
                onChangeDraft({ postedDateFrom: event.target.value })
              }
              onKeyDown={handleFilterInputKeyDown}
              className="h-8 px-1.5 text-xs"
            />
            <Input
              type="date"
              aria-label="Posted date to"
              value={filters.postedDateTo}
              onChange={(event) =>
                onChangeDraft({ postedDateTo: event.target.value })
              }
              onKeyDown={handleFilterInputKeyDown}
              className="h-8 px-1.5 text-xs"
            />
          </div>
        </div>
      </div>

      {/* Saved & Recent Searches */}
      <div className="flex flex-col gap-2 border-t border-border-subtle pt-3">
        <span className="text-xs font-semibold text-ink-secondary">
          Saved &amp; Recent Searches
        </span>
        <form onSubmit={handleSaveSubmit} className="flex items-center gap-1.5">
          <Input
            aria-label="Saved search name"
            placeholder="Save search name..."
            value={savedSearchName}
            onChange={(event) => setSavedSearchName(event.target.value)}
            className="h-8 min-w-0 flex-1 px-2 text-xs"
          />
          <Button
            type="submit"
            variant="secondary"
            size="sm"
            disabled={!savedSearchName.trim()}
            className="h-8 min-h-8 px-2.5 text-xs"
          >
            Save
          </Button>
        </form>

        {savedSearches.length > 0 && (
          <div className="flex flex-col gap-1">
            {savedSearches.map((entry) => (
              <div
                key={entry.id}
                className="flex items-center gap-1 rounded-md border border-border-subtle bg-surface-0/70 pr-1"
              >
                <button
                  type="button"
                  onClick={() => onExecuteSavedSearch(entry.filters)}
                  className="flex min-h-8 min-w-0 flex-1 items-center gap-1.5 truncate border-0 bg-transparent px-2 py-1 text-left text-xs font-medium text-ink-primary hover:bg-surface-2"
                >
                  <Bookmark
                    className="h-3 w-3 shrink-0 text-brand"
                    aria-hidden="true"
                  />
                  <span className="truncate">{entry.name}</span>
                </button>
                <button
                  type="button"
                  aria-label={`Remove saved search ${entry.name}`}
                  onClick={() => onDeleteSavedSearch(entry.id)}
                  className="inline-flex h-6 w-6 min-h-0 shrink-0 items-center justify-center rounded border-0 bg-transparent p-0 text-ink-muted hover:bg-surface-2 hover:text-status-danger"
                >
                  <Trash2 className="h-3 w-3" aria-hidden="true" />
                </button>
              </div>
            ))}
          </div>
        )}

        {recentSearches.length > 0 && (
          <div className="flex flex-col gap-1 pt-1">
            <span className="text-[11px] font-medium uppercase tracking-wider text-ink-muted">
              Recent
            </span>
            {recentSearches.slice(0, 4).map((entry) => (
              <button
                key={entry.id}
                type="button"
                onClick={() => onExecuteSavedSearch(entry.filters)}
                className="flex min-h-7 min-w-0 items-center gap-1.5 truncate rounded border border-transparent bg-transparent px-2 py-1 text-left text-xs text-ink-secondary hover:border-border-subtle hover:bg-surface-2 hover:text-ink-primary"
              >
                <Clock
                  className="h-3 w-3 shrink-0 text-ink-muted"
                  aria-hidden="true"
                />
                <span className="truncate">{entry.label}</span>
              </button>
            ))}
          </div>
        )}
      </div>

      {/* Sticky Apply Filters / Reset footer */}
      <div className="sticky bottom-0 z-10 -mx-3.5 -mb-3.5 mt-auto flex items-center gap-2 rounded-b-lg border-t border-border-subtle bg-surface-1/95 px-3.5 py-2.5 backdrop-blur">
        <Button
          type="button"
          variant={hasUnappliedChanges ? 'primary' : 'secondary'}
          size="sm"
          disabled={!hasUnappliedChanges}
          data-dirty={hasUnappliedChanges ? 'true' : 'false'}
          title={
            hasUnappliedChanges
              ? `Apply ${pendingChangeCount} pending filter change${pendingChangeCount === 1 ? '' : 's'}`
              : 'All filters applied'
          }
          onClick={onApplyFilters}
          className={cn(
            'flex-1',
            hasUnappliedChanges &&
              'ring-2 ring-brand/35 ring-offset-1 ring-offset-surface-1',
          )}
        >
          <span>Apply Filters</span>
          {hasUnappliedChanges && (
            <span
              aria-hidden="true"
              className="inline-flex h-4 min-w-4 items-center justify-center rounded-full bg-surface-0/20 px-1 text-[10px] font-bold"
            >
              {pendingChangeCount}
            </span>
          )}
        </Button>
        {activeFiltersExist && (
          <Button
            type="button"
            variant="ghost"
            size="sm"
            onClick={onResetFilters}
            className="shrink-0 px-2 text-xs text-ink-secondary hover:text-ink-primary"
          >
            Reset
          </Button>
        )}
      </div>
    </aside>
  );
}
