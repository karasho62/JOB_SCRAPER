import * as React from 'react';
import { stripHtmlToSnippet } from './jobDescription';
import {
  tableFeatures,
  useTable,
  type ColumnDef,
} from '@tanstack/react-table';
import {
  observeElementRect as defaultObserveElementRect,
  useVirtualizer,
  type Rect,
  type Virtualizer,
} from '@tanstack/react-virtual';
import {
  AlertCircle,
  ChevronLeft,
  ChevronRight,
  Layers,
  RefreshCw,
} from 'lucide-react';
import { Badge, Button, TechnicalDetails } from '@/components/ui';
import { cn } from '@/lib/utils';
import {
  formatJobSalary,
  formatShortDate,
  formatSourceLabel,
  getAlternateSources,
  jobPageSummary,
  getJobSkillChips,
  resolveJobCountry,
  resolveJobSourceKey,
} from './jobsModel';
import type { JobListItem, RequestErrorInfo } from './types';

const JOB_TABLE_FEATURES = tableFeatures({});

const FALLBACK_VIEWPORT: Rect = { width: 420, height: 680 };

function observeScrollContainerRect(
  instance: Virtualizer<HTMLDivElement, HTMLDivElement>,
  cb: (rect: Rect) => void,
) {
  return defaultObserveElementRect(instance, (rect) => {
    if (rect.height > 0) {
      cb(rect);
    } else {
      cb({
        width: rect.width > 0 ? rect.width : FALLBACK_VIEWPORT.width,
        height: FALLBACK_VIEWPORT.height,
      });
    }
  });
}

export interface JobsVirtualListProps {
  jobs: JobListItem[];
  total: number;
  page: number;
  pageSize: number;
  totalPages: number;
  selectedJobId: string | null;
  isLoading: boolean;
  isFetching: boolean;
  error: RequestErrorInfo | null;
  onSelectJob: (job: JobListItem) => void;
  onPageChange: (page: number) => void;
  onRetry: () => void;
  onResetFilters: () => void;
}

export function JobsVirtualList({
  jobs,
  total,
  page,
  pageSize,
  totalPages,
  selectedJobId,
  isLoading,
  isFetching,
  error,
  onSelectJob,
  onPageChange,
  onRetry,
  onResetFilters,
}: JobsVirtualListProps) {
  const scrollRef = React.useRef<HTMLDivElement | null>(null);

  const columns = React.useMemo<
    ColumnDef<typeof JOB_TABLE_FEATURES, JobListItem>[]
  >(
    () => [
      { id: 'title', accessorFn: (row) => row.title, header: 'Title' },
      {
        id: 'company',
        accessorFn: (row) => row.company_name ?? '',
        header: 'Company',
      },
      {
        id: 'salary',
        accessorFn: (row) => row.salary_range ?? '',
        header: 'Salary',
      },
    ],
    [],
  );

  const table = useTable({
    features: JOB_TABLE_FEATURES,
    columns,
    data: jobs,
    getRowId: (row) => row.id,
  });

  const rows = table.getRowModel().rows;
  const snippets = React.useMemo(
    () => new Map(jobs.map((job) => [
      job.id,
      job.ai_summary?.trim() || stripHtmlToSnippet(job.description),
    ])),
    [jobs],
  );

  const virtualizer = useVirtualizer<HTMLDivElement, HTMLDivElement>({
    count: rows.length,
    getScrollElement: () => scrollRef.current,
    estimateSize: () => 138,
    overscan: 6,
    initialRect: FALLBACK_VIEWPORT,
    observeElementRect: observeScrollContainerRect,
    getItemKey: (index) => rows[index]?.id ?? index,
  });

  const selectedIndex = React.useMemo(
    () => rows.findIndex((row) => row.original.id === selectedJobId),
    [rows, selectedJobId],
  );

  React.useEffect(() => {
    if (selectedIndex < 0) return;
    try {
      virtualizer.scrollToIndex(selectedIndex, { align: 'auto' });
    } catch {
      // jsdom does not implement Element.scrollTo.
    }
  }, [selectedIndex, virtualizer]);

  const virtualItems = virtualizer.getVirtualItems();
  const visibleRows =
    virtualItems.length > 0
      ? virtualItems.map((item) => ({
          row: rows[item.index],
          key: item.key,
          start: item.start,
          index: item.index,
          positioned: true,
        }))
      : rows.map((row, index) => ({
          row,
          key: row.id,
          start: index * 138,
          index,
          positioned: false,
        }));

  const { label, pageCount } = jobPageSummary(jobs, total, page, pageSize, totalPages);

  if (error && jobs.length === 0) {
    return (
      <section
        aria-label="Job results"
        className="flex min-w-0 flex-1 flex-col gap-3 rounded-lg border border-border-subtle bg-surface-1 p-4"
      >
        <div
          role="alert"
          className="flex flex-col gap-3 rounded-md border border-status-danger/40 bg-status-danger/10 p-4"
        >
          <div className="flex flex-wrap items-start gap-2.5">
            <AlertCircle
              className="mt-0.5 h-4 w-4 shrink-0 text-status-danger"
              aria-hidden="true"
            />
            <div className="flex min-w-0 flex-1 flex-col gap-1">
              <p className="m-0 text-sm font-semibold text-ink-primary">
                Could not load jobs
              </p>
              <p className="m-0 break-words text-xs text-ink-secondary">
                {error.message}
              </p>
            </div>
            <Button
              variant="secondary"
              size="sm"
              className="shrink-0"
              onClick={onRetry}
            >
              <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
              Retry
            </Button>
          </div>
          {(error.requestId || error.status || error.code) && (
            <TechnicalDetails>
              <dl className="m-0 grid grid-cols-[auto_1fr] gap-x-3 gap-y-1">
                {error.requestId && (
                  <>
                    <dt className="text-ink-muted">Diagnostic ID</dt>
                    <dd className="m-0 min-w-0 break-all font-mono text-ink-primary">
                      {error.requestId}
                    </dd>
                  </>
                )}
                {error.status && (
                  <>
                    <dt className="text-ink-muted">HTTP Status</dt>
                    <dd className="m-0 min-w-0 break-all font-mono text-ink-primary">
                      {error.status}
                    </dd>
                  </>
                )}
                {error.code && (
                  <>
                    <dt className="text-ink-muted">Error Code</dt>
                    <dd className="m-0 min-w-0 break-all font-mono text-ink-primary">
                      {error.code}
                    </dd>
                  </>
                )}
              </dl>
            </TechnicalDetails>
          )}
        </div>
      </section>
    );
  }

  return (
    <section
      aria-label="Job results"
      className="flex min-h-[420px] min-w-0 flex-col rounded-lg border border-border-subtle bg-surface-1 lg:flex-1 xl:w-[440px] xl:flex-none"
    >
      {/* Result count header */}
      <div className="flex items-center justify-between gap-2 border-b border-border-subtle px-3.5 py-2.5 text-xs text-ink-secondary">
        <span>
          {isLoading && !total ? 'Loading jobs...' : label}
        </span>
        {isFetching && !isLoading && (
          <span className="text-brand">Updating...</span>
        )}
      </div>

      {/* Inline error while previous data is visible */}
      {error && jobs.length > 0 && (
        <div
          role="alert"
          className="mx-3 mt-3 flex flex-col gap-2 rounded-md border border-status-danger/40 bg-status-danger/10 p-3"
        >
          <div className="flex flex-wrap items-center justify-between gap-2">
            <span className="min-w-0 flex-1 break-words text-xs text-ink-primary">
              {error.message}
            </span>
            <Button
              variant="secondary"
              size="sm"
              className="shrink-0"
              onClick={onRetry}
            >
              Retry
            </Button>
          </div>
          {error.requestId && (
            <TechnicalDetails>
              <span className="block break-all font-mono">
                Diagnostic ID: {error.requestId}
              </span>
            </TechnicalDetails>
          )}
        </div>
      )}

      {/* Virtualized scroll container */}
      {isLoading && jobs.length === 0 ? (
        <div className="flex flex-1 flex-col gap-2.5 p-3">
          {Array.from({ length: 5 }).map((_, index) => (
            <div
              key={index}
              className="h-[116px] animate-pulse rounded-md border border-border-subtle bg-surface-2/60"
            />
          ))}
        </div>
      ) : rows.length === 0 ? (
        <div className="flex flex-1 flex-col items-center justify-center gap-3 p-8 text-center">
          <p className="m-0 text-sm font-medium text-ink-primary">
            No jobs match the current filters.
          </p>
          <Button variant="secondary" size="sm" onClick={onResetFilters}>
            Reset filters
          </Button>
        </div>
      ) : (
        <div
          ref={scrollRef}
          role="listbox"
          aria-label="Job postings"
          className="relative flex-1 overflow-y-auto p-2.5 lg:max-h-[calc(100vh-230px)]"
        >
          <div
            style={
              virtualItems.length > 0
                ? {
                    height: `${virtualizer.getTotalSize()}px`,
                    width: '100%',
                    position: 'relative',
                  }
                : undefined
            }
            className={virtualItems.length > 0 ? undefined : 'flex flex-col gap-2'}
          >
            {visibleRows.map(({ row, key, start, index, positioned }) => {
              const job = row.original;
              const isSelected = job.id === selectedJobId;
              const country = resolveJobCountry(job);
              const sourceKey = resolveJobSourceKey(job);
              const salary = formatJobSalary(job);
              const alternates = getAlternateSources(job);
              const skillChips = getJobSkillChips(job).slice(0, 3);
              const summaryText = snippets.get(job.id);
              const posted = formatShortDate(job.posted_date);

              return (
                <div
                  key={String(key)}
                  data-index={index}
                  ref={positioned ? virtualizer.measureElement : undefined}
                  style={
                    positioned
                      ? {
                          position: 'absolute',
                          top: 0,
                          left: 0,
                          width: '100%',
                          transform: `translateY(${start}px)`,
                          paddingBottom: '8px',
                        }
                      : undefined
                  }
                >
                  <button
                    type="button"
                    role="option"
                    aria-selected={isSelected}
                    onClick={() => onSelectJob(job)}
                    className={cn(
                      'flex w-full flex-col gap-1.5 rounded-md border p-3 text-left transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-brand',
                      isSelected
                        ? 'border-brand/60 bg-brand/10'
                        : 'border-border-subtle bg-surface-0/80 hover:border-border-strong hover:bg-surface-2/70',
                    )}
                  >
                    <div className="flex items-start justify-between gap-2">
                      <div className="min-w-0 flex-1">
                        <div className="line-clamp-2 text-sm font-semibold text-ink-primary [overflow-wrap:anywhere] sm:line-clamp-1">
                          {job.title}
                        </div>
                        <div className="mt-0.5 truncate text-xs text-ink-secondary">
                          {job.company_name || 'Unknown company'}
                          {job.location ? ` · ${job.location}` : ''}
                        </div>
                      </div>
                      <div className="flex shrink-0 items-center gap-1">
                        {country && (
                          <Badge variant="outline" className="px-1.5 py-0 text-[11px]">
                            {country}
                          </Badge>
                        )}
                        {sourceKey && (
                          <Badge variant="secondary" className="px-1.5 py-0 text-[11px]">
                            {formatSourceLabel(sourceKey)}
                          </Badge>
                        )}
                      </div>
                    </div>

                    <div className="flex flex-wrap items-center gap-1.5 text-xs">
                      {salary && (
                        <span className="font-medium text-status-success">
                          {salary.text}
                        </span>
                      )}
                      {salary?.inferredBadge && (
                        <Badge
                          variant="warning"
                          title="Currency inferred from posting country (bare $ without explicit currency symbol)"
                          className="px-1.5 py-0 text-[10px]"
                        >
                          {salary.inferredBadge}
                        </Badge>
                      )}
                      {alternates.length > 0 && (
                        <Badge
                          variant="default"
                          title={`Also posted on ${alternates
                            .map((alt) => formatSourceLabel(alt.source_site))
                            .join(', ')}`}
                          className="px-1.5 py-0 text-[11px]"
                        >
                          <Layers className="h-3 w-3" aria-hidden="true" />
                          +{alternates.length} source
                          {alternates.length === 1 ? '' : 's'}
                        </Badge>
                      )}
                      {posted && (
                        <span className="ml-auto text-[11px] text-ink-muted">
                          {posted}
                        </span>
                      )}
                    </div>

                    {summaryText && (
                      <p className="m-0 line-clamp-2 text-xs leading-relaxed text-ink-secondary [overflow-wrap:anywhere]">
                        {summaryText}
                      </p>
                    )}

                    {skillChips.length > 0 && (
                      <div className="flex flex-wrap gap-1 pt-0.5">
                        {skillChips.map((chip) => (
                          <span
                            key={chip.id}
                            className="rounded bg-surface-2 px-1.5 py-0.5 text-[11px] text-ink-secondary"
                          >
                            {chip.label}
                          </span>
                        ))}
                      </div>
                    )}
                  </button>
                </div>
              );
            })}
          </div>
        </div>
      )}

      {/* Pagination */}
      <div className="flex items-center justify-between gap-2 border-t border-border-subtle px-3 py-2 text-xs text-ink-secondary">
        <Button
          variant="ghost"
          size="sm"
          disabled={page <= 1 || isLoading}
          onClick={() => onPageChange(Math.max(1, page - 1))}
          className="h-7 min-h-7 px-2 text-xs"
        >
          <ChevronLeft className="h-3.5 w-3.5" aria-hidden="true" />
          Prev
        </Button>
        <span>
          Page {page} of {pageCount}
        </span>
        <Button
          variant="ghost"
          size="sm"
          disabled={page >= pageCount || isLoading}
          onClick={() => onPageChange(page + 1)}
          className="h-7 min-h-7 px-2 text-xs"
        >
          Next
          <ChevronRight className="h-3.5 w-3.5" aria-hidden="true" />
        </Button>
      </div>
    </section>
  );
}
