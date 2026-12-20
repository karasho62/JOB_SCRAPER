import { JobAutomationPanel } from './JobAutomationPanel';
import { getSafeHttpUrl } from '@/lib/externalUrl';
import * as React from 'react';
import {
  AlertCircle,
  ExternalLink,
  Eye,
  Layers,
  Loader2,
  Play,
  RefreshCw,
  RotateCcw,
  Square,
  Zap,
} from 'lucide-react';
import {
  Badge,
  Button,
  Input,
  NativeSelect,
  TechnicalDetails,
} from '@/components/ui';
import { cn } from '@/lib/utils';
import {
  hasActiveJobRuns,
  isActiveJobRun,
  useAiOverviewQuery,
  useAiPendingFilterOptionsQuery,
  useAiPendingPreviewMutation,
  useAiRunItemsQuery,
  useAiRunsQuery,
  useLaunchAiRunMutation,
  useRetryFailedAiRunMutation,
  useStopAiRunMutation,
} from './useAiLeads';
import {
  extractApiError,
  formatSourceSiteLabel,
  type ExecutionMode,
  type JobEnrichmentRun,
  type PendingSelectionScope,
} from './types';

export interface JobEnrichmentTabProps {
  initialRunId?: string | null;
  pollIntervalMs?: number;
}

function getRunStatusMeta(status: string): {
  label: string;
  variant: 'default' | 'secondary' | 'success' | 'warning' | 'danger';
} {
  const normalized = String(status || '').toLowerCase();
  if (normalized === 'running') return { label: 'Running', variant: 'default' };
  if (normalized === 'pending' || normalized === 'waiting') {
    return { label: 'Queued', variant: 'default' };
  }
  if (normalized === 'stopping') {
    return { label: 'Stopping', variant: 'warning' };
  }
  if (normalized === 'completed') {
    return { label: 'Completed', variant: 'success' };
  }
  if (normalized === 'completed_with_failures') {
    return { label: 'Completed with Failures', variant: 'warning' };
  }
  if (normalized === 'completed_with_exclusions') {
    return { label: 'Completed with Exclusions', variant: 'secondary' };
  }
  if (normalized === 'stopped' || normalized === 'cancelled') {
    return { label: 'Stopped', variant: 'secondary' };
  }
  if (normalized === 'failed') {
    return { label: 'Failed', variant: 'danger' };
  }
  return { label: status || 'Unknown', variant: 'secondary' };
}

function formatRunMode(mode?: string | null): {
  label: string;
  isBatch: boolean;
} {
  const normalized = String(mode || 'interactive').toLowerCase();
  if (normalized === 'batch') {
    return { label: 'Batch API', isBatch: true };
  }
  return { label: 'Interactive', isBatch: false };
}

function RunItemsPanel({
  runId,
  isInteractive,
  isRunActive,
  pollIntervalMs,
}: {
  runId: string;
  isInteractive: boolean;
  isRunActive: boolean;
  pollIntervalMs?: number;
}) {
  const [statusFilter, setStatusFilter] = React.useState<'all' | 'failed'>(
    'all',
  );
  const itemsQuery = useAiRunItemsQuery(runId, {
    enabled: true,
    status: statusFilter === 'failed' ? 'failed' : undefined,
    isRunActive,
    pollIntervalMs,
  });

  const items = itemsQuery.data?.items ?? [];

  return (
    <div className="mt-3 flex flex-col gap-2">
      <div className="flex flex-wrap items-center gap-1.5">
        <Button
          type="button"
          size="sm"
          variant={statusFilter === 'all' ? 'primary' : 'secondary'}
          aria-pressed={statusFilter === 'all'}
          onClick={() => setStatusFilter('all')}
        >
          All Items
        </Button>
        <Button
          type="button"
          size="sm"
          variant={statusFilter === 'failed' ? 'primary' : 'secondary'}
          aria-pressed={statusFilter === 'failed'}
          onClick={() => setStatusFilter('failed')}
        >
          Failed Items
        </Button>
      </div>

      {itemsQuery.isLoading ? (
        <div className="flex items-center gap-2 py-3 text-xs text-ink-secondary">
          <Loader2 className="h-3.5 w-3.5 animate-spin" aria-hidden="true" />
          <span>Loading run items...</span>
        </div>
      ) : itemsQuery.isError ? (
        <div className="flex flex-wrap items-center justify-between gap-2 rounded-md border border-status-danger/40 bg-status-danger/10 p-2.5 text-xs text-ink-primary">
          <span className="min-w-0 flex-1 break-words">
            {extractApiError(itemsQuery.error).message}
          </span>
          <Button
            size="sm"
            variant="secondary"
            className="shrink-0"
            disabled={itemsQuery.isFetching}
            onClick={() => void itemsQuery.refetch()}
          >
            {itemsQuery.isFetching ? 'Retrying...' : 'Retry'}
          </Button>
        </div>
      ) : items.length === 0 ? (
        <p className="py-2 text-xs text-ink-muted">
          {statusFilter === 'failed'
            ? 'No failed items recorded in this run.'
            : 'No run items recorded yet.'}
        </p>
      ) : (
        <div className="max-h-60 overflow-y-auto rounded-md border border-border-subtle bg-surface-0/80">
          <table className="w-full border-collapse text-left text-xs">
            <thead className="sticky top-0 border-b border-border-subtle bg-surface-1 text-ink-muted">
              <tr>
                <th scope="col" className="px-3 py-2 font-medium">#</th>
                <th scope="col" className="px-3 py-2 font-medium">Job ID</th>
                <th scope="col" className="px-3 py-2 font-medium">Status</th>
                <th scope="col" className="px-3 py-2 font-medium">Details</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-border-subtle text-ink-secondary">
              {items.map((item) => {
                const noAttempt =
                  isInteractive &&
                  item.status === 'failed' &&
                  item.attempt_count === 0 &&
                  item.error_code !== 'worker_interrupted';
                const statusMeta = getRunStatusMeta(item.status);
                const details = item.error_code
                  ? `[${item.error_code}] ${item.error_message || 'Failed'}`
                  : item.error_message || '—';
                return (
                  <tr key={item.id}>
                    <td className="px-3 py-2 font-mono text-ink-muted">
                      {item.position}
                    </td>
                    <td className="px-3 py-2 font-mono text-ink-primary">
                      {item.job_id}
                    </td>
                    <td className="px-3 py-2">
                      <Badge variant={statusMeta.variant}>
                        {statusMeta.label}
                      </Badge>
                    </td>
                    <td className="px-3 py-2 text-ink-muted">
                      {details}
                      {noAttempt && (
                        <p className="mt-1 text-ink-primary">
                          No processing attempt was recorded for this job before
                          the run ended.
                        </p>
                      )}
                      {item.error_code === 'worker_interrupted' && (
                        <p className="mt-1 text-ink-primary">
                          Automatic retries are on hold. Check the saved result and
                          provider charges before retrying this job manually.
                        </p>
                      )}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}

export function JobEnrichmentTab({
  initialRunId = null,
  pollIntervalMs,
}: JobEnrichmentTabProps) {
  const [runFilter, setRunFilter] = React.useState<'all' | 'with_failures'>(
    'all',
  );
  const runsQuery = useAiRunsQuery({
    pollIntervalMs,
    status:
      runFilter === 'with_failures'
        ? 'failed,completed_with_failures'
        : undefined,
    limit: runFilter === 'with_failures' ? 50 : 20,
  });
  const activeRunsExist = hasActiveJobRuns(runsQuery.data);
  const overviewQuery = useAiOverviewQuery({
    pollIntervalMs,
    hasActiveRuns: activeRunsExist,
  });
  const filterOptionsQuery = useAiPendingFilterOptionsQuery();

  const previewMutation = useAiPendingPreviewMutation();
  const launchMutation = useLaunchAiRunMutation();
  const stopMutation = useStopAiRunMutation();
  const retryMutation = useRetryFailedAiRunMutation();

  const [executionMode, setExecutionMode] =
    React.useState<ExecutionMode>('interactive');
  const [selectedSource, setSelectedSource] = React.useState('');
  const [selectedClassificationId, setSelectedClassificationId] =
    React.useState('');
  const [selectedSubclassificationId, setSelectedSubclassificationId] =
    React.useState('');
  const [limitInput, setLimitInput] = React.useState('100');
  const [expandedRunId, setExpandedRunId] = React.useState<string | null>(
    initialRunId,
  );
  const [notice, setNotice] = React.useState<string | null>(null);

  const sources = React.useMemo(
    () => filterOptionsQuery.data?.sources ?? [],
    [filterOptionsQuery.data?.sources],
  );
  const activeSourceOption = React.useMemo(
    () => sources.find((s) => s.source_site === selectedSource) ?? null,
    [sources, selectedSource],
  );
  const classificationOptions = React.useMemo(
    () => activeSourceOption?.classifications ?? [],
    [activeSourceOption?.classifications],
  );
  const activeClassification = React.useMemo(
    () =>
      classificationOptions.find((c) => c.id === selectedClassificationId) ??
      null,
    [classificationOptions, selectedClassificationId],
  );
  const subclassificationOptions =
    activeClassification?.subclassification_options ?? [];

  const parsedLimit = React.useMemo(() => {
    const num = Number(limitInput);
    if (!Number.isFinite(num) || num < 1) return 100;
    return Math.min(Math.floor(num), 10000);
  }, [limitInput]);

  const buildScopeFilters = React.useCallback((): PendingSelectionScope => {
    const filters: PendingSelectionScope = {};
    if (selectedSource) {
      filters.source_sites = [selectedSource];
    }
    if (selectedClassificationId) {
      filters.source_classification_ids = [selectedClassificationId];
    }
    if (selectedSubclassificationId) {
      filters.source_subclassification_ids = [selectedSubclassificationId];
    }
    return filters;
  }, [selectedSource, selectedClassificationId, selectedSubclassificationId]);

  const resetSiblingMutationErrors = () => {
    launchMutation.reset();
    stopMutation.reset();
    retryMutation.reset();
    previewMutation.reset();
  };

  const handlePreview = () => {
    setNotice(null);
    resetSiblingMutationErrors();
    previewMutation.mutate({
      filters: buildScopeFilters(),
      limit: parsedLimit,
    });
  };

  const handleLaunch = () => {
    setNotice(null);
    resetSiblingMutationErrors();
    launchMutation.mutate(
      {
        filters: buildScopeFilters(),
        limit: parsedLimit,
        executionMode,
      },
      {
        onSuccess: (result) => {
          if (result && 'status' in result && result.status === 'empty') {
            setNotice('No eligible pending jobs matched this selection.');
          } else if (result && 'id' in result && result.id) {
            setExpandedRunId(result.id);
          }
        },
      },
    );
  };

  const overview = overviewQuery.data;
  const runs = runsQuery.data ?? [];
  const actionError =
    launchMutation.error ||
    stopMutation.error ||
    retryMutation.error ||
    previewMutation.error;
  const loadError = overviewQuery.error || runsQuery.error;

  return (
    <div className="flex flex-col gap-5">
      {loadError && (
        <div
          role="alert"
          className="flex flex-wrap items-center justify-between gap-3 rounded-lg border border-status-danger/40 bg-status-danger/10 p-3.5 text-sm text-ink-primary"
        >
          <div className="flex min-w-0 flex-1 items-center gap-2">
            <AlertCircle
              className="h-4 w-4 shrink-0 text-status-danger"
              aria-hidden="true"
            />
            <span className="min-w-0 break-words">
              {extractApiError(loadError).message}
            </span>
          </div>
          <Button
            size="sm"
            variant="secondary"
            className="shrink-0"
            disabled={overviewQuery.isFetching || runsQuery.isFetching}
            onClick={() => {
              if (overviewQuery.error) void overviewQuery.refetch();
              if (runsQuery.error) void runsQuery.refetch();
            }}
          >
            <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
            {overviewQuery.isFetching || runsQuery.isFetching
              ? 'Retrying...'
              : 'Retry'}
          </Button>
        </div>
      )}

      {/* Quiet Health KPI Strip */}
      <div className="grid grid-cols-2 gap-3 sm:grid-cols-4">
        <div className="rounded-lg border border-border-subtle bg-surface-1 p-4">
          <div className="text-xs font-medium text-ink-secondary">
            Pending AI
          </div>
          <div className="mt-1 text-2xl font-bold tabular-nums text-ink-primary">
            {overview ? overview.pending_jobs.toLocaleString() : '—'}
          </div>
        </div>
        <div className="rounded-lg border border-border-subtle bg-surface-1 p-4">
          <div className="text-xs font-medium text-ink-secondary">Enriched</div>
          <div className="mt-1 text-2xl font-bold tabular-nums text-ink-primary">
            {overview ? overview.enriched_jobs.toLocaleString() : '—'}
          </div>
        </div>
        <div className="rounded-lg border border-border-subtle bg-surface-1 p-4">
          <div className="text-xs font-medium text-ink-secondary">
            Active Runs
          </div>
          <div className="mt-1 text-2xl font-bold tabular-nums text-ink-primary">
            {overview ? overview.active_runs.toLocaleString() : '—'}
          </div>
        </div>
        <div className="rounded-lg border border-border-subtle bg-surface-1 p-4">
          <div className="text-xs font-medium text-ink-secondary">
            Failed Jobs
          </div>
          <div
            className={cn(
              'mt-1 text-2xl font-bold tabular-nums',
              (overview?.failed_jobs ?? 0) > 0
                ? 'text-status-warning'
                : 'text-ink-primary',
            )}
          >
            {overview ? overview.failed_jobs.toLocaleString() : '—'}
          </div>
          {overview && overview.failed_items > 0 && (
            <div className="mt-1 text-xs text-ink-secondary">
              {overview.failed_items.toLocaleString()} failed items across all runs
            </div>
          )}
        </div>
      </div>

      <JobAutomationPanel />

      {/* Launch Run Panel */}
      <section
        aria-label="Launch Job AI Enrichment Run"
        className="flex flex-col gap-4 rounded-xl border border-border-subtle bg-surface-1 p-5"
      >
        <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
          <div>
            <h2 className="text-base font-semibold text-ink-primary">
              Start Enrichment Run
            </h2>
            <p className="mt-0.5 text-xs text-ink-secondary">
              Extract structured skills, salary benchmarks, and job summaries.
            </p>
          </div>

          {/* Execution Mode Toggle */}
          <div
            role="group"
            aria-label="Execution Mode"
            className="inline-flex rounded-lg border border-border-subtle bg-surface-0 p-1"
          >
            <button
              type="button"
              aria-pressed={executionMode === 'interactive'}
              onClick={() => setExecutionMode('interactive')}
              className={cn(
                'inline-flex items-center gap-1.5 rounded-md px-3 py-1.5 text-xs font-medium transition-colors cursor-pointer',
                executionMode === 'interactive'
                  ? 'bg-surface-3 text-ink-primary'
                  : 'text-ink-secondary hover:text-ink-primary',
              )}
            >
              <Zap className="h-3.5 w-3.5" aria-hidden="true" />
              Interactive
            </button>
            <button
              type="button"
              aria-pressed={executionMode === 'batch'}
              onClick={() => setExecutionMode('batch')}
              className={cn(
                'inline-flex items-center gap-1.5 rounded-md px-3 py-1.5 text-xs font-medium transition-colors cursor-pointer',
                executionMode === 'batch'
                  ? 'bg-brand/20 text-brand'
                  : 'text-ink-secondary hover:text-ink-primary',
              )}
            >
              <Layers className="h-3.5 w-3.5" aria-hidden="true" />
              Batch API (50% Cost)
            </button>
          </div>
        </div>

        {/* Scope Filters */}
        <div className="grid grid-cols-1 gap-3 sm:grid-cols-2 lg:grid-cols-4">
          <div className="flex flex-col gap-1">
            <label
              htmlFor="ai-scope-source"
              className="text-xs font-medium text-ink-secondary"
            >
              Source
            </label>
            <NativeSelect
              id="ai-scope-source"
              value={selectedSource}
              onChange={(event) => {
                setSelectedSource(event.target.value);
                setSelectedClassificationId('');
                setSelectedSubclassificationId('');
                previewMutation.reset();
              }}
            >
              <option value="">All Sources</option>
              {sources.map((src) => (
                <option key={src.source_site} value={src.source_site}>
                  {formatSourceSiteLabel(src.source_site)}
                </option>
              ))}
            </NativeSelect>
          </div>

          <div className="flex flex-col gap-1">
            <label
              htmlFor="ai-scope-category"
              className="text-xs font-medium text-ink-secondary"
            >
              Source Category
            </label>
            <NativeSelect
              id="ai-scope-category"
              value={selectedClassificationId}
              disabled={!selectedSource || classificationOptions.length === 0}
              onChange={(event) => {
                setSelectedClassificationId(event.target.value);
                setSelectedSubclassificationId('');
                previewMutation.reset();
              }}
            >
              <option value="">All Categories</option>
              {classificationOptions.map((item) => (
                <option key={item.id} value={item.id}>
                  {item.name}
                </option>
              ))}
            </NativeSelect>
          </div>

          <div className="flex flex-col gap-1">
            <label
              htmlFor="ai-scope-subcategory"
              className="text-xs font-medium text-ink-secondary"
            >
              Subcategory
            </label>
            <NativeSelect
              id="ai-scope-subcategory"
              value={selectedSubclassificationId}
              disabled={
                !selectedClassificationId ||
                subclassificationOptions.length === 0
              }
              onChange={(event) => {
                setSelectedSubclassificationId(event.target.value);
                previewMutation.reset();
              }}
            >
              <option value="">All Subcategories</option>
              {subclassificationOptions.map((item) => (
                <option key={item.id} value={item.id}>
                  {item.name}
                </option>
              ))}
            </NativeSelect>
          </div>

          <div className="flex flex-col gap-1">
            <label
              htmlFor="ai-run-limit"
              className="text-xs font-medium text-ink-secondary"
            >
              Job Limit
            </label>
            <Input
              id="ai-run-limit"
              type="number"
              min={1}
              max={10000}
              value={limitInput}
              onChange={(event) => {
                setLimitInput(event.target.value);
                previewMutation.reset();
              }}
            />
          </div>
        </div>

        <div className="flex flex-wrap items-center gap-2.5">
          <Button
            variant="primary"
            onClick={handleLaunch}
            disabled={launchMutation.isPending}
          >
            {launchMutation.isPending ? (
              <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
            ) : (
              <Play className="h-4 w-4" aria-hidden="true" />
            )}
            Launch Run
          </Button>
          <Button
            variant="secondary"
            onClick={handlePreview}
            disabled={previewMutation.isPending}
          >
            {previewMutation.isPending ? (
              <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
            ) : (
              <Eye className="h-4 w-4" aria-hidden="true" />
            )}
            Preview Scope
          </Button>

          {previewMutation.data && (
            <span className="text-xs text-ink-secondary">
              Preview:{' '}
              <strong className="text-ink-primary">
                {previewMutation.data.effective_item_count}
              </strong>{' '}
              eligible of {previewMutation.data.matching_pending_count} matching
              {previewMutation.data.excluded_item_count > 0
                ? ` (${previewMutation.data.excluded_item_count} excluded)`
                : ''}
            </span>
          )}
        </div>

        {notice && (
          <p
            className="text-xs text-ink-secondary"
            role="status"
            aria-live="polite"
          >
            {notice}
          </p>
        )}

        {Boolean(actionError) && (
          <div
            role="alert"
            className="flex items-center gap-2 rounded-md border border-status-danger/40 bg-status-danger/10 px-3 py-2 text-xs text-ink-primary"
          >
            <AlertCircle
              className="h-4 w-4 shrink-0 text-status-danger"
              aria-hidden="true"
            />
            <span>{extractApiError(actionError).message}</span>
          </div>
        )}
      </section>

      {/* Runs History & Active Monitor */}
      <section aria-label="Enrichment Runs" className="flex flex-col gap-3">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex flex-wrap items-center gap-2">
            <h2 className="text-base font-semibold text-ink-primary">
              Recent Runs
            </h2>
            <div className="flex items-center gap-1.5">
              <Button
                type="button"
                size="sm"
                variant={runFilter === 'all' ? 'primary' : 'secondary'}
                aria-pressed={runFilter === 'all'}
                onClick={() => setRunFilter('all')}
              >
                All Runs
              </Button>
              <Button
                type="button"
                size="sm"
                variant={runFilter === 'with_failures' ? 'primary' : 'secondary'}
                aria-pressed={runFilter === 'with_failures'}
                onClick={() => setRunFilter('with_failures')}
              >
                With Failures
              </Button>
            </div>
          </div>
          {activeRunsExist && (
            <span className="inline-flex items-center gap-1.5 text-xs text-brand">
              <Loader2 className="h-3.5 w-3.5 animate-spin" aria-hidden="true" />
              Live updates active
            </span>
          )}
        </div>

        {runsQuery.isLoading ? (
          <div className="flex items-center gap-2 rounded-xl border border-border-subtle bg-surface-1 p-6 text-sm text-ink-secondary">
            <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
            <span>Loading enrichment runs...</span>
          </div>
        ) : runs.length === 0 ? (
          <div className="rounded-xl border border-border-subtle bg-surface-1 p-6 text-sm text-ink-secondary">
            {runFilter === 'with_failures'
              ? 'No enrichment runs with failures found.'
              : 'No enrichment runs yet. Launch a run above to enrich pending jobs.'}
          </div>
        ) : (
          <div className="flex flex-col gap-3">
            {runs.map((run: JobEnrichmentRun) => {
              const prefectUrl = getSafeHttpUrl(run.prefect_ui_url);
              const statusMeta = getRunStatusMeta(run.status);
              const modeMeta = formatRunMode(run.execution_mode);
              const active = isActiveJobRun(run);
              const total = Math.max(Number(run.total_items || 0), 0);
              const settled =
                Number(run.completed_items || 0) +
                Number(run.failed_items || 0) +
                Number(run.cancelled_items || 0) +
                Number(run.excluded_items || 0);
              const percent =
                total > 0 ? Math.min(Math.round((settled / total) * 100), 100) : 0;
              const isExpanded = expandedRunId === run.id;

              return (
                <article
                  key={run.id}
                  className="flex flex-col gap-3 rounded-xl border border-border-subtle bg-surface-1 p-4"
                >
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <div className="flex flex-wrap items-center gap-2">
                      <Badge variant={statusMeta.variant}>
                        {statusMeta.label}
                      </Badge>
                      <Badge
                        variant={modeMeta.isBatch ? 'default' : 'secondary'}
                      >
                        {modeMeta.label}
                      </Badge>
                      <span className="text-sm font-medium text-ink-primary">
                        {run.completed_items} / {run.total_items} completed
                      </span>
                      {run.failed_items > 0 && (
                        <Badge variant="danger">
                          {run.failed_items} failed
                        </Badge>
                      )}
                      {(run.excluded_items ?? 0) > 0 && (
                        <Badge variant="secondary">
                          {run.excluded_items} excluded
                        </Badge>
                      )}
                    </div>

                    <div className="flex flex-wrap items-center gap-2">
                      {active && (
                        <Button
                          size="sm"
                          variant="danger"
                          disabled={stopMutation.isPending}
                          onClick={() => {
                            resetSiblingMutationErrors();
                            stopMutation.mutate(run.id);
                          }}
                        >
                          <Square className="h-3.5 w-3.5" aria-hidden="true" />
                          {String(run.status || '').toLowerCase() === 'stopping'
                            ? 'Force Stop'
                            : 'Stop'}
                        </Button>
                      )}
                      {!active && run.failed_items > 0 && (
                        <Button
                          size="sm"
                          variant="secondary"
                          disabled={retryMutation.isPending}
                          onClick={() => {
                            resetSiblingMutationErrors();
                            retryMutation.mutate(run.id);
                          }}
                        >
                          <RotateCcw
                            className="h-3.5 w-3.5"
                            aria-hidden="true"
                          />
                          Retry Failed
                        </Button>
                      )}
                      <Button
                        size="sm"
                        variant="ghost"
                        onClick={() =>
                          setExpandedRunId(isExpanded ? null : run.id)
                        }
                      >
                        {isExpanded ? 'Hide Items' : 'View Items'}
                      </Button>
                    </div>
                  </div>

                  {active && (
                    <div className="flex flex-col gap-1.5">
                      <div className="h-1.5 w-full overflow-hidden rounded-full bg-surface-3">
                        <div
                          className="h-full rounded-full bg-brand transition-all"
                          style={{ width: `${percent}%` }}
                        />
                      </div>
                      {run.current_job_title && (
                        <p className="text-xs text-ink-secondary">
                          Processing: {run.current_job_title}
                        </p>
                      )}
                    </div>
                  )}

                  {run.error_message && (
                    <p className="text-xs text-status-danger">
                      {run.error_message}
                    </p>
                  )}

                  <TechnicalDetails label="Technical Details">
                    <dl className="grid grid-cols-[auto_1fr] gap-x-4 gap-y-1.5">
                      <dt className="text-ink-muted">Run ID</dt>
                      <dd className="font-mono text-ink-primary">{run.id}</dd>
                      <dt className="text-ink-muted">Execution Mode</dt>
                      <dd className="font-mono text-ink-primary">
                        {run.execution_mode || 'interactive'}
                      </dd>
                      {run.provider_batch_id && (
                        <>
                          <dt className="text-ink-muted">Provider Batch ID</dt>
                          <dd className="font-mono text-ink-primary">
                            {run.provider_batch_id}
                          </dd>
                        </>
                      )}
                      {run.prefect_flow_run_id && (
                        <>
                          <dt className="text-ink-muted">Prefect Flow Run</dt>
                          <dd className="flex items-center gap-2 font-mono text-ink-primary">
                            <span>{run.prefect_flow_run_id}</span>
                            {prefectUrl && (
                              <a
                                href={prefectUrl}
                                target="_blank"
                                rel="noopener noreferrer"
                                className="inline-flex items-center gap-1 font-sans text-brand hover:underline"
                              >
                                Open in Prefect
                                <ExternalLink
                                  className="h-3 w-3"
                                  aria-hidden="true"
                                />
                              </a>
                            )}
                          </dd>
                        </>
                      )}
                      {!run.prefect_flow_run_id && prefectUrl && (
                        <>
                          <dt className="text-ink-muted">Prefect Run</dt>
                          <dd>
                            <a
                              href={prefectUrl}
                              target="_blank"
                              rel="noopener noreferrer"
                              className="inline-flex items-center gap-1 text-brand hover:underline"
                            >
                              Open in Prefect
                              <ExternalLink
                                className="h-3 w-3"
                                aria-hidden="true"
                              />
                            </a>
                          </dd>
                        </>
                      )}
                    </dl>
                  </TechnicalDetails>

                  {isExpanded && (
                    <RunItemsPanel
                      runId={run.id}
                      isInteractive={run.execution_mode === 'interactive'}
                      isRunActive={active}
                      pollIntervalMs={pollIntervalMs}
                    />
                  )}
                </article>
              );
            })}
          </div>
        )}
      </section>
    </div>
  );
}
