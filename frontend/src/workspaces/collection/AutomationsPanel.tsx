import * as React from 'react';
import {
  AlertCircle,
  AlertTriangle,
  Archive,
  CalendarClock,
  ChevronRight,
  Edit3,
  Layers,
  Loader2,
  Pause,
  Play,
  Plus,
  RefreshCw,
  RotateCcw,
  Trash2,
} from 'lucide-react';
import {
  Badge,
  Button,
  Collapsible,
  CollapsibleContent,
  CollapsibleTrigger,
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  TechnicalDetails,
} from '@/components/ui';
import {
  groupSources,
  useSourceCatalog,
} from '@/lib/sourceCatalog';
import {
  AutomationSheet,
  type AutomationSheetTarget,
} from './AutomationSheet';
import { MultiSourceLaunchDialog } from './MultiSourceLaunchDialog';
import {
  extractErrorInfo,
  formatDateTime,
  listingPageLimit,
  formatSourceLabel,
  formatStatusLabel,
  getStatusBadgeVariant,
  toSourceMetadata,
  type AutomationDeleteReviewGrant,
  type AutomationRow,
  type BoardAction,
  type BoardAttentionItem,
  type DynamicSourceSite,
} from './types';
import {
  useAutomationLifecycleMutation,
  useCancelCrawlJobMutation,
  useDeleteAutomationMutation,
  useDismissFailedAttentionMutation,
  useResetBrowserProfileMutation,
  useResumeCrawlJobMutation,
  useReviewAutomationDeleteMutation,
  useTaskControlBoardQuery,
} from './useCollectionQueries';

export interface AutomationsPanelProps {
  onInspectRun?: (crawlJobId: string) => void;
}

function hasEnabledAction(
  actions: readonly BoardAction[],
  actionName: BoardAction['action'],
): boolean {
  return actions.some((item) => item.action === actionName && item.enabled);
}

export function AutomationsPanel({ onInspectRun }: AutomationsPanelProps) {
  const sourceCatalog = useSourceCatalog();
  const [selectedSource, setSelectedSource] =
    React.useState<DynamicSourceSite>('jobsdb');
  const [activeGroup, setActiveGroup] = React.useState<string>('boards');
  const [sheetTarget, setSheetTarget] =
    React.useState<AutomationSheetTarget | null>(null);
  const [multiSourceLaunchOpen, setMultiSourceLaunchOpen] =
    React.useState(false);
  const [archivedOpen, setArchivedOpen] = React.useState(false);
  const [deleteDialogRow, setDeleteDialogRow] =
    React.useState<AutomationRow | null>(null);
  const [deleteGrant, setDeleteGrant] =
    React.useState<AutomationDeleteReviewGrant | null>(null);
  const [deleteDialogError, setDeleteDialogError] = React.useState<ReturnType<
    typeof extractErrorInfo
  > | null>(null);
  const [actionError, setActionError] = React.useState<ReturnType<
    typeof extractErrorInfo
  > | null>(null);
  const deleteSeqRef = React.useRef(0);
  const activeDeleteIdRef = React.useRef<string | null>(null);
  const confirmDeleteInFlightRef = React.useRef(false);
  const actionInFlightRef = React.useRef(false);

  const boardQuery = useTaskControlBoardQuery(selectedSource);
  const lifecycleMutation = useAutomationLifecycleMutation();
  const reviewDeleteMutation = useReviewAutomationDeleteMutation();
  const deleteAutomationMutation = useDeleteAutomationMutation();
  const cancelRunMutation = useCancelCrawlJobMutation();
  const resumeRunMutation = useResumeCrawlJobMutation();
  const resetProfileMutation = useResetBrowserProfileMutation();
  const dismissFailedMutation = useDismissFailedAttentionMutation();

  const board = boardQuery.data?.data ?? null;
  const boardError = boardQuery.error ? extractErrorInfo(boardQuery.error) : null;

  const summaryBySource = React.useMemo(() => {
    const map = new Map<
      string,
      { attention_count: number; active_run_count: number; upcoming_count: number }
    >();
    for (const summary of board?.source_summaries ?? []) {
      map.set(summary.source_site, summary);
    }
    return map;
  }, [board?.source_summaries]);

  const allSources = React.useMemo(
    () => sourceCatalog.sources.map(toSourceMetadata),
    [sourceCatalog.sources],
  );

  const groupedSources = React.useMemo(
    () => groupSources(allSources, sourceCatalog),
    [allSources, sourceCatalog],
  );

  const visibleSources = React.useMemo(() => {
    if (activeGroup === 'all') return allSources;
    const match = groupedSources.find((group) => group.key === activeGroup);
    return match ? match.items : allSources;
  }, [activeGroup, allSources, groupedSources]);

  const handleLifecycle = async (
    automationId: string,
    action: 'pause' | 'resume' | 'archive' | 'restore',
  ) => {
    if (actionInFlightRef.current) return;
    actionInFlightRef.current = true;
    setActionError(null);
    try {
      await lifecycleMutation.mutateAsync({ automationId, action });
    } catch (error) {
      setActionError(extractErrorInfo(error));
    } finally {
      actionInFlightRef.current = false;
    }
  };

  const handleOpenDeleteDialog = async (row: AutomationRow) => {
    const seq = ++deleteSeqRef.current;
    activeDeleteIdRef.current = row.automation_id;
    setActionError(null);
    setDeleteDialogError(null);
    setDeleteDialogRow(row);
    setDeleteGrant(null);
    try {
      const grant = await reviewDeleteMutation.mutateAsync(row.automation_id);
      if (
        deleteSeqRef.current === seq &&
        activeDeleteIdRef.current === row.automation_id
      ) {
        setDeleteGrant(grant);
      }
    } catch (error) {
      if (
        deleteSeqRef.current === seq &&
        activeDeleteIdRef.current === row.automation_id
      ) {
        setDeleteDialogError(extractErrorInfo(error));
      }
    }
  };

  const closeDeleteDialog = () => {
    if (deleteAutomationMutation.isPending || confirmDeleteInFlightRef.current) {
      return;
    }
    deleteSeqRef.current += 1;
    activeDeleteIdRef.current = null;
    setDeleteDialogRow(null);
    setDeleteGrant(null);
    setDeleteDialogError(null);
  };

  const handleConfirmDelete = async () => {
    if (
      !deleteDialogRow ||
      !deleteGrant ||
      confirmDeleteInFlightRef.current
    ) {
      return;
    }
    confirmDeleteInFlightRef.current = true;
    setDeleteDialogError(null);
    try {
      await deleteAutomationMutation.mutateAsync({
        automationId: deleteDialogRow.automation_id,
        reviewToken: deleteGrant.review_token,
      });
      deleteSeqRef.current += 1;
      activeDeleteIdRef.current = null;
      setDeleteDialogRow(null);
      setDeleteGrant(null);
    } catch (error) {
      setDeleteDialogError(extractErrorInfo(error));
    } finally {
      confirmDeleteInFlightRef.current = false;
    }
  };

  const handleAttentionAction = async (
    item: BoardAttentionItem,
    action: BoardAction,
  ) => {
    if (
      action.action === 'view_task' ||
      action.action === 'view_logs' ||
      action.action === 'edit'
    ) {
      if (
        (action.action === 'view_task' || action.action === 'view_logs') &&
        item.entity_kind === 'run'
      ) {
        onInspectRun?.(item.entity_id);
      } else if (
        action.action === 'edit' &&
        item.entity_kind === 'automation'
      ) {
        const matched = board?.upcoming.find(
          (row) => row.automation_id === item.entity_id,
        );
        if (matched) {
          setSheetTarget({
            kind: 'edit',
            sourceSite: matched.source_site,
            automationId: matched.automation_id,
            initialRow: matched,
          });
        }
      }
      return;
    }

    if (actionInFlightRef.current) return;
    actionInFlightRef.current = true;
    setActionError(null);
    try {
      if (action.action === 'cancel' && item.entity_kind === 'run') {
        await cancelRunMutation.mutateAsync(item.entity_id);
        return;
      }
      if (
        action.action === 'resume_manual_action' &&
        item.entity_kind === 'run'
      ) {
        await resumeRunMutation.mutateAsync({
          crawlJobId: item.entity_id,
          strategy: 'fresh_profile',
        });
        return;
      }
      if (
        action.action === 'reset_browser_profile' &&
        item.entity_kind === 'run'
      ) {
        await resetProfileMutation.mutateAsync(item.entity_id);
        return;
      }
      if (
        action.action === 'dismiss_failed_run' &&
        item.entity_kind === 'run' &&
        typeof item.failure_event_sequence === 'number'
      ) {
        await dismissFailedMutation.mutateAsync({
          crawlJobId: item.entity_id,
          expectedFailureEventSequence: item.failure_event_sequence,
        });
        return;
      }
    } catch (error) {
      setActionError(extractErrorInfo(error));
    } finally {
      actionInFlightRef.current = false;
    }
  };

  const formatActionLabel = (actionName: BoardAction['action']): string => {
    switch (actionName) {
      case 'view_task':
        return 'Inspect Run';
      case 'view_logs':
        return 'View Events';
      case 'edit':
        return 'Edit Schedule';
      case 'run_now':
        return 'Run Now';
      case 'pause':
        return 'Pause';
      case 'resume':
        return 'Resume';
      case 'archive':
        return 'Archive';
      case 'restore':
        return 'Restore';
      case 'delete_review':
        return 'Delete';
      case 'cancel':
        return 'Cancel Run';
      case 'resume_manual_action':
        return 'Resume';
      case 'reset_browser_profile':
        return 'Reset Profile';
      case 'dismiss_failed_run':
        return 'Dismiss';
    }
  };

  const isMutating =
    lifecycleMutation.isPending ||
    cancelRunMutation.isPending ||
    resumeRunMutation.isPending ||
    resetProfileMutation.isPending ||
    dismissFailedMutation.isPending;

  return (
    <div className="flex flex-col gap-5">
      {/* Source Group Filter & Primary Controls */}
      <div className="flex flex-col gap-2.5">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div
            role="group"
            aria-label="Source Groups"
            className="flex flex-wrap items-center gap-1.5"
          >
            <button
              type="button"
              aria-pressed={activeGroup === 'all'}
              onClick={() => setActiveGroup('all')}
              className={`inline-flex h-7 cursor-pointer items-center gap-1.5 rounded-full border px-2.5 text-xs font-medium transition-colors ${
                activeGroup === 'all'
                  ? 'border-brand/50 bg-brand/15 text-ink-primary'
                  : 'border-border-subtle bg-surface-0 text-ink-secondary hover:border-border-strong hover:text-ink-primary'
              }`}
            >
              <span>All</span>
              <span className="text-[11px] text-ink-muted">
                {allSources.length}
              </span>
            </button>
            {groupedSources.map((group) => {
              const isActiveGroup = activeGroup === group.key;
              const groupAttention = group.items.reduce(
                (acc, src) =>
                  acc + (summaryBySource.get(src.value)?.attention_count ?? 0),
                0,
              );
              const groupActiveRuns = group.items.reduce(
                (acc, src) =>
                  acc + (summaryBySource.get(src.value)?.active_run_count ?? 0),
                0,
              );
              return (
                <button
                  key={group.key}
                  type="button"
                  aria-pressed={isActiveGroup}
                  onClick={() => setActiveGroup(group.key)}
                  className={`inline-flex h-7 cursor-pointer items-center gap-1.5 rounded-full border px-2.5 text-xs font-medium transition-colors ${
                    isActiveGroup
                      ? 'border-brand/50 bg-brand/15 text-ink-primary'
                      : 'border-border-subtle bg-surface-0 text-ink-secondary hover:border-border-strong hover:text-ink-primary'
                  }`}
                >
                  <span>{group.label}</span>
                  <span className="text-[11px] text-ink-muted">
                    {group.items.length}
                  </span>
                  {groupAttention > 0 && (
                    <Badge variant="warning">{groupAttention}</Badge>
                  )}
                  {groupAttention === 0 && groupActiveRuns > 0 && (
                    <Badge variant="default">{groupActiveRuns}</Badge>
                  )}
                </button>
              );
            })}
          </div>

          <div className="flex flex-wrap items-center gap-2">
            <Button
              variant="secondary"
              size="sm"
              onClick={() => setMultiSourceLaunchOpen(true)}
            >
              <Layers className="h-3.5 w-3.5" aria-hidden="true" />
              Multi-Source Launch
            </Button>
            <Button
              variant="secondary"
              size="sm"
              onClick={() =>
                setSheetTarget({ kind: 'one_off', sourceSite: selectedSource })
              }
            >
              <Play className="h-3.5 w-3.5" aria-hidden="true" />
              Run Once
            </Button>
            <Button
              variant="primary"
              size="sm"
              onClick={() =>
                setSheetTarget({ kind: 'create', sourceSite: selectedSource })
              }
            >
              <Plus className="h-3.5 w-3.5" aria-hidden="true" />
              New Schedule
            </Button>
            <Button
              variant="ghost"
              size="sm"
              aria-label="Refresh automations"
              onClick={() => void boardQuery.refetch()}
              disabled={boardQuery.isFetching}
            >
              <RefreshCw
                className={`h-3.5 w-3.5 ${boardQuery.isFetching ? 'animate-spin' : ''}`}
                aria-hidden="true"
              />
            </Button>
          </div>
        </div>

        {/* Compact Scrollable Source Selector Grid */}
        <div
          role="group"
          aria-label="Collection Sources"
          className="flex max-h-36 flex-wrap items-center gap-1.5 overflow-y-auto rounded-lg border border-border-subtle bg-surface-0/40 p-2"
        >
          {visibleSources.map((source) => {
            const summary = summaryBySource.get(source.value);
            const active = selectedSource === source.value;
            return (
              <button
                key={source.value}
                type="button"
                aria-pressed={active}
                onClick={() => setSelectedSource(source.value)}
                className={`inline-flex min-h-8 cursor-pointer items-center gap-1.5 rounded-md border px-2.5 py-1 text-xs font-medium transition-colors ${
                  active
                    ? 'border-brand/50 bg-brand/15 text-ink-primary'
                    : 'border-border-subtle bg-surface-1 text-ink-secondary hover:border-border-strong hover:text-ink-primary'
                }`}
              >
                <span>{source.label}</span>
                <span className="text-[10px] text-ink-muted">
                  {source.market}
                </span>
                {summary && summary.attention_count > 0 && (
                  <Badge variant="warning">{summary.attention_count}</Badge>
                )}
                {summary &&
                  summary.attention_count === 0 &&
                  summary.active_run_count > 0 && (
                    <Badge variant="default">{summary.active_run_count}</Badge>
                  )}
              </button>
            );
          })}
        </div>
      </div>

      {/* Quiet Health Error Alert (only on failure) */}
      {(boardError || actionError) && (
        <div
          role="alert"
          className="flex flex-col gap-2 rounded-lg border border-status-danger/40 bg-status-danger/10 p-3.5 text-sm text-status-danger"
        >
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div className="flex min-w-0 flex-1 items-center gap-2">
              <AlertCircle className="h-4 w-4 shrink-0" aria-hidden="true" />
              <span className="min-w-0 break-words">
                {(boardError ?? actionError)?.message}
              </span>
            </div>
            <Button
              size="sm"
              variant="outline"
              className="shrink-0"
              disabled={boardQuery.isFetching}
              onClick={() => {
                setActionError(null);
                void boardQuery.refetch();
              }}
            >
              {boardQuery.isFetching ? 'Retrying...' : 'Retry'}
            </Button>
          </div>
          {(boardError ?? actionError)?.requestId && (
            <TechnicalDetails label="Technical Details">
              <span className="block break-all font-mono text-[11px]">
                Request ID: {(boardError ?? actionError)?.requestId}
              </span>
            </TechnicalDetails>
          )}
        </div>
      )}

      {boardQuery.isLoading && !board ? (
        <div className="flex items-center gap-2 rounded-lg border border-border-subtle bg-surface-1 p-6 text-sm text-ink-secondary">
          <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
          <span>
            Loading {formatSourceLabel(selectedSource, sourceCatalog)}{' '}
            automations…
          </span>
        </div>
      ) : board ? (
        <>
          {/* Needs Attention (only rendered when items exist) */}
          {(board?.needs_attention.length ?? 0) > 0 && (
            <section
              aria-label="Needs Attention"
              className="flex flex-col gap-2.5"
            >
              <div className="flex items-center gap-2">
                <AlertTriangle
                  className="h-4 w-4 text-status-warning"
                  aria-hidden="true"
                />
                <h2 className="text-sm font-semibold text-ink-primary">
                  Needs Attention
                </h2>
                <Badge variant="warning">
                  {board?.needs_attention.length ?? 0}
                </Badge>
              </div>
              <div className="grid gap-2.5">
                {board?.needs_attention.map((item) => (
                  <div
                    key={item.item_id}
                    className="flex flex-wrap items-center justify-between gap-3 rounded-lg border border-status-warning/35 bg-surface-1 p-3.5"
                  >
                    <div className="min-w-0 flex-1">
                      <div className="flex flex-wrap items-center gap-2">
                        <span className="text-sm font-semibold text-ink-primary">
                          {item.title}
                        </span>
                        <Badge variant="warning">
                          {formatStatusLabel(item.kind)}
                        </Badge>
                        <Badge variant="secondary">
                          {formatSourceLabel(item.source_site, sourceCatalog)}
                        </Badge>
                      </div>
                      <p className="mt-1 text-xs text-ink-secondary">
                        {item.summary}
                      </p>
                    </div>
                    <div className="flex flex-wrap items-center gap-1.5">
                      {item.primary_action.enabled && (
                        <Button
                          size="sm"
                          variant="primary"
                          disabled={isMutating}
                          onClick={() =>
                            void handleAttentionAction(
                              item,
                              item.primary_action,
                            )
                          }
                        >
                          {formatActionLabel(item.primary_action.action)}
                        </Button>
                      )}
                      {item.secondary_actions
                        .filter((act) => act.enabled)
                        .map((act) => (
                          <Button
                            key={act.action}
                            size="sm"
                            variant="secondary"
                            disabled={isMutating}
                            onClick={() => void handleAttentionAction(item, act)}
                          >
                            {formatActionLabel(act.action)}
                          </Button>
                        ))}
                    </div>
                  </div>
                ))}
              </div>
            </section>
          )}

          {/* Active Runs */}
          <section aria-label="Active Runs" className="flex flex-col gap-2.5">
            <div className="flex items-center justify-between gap-2">
              <div className="flex items-center gap-2">
                <h2 className="text-sm font-semibold text-ink-primary">
                  Active Runs
                </h2>
                <Badge variant="secondary">
                  {board?.active_runs.length ?? 0}
                </Badge>
              </div>
            </div>

            {(board?.active_runs.length ?? 0) === 0 ? (
              <div className="rounded-lg border border-border-subtle bg-surface-1 px-4 py-5 text-sm text-ink-secondary">
                No active runs for{' '}
                {formatSourceLabel(selectedSource, sourceCatalog)}.
              </div>
            ) : (
              <div className="grid gap-2.5 sm:grid-cols-2">
                {board?.active_runs.map((entry) => {
                  const run = entry.run;
                  const canCancel = hasEnabledAction(entry.actions, 'cancel');
                  return (
                    <div
                      key={run.crawl_job_id}
                      className="flex flex-col gap-2.5 rounded-lg border border-border-subtle bg-surface-1 p-4"
                    >
                      <div className="flex items-center justify-between gap-2">
                        <div className="flex items-center gap-2">
                          <Badge variant={getStatusBadgeVariant(run.status)}>
                            {formatStatusLabel(run.status)}
                          </Badge>
                          <span className="text-sm font-medium text-ink-primary">
                            {formatStatusLabel(run.crawl_phase)} ·{' '}
                            {formatStatusLabel(run.crawl_mode)}
                          </span>
                        </div>
                        <span className="text-xs text-ink-muted">
                          {formatDateTime(run.started_at ?? run.queued_at)}
                        </span>
                      </div>

                      {run.listing_workload && (
                        <p className="text-xs text-ink-secondary">
                          Listing pages: {run.listing_workload.pages_requested} /{' '}
                          {listingPageLimit(run.listing_workload)} (
                          {run.listing_workload.query_target_count} targets)
                        </p>
                      )}
                      {run.detail_snapshot && (
                        <p className="text-xs text-ink-secondary">
                          Detail progress: {run.detail_snapshot.saved_count}{' '}
                          saved / {run.detail_snapshot.target_count} targets (
                          {run.detail_snapshot.remaining_count} remaining)
                        </p>
                      )}
                      {entry.issue && (
                        <p className="text-xs text-status-warning">
                          {entry.issue.summary}
                        </p>
                      )}

                      <div className="flex flex-wrap items-center gap-2 pt-1">
                        <Button
                          size="sm"
                          variant="secondary"
                          onClick={() => onInspectRun?.(run.crawl_job_id)}
                        >
                          Inspect Run
                        </Button>
                        {canCancel && (
                          <Button
                            size="sm"
                            variant="danger"
                            disabled={cancelRunMutation.isPending}
                            onClick={() => {
                              if (actionInFlightRef.current) return;
                              actionInFlightRef.current = true;
                              void (async () => {
                                setActionError(null);
                                try {
                                  await cancelRunMutation.mutateAsync(
                                    run.crawl_job_id,
                                  );
                                } catch (error) {
                                  setActionError(extractErrorInfo(error));
                                } finally {
                                  actionInFlightRef.current = false;
                                }
                              })();
                            }}
                          >
                            Cancel
                          </Button>
                        )}
                      </div>
                    </div>
                  );
                })}
              </div>
            )}
          </section>

          {/* Upcoming Schedules */}
          <section
            aria-label="Upcoming Schedules"
            className="flex flex-col gap-2.5"
          >
            <div className="flex items-center gap-2">
              <CalendarClock
                className="h-4 w-4 text-ink-secondary"
                aria-hidden="true"
              />
              <h2 className="text-sm font-semibold text-ink-primary">
                Upcoming Schedules
              </h2>
              <Badge variant="secondary">{board?.upcoming.length ?? 0}</Badge>
            </div>

            {(board?.upcoming.length ?? 0) === 0 ? (
              <div className="flex flex-wrap items-center justify-between gap-3 rounded-lg border border-border-subtle bg-surface-1 px-4 py-5 text-sm text-ink-secondary">
                <span>
                  No schedules configured for{' '}
                  {formatSourceLabel(selectedSource, sourceCatalog)} yet.
                </span>
                <Button
                  size="sm"
                  variant="secondary"
                  onClick={() =>
                    setSheetTarget({
                      kind: 'create',
                      sourceSite: selectedSource,
                    })
                  }
                >
                  <Plus className="h-3.5 w-3.5" aria-hidden="true" />
                  Create Schedule
                </Button>
              </div>
            ) : (
              <div className="overflow-x-auto rounded-lg border border-border-subtle bg-surface-1">
                <table className="w-full border-collapse text-left text-sm">
                  <thead>
                    <tr className="border-b border-border-subtle text-xs font-medium text-ink-muted">
                      <th scope="col" className="px-4 py-2.5">Schedule</th>
                      <th scope="col" className="px-4 py-2.5">Cadence &amp; Next Run</th>
                      <th scope="col" className="px-4 py-2.5">Scope</th>
                      <th scope="col" className="px-4 py-2.5">Status</th>
                      <th scope="col" className="px-4 py-2.5 text-right">Actions</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-border-subtle">
                    {board?.upcoming.map((row) => {
                      const canPause = hasEnabledAction(row.actions, 'pause');
                      const canResume = hasEnabledAction(row.actions, 'resume');
                      const canRunNow = hasEnabledAction(row.actions, 'run_now');
                      const canEdit = hasEnabledAction(row.actions, 'edit');
                      const canArchive = hasEnabledAction(
                        row.actions,
                        'archive',
                      );
                      return (
                        <tr
                          key={row.automation_id}
                          className="transition-colors hover:bg-surface-2/40"
                        >
                          <td className="px-4 py-3 align-top">
                            <div className="font-medium text-ink-primary">
                              {row.name}
                            </div>
                            <div className="mt-0.5 text-xs text-ink-muted">
                              {formatStatusLabel(row.crawl_phase)} ·{' '}
                              {formatStatusLabel(row.crawl_mode)}
                            </div>
                          </td>
                          <td className="px-4 py-3 align-top">
                            <div className="text-xs text-ink-primary">
                              {row.schedule.human_summary}
                            </div>
                            <div className="mt-0.5 text-xs text-ink-muted">
                              Next: {formatDateTime(row.schedule.next_run_at)} (
                              {row.schedule.timezone})
                            </div>
                          </td>
                          <td className="px-4 py-3 align-top text-xs text-ink-secondary">
                            {row.authored_scope.mode === 'all'
                              ? 'All categories'
                              : `${row.authored_scope.classification_ids?.length ?? 0} selected`}
                            {row.resolved_scope_summary && (
                              <div className="text-ink-muted">
                                {row.resolved_scope_summary.query_target_count}{' '}
                                targets
                              </div>
                            )}
                          </td>
                          <td className="px-4 py-3 align-top">
                            <Badge
                              variant={getStatusBadgeVariant(
                                row.lifecycle_state,
                              )}
                            >
                              {formatStatusLabel(row.lifecycle_state)}
                            </Badge>
                            {row.latest_outcome && (
                              <div className="mt-1 text-[11px] text-ink-muted">
                                Last:{' '}
                                {formatStatusLabel(row.latest_outcome.status)}
                              </div>
                            )}
                          </td>
                          <td className="px-4 py-3 align-top">
                            <div className="flex flex-wrap justify-end gap-1.5">
                              {canRunNow && (
                                <Button
                                  size="sm"
                                  variant="secondary"
                                  disabled={isMutating}
                                  onClick={() =>
                                    setSheetTarget({
                                      kind: 'run_saved',
                                      sourceSite: row.source_site,
                                      automation: row,
                                    })
                                  }
                                >
                                  <Play className="h-3 w-3" aria-hidden="true" />
                                  Run Now
                                </Button>
                              )}
                              {canPause && (
                                <Button
                                  size="sm"
                                  variant="ghost"
                                  disabled={isMutating}
                                  onClick={() =>
                                    void handleLifecycle(
                                      row.automation_id,
                                      'pause',
                                    )
                                  }
                                >
                                  <Pause className="h-3 w-3" aria-hidden="true" />
                                  Pause
                                </Button>
                              )}
                              {canResume && (
                                <Button
                                  size="sm"
                                  variant="ghost"
                                  disabled={isMutating}
                                  onClick={() =>
                                    void handleLifecycle(
                                      row.automation_id,
                                      'resume',
                                    )
                                  }
                                >
                                  <Play className="h-3 w-3" aria-hidden="true" />
                                  Resume
                                </Button>
                              )}
                              {canEdit && (
                                <Button
                                  size="sm"
                                  variant="ghost"
                                  disabled={isMutating}
                                  onClick={() =>
                                    setSheetTarget({
                                      kind: 'edit',
                                      sourceSite: row.source_site,
                                      automationId: row.automation_id,
                                      initialRow: row,
                                    })
                                  }
                                >
                                  <Edit3 className="h-3 w-3" aria-hidden="true" />
                                  Edit
                                </Button>
                              )}
                              {canArchive && (
                                <Button
                                  size="sm"
                                  variant="ghost"
                                  disabled={isMutating}
                                  onClick={() =>
                                    void handleLifecycle(
                                      row.automation_id,
                                      'archive',
                                    )
                                  }
                                >
                                  <Archive
                                    className="h-3 w-3"
                                    aria-hidden="true"
                                  />
                                  Archive
                                </Button>
                              )}
                            </div>
                          </td>
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              </div>
            )}
          </section>

          {/* Archived Schedules (Collapsible, rendered only when non-empty) */}
          {(board?.archived_automations.length ?? 0) > 0 && (
            <Collapsible
              open={archivedOpen}
              onOpenChange={setArchivedOpen}
              className="rounded-lg border border-border-subtle bg-surface-1"
            >
              <CollapsibleTrigger
                type="button"
                className="flex w-full cursor-pointer items-center justify-between px-4 py-3 text-left text-sm font-medium text-ink-secondary hover:text-ink-primary"
              >
                <span className="flex items-center gap-2">
                  <ChevronRight
                    className={`h-4 w-4 transition-transform ${archivedOpen ? 'rotate-90' : ''}`}
                    aria-hidden="true"
                  />
                  <span>Archived Schedules</span>
                  <Badge variant="secondary">
                    {board?.archived_automations.length ?? 0}
                  </Badge>
                </span>
              </CollapsibleTrigger>
              <CollapsibleContent className="border-t border-border-subtle divide-y divide-border-subtle">
                {board?.archived_automations.map((row) => (
                  <div
                    key={row.automation_id}
                    className="flex flex-wrap items-center justify-between gap-3 px-4 py-3 text-sm"
                  >
                    <div>
                      <div className="font-medium text-ink-primary">
                        {row.name}
                      </div>
                      <div className="text-xs text-ink-muted">
                        {row.schedule.human_summary} ·{' '}
                        {formatStatusLabel(row.crawl_phase)}
                      </div>
                    </div>
                    <div className="flex items-center gap-2">
                      <Button
                        size="sm"
                        variant="secondary"
                        disabled={isMutating}
                        onClick={() =>
                          void handleLifecycle(row.automation_id, 'restore')
                        }
                      >
                        <RotateCcw className="h-3 w-3" aria-hidden="true" />
                        Restore
                      </Button>
                      <Button
                        size="sm"
                        variant="danger"
                        disabled={isMutating}
                        onClick={() => void handleOpenDeleteDialog(row)}
                      >
                        <Trash2 className="h-3 w-3" aria-hidden="true" />
                        Delete
                      </Button>
                    </div>
                  </div>
                ))}
              </CollapsibleContent>
            </Collapsible>
          )}
        </>
      ) : null}

      {/* Slide-over Composer Sheet */}
      <AutomationSheet
        target={sheetTarget}
        onClose={() => setSheetTarget(null)}
        onDispatched={onInspectRun}
      />

      {/* Multi-Source Launch Dialog */}
      <MultiSourceLaunchDialog
        open={multiSourceLaunchOpen}
        onOpenChange={setMultiSourceLaunchOpen}
        onInspectRun={onInspectRun}
      />

      {/* Permanent Delete Confirmation Dialog */}
      <Dialog
        open={deleteDialogRow !== null}
        onOpenChange={(open) => {
          if (!open) {
            closeDeleteDialog();
          }
        }}
      >
        <DialogContent>
          <DialogHeader>
            <DialogTitle>Delete Archived Schedule</DialogTitle>
            <DialogDescription>
              Permanently remove{' '}
              <strong className="text-ink-primary">
                {deleteDialogRow?.name}
              </strong>
              . Historical crawl runs are preserved.
            </DialogDescription>
          </DialogHeader>
          {deleteDialogError && (
            <div
              role="alert"
              className="flex flex-col gap-2 rounded-md border border-status-danger/40 bg-status-danger/10 px-3 py-2 text-xs text-status-danger"
            >
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div className="flex items-center gap-2">
                  <AlertCircle className="h-4 w-4 shrink-0" aria-hidden="true" />
                  <span>{deleteDialogError.message}</span>
                </div>
                {!deleteGrant && deleteDialogRow && (
                  <Button
                    size="sm"
                    variant="outline"
                    disabled={reviewDeleteMutation.isPending}
                    onClick={() => void handleOpenDeleteDialog(deleteDialogRow)}
                  >
                    Retry
                  </Button>
                )}
              </div>
            </div>
          )}
          {reviewDeleteMutation.isPending ? (
            <div className="flex items-center gap-2 py-2 text-sm text-ink-secondary">
              <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
              <span>Checking deletion impact…</span>
            </div>
          ) : deleteGrant ? (
            <div className="rounded-md border border-border-subtle bg-surface-0/70 p-3 text-xs text-ink-secondary">
              <p>
                Historical crawl runs preserved:{' '}
                <strong className="text-ink-primary">
                  {deleteGrant.impact.crawl_job_count}
                </strong>
              </p>
              <p className="mt-1">
                Schedule executions preserved:{' '}
                <strong className="text-ink-primary">
                  {deleteGrant.impact.schedule_execution_count}
                </strong>
              </p>
            </div>
          ) : null}
          <DialogFooter>
            <Button
              variant="secondary"
              disabled={deleteAutomationMutation.isPending}
              onClick={closeDeleteDialog}
            >
              Cancel
            </Button>
            <Button
              variant="danger"
              disabled={
                !deleteGrant ||
                reviewDeleteMutation.isPending ||
                deleteAutomationMutation.isPending
              }
              onClick={() => void handleConfirmDelete()}
            >
              {deleteAutomationMutation.isPending
                ? 'Deleting…'
                : 'Delete Permanently'}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  );
}
