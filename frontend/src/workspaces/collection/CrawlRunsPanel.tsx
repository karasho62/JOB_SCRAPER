import { useCrawlRunInspector } from './useCrawlRunInspector';
import * as React from 'react';
import { useDeadline } from './useDeadline';
import {
  AlertCircle,
  AlertTriangle,
  Check,
  CheckCircle2,
  ChevronLeft,
  ChevronRight,
  Copy,
  ExternalLink,
  Info,
  Loader2,
  Monitor,
  Play,
  RefreshCw,
  RotateCcw,
  Square,
  Wrench,
  XCircle,
} from 'lucide-react';
import {
  Badge,
  Button,
  Collapsible,
  CollapsibleContent,
  CollapsibleTrigger,
  NativeSelect,
  Sheet,
  SheetContent,
  SheetTitle,
  TechnicalDetails,
} from '@/components/ui';
import { useMediaQuery } from '@/lib/useMediaQuery';
import {
  groupSources,
  useRuntimeCapabilitiesQuery,
  useSourceCatalog,
} from '@/lib/sourceCatalog';
import {
  MANUAL_ACTION_HELPER_COMMANDS,
  extractErrorInfo,
  extractFailedAttentionState,
  extractPrefectLinkInfo,
  formatDateTime,
  listingPageLimit,
  formatSourceLabel,
  formatStatusLabel,
  getStatusBadgeVariant,
  isActiveOrCancellingStatus,
  type BoardAction,
  type CrawlTaskListItem,
  type ResumeStrategy,
} from './types';
import {
  useCancelCrawlJobMutation,
  useCheckBrowserReuseStatusMutation,
  useCloseProfileWindowsMutation,
  useCrawlJobMetaQuery,
  useCrawlTasksQuery,
  useDismissFailedAttentionMutation,
  useManualActionHelperHealthQuery,
  useOpenVerificationBrowserMutation,
  useResetBrowserProfileMutation,
  useResumeCrawlJobMutation,
} from './useCollectionQueries';

function ListingWorkload({
  workload,
}: {
  workload: NonNullable<CrawlTaskListItem['listing_workload']>;
}) {
  const { page_attempts: attempts, pages_succeeded: succeeded } = workload;
  const limit = listingPageLimit(workload);
  const metrics = [
    ['Pages Requested', `${workload.pages_requested} / ${limit}`],
    ...(attempts != null && succeeded != null
      ? [
          ['Successful Pages', succeeded],
          ['Retries', Math.max(0, attempts - workload.pages_requested)],
          ['Total Attempts', attempts],
        ]
      : []),
    ['Query Targets', workload.query_target_count],
    ['Page Depth Cap', workload.page_depth],
  ];
  return (
    <dl aria-label="Listing workload" className="grid grid-cols-3 gap-2">
      {metrics.map(([label, value]) => (
        <div key={label} className="flex flex-col justify-between rounded-md border border-border-subtle bg-surface-0/70 p-2 sm:p-3">
          <dt className="text-[11px] text-ink-muted">{label}</dt>
          <dd className="mt-0.5 text-base font-semibold tabular-nums text-ink-primary">{value}</dd>
        </div>
      ))}
    </dl>
  );
}

export interface CrawlRunsPanelProps {
  focusedRunId?: string | null;
  onClearFocusedRun?: () => void;
}

const PAGE_SIZE = 15;
const FROZEN_PLAN_ACTIVE_STATUSES = new Set([
  'running',
  'queued',
  'dispatching',
  'manual_action_required',
]);

function findActionEnabled(
  actions: readonly BoardAction[] | undefined,
  name: BoardAction['action'],
): boolean | null {
  if (!actions || actions.length === 0) return null;
  const found = actions.find((item) => item.action === name);
  return found ? found.enabled : null;
}

function RunInspector({
  compact, open, onDismiss, restoreFocus, children,
}: {
  compact: boolean;
  open: boolean;
  onDismiss: () => void;
  restoreFocus: React.RefObject<HTMLButtonElement | null>;
  children: React.ReactNode;
}) {
  if (!compact) {
    return (
      <div className="flex min-w-0 flex-col gap-4 rounded-lg border border-border-subtle bg-surface-1 p-5 [overflow-wrap:anywhere] lg:col-span-7">
        {children}
      </div>
    );
  }
  return (
    <Sheet open={open} onOpenChange={(next) => { if (!next) onDismiss(); }}>
      <SheetContent
        aria-describedby={undefined}
        className="gap-3 px-0 pb-0 pt-5"
        onCloseAutoFocus={(event) => {
          if (restoreFocus.current?.isConnected) {
            event.preventDefault();
            restoreFocus.current.focus({ preventScroll: true });
          }
        }}
      >
        <SheetTitle className="px-4 pr-14 text-sm">Crawl run details</SheetTitle>
        <div className="flex min-h-0 flex-1 flex-col gap-4 overflow-y-auto overscroll-contain px-4 pb-6 [overflow-wrap:anywhere]">
          {children}
        </div>
      </SheetContent>
    </Sheet>
  );
}

export function CrawlRunsPanel({
  focusedRunId = null,
  onClearFocusedRun,
}: CrawlRunsPanelProps) {
  const sourceCatalog = useSourceCatalog();
  const capabilitiesQuery = useRuntimeCapabilitiesQuery();
  const orchestrationUiUrl =
    capabilitiesQuery.data?.orchestration?.ui_url ??
    capabilitiesQuery.data?.scheduler?.ui_url ??
    null;
  const groupedSources = React.useMemo(
    () => groupSources(sourceCatalog.sources, sourceCatalog),
    [sourceCatalog],
  );
  const [sourceFilter, setSourceFilter] = React.useState<string>('all');
  const [statusFilter, setStatusFilter] = React.useState<string>('all');
  const [timeRange, setTimeRange] = React.useState<string>('all');
  const [page, setPage] = React.useState<number>(1);
  const compact = useMediaQuery('(width < 64rem)');
  const lastTrigger = React.useRef<HTMLButtonElement | null>(null);
  const [chosenRunId, setSelectedRunId] = React.useState<string | null>(focusedRunId);
  const activeRun = React.useRef<string | null>(focusedRunId);
  const [manualRecoveryOpen, setManualRecoveryOpen] = React.useState(true);
  const [resumeStrategy, setResumeStrategy] =
    React.useState<ResumeStrategy>('fresh_profile');
  const [actionFeedback, setActionFeedback] = React.useState<string | null>(
    null,
  );
  const [actionError, setActionError] = React.useState<ReturnType<
    typeof extractErrorInfo
  > | null>(null);
  const [helperFeedback, setHelperFeedback] = React.useState<{
    kind: 'success' | 'warning' | 'error';
    text: string;
  } | null>(null);
  const [copiedCommand, setCopiedCommand] = React.useState<
    'windows' | 'unix' | null
  >(null);
  const [isRecheckingHelper, setIsRecheckingHelper] = React.useState(false);
  const resumingRunIdsRef = React.useRef<Set<string>>(new Set());
  const [resumingRunIds, setResumingRunIds] = React.useState<string[]>([]);
  const runActionLockRef = React.useRef(false);
  const helperActionLockRef = React.useRef(false);

  React.useEffect(() => {
    if (focusedRunId) {
      setSelectedRunId(focusedRunId);
    }
  }, [focusedRunId]);

  const tasksQuery = useCrawlTasksQuery({
    page,
    pageSize: PAGE_SIZE,
    sourceSite: sourceFilter,
    status: statusFilter,
    timeRange,
  });

  const tasks = React.useMemo<CrawlTaskListItem[]>(
    () => tasksQuery.data?.data.items ?? [],
    [tasksQuery.data],
  );
  const totalTasks = tasksQuery.data?.data.total ?? 0;
  const totalPages = Math.max(1, Math.ceil(totalTasks / PAGE_SIZE));

  React.useEffect(() => {
    if (
      !tasksQuery.isFetching &&
      !tasksQuery.isPlaceholderData &&
      !tasksQuery.error &&
      tasksQuery.data &&
      page > totalPages &&
      tasks.length === 0
    ) {
      setPage(totalPages);
    }
  }, [
    page,
    tasks.length,
    tasksQuery.data,
    tasksQuery.error,
    tasksQuery.isFetching,
    tasksQuery.isPlaceholderData,
    totalPages,
  ]);

  // A compact list has no background inspector or event polling. On wide
  // screens keep the first run visible until the operator chooses another.
  const [initialRunId, setInitialRunId] = React.useState<string | null>(null);
  const initialCandidate = !compact && !tasksQuery.isPlaceholderData
    ? tasks[0]?.crawl_job_id ?? null
    : null;
  React.useEffect(() => {
    if (!initialRunId && initialCandidate && !chosenRunId) {
      setInitialRunId(initialCandidate);
    }
  }, [initialRunId, initialCandidate, chosenRunId]);
  const selectedRunId = chosenRunId ?? (compact ? null : initialRunId ?? initialCandidate);

  const clearSelection = () => {
    setSelectedRunId(null);
    setInitialRunId(null);
    if (focusedRunId) onClearFocusedRun?.();
  };

  React.useLayoutEffect(() => {
    activeRun.current = selectedRunId;
    setHelperFeedback(null);
    setActionError(null);
    setActionFeedback(null);
    setCopiedCommand(null);
    setResumeStrategy('fresh_profile');
    setManualRecoveryOpen(true);
  }, [selectedRunId]);

  const selectedTaskFromList = React.useMemo(
    () => tasks.find((item) => item.crawl_job_id === selectedRunId) ?? null,
    [tasks, selectedRunId],
  );

  const { detailQuery, eventsQuery, detail } = useCrawlRunInspector(
    selectedRunId,
    tasksQuery.isPlaceholderData ? null : selectedTaskFromList,
  );
  const preliminaryPrefect = extractPrefectLinkInfo(
    selectedTaskFromList,
    detail,
    null,
    orchestrationUiUrl,
  );

  // Older task projections omit this field. A present null means no receipt yet.
  const needsJobMetaFallback = Boolean(
    selectedRunId &&
      !detailQuery.isPending &&
      detailQuery.data?.data.prefect_flow_run_id === undefined &&
      !preliminaryPrefect.prefectFlowRunId &&
      !preliminaryPrefect.prefectUiUrl,
  );
  const jobMetaQuery = useCrawlJobMetaQuery(selectedRunId, needsJobMetaFallback);

  const cancelMutation = useCancelCrawlJobMutation();
  const resumeMutation = useResumeCrawlJobMutation();
  const resetProfileMutation = useResetBrowserProfileMutation();
  const dismissFailedMutation = useDismissFailedAttentionMutation();
  const openBrowserMutation = useOpenVerificationBrowserMutation();
  const reuseStatusMutation = useCheckBrowserReuseStatusMutation();
  const closeWindowsMutation = useCloseProfileWindowsMutation();

  const prefectInfo = extractPrefectLinkInfo(
    selectedTaskFromList,
    detail,
    needsJobMetaFallback ? jobMetaQuery.data : null,
    orchestrationUiUrl,
  );

  const effectiveStatus = (
    detail?.run.status ??
    selectedTaskFromList?.status ??
    ''
  )
    .trim()
    .toLowerCase();

  const isManualActionRequired = Boolean(
    selectedRunId && effectiveStatus === 'manual_action_required' && !detail?.manual_action_guidance?.source_wait,
  );
  const helperHealthQuery = useManualActionHelperHealthQuery(
    isManualActionRequired,
  );
  const helperOnline = Boolean(helperHealthQuery.data?.online);
  const helperHealthData = helperHealthQuery.data?.online
    ? helperHealthQuery.data.data
    : null;

  const workload = detail?.run.listing_workload ?? selectedTaskFromList?.listing_workload;
  const effectiveSource =
    detail?.run.source_site ?? selectedTaskFromList?.source_site ?? '';
  const effectivePhase =
    detail?.run.crawl_phase ?? selectedTaskFromList?.crawl_phase ?? '';
  const effectiveCrawlMode =
    detail?.run.crawl_mode ?? selectedTaskFromList?.crawl_mode ?? '';

  const authority = detail?.run.authority ?? selectedTaskFromList?.authority;
  const dispatchPlanId =
    authority?.dispatch_plan_id ??
    selectedTaskFromList?.dispatch_plan_id ??
    null;
  const dispatchPlanFingerprint =
    authority?.dispatch_plan_fingerprint ??
    selectedTaskFromList?.dispatch_plan_fingerprint ??
    null;
  const planState = authority?.plan_state ?? null;
  const requestId =
    detailQuery.data?.requestId ?? tasksQuery.data?.requestId ?? null;

  const events = eventsQuery.data?.events ?? [];
  const submissionUnconfirmed =
    effectiveStatus === 'queued' &&
    !prefectInfo.prefectFlowRunId &&
    events.some((event) => event.event_type === 'crawl.dispatch_unconfirmed');
  const failedAttentionState = extractFailedAttentionState(
    events,
    detail?.failure_event_sequence ??
      selectedTaskFromList?.failure_event_sequence,
  );

  const manualGuidance = detail?.manual_action_guidance ?? null;
  const detailConcurrency =
    typeof detail?.detail_concurrency === 'number' &&
    detail.detail_concurrency >= 1
      ? detail.detail_concurrency
      : null;
  const lightweightPageMode = detail?.lightweight_page_mode === true;
  const isFrozenPlanActiveRun =
    FROZEN_PLAN_ACTIVE_STATUSES.has(effectiveStatus);
  const recoveryWorkerCount = Math.max(
    1,
    manualGuidance?.worker_count ?? detailConcurrency ?? 1,
  );
  const availableStrategies: ResumeStrategy[] = React.useMemo(() => {
    if (manualGuidance === null) {
      return ['fresh_profile'];
    }
    return manualGuidance.resume_strategies;
  }, [manualGuidance]);

  React.useEffect(() => {
    if (
      manualGuidance !== null &&
      availableStrategies.length > 0 &&
      !availableStrategies.includes(resumeStrategy)
    ) {
      setResumeStrategy(availableStrategies[0]);
    }
  }, [manualGuidance, availableStrategies, resumeStrategy]);

  const selectStrategies: ResumeStrategy[] = React.useMemo(() => {
    if (
      manualGuidance === null &&
      !availableStrategies.includes(resumeStrategy)
    ) {
      return [...availableStrategies, resumeStrategy];
    }
    return availableStrategies;
  }, [manualGuidance, availableStrategies, resumeStrategy]);

  const canCancel =
    findActionEnabled(detail?.actions, 'cancel') ??
    (effectiveStatus === 'queued' ||
      effectiveStatus === 'running' ||
      effectiveStatus === 'manual_action_required');

  const resumeAction = detail?.actions?.find(
    (action) => action.action === 'resume_manual_action',
  );
  const retryAfter = isManualActionRequired ? manualGuidance?.retry_after_utc : null;
  const deadline = Date.parse(retryAfter ?? '');
  const { expired: retryReady, hasExpired: retryReadyNow } = useDeadline(
    Number.isFinite(deadline) ? deadline : -Infinity,
  );
  const canResume = isManualActionRequired && (
    (resumeAction?.enabled ?? true) ||
    (resumeAction?.reason_code === 'SOURCE_RETRY_AFTER' && Number.isFinite(deadline))
  );

  const canResetProfile =
    findActionEnabled(detail?.actions, 'reset_browser_profile') ??
    Boolean(
      effectiveStatus === 'manual_action_required' &&
        (manualGuidance?.reset_supported ?? false),
    );

  const canDismissFailed =
    effectiveStatus === 'failed' &&
    failedAttentionState.failureEventSequence !== null &&
    !failedAttentionState.dismissed;

  const isSelectedResumeInFlight = Boolean(
    selectedRunId && resumingRunIds.includes(selectedRunId),
  );

  const isMutating =
    cancelMutation.isPending ||
    resumeMutation.isPending ||
    resetProfileMutation.isPending ||
    dismissFailedMutation.isPending;

  const resumeDisabled =
    !canResume || !retryReady || !detail || manualGuidance === null || isMutating || isSelectedResumeInFlight ||
    !availableStrategies.includes(resumeStrategy);
  const isHelperMutating =
    openBrowserMutation.isPending ||
    reuseStatusMutation.isPending ||
    closeWindowsMutation.isPending ||
    isRecheckingHelper;

  const runAction = async (
    label: string,
    fn: () => Promise<unknown>,
  ) => {
    if (runActionLockRef.current) return;
    runActionLockRef.current = true;
    setActionError(null);
    setActionFeedback(null);
    try {
      await fn();
      if (activeRun.current === selectedRunId) setActionFeedback(label);
    } catch (error) {
      if (activeRun.current === selectedRunId) setActionError(extractErrorInfo(error));
    } finally {
      runActionLockRef.current = false;
    }
  };

  const handleResumeRun = async () => {
    const targetRunId = selectedRunId;
    if (
      !targetRunId || resumeDisabled || !retryReadyNow() ||
      resumingRunIdsRef.current.has(targetRunId)
    ) {
      return;
    }
    resumingRunIdsRef.current.add(targetRunId);
    setResumingRunIds((prev) =>
      prev.includes(targetRunId) ? prev : [...prev, targetRunId],
    );
    try {
      await runAction('Run resume requested.', () =>
        resumeMutation.mutateAsync({
          crawlJobId: targetRunId,
          strategy: resumeStrategy,
          ...(manualGuidance?.event_sequence ? { eventSequence: manualGuidance.event_sequence } : {}),
        }),
      );
    } finally {
      resumingRunIdsRef.current.delete(targetRunId);
      setResumingRunIds((prev) => prev.filter((id) => id !== targetRunId));
    }
  };

  const handleCopyCommand = async (
    target: 'windows' | 'unix',
    command: string,
  ) => {
    const clipboard = typeof navigator !== 'undefined' ? navigator.clipboard : undefined;
    const writeText = clipboard?.writeText;
    if (typeof writeText !== 'function') {
      if (activeRun.current === selectedRunId) {
        setHelperFeedback({
          kind: 'warning',
          text: 'Clipboard access requires HTTPS or localhost — select and copy the command manually.',
        });
      }
      return;
    }
    try {
      await writeText.call(clipboard, command);
      if (activeRun.current === selectedRunId) setCopiedCommand(target);
    } catch {
      if (activeRun.current === selectedRunId) {
        setHelperFeedback({
          kind: 'warning',
          text: 'Clipboard permission denied — select and copy the command manually.',
        });
      }
    }
  };

  const buildHelperRequest = (crawlJobId: string) =>
    recoveryWorkerCount > 1
      ? { crawlJobId, workerCount: recoveryWorkerCount }
      : crawlJobId;

  const handleRecheckHelper = async () => {
    if (!selectedRunId || helperActionLockRef.current) return;
    const targetRunId = selectedRunId;
    helperActionLockRef.current = true;
    setIsRecheckingHelper(true);
    setHelperFeedback(null);
    try {
      const result = await helperHealthQuery.refetch();
      if (activeRun.current !== targetRunId) return;
      const health = result.data;
      if (!health?.online) {
        setHelperFeedback({
          kind: 'warning',
          text: 'Host Helper is offline — start the local helper command above, then retry.',
        });
        return;
      }
      const bridgeErrors = Object.entries(health.data.cdp_bridge_errors ?? {});
      if (bridgeErrors.length > 0) {
        const formatted = bridgeErrors
          .map(([port, reason]) => `port ${port} (${reason})`)
          .join(', ');
        setHelperFeedback({
          kind: 'warning',
          text: `Host Helper online, but Docker CDP bridge failed on ${formatted}.`,
        });
        return;
      }
      const parsedCheckedAt = health.data.checked_at
        ? new Date(health.data.checked_at)
        : new Date();
      const checkedAt = Number.isNaN(parsedCheckedAt.getTime())
        ? new Date()
        : parsedCheckedAt;
      const timeText = checkedAt.toLocaleTimeString([], {
        hour: '2-digit',
        minute: '2-digit',
        second: '2-digit',
        hour12: false,
      });
      const liveSessions =
        typeof health.data.live_sessions === 'number'
          ? health.data.live_sessions
          : 0;
      const sessionSummary =
        liveSessions > 0
          ? `${liveSessions} live browser session${liveSessions === 1 ? '' : 's'} ready`
          : 'no live browser sessions yet';
      const bridgeSuffix =
        health.data.cdp_bridge_enabled && health.data.cdp_bridge_host
          ? ` · Docker CDP bridge: ${health.data.cdp_bridge_host}`
          : '';
      setHelperFeedback({
        kind: 'success',
        text: `Host Helper online — ${sessionSummary} (checked ${timeText})${bridgeSuffix}.`,
      });
    } finally {
      setIsRecheckingHelper(false);
      helperActionLockRef.current = false;
    }
  };

  const handleOpenVerificationBrowser = async () => {
    if (!selectedRunId || !retryReadyNow() || helperActionLockRef.current) return;
    helperActionLockRef.current = true;
    setHelperFeedback(null);
    try {
      const opened = await openBrowserMutation.mutateAsync(
        buildHelperRequest(selectedRunId),
      );
      if (activeRun.current !== selectedRunId) return;
      const requestedWorkers = opened?.requested_workers ?? recoveryWorkerCount;
      const readyWorkers =
        typeof opened?.ready_workers === 'number'
          ? opened.ready_workers
          : (opened?.sessions?.length ?? requestedWorkers);
      const sessionBridgeError =
        opened?.sessions?.find((s) => s.bridge_error)?.bridge_error ?? null;
      const bridgeError = opened?.bridge_error ?? sessionBridgeError;
      if (readyWorkers === 0) {
        const errorDetail = bridgeError ? ` (${bridgeError})` : '';
        setHelperFeedback({
          kind: 'warning',
          text: `Verification browser opened, but the session is not ready for container reuse${errorDetail} — fix the bridge or choose Fresh Browser Profile.`,
        });
        return;
      }
      if (availableStrategies.includes('reuse_open_browser')) {
        setResumeStrategy('reuse_open_browser');
      }
      setHelperFeedback({
        kind: 'success',
        text:
          requestedWorkers > 1
            ? readyWorkers < requestedWorkers && bridgeError
              ? `Opened ${readyWorkers}/${requestedWorkers} isolated verification browser windows (${bridgeError}) — complete verification in ready windows or fix the bridge, then click Resume.`
              : `Opened ${readyWorkers}/${requestedWorkers} isolated verification browser windows — complete verification in each window, then click Resume.`
            : 'Verification browser opened — complete verification in the browser window, then click Resume.',
      });
    } catch (error) {
      if (activeRun.current !== selectedRunId) return;
      setHelperFeedback({
        kind: 'error',
        text: extractErrorInfo(error).message,
      });
    } finally {
      helperActionLockRef.current = false;
    }
  };

  const handleCheckBrowserReuseStatus = async () => {
    if (!selectedRunId || helperActionLockRef.current) return;
    helperActionLockRef.current = true;
    setHelperFeedback(null);
    try {
      const status = await reuseStatusMutation.mutateAsync(
        buildHelperRequest(selectedRunId),
      );
      if (activeRun.current !== selectedRunId) return;
      const requestedWorkers = status.requested_workers ?? recoveryWorkerCount;
      if (status.available) {
        if (availableStrategies.includes('reuse_open_browser')) {
          setResumeStrategy('reuse_open_browser');
        }
        if (requestedWorkers > 1) {
          const readyWorkers =
            status.ready_workers ?? status.sessions?.length ?? requestedWorkers;
          setHelperFeedback({
            kind: 'success',
            text: `${readyWorkers}/${requestedWorkers} isolated verification browser sessions are live and ready to reuse.`,
          });
        } else {
          const portSuffix = status.debug_port
            ? ` (port ${status.debug_port})`
            : '';
          setHelperFeedback({
            kind: 'success',
            text: `Verification browser session is live and ready to reuse${portSuffix}.`,
          });
        }
      } else {
        const reasonParts: string[] = [];
        if (status.reason) {
          reasonParts.push(formatStatusLabel(status.reason));
        }
        const sessionBridgeError =
          status.sessions?.find((s) => s.bridge_error)?.bridge_error ?? null;
        const bridgeError = status.bridge_error ?? sessionBridgeError;
        if (bridgeError) {
          reasonParts.push(bridgeError);
        }
        const reasonText =
          reasonParts.length > 0 ? ` (${reasonParts.join(': ')})` : '';
        setHelperFeedback({
          kind: 'warning',
          text:
            requestedWorkers > 1 && typeof status.ready_workers === 'number'
              ? `Only ${status.ready_workers}/${requestedWorkers} verification browser windows are ready${reasonText} — click Open Verification Browser to open the rest.`
              : `Open browser session is not ready${reasonText} — click Open Verification Browser to reopen.`,
        });
      }
    } catch (error) {
      if (activeRun.current !== selectedRunId) return;
      setHelperFeedback({
        kind: 'error',
        text: extractErrorInfo(error).message,
      });
    } finally {
      helperActionLockRef.current = false;
    }
  };

  const handleCloseProfileWindows = async () => {
    if (!selectedRunId || helperActionLockRef.current) return;
    helperActionLockRef.current = true;
    setHelperFeedback(null);
    try {
      const result = await closeWindowsMutation.mutateAsync(
        buildHelperRequest(selectedRunId),
      );
      if (activeRun.current !== selectedRunId) return;
      if (availableStrategies.includes('fresh_profile')) {
        setResumeStrategy('fresh_profile');
      }
      setHelperFeedback({
        kind: 'success',
        text:
          result.closed_processes > 0
            ? `Closed ${result.closed_processes} automation browser window${result.closed_processes === 1 ? '' : 's'} — ready for Fresh Browser Profile.`
            : 'No open automation browser windows matched this profile — ready for Fresh Browser Profile.',
      });
    } catch (error) {
      if (activeRun.current !== selectedRunId) return;
      setHelperFeedback({
        kind: 'error',
        text: extractErrorInfo(error).message,
      });
    } finally {
      helperActionLockRef.current = false;
    }
  };

  const requestError = detailQuery.error ?? eventsQuery.error ?? tasksQuery.error;
  const visibleError = actionError ?? (requestError ? extractErrorInfo(requestError) : null);
  const feedback = (
    <>
      {/* Quiet Health Error Alert */}
      {visibleError && (
        <div
          role="alert"
          className="flex flex-col gap-2 rounded-lg border border-status-danger/40 bg-status-danger/10 p-3.5 text-sm text-status-danger"
        >
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div className="flex items-center gap-2">
              <AlertCircle className="h-4 w-4 shrink-0" aria-hidden="true" />
              <span>{visibleError.message}</span>
            </div>
            <Button
              size="sm"
              variant="outline"
              onClick={() => {
                setActionError(null);
                if (detailQuery.isError) void detailQuery.refetch();
                if (eventsQuery.isError) void eventsQuery.refetch();
                if (tasksQuery.isError || (!detailQuery.isError && !eventsQuery.isError)) {
                  void tasksQuery.refetch();
                }
              }}
            >
              Retry
            </Button>
          </div>
          {visibleError.requestId && (
            <TechnicalDetails label="Technical Details">
              <span className="font-mono text-[11px]">
                Request ID: {visibleError.requestId}
              </span>
            </TechnicalDetails>
          )}
        </div>
      )}

      {actionFeedback && (
        <div
          role="status"
          aria-live="polite"
          className="flex items-center gap-2 rounded-md border border-status-success/35 bg-status-success/10 px-3 py-2 text-xs text-status-success"
        >
          <CheckCircle2 className="h-4 w-4 shrink-0" aria-hidden="true" />
          <span>{actionFeedback}</span>
        </div>
      )}
    </>
  );

  return (
    <div className="flex flex-col gap-4">
      {/* Filter Controls */}
      <div className="grid grid-cols-[minmax(0,1fr)_auto] items-center gap-2 sm:flex sm:flex-wrap sm:justify-between sm:gap-3">
        <div className="contents sm:flex sm:flex-wrap sm:items-center sm:gap-2">
          <div className="min-w-0 sm:w-52">
            <NativeSelect
              aria-label="Filter runs by source"
              value={sourceFilter}
              onChange={(e) => {
                setSourceFilter(e.target.value);
                clearSelection();
                setPage(1);
              }}
            >
              <option value="all">All Sources</option>
              {groupedSources.map((group) => (
                <optgroup key={group.key} label={group.label}>
                  {group.items.map((source) => (
                    <option key={source.key} value={source.key}>
                      {source.label}
                    </option>
                  ))}
                </optgroup>
              ))}
            </NativeSelect>
          </div>
          <div className="min-w-0 sm:w-52">
            <NativeSelect
              aria-label="Filter runs by status"
              value={statusFilter}
              onChange={(e) => {
                setStatusFilter(e.target.value);
                clearSelection();
                setPage(1);
              }}
            >
              <option value="all">All Statuses</option>
              <option value="queued">Queued</option>
              <option value="running">Running</option>
              <option value="cancelling">Cancelling</option>
              <option value="manual_action_required">
                Manual Action Required
              </option>
              <option value="completed">Completed</option>
              <option value="failed">Failed</option>
              <option value="cancelled">Cancelled</option>
            </NativeSelect>
          </div>
          <div className="min-w-0 sm:w-36">
            <NativeSelect
              aria-label="Filter runs by time range"
              value={timeRange}
              onChange={(e) => {
                setTimeRange(e.target.value);
                clearSelection();
                setPage(1);
              }}
            >
              <option value="all">All Time</option>
              <option value="24h">Last 24h</option>
              <option value="7d">Last 7 days</option>
              <option value="30d">Last 30 days</option>
            </NativeSelect>
          </div>
        </div>

        <Button
          variant="ghost"
          size="sm"
          aria-label="Refresh crawl runs"
          className="col-start-2 row-start-1 justify-self-end"
          onClick={() => {
            void tasksQuery.refetch();
            if (selectedRunId) {
              void detailQuery.refetch();
              void eventsQuery.refetch();
            }
          }}
          disabled={tasksQuery.isFetching}
        >
          <RefreshCw
            className={`h-3.5 w-3.5 ${tasksQuery.isFetching ? 'animate-spin' : ''}`}
            aria-hidden="true"
          />
          Refresh
        </Button>
      </div>

      {(!compact || !selectedRunId) && feedback}

      {/* Split Master-Detail Layout */}
      <div className="grid grid-cols-1 gap-4 lg:grid-cols-12">
        {/* Run List */}
        <div className="flex min-w-0 flex-col gap-3 lg:col-span-5">
          {tasksQuery.isLoading && tasks.length === 0 ? (
            <div className="flex items-center gap-2 rounded-lg border border-border-subtle bg-surface-1 p-6 text-sm text-ink-secondary">
              <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
              <span>Loading crawl runs…</span>
            </div>
          ) : tasksQuery.isError && tasks.length === 0 ? null : tasks.length === 0 ? (
            <div className="rounded-lg border border-border-subtle bg-surface-1 p-6 text-sm text-ink-secondary">
              No crawl runs match the current filters.
            </div>
          ) : (
            <div className="divide-y divide-border-subtle overflow-hidden rounded-lg border border-border-subtle bg-surface-1">
              {tasks.map((task) => {
                const isSelected = task.crawl_job_id === selectedRunId;
                const isActive = isActiveOrCancellingStatus(task.status);
                return (
                  <button
                    key={task.crawl_job_id}
                    type="button"
                    aria-current={isSelected ? 'true' : undefined}
                    aria-haspopup={compact ? 'dialog' : undefined}
                    disabled={tasksQuery.isPlaceholderData}
                    onClick={(event) => {
                      lastTrigger.current = event.currentTarget;
                      setSelectedRunId(task.crawl_job_id);
                      setActionFeedback(null);
                      setActionError(null);
                      if (focusedRunId && focusedRunId !== task.crawl_job_id) {
                        onClearFocusedRun?.();
                      }
                    }}
                    className={`flex w-full cursor-pointer flex-col gap-1.5 px-4 py-3 text-left transition-colors ${
                      isSelected
                        ? 'bg-surface-2/90 border-l-2 border-l-brand'
                        : 'hover:bg-surface-2/50'
                    }`}
                  >
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <div className="flex flex-wrap items-center gap-1.5">
                        <span className="text-sm [overflow-wrap:anywhere] font-semibold text-ink-primary">
                          {formatSourceLabel(task.source_site, sourceCatalog)}
                        </span>
                        <Badge variant="outline">
                          {formatStatusLabel(task.crawl_phase)}
                        </Badge>
                      </div>
                      <Badge variant={getStatusBadgeVariant(task.status)}>
                        {isActive && (
                          <span
                            className="h-1.5 w-1.5 rounded-full bg-current animate-pulse"
                            aria-hidden="true"
                          />
                        )}
                        {formatStatusLabel(task.status)}
                      </Badge>
                    </div>
                    <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-ink-secondary">
                      <span>
                        {task.category_name ||
                          formatStatusLabel(task.crawl_mode ?? 'headless')}
                      </span>
                      <span className="text-ink-muted">
                        {formatDateTime(task.updated_at ?? task.queued_at)}
                      </span>
                    </div>
                    {(task.latest_issue_text || task.error) && (
                      <p className="line-clamp-1 break-all text-xs text-status-warning">
                        {task.latest_issue_text || task.error}
                      </p>
                    )}
                  </button>
                );
              })}
            </div>
          )}

          {totalPages > 1 && (
            <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-ink-secondary">
              <span>
                Page {page} of {totalPages} ({totalTasks} runs)
              </span>
              <div className="flex items-center gap-1.5">
                <Button
                  size="sm"
                  variant="secondary"
                  disabled={page <= 1}
                  onClick={() => { clearSelection(); setPage((p) => Math.max(1, p - 1)); }}
                >
                  <ChevronLeft className="h-3.5 w-3.5" aria-hidden="true" />
                  Prev
                </Button>
                <Button
                  size="sm"
                  variant="secondary"
                  disabled={page >= totalPages}
                  onClick={() => { clearSelection(); setPage((p) => Math.min(totalPages, p + 1)); }}
                >
                  Next
                  <ChevronRight className="h-3.5 w-3.5" aria-hidden="true" />
                </Button>
              </div>
            </div>
          )}
        </div>

        {/* Selected Run Inspector */}
        <RunInspector
          compact={compact}
          open={Boolean(selectedRunId)}
          onDismiss={clearSelection}
          restoreFocus={lastTrigger}
        >
          {compact && feedback}
          {!selectedRunId ? (
            <div className="py-10 text-center text-sm text-ink-secondary">
              Select a crawl run to inspect its progress, actions, and events.
            </div>
          ) : (
            <>
              {/* Header & Prefect UI Link */}
              <div className="flex flex-wrap items-start justify-between gap-3 border-b border-border-subtle pb-4">
                <div className="flex flex-col gap-1.5">
                  <div className="flex flex-wrap items-center gap-2">
                    <h3 className="text-base font-semibold text-ink-primary">
                      {formatSourceLabel(effectiveSource, sourceCatalog)} ·{' '}
                      {formatStatusLabel(effectivePhase)}
                    </h3>
                    <Badge variant={getStatusBadgeVariant(effectiveStatus)}>
                      {formatStatusLabel(effectiveStatus)}
                    </Badge>
                    {effectiveCrawlMode && (
                      <Badge variant="secondary">
                        {formatStatusLabel(effectiveCrawlMode)}
                      </Badge>
                    )}
                    {detailConcurrency !== null &&
                      (detailConcurrency > 1 || isFrozenPlanActiveRun) && (
                        <Badge variant="secondary">
                          {detailConcurrency} Isolated{' '}
                          {detailConcurrency === 1 ? 'Worker' : 'Workers'}
                        </Badge>
                      )}
                    {lightweightPageMode && (
                      <Badge variant="outline">Lightweight Page Mode</Badge>
                    )}
                  </div>
                  <div className="flex flex-wrap gap-x-4 gap-y-1 text-xs text-ink-muted">
                    <span>
                      Queued:{' '}
                      {formatDateTime(
                        detail?.queued_at ?? selectedTaskFromList?.queued_at,
                      )}
                    </span>
                    {(detail?.started_at ?? selectedTaskFromList?.started_at) && (
                      <span>
                        Started:{' '}
                        {formatDateTime(
                          detail?.started_at ??
                            selectedTaskFromList?.started_at,
                        )}
                      </span>
                    )}
                    {(detail?.completed_at ??
                      selectedTaskFromList?.completed_at) && (
                      <span>
                        Completed:{' '}
                        {formatDateTime(
                          detail?.completed_at ??
                            selectedTaskFromList?.completed_at,
                        )}
                      </span>
                    )}
                  </div>
                </div>

                {prefectInfo.resolvedUrl && (
                  <a
                    href={prefectInfo.resolvedUrl}
                    target="_blank"
                    rel="noopener noreferrer"
                    className="inline-flex h-8 items-center gap-1.5 rounded-md border border-brand/40 bg-brand/10 px-3 text-xs font-semibold text-brand transition-colors hover:bg-brand/20"
                  >
                    <span>Open in Prefect UI</span>
                    <ExternalLink className="h-3.5 w-3.5" aria-hidden="true" />
                  </a>
                )}
              </div>

              {submissionUnconfirmed && (
                <div
                  role="status"
                  aria-live="polite"
                  className="flex items-start gap-2 rounded-md border border-status-warning/35 bg-status-warning/10 p-3 text-sm text-ink-primary"
                >
                  <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0 text-status-warning" aria-hidden="true" />
                  Prefect has not confirmed this run. It may still start. Check its status before launching another run.
                </div>
              )}

              {/* Frozen Dispatch Plan Hint for Active Runs */}
              {isFrozenPlanActiveRun && (
                <div
                  aria-label="Frozen run settings notice"
                  className="flex items-start gap-2 rounded-md border border-border-subtle bg-surface-0/75 px-3 py-2 text-xs text-ink-secondary"
                >
                  <Info
                    className="mt-0.5 h-4 w-4 shrink-0 text-brand"
                    aria-hidden="true"
                  />
                  <div className="flex flex-col gap-0.5">
                    {(detailConcurrency !== null || lightweightPageMode) && (
                      <div className="font-medium text-ink-primary">
                        Frozen Dispatch Plan settings:
                        {detailConcurrency !== null
                          ? ` ${detailConcurrency} isolated worker${detailConcurrency === 1 ? '' : 's'}`
                          : ''}
                        {detailConcurrency !== null && lightweightPageMode
                          ? ' · '
                          : ''}
                        {lightweightPageMode
                          ? 'Lightweight Page Mode enabled'
                          : ''}
                      </div>
                    )}
                    <span>
                      Per-source concurrency and Lightweight Page Mode are
                      frozen on active runs; changes apply to newly launched
                      runs. Global Browser Worker Budget updates apply live.
                    </span>
                  </div>
                </div>
              )}

              {!retryReady && retryAfter && (
                <p
                  role="status"
                  aria-live="polite"
                  className="break-words text-xs text-status-warning"
                >
                  The source requested a pause until{' '}
                  <time dateTime={retryAfter} className="font-semibold">
                    {new Date(deadline).toLocaleString(undefined, { timeZoneName: 'short' })}
                  </time>. You can resume the run after that time.
                </p>
              )}

              {/* Operator Actions */}
              <div className="flex flex-wrap items-center gap-2">
                {(canCancel || effectiveStatus === 'cancelling') && (
                  <Button
                    size="sm"
                    variant="danger"
                    disabled={isMutating}
                    onClick={() =>
                      void runAction(
                        effectiveStatus === 'cancelling'
                          ? 'Cancellation settlement check requested.'
                          : 'Cancellation requested.',
                        () => cancelMutation.mutateAsync(selectedRunId),
                      )
                    }
                  >
                    <Square className="h-3.5 w-3.5" aria-hidden="true" />
                    {effectiveStatus === 'cancelling'
                      ? 'Settle Cancellation'
                      : 'Cancel Run'}
                  </Button>
                )}

                {canResume && (
                  <Button
                    size="sm"
                    variant="primary"
                    disabled={resumeDisabled}
                    onClick={() => void handleResumeRun()}
                  >
                    <Play className="h-3.5 w-3.5" aria-hidden="true" />
                    Resume Run
                  </Button>
                )}

                {canResetProfile && (
                  <Button
                    size="sm"
                    variant="secondary"
                    disabled={isMutating}
                    onClick={() =>
                      void runAction('Browser profile reset completed.', () =>
                        resetProfileMutation.mutateAsync(selectedRunId),
                      )
                    }
                  >
                    <RotateCcw className="h-3.5 w-3.5" aria-hidden="true" />
                    Reset Browser Profile
                  </Button>
                )}

                {canDismissFailed &&
                  failedAttentionState.failureEventSequence !== null && (() => {
                    const failureEventSequence =
                      failedAttentionState.failureEventSequence;
                    return (
                      <Button
                        size="sm"
                        variant="secondary"
                        disabled={isMutating}
                        onClick={() =>
                          void runAction('Failed run attention dismissed.', () =>
                            dismissFailedMutation.mutateAsync({
                              crawlJobId: selectedRunId,
                              expectedFailureEventSequence:
                                failureEventSequence,
                            }),
                          )
                        }
                      >
                        Dismiss Failed Attention
                      </Button>
                    );
                  })()}
              </div>

              {effectiveStatus === 'manual_action_required' && manualGuidance?.source_wait && (
                <div className="rounded-lg border border-border px-3.5 py-3 text-xs text-ink-secondary">
                  Waiting for {manualGuidance.source_site} verification. This run keeps its original scope and checkpoint.
                  {manualGuidance.source_hold_owner && (
                    <button type="button" className="ml-2 font-semibold underline"
                      onClick={() => setSelectedRunId(manualGuidance.source_hold_owner ?? null)}>
                      View verification run
                    </button>
                  )}
                </div>
              )}
              {isManualActionRequired && (
                <Collapsible
                  open={manualRecoveryOpen}
                  onOpenChange={setManualRecoveryOpen}
                  className="rounded-lg border border-status-warning/40 bg-status-warning/5"
                >
                  <CollapsibleTrigger
                    type="button"
                    className="flex w-full cursor-pointer items-center justify-between px-3.5 py-2.5 text-left text-xs font-semibold text-status-warning"
                  >
                    <span className="flex items-center gap-2">
                      <Wrench className="h-4 w-4" aria-hidden="true" />
                      <span>Manual Action Recovery</span>
                    </span>
                    <ChevronRight
                      className={`h-4 w-4 transition-transform ${manualRecoveryOpen ? 'rotate-90' : ''}`}
                      aria-hidden="true"
                    />
                  </CollapsibleTrigger>
                  <CollapsibleContent className="space-y-3 border-t border-status-warning/25 px-3.5 py-3 text-xs text-ink-secondary">
                    {manualGuidance?.source_hold_owner && (
                      <p className="text-ink-primary">
                        Listing and detail collection for {manualGuidance.source_site} are paused until you resume.
                        Checkpoints do not expire. Original work resumes first. Pending schedules to catch up once each: {manualGuidance.deferred_schedules ?? 0}.
                      </p>
                    )}
                    {manualGuidance?.pause_kind === 'attachment' && (
                      <p className="text-ink-primary">
                        The worker lost its connection to the verification browser. Keep the window open and recheck the Helper before retrying.
                      </p>
                    )}
                    {manualGuidance?.source_hold_owner && helperHealthData && !helperHealthData.recovery_protocol && (
                      <p role="status">The Helper predates recovery diagnostics. Restart it when the current session is finished.</p>
                    )}
                    <p className="text-ink-primary">
                      {manualGuidance?.message ||
                        detail?.issue?.summary ||
                        'Manual verification or browser intervention is required before resuming this crawl run.'}
                    </p>
                    {(manualGuidance?.instructions?.length ?? 0) > 0 && (
                      <ol className="list-decimal space-y-1 pl-4">
                        {manualGuidance?.instructions?.map((step, idx) => (
                          <li key={idx}>{step}</li>
                        ))}
                      </ol>
                    )}

                    {/* Local Host Helper Status & Interactive Browser Controls */}
                    <div className="space-y-2.5 rounded-md border border-border-subtle bg-surface-0/75 p-3">
                      <div className="flex flex-wrap items-center justify-between gap-2">
                        <div className="flex flex-wrap items-center gap-2">
                          <span className="text-xs font-semibold text-ink-primary">
                            Host Helper
                          </span>
                          {helperHealthQuery.isPending ? (
                            <Badge variant="secondary">Checking Helper…</Badge>
                          ) : helperOnline ? (
                            <Badge variant="success">Helper Connected</Badge>
                          ) : (
                            <Badge variant="warning">Helper Offline</Badge>
                          )}
                          {helperOnline &&
                            typeof helperHealthData?.live_sessions === 'number' &&
                            helperHealthData.live_sessions > 0 && (
                              <span className="text-[11px] text-ink-muted">
                                {helperHealthData.live_sessions} live browser
                                session
                                {helperHealthData.live_sessions === 1 ? '' : 's'}
                              </span>
                            )}
                        </div>
                        <Button
                          size="sm"
                          variant="ghost"
                          onClick={() => void handleRecheckHelper()}
                          disabled={helperHealthQuery.isFetching || isHelperMutating}
                        >
                          <RefreshCw
                            className={`h-3.5 w-3.5 ${helperHealthQuery.isFetching ? 'animate-spin' : ''}`}
                            aria-hidden="true"
                          />
                          Recheck Helper
                        </Button>
                      </div>

                      {!helperHealthQuery.isPending && !helperOnline && (
                        <div
                          aria-label="Host helper setup"
                          className="space-y-1.5 rounded-md border border-status-warning/30 bg-status-warning/5 p-2.5 text-[11px]"
                        >
                          <p className="text-ink-secondary">
                            Start the local verification browser helper in 1
                            command, then click{' '}
                            <span className="font-medium text-ink-primary">
                              Recheck Helper
                            </span>
                            :
                          </p>
                          <div className="space-y-1">
                            <div className="flex items-center justify-between gap-2 rounded border border-border-subtle bg-surface-1 px-2 py-1">
                              <div className="min-w-0 truncate font-mono text-[11px] text-ink-primary">
                                <span className="mr-1.5 text-ink-muted">
                                  Win:
                                </span>
                                <code>
                                  {MANUAL_ACTION_HELPER_COMMANDS.windows}
                                </code>
                              </div>
                              <Button
                                size="sm"
                                variant="ghost"
                                aria-label="Copy Windows helper command"
                                className="h-6 min-h-6 shrink-0 px-2 text-[11px]"
                                onClick={() =>
                                  void handleCopyCommand(
                                    'windows',
                                    MANUAL_ACTION_HELPER_COMMANDS.windows,
                                  )
                                }
                              >
                                {copiedCommand === 'windows' ? (
                                  <>
                                    <Check
                                      className="h-3 w-3"
                                      aria-hidden="true"
                                    />
                                    Copied
                                  </>
                                ) : (
                                  <>
                                    <Copy
                                      className="h-3 w-3"
                                      aria-hidden="true"
                                    />
                                    Copy
                                  </>
                                )}
                              </Button>
                            </div>
                            <div className="flex items-center justify-between gap-2 rounded border border-border-subtle bg-surface-1 px-2 py-1">
                              <div className="min-w-0 truncate font-mono text-[11px] text-ink-primary">
                                <span className="mr-1.5 text-ink-muted">
                                  macOS/Linux:
                                </span>
                                <code>
                                  {MANUAL_ACTION_HELPER_COMMANDS.unix}
                                </code>
                              </div>
                              <Button
                                size="sm"
                                variant="ghost"
                                aria-label="Copy macOS/Linux helper command"
                                className="h-6 min-h-6 shrink-0 px-2 text-[11px]"
                                onClick={() =>
                                  void handleCopyCommand(
                                    'unix',
                                    MANUAL_ACTION_HELPER_COMMANDS.unix,
                                  )
                                }
                              >
                                {copiedCommand === 'unix' ? (
                                  <>
                                    <Check
                                      className="h-3 w-3"
                                      aria-hidden="true"
                                    />
                                    Copied
                                  </>
                                ) : (
                                  <>
                                    <Copy
                                      className="h-3 w-3"
                                      aria-hidden="true"
                                    />
                                    Copy
                                  </>
                                )}
                              </Button>
                            </div>
                          </div>
                        </div>
                      )}

                      <div className="flex flex-wrap items-center gap-1.5 text-[11px] text-ink-muted">
                        <span className="font-medium text-ink-primary">
                          1. Open Verification Browser
                        </span>
                        <span aria-hidden="true">→</span>
                        <span>2. Complete Verification in Browser</span>
                        <span aria-hidden="true">→</span>
                        <span className="font-medium text-ink-primary">
                          3. Resume Run
                        </span>
                      </div>

                      <div
                        role="toolbar"
                        aria-label="Verification browser controls"
                        className="flex flex-wrap items-center gap-2"
                      >
                        <Button
                          size="sm"
                          variant="secondary"
                          disabled={!retryReady || !helperOnline || isHelperMutating}
                          title={
                            helperOnline
                              ? 'Open a visible desktop browser right on the blocked URL'
                              : 'Start the local Host Helper above to open the verification browser'
                          }
                          onClick={() => void handleOpenVerificationBrowser()}
                        >
                          {openBrowserMutation.isPending ? (
                            <Loader2
                              className="h-3.5 w-3.5 animate-spin"
                              aria-hidden="true"
                            />
                          ) : (
                            <Monitor
                              className="h-3.5 w-3.5"
                              aria-hidden="true"
                            />
                          )}
                          {recoveryWorkerCount > 1
                            ? `Open Verification Browser (${recoveryWorkerCount} windows)`
                            : 'Open Verification Browser'}
                        </Button>
                        <Button
                          size="sm"
                          variant="outline"
                          disabled={!helperOnline || isHelperMutating}
                          title={
                            helperOnline
                              ? 'Verify whether the open verification browser session is live and ready to reuse'
                              : 'Start the local Host Helper above to verify browser readiness'
                          }
                          onClick={() => void handleCheckBrowserReuseStatus()}
                        >
                          {reuseStatusMutation.isPending ? (
                            <Loader2
                              className="h-3.5 w-3.5 animate-spin"
                              aria-hidden="true"
                            />
                          ) : (
                            <CheckCircle2
                              className="h-3.5 w-3.5"
                              aria-hidden="true"
                            />
                          )}
                          Verify Browser Ready
                        </Button>
                        <Button
                          size="sm"
                          variant="ghost"
                          disabled={!helperOnline || isHelperMutating}
                          title={
                            helperOnline
                              ? 'Close automation browser windows cleanly before switching to Fresh Browser Profile'
                              : 'Start the local Host Helper above to close automation browser windows'
                          }
                          onClick={() => void handleCloseProfileWindows()}
                        >
                          {closeWindowsMutation.isPending ? (
                            <Loader2
                              className="h-3.5 w-3.5 animate-spin"
                              aria-hidden="true"
                            />
                          ) : (
                            <XCircle
                              className="h-3.5 w-3.5"
                              aria-hidden="true"
                            />
                          )}
                          Close Browser Windows
                        </Button>
                      </div>

                      {!helperHealthQuery.isPending && !helperOnline && (
                        <p className="text-[11px] text-ink-muted">
                          Visible-browser controls are disabled while the Host
                          Helper is offline.
                        </p>
                      )}

                      {helperFeedback && (
                        <div
                          role={
                            helperFeedback.kind === 'error' ? 'alert' : 'status'
                          }
                          className={`flex items-center gap-1.5 rounded-md border px-2.5 py-1.5 text-xs ${
                            helperFeedback.kind === 'error'
                              ? 'border-status-danger/35 bg-status-danger/10 text-status-danger'
                              : helperFeedback.kind === 'warning'
                                ? 'border-status-warning/35 bg-status-warning/10 text-status-warning'
                                : 'border-status-success/35 bg-status-success/10 text-status-success'
                          }`}
                        >
                          {helperFeedback.kind === 'error' ? (
                            <AlertCircle
                              className="h-3.5 w-3.5 shrink-0"
                              aria-hidden="true"
                            />
                          ) : helperFeedback.kind === 'warning' ? (
                            <AlertTriangle
                              className="h-3.5 w-3.5 shrink-0"
                              aria-hidden="true"
                            />
                          ) : (
                            <CheckCircle2
                              className="h-3.5 w-3.5 shrink-0"
                              aria-hidden="true"
                            />
                          )}
                          <span>{helperFeedback.text}</span>
                        </div>
                      )}
                    </div>

                    <div className="flex flex-wrap items-end gap-2 pt-1">
                      <label className="grid gap-1 text-[11px] font-medium text-ink-muted">
                        <span>Resume Strategy</span>
                        <NativeSelect
                          aria-label="Resume Strategy"
                          value={resumeStrategy}
                          disabled={
                            manualGuidance === null ||
                            isMutating ||
                            isSelectedResumeInFlight
                          }
                          onChange={(e) => {
                            const nextStrategy = availableStrategies.find(
                              (strategy) => strategy === e.target.value,
                            );
                            if (nextStrategy) {
                              setResumeStrategy(nextStrategy);
                            }
                          }}
                          className="h-8 text-xs"
                        >
                          {selectStrategies.map((strat) => (
                            <option key={strat} value={strat}>
                              {strat === 'fresh_profile'
                                ? 'Fresh Browser Profile'
                                : 'Reuse Open Browser'}
                            </option>
                          ))}
                        </NativeSelect>
                      </label>
                      <Button
                        size="sm"
                        variant="primary"
                        disabled={resumeDisabled}
                        onClick={() => void handleResumeRun()}
                      >
                        Resume with Strategy
                      </Button>
                      {canResetProfile && (
                        <Button
                          size="sm"
                          variant="outline"
                          disabled={isMutating}
                          onClick={() =>
                            void runAction(
                              'Browser profile reset completed.',
                              () =>
                                resetProfileMutation.mutateAsync(selectedRunId),
                            )
                          }
                        >
                          Reset Profile Lock
                        </Button>
                      )}
                    </div>
                  </CollapsibleContent>
                </Collapsible>
              )}

              {/* Issue summary if present (non-manual) */}
              {detail?.issue &&
                effectiveStatus !== 'manual_action_required' && (
                  <div className="flex items-start gap-2 rounded-md border border-status-warning/30 bg-status-warning/10 px-3 py-2 text-xs text-status-warning">
                    <AlertTriangle
                      className="mt-0.5 h-4 w-4 shrink-0"
                      aria-hidden="true"
                    />
                    <span>{detail.issue.summary}</span>
                  </div>
                )}

              {/* Workload & Progress Metrics */}
              {workload && <ListingWorkload workload={workload} />}

              {(detail?.run.detail_snapshot ??
                selectedTaskFromList?.detail_snapshot) && (
                <div className="grid grid-cols-2 gap-2.5 sm:grid-cols-4">
                  {(() => {
                    const snap =
                      detail?.run.detail_snapshot ??
                      selectedTaskFromList?.detail_snapshot;
                    if (!snap) return null;
                    return (
                      <>
                        <div className="rounded-md border border-border-subtle bg-surface-0/70 p-3">
                          <div className="text-[11px] text-ink-muted">
                            Saved
                          </div>
                          <div className="mt-0.5 text-base font-semibold text-status-success">
                            {snap.saved_count} / {snap.target_count}
                          </div>
                        </div>
                        <div className="rounded-md border border-border-subtle bg-surface-0/70 p-3">
                          <div className="text-[11px] text-ink-muted">
                            Fetched
                          </div>
                          <div className="mt-0.5 text-base font-semibold text-ink-primary">
                            {snap.fetched_count}
                          </div>
                        </div>
                        <div className="rounded-md border border-border-subtle bg-surface-0/70 p-3">
                          <div className="text-[11px] text-ink-muted">
                            Failed
                          </div>
                          <div className="mt-0.5 text-base font-semibold text-status-danger">
                            {snap.failed_count}
                          </div>
                        </div>
                        <div className="rounded-md border border-border-subtle bg-surface-0/70 p-3">
                          <div className="text-[11px] text-ink-muted">
                            Remaining
                          </div>
                          <div className="mt-0.5 text-base font-semibold text-ink-primary">
                            {snap.remaining_count}
                          </div>
                        </div>
                      </>
                    );
                  })()}
                </div>
              )}

              {/* Recent Events */}
              <div className="flex flex-col gap-2">
                <div className="flex items-center justify-between">
                  <h4 className="text-xs font-semibold uppercase tracking-wider text-ink-muted">
                    Run Events
                  </h4>
                  <span className="text-xs text-ink-muted">
                    {eventsQuery.data?.total ?? events.length} total
                  </span>
                </div>
                {eventsQuery.isLoading ? (
                  <div className="flex items-center gap-2 py-2 text-xs text-ink-secondary">
                    <Loader2 className="h-3.5 w-3.5 animate-spin" />
                    <span>Loading events…</span>
                  </div>
                ) : eventsQuery.isError && !events.length ? (
                  <p className="text-xs text-status-danger">Unable to load run events.</p>
                ) : events.length === 0 ? (
                  <p className="text-xs text-ink-muted">
                    No events recorded yet.
                  </p>
                ) : (
                  <div className="max-h-56 divide-y divide-border-subtle overflow-y-auto rounded-md border border-border-subtle bg-surface-0/60">
                    {events.map((event) => {
                      const payload = event.payload;
                      const pageAttempt = event.event_type === 'crawl.listing_page_attempt' &&
                        typeof payload?.page === 'number' && typeof payload.attempt === 'number';
                      const label = pageAttempt
                        ? `Page ${payload.page} · Attempt ${payload.attempt}`
                        : event.event_type;
                      const summaryText = pageAttempt && typeof payload.classification === 'string'
                        ? [
                            formatStatusLabel(payload.classification),
                            typeof payload.api_code === 'number' ? `API ${payload.api_code}` : null,
                          ].filter(Boolean).join(' · ')
                        : (typeof payload?.message === 'string' && payload.message) ||
                          (typeof payload?.error === 'string' && payload.error) ||
                          null;
                      return (
                        <div
                          key={event.id}
                          className="flex flex-col gap-0.5 px-3 py-2 text-xs [overflow-wrap:anywhere]"
                        >
                          <div className="flex flex-wrap items-center justify-between gap-x-2 gap-y-0.5">
                            <span className="font-medium text-ink-primary">
                              #{event.sequence_no} · {label}
                            </span>
                            <span className="text-[11px] text-ink-muted">
                              {formatDateTime(event.created_at)}
                            </span>
                          </div>
                          {summaryText && (
                            <p className="text-ink-secondary">{summaryText}</p>
                          )}
                        </div>
                      );
                    })}
                  </div>
                )}
              </div>

              {/* Collapsed-by-default Technical Details */}
              <TechnicalDetails label="Technical Details">
                <dl className="grid grid-cols-1 gap-2 font-mono text-[11px] sm:grid-cols-2">
                  <div>
                    <dt className="text-ink-muted">Crawl Job ID</dt>
                    <dd className="break-all text-ink-primary">
                      {selectedRunId}
                    </dd>
                  </div>
                  <div>
                    <dt className="text-ink-muted">Dispatch Plan ID</dt>
                    <dd className="break-all text-ink-primary">
                      {dispatchPlanId ?? '—'}
                    </dd>
                  </div>
                  <div>
                    <dt className="text-ink-muted">Dispatch Plan Fingerprint</dt>
                    <dd className="break-all text-ink-primary">
                      {dispatchPlanFingerprint ?? '—'}
                    </dd>
                  </div>
                  <div>
                    <dt className="text-ink-muted">Plan State</dt>
                    <dd className="text-ink-primary">{planState ?? '—'}</dd>
                  </div>
                  <div>
                    <dt className="text-ink-muted">Prefect Flow Run ID</dt>
                    <dd className="break-all text-ink-primary">
                      {prefectInfo.prefectFlowRunId ?? '—'}
                    </dd>
                  </div>
                  <div>
                    <dt className="text-ink-muted">Request ID</dt>
                    <dd className="break-all text-ink-primary">
                      {requestId ?? '—'}
                    </dd>
                  </div>
                  {detailConcurrency !== null && (
                    <div>
                      <dt className="text-ink-muted">Detail Concurrency</dt>
                      <dd className="text-ink-primary">
                        {detailConcurrency} isolated worker
                        {detailConcurrency === 1 ? '' : 's'}
                      </dd>
                    </div>
                  )}
                  {typeof detail?.lightweight_page_mode === 'boolean' && (
                    <div>
                      <dt className="text-ink-muted">Lightweight Page Mode</dt>
                      <dd className="text-ink-primary">
                        {detail.lightweight_page_mode ? 'Enabled' : 'Disabled'}
                      </dd>
                    </div>
                  )}
                </dl>
              </TechnicalDetails>
            </>
          )}
        </RunInspector>
      </div>
    </div>
  );
}
