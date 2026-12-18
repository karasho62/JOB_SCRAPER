import * as React from 'react';
import { previewDeadline, useDeadline } from './useDeadline';
import { AlertCircle, CheckCircle2, Loader2, Play, CalendarClock } from 'lucide-react';
import {
  Badge,
  Button,
  Input,
  NativeSelect,
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
  TechnicalDetails,
} from '@/components/ui';
import { useSourceCatalog } from '@/lib/sourceCatalog';
import {
  extractErrorInfo,
  formatDateTime,
  formatSourceLabel,
  getSourceMetadata,
  getStatusBadgeVariant,
  type ActiveSourceSite,
  type AuthoredCrawlScope,
  type AutomationConfiguration,
  type AutomationRow,
  type DetailSettings,
  type DynamicSourceSite,
  type ListingSettings,
  type OneOffRunRequest,
} from './types';
import {
  useAutomationDetailQuery,
  useCreateAutomationMutation,
  useDispatchPlanMutation,
  usePrepareDispatchPlanMutation,
  useReviewAutomationMutation,
  useSourceClassificationsQuery,
  useUpdateAutomationMutation,
} from './useCollectionQueries';

export type AutomationSheetTarget =
  | { kind: 'create'; sourceSite: DynamicSourceSite }
  | {
      kind: 'edit';
      sourceSite: DynamicSourceSite;
      automationId: string;
      initialRow: AutomationRow;
    }
  | { kind: 'one_off'; sourceSite: DynamicSourceSite }
  | {
      kind: 'run_saved';
      sourceSite: DynamicSourceSite;
      automation: AutomationRow;
    };

export interface AutomationSheetProps {
  target: AutomationSheetTarget | null;
  onClose: () => void;
  onDispatched?: (crawlJobId: string) => void;
}

// ListingSettingsV1 and StopAfterDetailLimitV1 share this technical ceiling.
const MAX_RUN_CAP = 1_000_000_000;

const CRON_PRESETS = [
  { label: 'Daily at 04:00', value: '0 4 * * *' },
  { label: 'Every 6 hours', value: '0 */6 * * *' },
  { label: 'Weekdays at 08:00', value: '0 8 * * 1-5' },
  { label: 'Weekly Sun 03:00', value: '0 3 * * 0' },
] as const;

export function AutomationSheet({
  target,
  onClose,
  onDispatched,
}: AutomationSheetProps) {
  const open = target !== null;
  const sourceCatalog = useSourceCatalog();
  const sourceSite: DynamicSourceSite = target?.sourceSite ?? 'jobsdb';
  const sourceMeta = getSourceMetadata(sourceSite, sourceCatalog);
  const editAutomationId = target?.kind === 'edit' ? target.automationId : null;

  const classificationsQuery = useSourceClassificationsQuery(sourceSite, open);
  const automationDetailQuery = useAutomationDetailQuery(editAutomationId);

  const reviewMutation = useReviewAutomationMutation();
  const createMutation = useCreateAutomationMutation();
  const updateMutation = useUpdateAutomationMutation();
  const preparePlanMutation = usePrepareDispatchPlanMutation();
  const dispatchPlanMutation = useDispatchPlanMutation();

  const [name, setName] = React.useState('');
  const [description, setDescription] = React.useState('');
  const [phase, setPhase] = React.useState<'listing' | 'detail'>('listing');
  const [scopeMode, setScopeMode] = React.useState<'all' | 'selected'>('all');
  const [selectedClassificationIds, setSelectedClassificationIds] =
    React.useState<string[]>([]);
  const [crawlMode, setCrawlMode] = React.useState<'headless' | 'headed'>(
    sourceMeta.defaultCrawlMode,
  );
  const [pageDepth, setPageDepth] = React.useState<string>(
    String(sourceMeta.defaultPageDepth),
  );
  const [runPageCap, setRunPageCap] = React.useState<string>(
    String(sourceMeta.defaultRunPageCap),
  );
  const [backlogKind, setBacklogKind] = React.useState<
    'source_backlog' | 'crawl_scope'
  >('source_backlog');
  const [limitKind, setLimitKind] = React.useState<
    'stop_after' | 'entire_snapshot'
  >('stop_after');
  const [detailRunCap, setDetailRunCap] = React.useState<string>('100');
  const [cronExpression, setCronExpression] = React.useState('0 4 * * *');
  const [timezone, setTimezone] = React.useState('Asia/Hong_Kong');
  const [initialState, setInitialState] = React.useState<'paused' | 'active'>(
    'paused',
  );
  const [validationError, setValidationError] = React.useState<string | null>(
    null,
  );
  // A mutation observer can detach from an obsolete request. A separate copy
  // of its response would let a late result authorize a different draft.
  const reviewResult = reviewMutation.data;
  const preparedPlan = preparePlanMutation.data;
  const { expired, hasExpired } = useDeadline(
    previewDeadline(preparedPlan?.plan.expires_at),
  );
  const userEditedRef = React.useRef(false);
  const lastSyncedCatalogKeyRef = React.useRef<string | null>(null);
  const sessionTokenRef = React.useRef(0);
  const reviewSeqRef = React.useRef(0);
  const reviewLockRef = React.useRef(false);
  const saveLockRef = React.useRef(false);
  const prepareSeqRef = React.useRef(0);
  const prepareLockRef = React.useRef(false);
  const dispatchLockRef = React.useRef(false);

  const activeClassifications = React.useMemo(
    () =>
      (classificationsQuery.data?.classifications ?? []).filter(
        (item) => item.active,
      ),
    [classificationsQuery.data],
  );

  const targetId =
    target?.kind === 'run_saved' ? target.automation.automation_id : editAutomationId;
  const targetKey = target ? [target.kind, sourceSite, targetId].join(':') : null;

  // A refreshed projection of the same automation is still the same editing session.
  React.useEffect(() => {
    sessionTokenRef.current += 1;
    reviewSeqRef.current += 1;
    reviewLockRef.current = false;
    saveLockRef.current = false;
    prepareSeqRef.current += 1;
    prepareLockRef.current = false;
    dispatchLockRef.current = false;
    reviewMutation.reset();
    createMutation.reset();
    updateMutation.reset();
    preparePlanMutation.reset();
    dispatchPlanMutation.reset();
    setValidationError(null);
    userEditedRef.current = false;

    if (!target) {
      lastSyncedCatalogKeyRef.current = null;
      setName('');
      setDescription('');
      setPhase('listing');
      setScopeMode('all');
      setSelectedClassificationIds([]);
      setCrawlMode('headless');
      setPageDepth('3');
      setRunPageCap('500');
      setBacklogKind('source_backlog');
      setLimitKind('stop_after');
      setDetailRunCap('100');
      setCronExpression('0 4 * * *');
      setTimezone('Asia/Hong_Kong');
      setInitialState('paused');
      return;
    }

    const meta = getSourceMetadata(target.sourceSite, sourceCatalog);
    lastSyncedCatalogKeyRef.current = `${target.kind}:${target.sourceSite}:${sourceCatalog.isLive}`;

    if (target.kind === 'edit') {
      const row = target.initialRow;
      setName(row.name);
      setDescription('');
      setPhase(row.crawl_phase);
      setScopeMode(row.authored_scope.mode);
      setSelectedClassificationIds(row.authored_scope.classification_ids ?? []);
      setCrawlMode(
        meta.supportedCrawlModes.includes(row.crawl_mode)
          ? row.crawl_mode
          : meta.defaultCrawlMode,
      );
      setPageDepth(String(meta.defaultPageDepth));
      setRunPageCap(String(meta.defaultRunPageCap));
      setBacklogKind(
        row.authored_scope.mode === 'selected'
          ? 'crawl_scope'
          : 'source_backlog',
      );
      setLimitKind('stop_after');
      setDetailRunCap('100');
      setCronExpression(row.schedule.cron_expression);
      setTimezone(row.schedule.timezone);
      setInitialState(row.lifecycle_state === 'active' ? 'active' : 'paused');
    } else {
      setName('');
      setDescription('');
      setPhase('listing');
      setScopeMode(meta.requiresSingleClassification ? 'selected' : 'all');
      setSelectedClassificationIds([]);
      setCrawlMode(meta.defaultCrawlMode);
      setPageDepth(String(meta.defaultPageDepth));
      setRunPageCap(String(meta.defaultRunPageCap));
      setBacklogKind(
        meta.requiresSingleClassification ? 'crawl_scope' : 'source_backlog',
      );
      setLimitKind('stop_after');
      setDetailRunCap('100');
      setCronExpression('0 4 * * *');
      setTimezone('Asia/Hong_Kong');
      setInitialState('paused');
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [targetKey]);

  // Re-sync source-metadata defaults if live sourceCatalog loads while sheet is open
  React.useEffect(() => {
    if (!target || target.kind === 'edit' || !sourceCatalog.isLive) {
      return;
    }
    const syncKey = `${target.kind}:${target.sourceSite}:true`;
    if (
      lastSyncedCatalogKeyRef.current === syncKey ||
      userEditedRef.current
    ) {
      return;
    }
    lastSyncedCatalogKeyRef.current = syncKey;
    const meta = getSourceMetadata(target.sourceSite, sourceCatalog);
    setScopeMode(meta.requiresSingleClassification ? 'selected' : 'all');
    setCrawlMode(meta.defaultCrawlMode);
    setPageDepth(String(meta.defaultPageDepth));
    setRunPageCap(String(meta.defaultRunPageCap));
    setBacklogKind(
      meta.requiresSingleClassification ? 'crawl_scope' : 'source_backlog',
    );
  }, [target, sourceCatalog]);

  // Hydrate edit fields once full automation detail loads
  React.useEffect(() => {
    if (target?.kind !== 'edit' || userEditedRef.current) return;
    const detail = automationDetailQuery.data;
    if (!detail || detail.snapshot.automation_id !== target.automationId) return;
    const cfg = detail.snapshot.configuration;
    setName(cfg.name);
    setDescription(cfg.description ?? '');
    setCronExpression(cfg.cron_expression);
    setTimezone(cfg.timezone);
    setScopeMode(cfg.scope.mode);
    setSelectedClassificationIds(cfg.scope.classification_ids ?? []);
    if (cfg.listing_settings) {
      setPhase('listing');
      setCrawlMode(
        sourceMeta.supportedCrawlModes.includes(cfg.listing_settings.crawl_mode)
          ? cfg.listing_settings.crawl_mode
          : sourceMeta.defaultCrawlMode,
      );
      setPageDepth(String(cfg.listing_settings.page_depth));
      setRunPageCap(String(cfg.listing_settings.run_page_cap));
    } else if (cfg.detail_settings) {
      setPhase('detail');
      setCrawlMode(
        sourceMeta.supportedCrawlModes.includes(cfg.detail_settings.crawl_mode)
          ? cfg.detail_settings.crawl_mode
          : sourceMeta.defaultCrawlMode,
      );
      setBacklogKind(
        cfg.detail_settings.backlog_scope.kind === 'crawl_scope'
          ? 'crawl_scope'
          : 'source_backlog',
      );
      setLimitKind(cfg.detail_settings.limit.kind);
      if (cfg.detail_settings.limit.kind === 'stop_after') {
        setDetailRunCap(String(cfg.detail_settings.limit.detail_run_cap));
      }
    }
  }, [target, automationDetailQuery.data, sourceMeta.defaultCrawlMode, sourceMeta.supportedCrawlModes]);

  // Enforce supported crawl mode when source changes (e.g. LinkedIn is headless-only)
  React.useEffect(() => {
    if (!sourceMeta.supportedCrawlModes.includes(crawlMode)) {
      setCrawlMode(sourceMeta.defaultCrawlMode);
    }
  }, [crawlMode, sourceMeta.defaultCrawlMode, sourceMeta.supportedCrawlModes]);

  // Auto-select first classification for OfferToday when classifications load
  React.useEffect(() => {
    if (
      !open ||
      !sourceMeta.requiresSingleClassification ||
      selectedClassificationIds.length > 0 ||
      activeClassifications.length === 0
    ) {
      return;
    }
    setSelectedClassificationIds([activeClassifications[0].id]);
  }, [
    open,
    sourceMeta.requiresSingleClassification,
    selectedClassificationIds.length,
    activeClassifications,
  ]);

  const invalidatePreview = () => {
    userEditedRef.current = true;
    reviewSeqRef.current += 1;
    reviewLockRef.current = false;
    prepareSeqRef.current += 1;
    prepareLockRef.current = false;
    setValidationError(null);
    if (!reviewMutation.isIdle) reviewMutation.reset();
    if (!preparePlanMutation.isIdle) preparePlanMutation.reset();
    if (createMutation.isError) createMutation.reset();
    if (updateMutation.isError) updateMutation.reset();
    if (dispatchPlanMutation.isError) dispatchPlanMutation.reset();
  };

  const toggleClassification = (classificationId: string) => {
    invalidatePreview();
    if (sourceMeta.requiresSingleClassification) {
      setSelectedClassificationIds([classificationId]);
      return;
    }
    setSelectedClassificationIds((prev) =>
      prev.includes(classificationId)
        ? prev.filter((id) => id !== classificationId)
        : [...prev, classificationId],
    );
  };

  const buildScope = (): AuthoredCrawlScope | null => {
    if (sourceMeta.requiresSingleClassification) {
      if (selectedClassificationIds.length !== 1) {
        setValidationError(
          'OfferToday requires selecting exactly one active classification.',
        );
        return null;
      }
      return {
        source_site: sourceSite as ActiveSourceSite,
        mode: 'selected',
        classification_ids: [selectedClassificationIds[0]],
      };
    }
    if (scopeMode === 'all') {
      return {
        source_site: sourceSite as ActiveSourceSite,
        mode: 'all',
        classification_ids: [],
      };
    }
    if (selectedClassificationIds.length === 0) {
      setValidationError(
        'Select at least one classification or switch to All classifications.',
      );
      return null;
    }
    return {
      source_site: sourceSite as ActiveSourceSite,
      mode: 'selected',
      classification_ids: selectedClassificationIds,
    };
  };

  const buildExecutionSettings = (
    scope: AuthoredCrawlScope,
  ): {
    listing_settings: ListingSettings | null;
    detail_settings: DetailSettings | null;
  } | null => {
    if (phase === 'listing') {
      const parsedDepth = Number(pageDepth);
      const parsedCap = Number(runPageCap);
      if (!Number.isSafeInteger(parsedDepth) || parsedDepth < 1) {
        setValidationError('Page depth must be a positive whole number.');
        return null;
      }
      if (!Number.isSafeInteger(parsedCap) || parsedCap < 1 || parsedCap > MAX_RUN_CAP) {
        setValidationError('Run page cap must be a whole number from 1 to 1,000,000,000.');
        return null;
      }
      return {
        listing_settings: {
          crawl_mode: crawlMode,
          page_depth: parsedDepth,
          run_page_cap: parsedCap,
        },
        detail_settings: null,
      };
    }

    const effectiveBacklogKind =
      scope.mode === 'selected' ? 'crawl_scope' : backlogKind;
    const backlogScope: DetailSettings['backlog_scope'] =
      effectiveBacklogKind === 'crawl_scope'
        ? { kind: 'crawl_scope', scope }
        : { kind: 'source_backlog' };

    let limit: DetailSettings['limit'];
    if (limitKind === 'entire_snapshot') {
      limit = { kind: 'entire_snapshot' };
    } else {
      const parsedCap = Number(detailRunCap);
      if (!Number.isSafeInteger(parsedCap) || parsedCap < 1 || parsedCap > MAX_RUN_CAP) {
        setValidationError('Detail run cap must be a whole number from 1 to 1,000,000,000.');
        return null;
      }
      limit = { kind: 'stop_after', detail_run_cap: parsedCap };
    }

    return {
      listing_settings: null,
      detail_settings: {
        crawl_mode: crawlMode,
        backlog_scope: backlogScope,
        limit,
        backlog_snapshot: null,
      },
    };
  };

  const buildAutomationConfig = (): AutomationConfiguration | null => {
    const trimmedName = name.trim();
    if (!trimmedName) {
      setValidationError('Schedule name is required.');
      return null;
    }
    const trimmedCron = cronExpression.trim();
    if (!trimmedCron) {
      setValidationError('Cron expression is required.');
      return null;
    }
    const scope = buildScope();
    if (!scope) return null;
    const exec = buildExecutionSettings(scope);
    if (!exec) return null;
    return {
      name: trimmedName,
      description: description.trim() || null,
      cron_expression: trimmedCron,
      timezone: timezone.trim() || 'Asia/Hong_Kong',
      scope,
      listing_settings: exec.listing_settings,
      detail_settings: exec.detail_settings,
    };
  };

  const handleReviewSchedule = () => {
    if (reviewLockRef.current || reviewMutation.isPending) return;
    setValidationError(null);
    const configuration = buildAutomationConfig();
    if (!configuration) return;
    userEditedRef.current = true;
    const seq = ++reviewSeqRef.current;
    reviewLockRef.current = true;
    reviewMutation.mutate(
      {
        configuration,
        ...(target?.kind === 'edit'
          ? { automation_id: target.automationId }
          : {}),
      },
      {
        onSettled: () => {
          if (reviewSeqRef.current === seq) {
            reviewLockRef.current = false;
          }
        },
      },
    );
  };

  const handleSaveSchedule = () => {
    if (
      !target ||
      !reviewResult ||
      saveLockRef.current ||
      createMutation.isPending ||
      updateMutation.isPending
    ) {
      return;
    }
    const configuration = buildAutomationConfig();
    if (!configuration) return;
    const reviewed = { configuration, review_fingerprint: reviewResult.input_fingerprint };
    const sessionToken = sessionTokenRef.current;
    saveLockRef.current = true;
    if (target.kind === 'create') {
      createMutation.mutate(
        { ...reviewed, initial_state: initialState },
        {
          onSuccess: () => {
            if (sessionTokenRef.current === sessionToken) {
              onClose();
            }
          },
          onSettled: () => {
            if (sessionTokenRef.current === sessionToken) {
              saveLockRef.current = false;
            }
          },
        },
      );
    } else if (target.kind === 'edit') {
      updateMutation.mutate(
        { automationId: target.automationId, payload: reviewed },
        {
          onSuccess: () => {
            if (sessionTokenRef.current === sessionToken) {
              onClose();
            }
          },
          onSettled: () => {
            if (sessionTokenRef.current === sessionToken) {
              saveLockRef.current = false;
            }
          },
        },
      );
    } else {
      saveLockRef.current = false;
    }
  };

  const handlePrepareOneOff = () => {
    if (prepareLockRef.current || preparePlanMutation.isPending) return;
    setValidationError(null);
    dispatchPlanMutation.reset();
    if (target?.kind === 'run_saved') {
      const seq = ++prepareSeqRef.current;
      prepareLockRef.current = true;
      preparePlanMutation.mutate(
        {
          kind: 'saved_automation',
          automation_id: target.automation.automation_id,
        },
        {
          onSettled: () => {
            if (prepareSeqRef.current === seq) {
              prepareLockRef.current = false;
            }
          },
        },
      );
      return;
    }

    const scope = buildScope();
    if (!scope) return;
    const exec = buildExecutionSettings(scope);
    if (!exec) return;
    userEditedRef.current = true;
    const payload: OneOffRunRequest = { kind: 'one_off', scope, ...exec };
    const seq = ++prepareSeqRef.current;
    prepareLockRef.current = true;
    preparePlanMutation.mutate(payload, {
      onSettled: () => {
        if (prepareSeqRef.current === seq) {
          prepareLockRef.current = false;
        }
      },
    });
  };

  const handleDispatchPrepared = () => {
    if (
      !preparedPlan ||
      !dispatchPlanMutation.isIdle ||
      dispatchLockRef.current ||
      dispatchPlanMutation.isPending ||
      hasExpired()
    ) {
      return;
    }
    const sessionToken = sessionTokenRef.current;
    dispatchLockRef.current = true;
    dispatchPlanMutation.mutate(
      {
        planId: preparedPlan.plan.plan_id,
        expectedPlanFingerprint: preparedPlan.plan.plan_fingerprint,
        confirmationToken: preparedPlan.confirmation_token ?? null,
      },
      {
        onSuccess: (dispatched) => {
          if (sessionTokenRef.current === sessionToken) {
            onClose();
            onDispatched?.(dispatched.run.crawl_job_id);
          }
        },
        onSettled: () => {
          if (sessionTokenRef.current === sessionToken) {
            dispatchLockRef.current = false;
          }
        },
      },
    );
  };

  const isEditDetailLoading =
    target?.kind === 'edit' && automationDetailQuery.isLoading;
  const editDetailError =
    target?.kind === 'edit' ? automationDetailQuery.error : null;

  const activeError =
    editDetailError ??
    reviewMutation.error ??
    createMutation.error ??
    updateMutation.error ??
    preparePlanMutation.error ??
    dispatchPlanMutation.error ??
    null;
  const activeErrorInfo = activeError ? extractErrorInfo(activeError) : null;

  const isScheduleFlow = target?.kind === 'create' || target?.kind === 'edit';
  const isCommitting =
    createMutation.isPending ||
    updateMutation.isPending ||
    dispatchPlanMutation.isPending;
  const isSubmitting =
    reviewMutation.isPending ||
    preparePlanMutation.isPending ||
    isCommitting;

  const sheetTitle =
    target?.kind === 'create'
      ? `New ${formatSourceLabel(sourceSite, sourceCatalog)} Schedule`
      : target?.kind === 'edit'
        ? `Edit ${target.initialRow.name}`
        : target?.kind === 'run_saved'
          ? `Run ${target.automation.name}`
          : `Run Once — ${formatSourceLabel(sourceSite, sourceCatalog)}`;

  const sheetDescription =
    target?.kind === 'create'
      ? 'Review crawl scope and schedule timing before saving.'
      : target?.kind === 'edit'
        ? 'Review updated schedule settings before applying changes.'
        : target?.kind === 'run_saved'
          ? 'Freeze a dispatch plan from this saved schedule and launch immediately.'
          : 'Prepare a one-off dispatch plan and launch a crawl run.';

  return (
    <Sheet
      open={open}
      onOpenChange={(nextOpen) => {
        if (!nextOpen && !isCommitting) {
          onClose();
        }
      }}
    >
      <SheetContent
        side="right"
        className="w-full max-w-xl overflow-y-auto"
      >
        <SheetHeader>
          <SheetTitle className="flex items-center gap-2">
            {isScheduleFlow ? (
              <CalendarClock className="h-4 w-4 text-brand" aria-hidden="true" />
            ) : (
              <Play className="h-4 w-4 text-brand" aria-hidden="true" />
            )}
            <span>{sheetTitle}</span>
          </SheetTitle>
          <SheetDescription>{sheetDescription}</SheetDescription>
        </SheetHeader>

        <div className="flex flex-col gap-4 py-2">
          {isEditDetailLoading && (
            <div className="flex items-center gap-2 rounded-md border border-border-subtle bg-surface-0 px-3 py-2 text-xs text-ink-secondary">
              <Loader2 className="h-3.5 w-3.5 animate-spin" aria-hidden="true" />
              <span>Loading schedule configuration…</span>
            </div>
          )}

          {validationError && (
            <div
              role="alert"
              className="flex items-start gap-2 rounded-md border border-status-warning/40 bg-status-warning/10 px-3 py-2 text-xs text-status-warning"
            >
              <AlertCircle className="mt-0.5 h-4 w-4 shrink-0" aria-hidden="true" />
              <span>{validationError}</span>
            </div>
          )}

          {activeErrorInfo && (
            <div
              role="alert"
              className="flex flex-col gap-2 rounded-md border border-status-danger/40 bg-status-danger/10 px-3 py-2 text-xs text-status-danger"
            >
              <div className="flex flex-wrap items-start justify-between gap-2">
                <div className="flex items-start gap-2">
                  <AlertCircle
                    className="mt-0.5 h-4 w-4 shrink-0"
                    aria-hidden="true"
                  />
                  <span>{activeErrorInfo.message}</span>
                </div>
                {editDetailError && (
                  <Button
                    size="sm"
                    variant="outline"
                    disabled={automationDetailQuery.isFetching}
                    onClick={() => void automationDetailQuery.refetch()}
                  >
                    Retry
                  </Button>
                )}
              </div>
              {activeErrorInfo.requestId && (
                <TechnicalDetails label="Technical Details">
                  <div className="font-mono text-[11px]">
                    Request ID: {activeErrorInfo.requestId}
                    {activeErrorInfo.code ? ` · Code: ${activeErrorInfo.code}` : ''}
                  </div>
                </TechnicalDetails>
              )}
            </div>
          )}

          {target?.kind === 'run_saved' ? (
            <div className="rounded-lg border border-border-subtle bg-surface-0/70 p-4 text-sm">
              <div className="flex items-center justify-between gap-2">
                <span className="font-semibold text-ink-primary">
                  {target.automation.name}
                </span>
                <Badge variant="outline">
                  {formatSourceLabel(
                    target.automation.source_site,
                    sourceCatalog,
                  )}
                </Badge>
              </div>
              <p className="mt-1 text-xs text-ink-secondary">
                Phase: {target.automation.crawl_phase} · Mode:{' '}
                {target.automation.crawl_mode} · Schedule:{' '}
                {target.automation.schedule.human_summary}
              </p>
            </div>
          ) : (
            <fieldset
              className="flex min-w-0 flex-col gap-4"
              disabled={isCommitting}
            >
              {isScheduleFlow && (
                <div className="grid gap-3">
                  <label className="grid gap-1.5 text-xs font-medium text-ink-secondary">
                    <span>Schedule Name</span>
                    <Input
                      value={name}
                      onChange={(e) => {
                        setName(e.target.value);
                        invalidatePreview();
                      }}
                      placeholder={`Daily ${formatSourceLabel(sourceSite, sourceCatalog)} Listings`}
                    />
                  </label>
                  <label className="grid gap-1.5 text-xs font-medium text-ink-secondary">
                    <span>Description (optional)</span>
                    <Input
                      value={description}
                      onChange={(e) => {
                        setDescription(e.target.value);
                        invalidatePreview();
                      }}
                      placeholder="Short note for operators"
                    />
                  </label>
                </div>
              )}

              {/* Phase & Crawl Mode */}
              <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                <label className="grid gap-1.5 text-xs font-medium text-ink-secondary">
                  <span>Crawl Phase</span>
                  <NativeSelect
                    aria-label="Crawl Phase"
                    value={phase}
                    onChange={(e) => {
                      setPhase(e.target.value as 'listing' | 'detail');
                      invalidatePreview();
                    }}
                  >
                    <option value="listing">Listing Discovery</option>
                    <option value="detail">Detail Enrichment</option>
                  </NativeSelect>
                </label>

                <label className="grid gap-1.5 text-xs font-medium text-ink-secondary">
                  <span>Browser Mode</span>
                  <NativeSelect
                    aria-label="Browser Mode"
                    value={crawlMode}
                    onChange={(e) => {
                      setCrawlMode(e.target.value as 'headless' | 'headed');
                      invalidatePreview();
                    }}
                  >
                    <option value="headless">Headless</option>
                    {sourceMeta.supportedCrawlModes.includes('headed') && (
                      <option value="headed">Headed</option>
                    )}
                  </NativeSelect>
                </label>
              </div>

              {!sourceMeta.supportedCrawlModes.includes('headed') && (
                <p className="text-[11px] text-ink-muted">
                  {formatSourceLabel(sourceSite, sourceCatalog)} uses polite headless crawling
                  and opens a visible verification browser automatically if
                  paused for manual verification.
                </p>
              )}

              {/* Scope */}
              <div className="grid gap-2 rounded-lg border border-border-subtle bg-surface-0/50 p-3">
                <div className="flex items-center justify-between gap-2">
                  <span className="text-xs font-semibold uppercase tracking-wider text-ink-muted">
                    Source Categories
                  </span>
                  {!sourceMeta.requiresSingleClassification && (
                    <div className="flex gap-1.5">
                      <Button
                        size="sm"
                        variant={scopeMode === 'all' ? 'primary' : 'secondary'}
                        onClick={() => {
                          setScopeMode('all');
                          setSelectedClassificationIds([]);
                          invalidatePreview();
                        }}
                      >
                        All Categories
                      </Button>
                      <Button
                        size="sm"
                        variant={
                          scopeMode === 'selected' ? 'primary' : 'secondary'
                        }
                        onClick={() => {
                          setScopeMode('selected');
                          invalidatePreview();
                        }}
                      >
                        Selected
                      </Button>
                    </div>
                  )}
                </div>

                {sourceMeta.requiresSingleClassification && (
                  <p className="text-xs text-ink-secondary">
                    OfferToday runs one active major category per plan.
                  </p>
                )}

                {(scopeMode === 'selected' ||
                  sourceMeta.requiresSingleClassification) && (
                  <div className="mt-1 max-h-40 space-y-1 overflow-y-auto pr-1">
                    {classificationsQuery.isLoading ? (
                      <div className="flex items-center gap-2 py-2 text-xs text-ink-secondary">
                        <Loader2 className="h-3.5 w-3.5 animate-spin" />
                        <span>Loading categories…</span>
                      </div>
                    ) : activeClassifications.length === 0 ? (
                      <p className="text-xs text-ink-muted">
                        No active categories returned for{' '}
                        {formatSourceLabel(sourceSite, sourceCatalog)}.
                      </p>
                    ) : (
                      activeClassifications.map((cls) => {
                        const checked = selectedClassificationIds.includes(
                          cls.id,
                        );
                        return (
                          <label
                            key={cls.id}
                            className="flex cursor-pointer items-center gap-2 rounded px-2 py-1 text-xs text-ink-primary hover:bg-surface-2"
                          >
                            <input
                              type={
                                sourceMeta.requiresSingleClassification
                                  ? 'radio'
                                  : 'checkbox'
                              }
                              name="collection-classification"
                              checked={checked}
                              onChange={() => toggleClassification(cls.id)}
                              className="accent-brand"
                            />
                            <span className="truncate">{cls.label}</span>
                          </label>
                        );
                      })
                    )}
                  </div>
                )}
              </div>

              {/* Execution Settings */}
              {phase === 'listing' ? (
                <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                  <label className="grid gap-1.5 text-xs font-medium text-ink-secondary">
                    <span>Page Depth per Category</span>
                    <Input
                      type="number"
                      min={1}
                      value={pageDepth}
                      onChange={(e) => {
                        setPageDepth(e.target.value);
                        invalidatePreview();
                      }}
                    />
                  </label>
                  <label className="grid gap-1.5 text-xs font-medium text-ink-secondary">
                    <span>Run Page Cap</span>
                    <Input
                      type="number"
                      min={1}
                      max={MAX_RUN_CAP}
                      value={runPageCap}
                      onChange={(e) => {
                        setRunPageCap(e.target.value);
                        invalidatePreview();
                      }}
                    />
                  </label>
                </div>
              ) : (
                <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                  <label className="grid gap-1.5 text-xs font-medium text-ink-secondary">
                    <span>Backlog Scope</span>
                    <NativeSelect
                      aria-label="Backlog Scope"
                      value={
                        scopeMode === 'selected' ? 'crawl_scope' : backlogKind
                      }
                      onChange={(e) => {
                        setBacklogKind(
                          e.target.value as 'source_backlog' | 'crawl_scope',
                        );
                        invalidatePreview();
                      }}
                    >
                      {scopeMode === 'all' && (
                        <option value="source_backlog">
                          Entire Source Backlog
                        </option>
                      )}
                      <option value="crawl_scope">Selected Category Scope</option>
                    </NativeSelect>
                  </label>
                  <label className="grid gap-1.5 text-xs font-medium text-ink-secondary">
                    <span>Detail Limit</span>
                    <NativeSelect
                      aria-label="Detail Limit"
                      value={limitKind}
                      onChange={(e) => {
                        setLimitKind(
                          e.target.value as 'stop_after' | 'entire_snapshot',
                        );
                        invalidatePreview();
                      }}
                    >
                      <option value="stop_after">Stop After Cap</option>
                      <option value="entire_snapshot">Entire Snapshot</option>
                    </NativeSelect>
                  </label>
                  {limitKind === 'stop_after' && (
                    <label className="grid gap-1.5 text-xs font-medium text-ink-secondary sm:col-span-2">
                      <span>Detail Run Cap</span>
                      <Input
                        type="number"
                        min={1}
                        max={MAX_RUN_CAP}
                        value={detailRunCap}
                        onChange={(e) => {
                          setDetailRunCap(e.target.value);
                          invalidatePreview();
                        }}
                      />
                    </label>
                  )}
                </div>
              )}

              {/* Cron & Timezone (Schedule only) */}
              {isScheduleFlow && (
                <div className="grid gap-3 rounded-lg border border-border-subtle bg-surface-0/50 p-3">
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <span className="text-xs font-semibold uppercase tracking-wider text-ink-muted">
                      Schedule Cadence
                    </span>
                    <div className="flex flex-wrap gap-1">
                      {CRON_PRESETS.map((preset) => (
                        <button
                          key={preset.value}
                          type="button"
                          onClick={() => {
                            setCronExpression(preset.value);
                            invalidatePreview();
                          }}
                          className="cursor-pointer rounded border border-border-subtle bg-surface-2 px-2 py-0.5 text-[11px] text-ink-secondary transition-colors hover:border-border-strong hover:text-ink-primary"
                        >
                          {preset.label}
                        </button>
                      ))}
                    </div>
                  </div>
                  <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                    <label className="grid gap-1.5 text-xs font-medium text-ink-secondary">
                      <span>Cron Expression</span>
                      <Input
                        value={cronExpression}
                        onChange={(e) => {
                          setCronExpression(e.target.value);
                          invalidatePreview();
                        }}
                        placeholder="0 4 * * *"
                      />
                    </label>
                    <label className="grid gap-1.5 text-xs font-medium text-ink-secondary">
                      <span>Timezone</span>
                      <Input
                        value={timezone}
                        onChange={(e) => {
                          setTimezone(e.target.value);
                          invalidatePreview();
                        }}
                        placeholder="Asia/Hong_Kong"
                      />
                    </label>
                  </div>
                  {target?.kind === 'create' && (
                    <label className="grid gap-1.5 text-xs font-medium text-ink-secondary">
                      <span>Initial State</span>
                      <NativeSelect
                        aria-label="Initial State"
                        value={initialState}
                        onChange={(e) => {
                          invalidatePreview();
                          setInitialState(
                            e.target.value as 'paused' | 'active',
                          );
                        }}
                      >
                        <option value="paused">Paused (review first)</option>
                        <option value="active">Active immediately</option>
                      </NativeSelect>
                    </label>
                  )}
                </div>
              )}
            </fieldset>
          )}

          {/* Review Result Card (Schedule Flow) */}
          {reviewResult && (
            <div className="rounded-lg border border-brand/30 bg-brand/5 p-3.5 text-xs">
              <div className="flex items-center justify-between gap-2">
                <span className="flex items-center gap-1.5 font-semibold text-ink-primary">
                  <CheckCircle2
                    className="h-4 w-4 text-status-success"
                    aria-hidden="true"
                  />
                  Schedule Review Ready
                </span>
                <Badge
                  variant={getStatusBadgeVariant(reviewResult.readiness.status)}
                >
                  {reviewResult.readiness.status}
                </Badge>
              </div>
              {dispatchPlanMutation.isError ? (
                <p role="alert" className="mt-2 text-status-warning">
                  Check Crawl Runs before preparing another plan.
                </p>
              ) : expired && dispatchPlanMutation.isIdle ? (
                <p role="alert" className="mt-2 text-status-warning">
                  This plan expired. Prepare a new plan to dispatch.
                </p>
              ) : null}
              <dl className="mt-2 grid grid-cols-2 gap-2 text-ink-secondary">
                <div>
                  <dt className="text-ink-muted">Cadence</dt>
                  <dd className="text-ink-primary">
                    {reviewResult.schedule_summary.human_summary}
                  </dd>
                </div>
                <div>
                  <dt className="text-ink-muted">Next Run</dt>
                  <dd className="text-ink-primary">
                    {formatDateTime(reviewResult.schedule_summary.next_run_at)}
                  </dd>
                </div>
                <div>
                  <dt className="text-ink-muted">Query Targets</dt>
                  <dd className="text-ink-primary">
                    {reviewResult.resolved_scope.query_target_count}
                  </dd>
                </div>
                {reviewResult.listing_workload && (
                  <div>
                    <dt className="text-ink-muted">Estimated Max Pages</dt>
                    <dd className="text-ink-primary">
                      {reviewResult.listing_workload.estimated_max_pages}
                      <span className="ml-1 text-ink-muted">
                        (limit {Math.min(
                          reviewResult.listing_workload.run_page_cap,
                          reviewResult.listing_workload.system_run_page_cap,
                        )})
                      </span>
                    </dd>
                  </div>
                )}
              </dl>
              {(reviewResult.readiness.blocking_errors?.length ?? 0) > 0 && (
                <ul className="mt-2 list-disc space-y-1 pl-4 text-status-danger">
                  {reviewResult.readiness.blocking_errors?.map((err, idx) => (
                    <li key={`${err.code}-${idx}`}>{err.message}</li>
                  ))}
                </ul>
              )}
              <TechnicalDetails label="Technical Details" className="mt-2.5">
                <div className="font-mono text-[11px] break-all">
                  Review Fingerprint: {reviewResult.input_fingerprint}
                </div>
              </TechnicalDetails>
            </div>
          )}

          {/* Prepared Dispatch Plan Card (Run Once / Run Saved Flow) */}
          {preparedPlan && (
            <div className="rounded-lg border border-brand/30 bg-brand/5 p-3.5 text-xs">
              <div className="flex items-center justify-between gap-2">
                <span className="flex items-center gap-1.5 font-semibold text-ink-primary">
                  <CheckCircle2
                    className="h-4 w-4 text-status-success"
                    aria-hidden="true"
                  />
                  Dispatch Plan Prepared
                </span>
                <Badge
                  variant={getStatusBadgeVariant(
                    preparedPlan.plan.readiness.status,
                  )}
                >
                  {preparedPlan.plan.readiness.status}
                </Badge>
              </div>
              {dispatchPlanMutation.isError ? (
                <p role="alert" className="mt-2 text-status-warning">
                  Check Crawl Runs before preparing another plan.
                </p>
              ) : expired && dispatchPlanMutation.isIdle ? (
                <p role="alert" className="mt-2 text-status-warning">
                  This plan expired. Prepare a new plan to dispatch.
                </p>
              ) : null}
              <dl className="mt-2 grid grid-cols-2 gap-2 text-ink-secondary">
                <div>
                  <dt className="text-ink-muted">Query Targets</dt>
                  <dd className="text-ink-primary">
                    {preparedPlan.plan.content.resolved_scope.query_target_count}
                  </dd>
                </div>
                <div>
                  <dt className="text-ink-muted">Detail Targets</dt>
                  <dd className="text-ink-primary">
                    {preparedPlan.plan.detail_target_count}
                  </dd>
                </div>
                <div>
                  <dt className="text-ink-muted">Expires</dt>
                  <dd className="text-ink-primary">
                    {formatDateTime(preparedPlan.plan.expires_at)}
                  </dd>
                </div>
                <div>
                  <dt className="text-ink-muted">Phase</dt>
                  <dd className="text-ink-primary">
                    {preparedPlan.plan.content.crawl_phase}
                  </dd>
                </div>
              </dl>
              {(preparedPlan.plan.readiness.blocking_errors?.length ?? 0) > 0 && (
                <ul className="mt-2 list-disc space-y-1 pl-4 text-status-danger">
                  {preparedPlan.plan.readiness.blocking_errors?.map(
                    (err, idx) => (
                      <li key={`${err.code}-${idx}`}>{err.message}</li>
                    ),
                  )}
                </ul>
              )}
              <TechnicalDetails label="Technical Details" className="mt-2.5">
                <div className="space-y-1 font-mono text-[11px] break-all">
                  <div>Plan ID: {preparedPlan.plan.plan_id}</div>
                  <div>Fingerprint: {preparedPlan.plan.plan_fingerprint}</div>
                  <div>Plan State: {preparedPlan.plan.state}</div>
                </div>
              </TechnicalDetails>
            </div>
          )}
        </div>

        <SheetFooter>
          <Button variant="secondary" onClick={onClose} disabled={isSubmitting}>
            Cancel
          </Button>
          {isScheduleFlow ? (
            <>
              <Button
                variant="outline"
                onClick={handleReviewSchedule}
                disabled={
                  isSubmitting || isEditDetailLoading || Boolean(editDetailError)
                }
              >
                {reviewMutation.isPending ? (
                  <>
                    <Loader2 className="h-3.5 w-3.5 animate-spin" />
                    Reviewing…
                  </>
                ) : (
                  'Review Schedule'
                )}
              </Button>
              <Button
                variant="primary"
                onClick={handleSaveSchedule}
                disabled={
                  isSubmitting ||
                  isEditDetailLoading ||
                  Boolean(editDetailError) ||
                  !reviewResult ||
                  reviewResult.readiness.status === 'blocked'
                }
              >
                {createMutation.isPending || updateMutation.isPending
                  ? 'Saving…'
                  : target?.kind === 'edit'
                    ? 'Save Schedule'
                    : 'Create Schedule'}
              </Button>
            </>
          ) : (
            <>
              <Button
                variant="outline"
                onClick={handlePrepareOneOff}
                disabled={isSubmitting}
              >
                {preparePlanMutation.isPending ? (
                  <>
                    <Loader2 className="h-3.5 w-3.5 animate-spin" />
                    Preparing…
                  </>
                ) : (
                  'Prepare Plan'
                )}
              </Button>
              <Button
                variant="primary"
                onClick={handleDispatchPrepared}
                disabled={
                  isSubmitting ||
                  !preparedPlan ||
                  !dispatchPlanMutation.isIdle ||
                  expired ||
                  preparedPlan.plan.readiness.status === 'blocked'
                }
              >
                {dispatchPlanMutation.isPending ? 'Dispatching…' : 'Dispatch Run'}
              </Button>
            </>
          )}
        </SheetFooter>
      </SheetContent>
    </Sheet>
  );
}
