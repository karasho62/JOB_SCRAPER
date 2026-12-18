import * as React from 'react';
import {
  AlertCircle,
  AlertTriangle,
  CheckCircle2,
  Cpu,
  Gauge,
  Loader2,
  RefreshCw,
  RotateCcw,
  Save,
  Shield,
  ShieldCheck,
  Zap,
} from 'lucide-react';
import {
  Badge,
  Button,
  Input,
  Switch,
  TechnicalDetails,
} from '@/components/ui';
import {
  FALLBACK_SOURCE_CATALOG,
  groupSources,
  useSourceCatalog,
  type SourceCatalogEntry,
} from '@/lib/sourceCatalog';
import {
  DEFAULT_ALLOWED_PROXY_MODES,
  DEFAULT_GLOBAL_BROWSER_WORKER_BUDGET,
  DEFAULT_PACING_VALUES,
  HIGH_CONCURRENCY_WARNING_THRESHOLD,
  MAX_GLOBAL_BROWSER_WORKER_BUDGET,
  MAX_WORKER_CONCURRENCY,
  MIN_GLOBAL_BROWSER_WORKER_BUDGET,
  extractErrorInfo,
  formatListingPacingPresetSummary,
  formatPacingPresetSummary,
  formatProxyModeLabel,
  getProxyModeBadgeVariant,
  isBrowserBackedSource,
  toSourceMetadata,
  type ProxySourcePolicy,
  type ScraperPacingSettingsUpdate,
} from './types';
import {
  useApplyAllBalancedPacingMutation,
  useApplyAllPolitePacingMutation,
  useApplySourceBalancedPacingMutation,
  useApplySourcePolitePacingMutation,
  useProxyPolicyQuery,
  useResetScraperPacingMutation,
  useScraperPacingQuery,
  useUpdateGlobalBrowserBudgetMutation,
  useUpdateScraperPacingMutation,
} from './useCollectionQueries';

interface PacingDraft {
  interval_min_seconds: string;
  interval_max_seconds: string;
  burst_size: string;
  burst_pause_seconds: string;
  listing_interval_min_seconds: string;
  listing_interval_max_seconds: string;
  listing_burst_size: string;
  listing_burst_pause_seconds: string;
  listing_concurrency: string;
  detail_concurrency: string;
  lightweight_page_mode: boolean;
}

function toDraft(values: ScraperPacingSettingsUpdate): PacingDraft {
  return {
    interval_min_seconds: String(values.interval_min_seconds),
    interval_max_seconds: String(values.interval_max_seconds),
    burst_size: String(values.burst_size),
    burst_pause_seconds: String(values.burst_pause_seconds),
    listing_interval_min_seconds: String(
      values.listing_interval_min_seconds ??
        DEFAULT_PACING_VALUES.listing_interval_min_seconds,
    ),
    listing_interval_max_seconds: String(
      values.listing_interval_max_seconds ??
        DEFAULT_PACING_VALUES.listing_interval_max_seconds,
    ),
    listing_burst_size: String(
      values.listing_burst_size ?? DEFAULT_PACING_VALUES.listing_burst_size,
    ),
    listing_burst_pause_seconds: String(
      values.listing_burst_pause_seconds ??
        DEFAULT_PACING_VALUES.listing_burst_pause_seconds,
    ),
    listing_concurrency: String(
      values.listing_concurrency ?? DEFAULT_PACING_VALUES.listing_concurrency,
    ),
    detail_concurrency: String(
      values.detail_concurrency ?? DEFAULT_PACING_VALUES.detail_concurrency,
    ),
    lightweight_page_mode: Boolean(
      values.lightweight_page_mode ??
        DEFAULT_PACING_VALUES.lightweight_page_mode,
    ),
  };
}

function buildInitialDrafts(
  sources: readonly SourceCatalogEntry[] = FALLBACK_SOURCE_CATALOG.sources,
): Record<string, PacingDraft> {
  const drafts: Record<string, PacingDraft> = {};
  for (const source of sources) {
    drafts[source.key] = toDraft(DEFAULT_PACING_VALUES);
  }
  return drafts;
}

export function PacingProxyPanel() {
  const sourceCatalog = useSourceCatalog();
  const pacingQuery = useScraperPacingQuery();
  const proxyPolicyQuery = useProxyPolicyQuery();
  const updatePacingMutation = useUpdateScraperPacingMutation();
  const resetPacingMutation = useResetScraperPacingMutation();
  const updateBrowserBudgetMutation = useUpdateGlobalBrowserBudgetMutation();
  const applyAllPoliteMutation = useApplyAllPolitePacingMutation();
  const applySourcePoliteMutation = useApplySourcePolitePacingMutation();
  const applyAllBalancedMutation = useApplyAllBalancedPacingMutation();
  const applySourceBalancedMutation = useApplySourceBalancedPacingMutation();

  const [activeGroup, setActiveGroup] = React.useState<string>('boards');
  const [sourceSearch, setSourceSearch] = React.useState<string>('');
  // Keep only edited fields locally. Refetches can still refresh untouched settings.
  const [edits, setEdits] = React.useState<Record<string, Partial<PacingDraft>>>({});
  const [budgetOverride, setBrowserBudgetDraft] = React.useState<string | null>(null);
  const browserBudgetDraft =
    budgetOverride ??
    String(pacingQuery.data?.global_browser_worker_budget ?? DEFAULT_GLOBAL_BROWSER_WORKER_BUDGET);
  const drafts = React.useMemo(() => {
    const next = buildInitialDrafts(sourceCatalog.sources);
    for (const item of pacingQuery.data?.items ?? []) {
      next[item.source_site.trim().toLowerCase()] = toDraft(item);
    }
    for (const [key, fields] of Object.entries(edits)) {
      next[key] = { ...(next[key] ?? toDraft(DEFAULT_PACING_VALUES)), ...fields };
    }
    return next;
  }, [sourceCatalog.sources, pacingQuery.data, edits]);

  const [budgetFeedback, setBudgetFeedback] = React.useState<{
    kind: 'success' | 'error';
    text: string;
  } | null>(null);
  const [sectionFeedback, setSectionFeedback] = React.useState<{
    kind: 'success' | 'error';
    text: string;
  } | null>(null);
  const [sourceFeedback, setSourceFeedback] = React.useState<
    Record<string, { kind: 'success' | 'error'; text: string }>
  >({});
  const [busySources, setBusySources] = React.useState<
    Record<string, 'save' | 'reset' | 'polite' | 'balanced'>
  >({});
  const busySourcesRef = React.useRef<Set<string>>(new Set());
  const budgetLockRef = React.useRef(false);
  const globalPresetLockRef = React.useRef(false);

  const beginSourceAction = (
    sourceSite: string,
    kind: 'save' | 'reset' | 'polite' | 'balanced',
  ): boolean => {
    if (busySourcesRef.current.has(sourceSite)) return false;
    busySourcesRef.current.add(sourceSite);
    setBusySources((prev) => ({ ...prev, [sourceSite]: kind }));
    return true;
  };

  const endSourceAction = (sourceSite: string) => {
    busySourcesRef.current.delete(sourceSite);
    setBusySources((prev) => {
      if (!(sourceSite in prev)) return prev;
      const next = { ...prev };
      delete next[sourceSite];
      return next;
    });
  };

  // Each mutation captures the edits present at submission. A later edit on
  // another card (or in a request still in flight) belongs to the next save.
  const clearSubmittedEdits = (
    sources: string[],
    snapshot: Record<string, Partial<PacingDraft>> = edits,
  ) => {
    setEdits((current) => {
      const next = { ...current };
      for (const key of sources) {
        const remaining = { ...current[key] };
        for (const field of Object.keys(snapshot[key] ?? {}) as (keyof PacingDraft)[]) {
          if (remaining[field] === snapshot[key][field]) delete remaining[field];
        }
        if (Object.keys(remaining).length) next[key] = remaining;
        else delete next[key];
      }
      return next;
    });
  };

  const updateField = <Field extends keyof PacingDraft>(
    sourceSite: string,
    field: Field,
    value: PacingDraft[Field],
  ) => {
    setEdits((prev) => ({
      ...prev,
      [sourceSite]: { ...prev[sourceSite], [field]: value },
    }));
    setSourceFeedback((prev) => {
      if (!prev[sourceSite]) return prev;
      const copy = { ...prev };
      delete copy[sourceSite];
      return copy;
    });
  };

  const handleSaveBrowserBudget = async () => {
    if (budgetLockRef.current || updateBrowserBudgetMutation.isPending) return;
    setBudgetFeedback(null);
    const trimmed = browserBudgetDraft.trim();
    const parsed = Number(trimmed);
    if (
      !trimmed ||
      !Number.isSafeInteger(parsed) ||
      parsed < MIN_GLOBAL_BROWSER_WORKER_BUDGET ||
      parsed > MAX_GLOBAL_BROWSER_WORKER_BUDGET
    ) {
      setBudgetFeedback({
        kind: 'error',
        text: `Global Browser Worker Budget must be a whole number between ${MIN_GLOBAL_BROWSER_WORKER_BUDGET} and ${MAX_GLOBAL_BROWSER_WORKER_BUDGET}.`,
      });
      return;
    }

    budgetLockRef.current = true;
    try {
      const saved = await updateBrowserBudgetMutation.mutateAsync({
        global_browser_worker_budget: parsed,
      });
      setBrowserBudgetDraft((current) => current === budgetOverride ? null : current);
      setBudgetFeedback({
        kind: 'success',
        text: `Global Browser Worker Budget saved (${saved.global_browser_worker_budget} max concurrent browser workers).`,
      });
    } catch (error) {
      setBudgetFeedback({
        kind: 'error',
        text: extractErrorInfo(error).message,
      });
    } finally {
      budgetLockRef.current = false;
    }
  };

  const handleSavePacing = async (sourceSite: string) => {
    const draft = drafts[sourceSite] ?? toDraft(DEFAULT_PACING_VALUES);
    const minStr = draft.interval_min_seconds.trim();
    const maxStr = draft.interval_max_seconds.trim();
    const burstSizeStr = draft.burst_size.trim();
    const burstPauseStr = draft.burst_pause_seconds.trim();
    const listingMinStr = draft.listing_interval_min_seconds.trim();
    const listingMaxStr = draft.listing_interval_max_seconds.trim();
    const listingBurstSizeStr = draft.listing_burst_size.trim();
    const listingBurstPauseStr = draft.listing_burst_pause_seconds.trim();
    const listingConcurrencyStr = draft.listing_concurrency.trim();
    const detailConcurrencyStr = draft.detail_concurrency.trim();

    if (
      !minStr ||
      !maxStr ||
      !burstSizeStr ||
      !burstPauseStr ||
      !listingMinStr ||
      !listingMaxStr ||
      !listingBurstSizeStr ||
      !listingBurstPauseStr ||
      !listingConcurrencyStr ||
      !detailConcurrencyStr
    ) {
      setSourceFeedback((prev) => ({
        ...prev,
        [sourceSite]: {
          kind: 'error',
          text: 'All pacing fields are required.',
        },
      }));
      return;
    }

    const minInterval = Number(minStr);
    const maxInterval = Number(maxStr);
    const burstSize = Number(burstSizeStr);
    const burstPause = Number(burstPauseStr);
    const listingMinInterval = Number(listingMinStr);
    const listingMaxInterval = Number(listingMaxStr);
    const listingBurstSize = Number(listingBurstSizeStr);
    const listingBurstPause = Number(listingBurstPauseStr);
    const listingConcurrency = Number(listingConcurrencyStr);
    const detailConcurrency = Number(detailConcurrencyStr);

    if (
      !Number.isFinite(minInterval) ||
      minInterval < 0.1 ||
      minInterval > 60 ||
      !Number.isFinite(maxInterval) ||
      maxInterval < 0.1 ||
      maxInterval > 60
    ) {
      setSourceFeedback((prev) => ({
        ...prev,
        [sourceSite]: {
          kind: 'error',
          text: 'Min and max interval must be between 0.1 and 60 seconds.',
        },
      }));
      return;
    }
    if (maxInterval < minInterval) {
      setSourceFeedback((prev) => ({
        ...prev,
        [sourceSite]: {
          kind: 'error',
          text: 'Max interval must be greater than or equal to min interval.',
        },
      }));
      return;
    }
    if (
      !Number.isSafeInteger(burstSize) ||
      burstSize < 1 ||
      burstSize > 1000
    ) {
      setSourceFeedback((prev) => ({
        ...prev,
        [sourceSite]: {
          kind: 'error',
          text: 'Burst size must be a whole number between 1 and 1000.',
        },
      }));
      return;
    }
    if (
      !Number.isFinite(burstPause) ||
      burstPause < 0 ||
      burstPause > 3600
    ) {
      setSourceFeedback((prev) => ({
        ...prev,
        [sourceSite]: {
          kind: 'error',
          text: 'Burst pause must be between 0 and 3600 seconds.',
        },
      }));
      return;
    }
    if (
      !Number.isFinite(listingMinInterval) ||
      listingMinInterval < 0.1 ||
      listingMinInterval > 120 ||
      !Number.isFinite(listingMaxInterval) ||
      listingMaxInterval < 0.1 ||
      listingMaxInterval > 120
    ) {
      setSourceFeedback((prev) => ({
        ...prev,
        [sourceSite]: {
          kind: 'error',
          text: 'Listing min and max interval must be between 0.1 and 120 seconds.',
        },
      }));
      return;
    }
    if (listingMaxInterval < listingMinInterval) {
      setSourceFeedback((prev) => ({
        ...prev,
        [sourceSite]: {
          kind: 'error',
          text: 'Listing max interval must be greater than or equal to listing min interval.',
        },
      }));
      return;
    }
    if (
      !Number.isSafeInteger(listingBurstSize) ||
      listingBurstSize < 1 ||
      listingBurstSize > 1000
    ) {
      setSourceFeedback((prev) => ({
        ...prev,
        [sourceSite]: {
          kind: 'error',
          text: 'Listing burst size must be a whole number between 1 and 1000.',
        },
      }));
      return;
    }
    if (
      !Number.isFinite(listingBurstPause) ||
      listingBurstPause < 0 ||
      listingBurstPause > 3600
    ) {
      setSourceFeedback((prev) => ({
        ...prev,
        [sourceSite]: {
          kind: 'error',
          text: 'Listing burst pause must be between 0 and 3600 seconds.',
        },
      }));
      return;
    }
    if (
      !Number.isSafeInteger(listingConcurrency) ||
      listingConcurrency < 1 ||
      listingConcurrency > MAX_WORKER_CONCURRENCY
    ) {
      setSourceFeedback((prev) => ({
        ...prev,
        [sourceSite]: {
          kind: 'error',
          text: `Listing concurrency must be a whole number between 1 and ${MAX_WORKER_CONCURRENCY}.`,
        },
      }));
      return;
    }
    if (
      !Number.isSafeInteger(detailConcurrency) ||
      detailConcurrency < 1 ||
      detailConcurrency > MAX_WORKER_CONCURRENCY
    ) {
      setSourceFeedback((prev) => ({
        ...prev,
        [sourceSite]: {
          kind: 'error',
          text: `Detail concurrency must be a whole number between 1 and ${MAX_WORKER_CONCURRENCY}.`,
        },
      }));
      return;
    }

    if (!beginSourceAction(sourceSite, 'save')) return;
    const submittedEdits = { [sourceSite]: edits[sourceSite] };
    try {
      await updatePacingMutation.mutateAsync({
        sourceSite,
        payload: {
          interval_min_seconds: minInterval,
          interval_max_seconds: maxInterval,
          burst_size: burstSize,
          burst_pause_seconds: burstPause,
          listing_interval_min_seconds: listingMinInterval,
          listing_interval_max_seconds: listingMaxInterval,
          listing_burst_size: listingBurstSize,
          listing_burst_pause_seconds: listingBurstPause,
          listing_concurrency: listingConcurrency,
          detail_concurrency: detailConcurrency,
          lightweight_page_mode: isBrowserBackedSource(sourceSite, sourceCatalog)
            ? draft.lightweight_page_mode
            : false,
        },
      });
      clearSubmittedEdits([sourceSite], submittedEdits);
      setSourceFeedback((prev) => ({
        ...prev,
        [sourceSite]: { kind: 'success', text: 'Pacing saved.' },
      }));
    } catch (error) {
      setSourceFeedback((prev) => ({
        ...prev,
        [sourceSite]: { kind: 'error', text: extractErrorInfo(error).message },
      }));
    } finally {
      endSourceAction(sourceSite);
    }
  };

  const handleResetPacing = async (sourceSite: string) => {
    if (!beginSourceAction(sourceSite, 'reset')) return;
    const submittedEdits = { [sourceSite]: edits[sourceSite] };
    setSectionFeedback(null);
    try {
      await resetPacingMutation.mutateAsync(sourceSite);
      clearSubmittedEdits([sourceSite], submittedEdits);
      setSourceFeedback((prev) => ({
        ...prev,
        [sourceSite]: { kind: 'success', text: 'Reset to defaults.' },
      }));
    } catch (error) {
      setSourceFeedback((prev) => ({
        ...prev,
        [sourceSite]: { kind: 'error', text: extractErrorInfo(error).message },
      }));
    } finally {
      endSourceAction(sourceSite);
    }
  };

  const handleApplyAllPolitePreset = async () => {
    if (
      globalPresetLockRef.current ||
      applyAllPoliteMutation.isPending ||
      applyAllBalancedMutation.isPending
    ) {
      return;
    }
    globalPresetLockRef.current = true;
    const submittedEdits = { ...edits };
    setSectionFeedback(null);
    setSourceFeedback({});
    try {
      const result = await applyAllPoliteMutation.mutateAsync();
      clearSubmittedEdits(
        result.items.map((item) => item.source_site.trim().toLowerCase()),
        submittedEdits,
      );
      setSectionFeedback({
        kind: 'success',
        text: 'Polite anti-rate-limit preset applied.',
      });
    } catch (error) {
      setSectionFeedback({
        kind: 'error',
        text: extractErrorInfo(error).message,
      });
    } finally {
      globalPresetLockRef.current = false;
    }
  };

  const handleApplySourcePolitePreset = async (sourceSite: string) => {
    if (!beginSourceAction(sourceSite, 'polite')) return;
    const submittedEdits = { [sourceSite]: edits[sourceSite] };
    setSectionFeedback(null);
    try {
      await applySourcePoliteMutation.mutateAsync(sourceSite);
      clearSubmittedEdits([sourceSite], submittedEdits);
      setSourceFeedback((prev) => ({
        ...prev,
        [sourceSite]: {
          kind: 'success',
          text: 'Polite anti-rate-limit preset applied.',
        },
      }));
    } catch (error) {
      setSourceFeedback((prev) => ({
        ...prev,
        [sourceSite]: { kind: 'error', text: extractErrorInfo(error).message },
      }));
    } finally {
      endSourceAction(sourceSite);
    }
  };

  const handleApplyAllBalancedPreset = async () => {
    if (
      globalPresetLockRef.current ||
      applyAllBalancedMutation.isPending ||
      applyAllPoliteMutation.isPending
    ) {
      return;
    }
    globalPresetLockRef.current = true;
    const submittedEdits = { ...edits };
    setSectionFeedback(null);
    setSourceFeedback({});
    try {
      const result = await applyAllBalancedMutation.mutateAsync();
      clearSubmittedEdits(
        result.items.map((item) => item.source_site.trim().toLowerCase()),
        submittedEdits,
      );
      setSectionFeedback({
        kind: 'success',
        text: 'Balanced throughput preset applied.',
      });
    } catch (error) {
      setSectionFeedback({
        kind: 'error',
        text: extractErrorInfo(error).message,
      });
    } finally {
      globalPresetLockRef.current = false;
    }
  };

  const handleApplySourceBalancedPreset = async (sourceSite: string) => {
    if (!beginSourceAction(sourceSite, 'balanced')) return;
    const submittedEdits = { [sourceSite]: edits[sourceSite] };
    setSectionFeedback(null);
    try {
      await applySourceBalancedMutation.mutateAsync(sourceSite);
      clearSubmittedEdits([sourceSite], submittedEdits);
      setSourceFeedback((prev) => ({
        ...prev,
        [sourceSite]: {
          kind: 'success',
          text: 'Balanced throughput preset applied.',
        },
      }));
    } catch (error) {
      setSourceFeedback((prev) => ({
        ...prev,
        [sourceSite]: { kind: 'error', text: extractErrorInfo(error).message },
      }));
    } finally {
      endSourceAction(sourceSite);
    }
  };

  const groupedCatalogSources = React.useMemo(
    () => groupSources(sourceCatalog.sources, sourceCatalog),
    [sourceCatalog],
  );

  const visibleCatalogSources = React.useMemo(() => {
    const query = sourceSearch.trim().toLowerCase();
    const base =
      query || activeGroup === 'all'
        ? sourceCatalog.sources
        : (groupedCatalogSources.find((group) => group.key === activeGroup)
            ?.items ?? sourceCatalog.sources);
    if (!query) return base;
    return base.filter(
      (entry) =>
        entry.label.toLowerCase().includes(query) ||
        entry.key.toLowerCase().includes(query) ||
        entry.groupLabel.toLowerCase().includes(query),
    );
  }, [activeGroup, groupedCatalogSources, sourceCatalog.sources, sourceSearch]);

  const pacingError = pacingQuery.error
    ? extractErrorInfo(pacingQuery.error)
    : null;
  const proxyError = proxyPolicyQuery.error
    ? extractErrorInfo(proxyPolicyQuery.error)
    : null;

  const activeDetailTasks = pacingQuery.data?.active_detail_task_count ?? 0;
  const currentBrowserBudget =
    pacingQuery.data?.global_browser_worker_budget ??
    DEFAULT_GLOBAL_BROWSER_WORKER_BUDGET;
  const activeBrowserWorkers = pacingQuery.data?.active_browser_workers ?? 0;
  const queuedBrowserWorkers = pacingQuery.data?.queued_browser_workers ?? 0;
  const proxyPolicy = proxyPolicyQuery.data ?? null;

  return (
    <div className="flex flex-col gap-6">
      {/* Section 1: Per-Source Scraper Pacing */}
      <section aria-label="Scraper Pacing" className="flex flex-col gap-3">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex items-center gap-2">
            <Gauge className="h-4 w-4 text-brand" aria-hidden="true" />
            <h2 className="text-sm font-semibold text-ink-primary">
              Scraper Pacing
            </h2>
            {activeDetailTasks > 0 && (
              <Badge variant="default">
                {activeDetailTasks} active detail run
                {activeDetailTasks === 1 ? '' : 's'}
              </Badge>
            )}
          </div>
          <div className="flex flex-wrap items-center gap-2">
            <Button
              size="sm"
              variant="secondary"
              title={`Apply balanced throughput pacing and recommended Isolated Crawl Worker concurrency across all ${sourceCatalog.sources.length} active Sources`}
              onClick={() => void handleApplyAllBalancedPreset()}
              disabled={
                applyAllBalancedMutation.isPending ||
                applyAllPoliteMutation.isPending ||
                !pacingQuery.data
              }
            >
              {applyAllBalancedMutation.isPending ? (
                <Loader2
                  className="h-3.5 w-3.5 animate-spin"
                  aria-hidden="true"
                />
              ) : (
                <Zap className="h-3.5 w-3.5" aria-hidden="true" />
              )}
              {applyAllBalancedMutation.isPending
                ? 'Applying…'
                : 'Apply Balanced Preset (All Sources)'}
            </Button>
            <Button
              size="sm"
              variant="secondary"
              title={`Apply widened anti-rate-limit request intervals and burst pauses across all ${sourceCatalog.sources.length} active Sources`}
              onClick={() => void handleApplyAllPolitePreset()}
              disabled={
                applyAllPoliteMutation.isPending ||
                applyAllBalancedMutation.isPending ||
                !pacingQuery.data
              }
            >
              {applyAllPoliteMutation.isPending ? (
                <Loader2
                  className="h-3.5 w-3.5 animate-spin"
                  aria-hidden="true"
                />
              ) : (
                <ShieldCheck className="h-3.5 w-3.5" aria-hidden="true" />
              )}
              {applyAllPoliteMutation.isPending
                ? 'Applying…'
                : 'Apply Polite Preset (All Sources)'}
            </Button>
            <Button
              size="sm"
              variant="ghost"
              aria-label="Refresh pacing settings"
              onClick={() => void pacingQuery.refetch()}
              disabled={pacingQuery.isFetching}
            >
              <RefreshCw
                className={`h-3.5 w-3.5 ${pacingQuery.isFetching ? 'animate-spin' : ''}`}
                aria-hidden="true"
              />
            </Button>
          </div>
        </div>

        <p className="text-xs text-ink-secondary">
          Configure Listing Pacing (search/category pages), Detail Pacing (job
          detail pages), Lightweight Page Mode, and Isolated Crawl Workers (1–
          {MAX_WORKER_CONCURRENCY}, zero shared browser/cookie state)
          independently per Source. Balanced Preset tunes throughput concurrency
          per Source; Reset and Polite Preset restore concurrency to 1 and turn
          Lightweight Page Mode off.
          {activeDetailTasks > 0
            ? ' Saved pacing, concurrency, and Lightweight Page Mode updates apply to newly dispatched runs; active detail runs finish with their prepared settings.'
            : ''}
        </p>

        {/* Global Browser Worker Budget Card */}
        <div
          aria-label="Global Browser Worker Budget settings"
          className="flex flex-col gap-3 rounded-lg border border-border-subtle bg-surface-1 p-4"
        >
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div className="flex flex-wrap items-center gap-2">
              <Cpu className="h-4 w-4 text-brand" aria-hidden="true" />
              <h3 className="text-sm font-semibold text-ink-primary">
                Global Browser Worker Budget
              </h3>
              <Badge variant="default">
                Active: {activeBrowserWorkers} / {currentBrowserBudget}
              </Badge>
              <Badge
                variant={queuedBrowserWorkers > 0 ? 'warning' : 'secondary'}
              >
                Queued: {queuedBrowserWorkers}
              </Badge>
            </div>
            <div className="flex flex-wrap items-center gap-2">
              <label className="flex items-center gap-2 text-xs font-medium text-ink-secondary">
                <span>
                  Max Browser Workers ({MIN_GLOBAL_BROWSER_WORKER_BUDGET}–
                  {MAX_GLOBAL_BROWSER_WORKER_BUDGET})
                </span>
                <Input
                  type="number"
                  step={1}
                  min={MIN_GLOBAL_BROWSER_WORKER_BUDGET}
                  max={MAX_GLOBAL_BROWSER_WORKER_BUDGET}
                  aria-label="Global Browser Worker Budget"
                  value={browserBudgetDraft}
                  onChange={(e) => {
                    setBrowserBudgetDraft(e.target.value);
                    setBudgetFeedback(null);
                  }}
                  className="h-8 w-20 text-xs"
                />
              </label>
              <Button
                size="sm"
                variant="primary"
                aria-label="Save Global Browser Worker Budget"
                disabled={
                  updateBrowserBudgetMutation.isPending || !pacingQuery.data
                }
                onClick={() => void handleSaveBrowserBudget()}
              >
                {updateBrowserBudgetMutation.isPending ? (
                  <Loader2
                    className="h-3.5 w-3.5 animate-spin"
                    aria-hidden="true"
                  />
                ) : (
                  <Save className="h-3.5 w-3.5" aria-hidden="true" />
                )}
                {updateBrowserBudgetMutation.isPending
                  ? 'Saving…'
                  : 'Save Budget'}
              </Button>
            </div>
          </div>

          <p className="text-xs text-ink-secondary">
            Hard cross-Source ceiling on concurrent browser-backed Isolated
            Crawl Workers. Budget updates apply immediately to active and queued
            browser workers, while HTTP-only Sources bypass browser slots.
          </p>

          {budgetFeedback && (
            <div
              role={budgetFeedback.kind === 'error' ? 'alert' : 'status'}
              aria-live={budgetFeedback.kind === 'error' ? undefined : 'polite'}
              className={`flex items-center gap-1.5 text-xs ${
                budgetFeedback.kind === 'error'
                  ? 'text-status-danger'
                  : 'text-status-success'
              }`}
            >
              {budgetFeedback.kind === 'error' ? (
                <AlertCircle className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
              ) : (
                <CheckCircle2 className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
              )}
              <span>{budgetFeedback.text}</span>
            </div>
          )}
        </div>

        {sectionFeedback && (
          <div
            role={sectionFeedback.kind === 'error' ? 'alert' : 'status'}
            aria-live={sectionFeedback.kind === 'error' ? undefined : 'polite'}
            className={`flex items-center gap-2 rounded-md border px-3 py-2 text-xs ${
              sectionFeedback.kind === 'error'
                ? 'border-status-danger/40 bg-status-danger/10 text-status-danger'
                : 'border-status-success/35 bg-status-success/10 text-status-success'
            }`}
          >
            {sectionFeedback.kind === 'error' ? (
              <AlertCircle className="h-4 w-4 shrink-0" aria-hidden="true" />
            ) : (
              <CheckCircle2 className="h-4 w-4 shrink-0" aria-hidden="true" />
            )}
            <span>{sectionFeedback.text}</span>
          </div>
        )}

        {pacingError && (
          <div
            role="alert"
            className="flex flex-col gap-2 rounded-lg border border-status-danger/40 bg-status-danger/10 p-3 text-sm text-status-danger"
          >
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="flex min-w-0 flex-1 items-center gap-2">
                <AlertCircle className="h-4 w-4 shrink-0" aria-hidden="true" />
                <span className="min-w-0 break-words">
                  {pacingError.message}
                </span>
              </div>
              <Button
                size="sm"
                variant="outline"
                className="shrink-0"
                disabled={pacingQuery.isFetching}
                onClick={() => void pacingQuery.refetch()}
              >
                {pacingQuery.isFetching ? 'Retrying...' : 'Retry'}
              </Button>
            </div>
            {pacingError.requestId && (
              <TechnicalDetails label="Technical Details">
                <span className="block break-all font-mono text-[11px]">
                  Request ID: {pacingError.requestId}
                </span>
              </TechnicalDetails>
            )}
          </div>
        )}

        {/* Source Group Filter & Search Bar */}
        <div className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-border-subtle bg-surface-0/50 px-3 py-2">
          <div
            role="group"
            aria-label="Filter pacing sources by group"
            className="flex flex-wrap items-center gap-1.5"
          >
            <button
              type="button"
              aria-pressed={activeGroup === 'all'}
              onClick={() => setActiveGroup('all')}
              className={`inline-flex h-7 cursor-pointer items-center gap-1.5 rounded-full border px-2.5 text-xs font-medium transition-colors ${
                activeGroup === 'all'
                  ? 'border-brand/50 bg-brand/15 text-ink-primary'
                  : 'border-border-subtle bg-surface-1 text-ink-secondary hover:border-border-strong hover:text-ink-primary'
              }`}
            >
              <span>All</span>
              <span className="text-[11px] text-ink-muted">
                {sourceCatalog.sources.length}
              </span>
            </button>
            {groupedCatalogSources.map((group) => {
              const active = activeGroup === group.key;
              return (
                <button
                  key={group.key}
                  type="button"
                  aria-pressed={active}
                  onClick={() => setActiveGroup(group.key)}
                  className={`inline-flex h-7 cursor-pointer items-center gap-1.5 rounded-full border px-2.5 text-xs font-medium transition-colors ${
                    active
                      ? 'border-brand/50 bg-brand/15 text-ink-primary'
                      : 'border-border-subtle bg-surface-1 text-ink-secondary hover:border-border-strong hover:text-ink-primary'
                  }`}
                >
                  <span>{group.label}</span>
                  <span className="text-[11px] text-ink-muted">
                    {group.items.length}
                  </span>
                </button>
              );
            })}
          </div>
          <Input
            type="search"
            aria-label="Filter pacing sources"
            placeholder="Filter sources…"
            value={sourceSearch}
            onChange={(e) => setSourceSearch(e.target.value)}
            className="h-8 w-full max-w-xs text-xs"
          />
        </div>

        {pacingQuery.isLoading && !pacingQuery.data ? (
          <div className="flex items-center gap-2 rounded-lg border border-border-subtle bg-surface-1 p-5 text-sm text-ink-secondary">
            <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
            <span>Loading scraper pacing settings…</span>
          </div>
        ) : pacingQuery.isError && !pacingQuery.data ? null : visibleCatalogSources.length === 0 ? (
          <div className="rounded-lg border border-border-subtle bg-surface-1 p-5 text-sm text-ink-secondary">
            No Sources match “{sourceSearch}”.
          </div>
        ) : (
          <div className="grid grid-cols-1 gap-3 md:grid-cols-2 xl:grid-cols-3">
            {visibleCatalogSources.map((entry) => {
              const source = toSourceMetadata(entry);
              const draft = drafts[source.value] ?? toDraft(DEFAULT_PACING_VALUES);
              const feedback = sourceFeedback[source.value];
              const browserBacked = entry.isBrowserBacked;
              const politePreset = entry.politePacing;
              const politeSummary = formatPacingPresetSummary(politePreset);
              const politeListingSummary =
                formatListingPacingPresetSummary(politePreset);
              const balancedPreset = entry.balancedPacing;
              const balancedSummary = formatPacingPresetSummary(balancedPreset);
              const balancedListingSummary =
                formatListingPacingPresetSummary(balancedPreset);
              const busyKind = busySources[source.value];
              const isSaving = busyKind === 'save';
              const isResetting = busyKind === 'reset';
              const isApplyingPolite =
                applyAllPoliteMutation.isPending || busyKind === 'polite';
              const isApplyingBalanced =
                applyAllBalancedMutation.isPending || busyKind === 'balanced';
              const isCardBusy =
                isSaving ||
                isResetting ||
                isApplyingPolite ||
                isApplyingBalanced;
              const parsedListingWorkers = Number(draft.listing_concurrency);
              const parsedDetailWorkers = Number(draft.detail_concurrency);
              const maxDraftWorkers = Math.max(
                Number.isFinite(parsedListingWorkers) ? parsedListingWorkers : 1,
                Number.isFinite(parsedDetailWorkers) ? parsedDetailWorkers : 1,
              );
              const showHighConcurrencyWarning =
                maxDraftWorkers > HIGH_CONCURRENCY_WARNING_THRESHOLD;
              const estimatedRamMb = Math.round(maxDraftWorkers * 300);

              return (
                <div
                  key={source.value}
                  aria-label={`${source.label} pacing settings`}
                  className="flex flex-col gap-3 rounded-lg border border-border-subtle bg-surface-1 p-4"
                >
                  <div className="flex items-center justify-between gap-2">
                    <div className="flex flex-wrap items-center gap-1.5">
                      <span className="text-sm font-semibold text-ink-primary">
                        {source.label}
                      </span>
                      <Badge variant="secondary">{source.market}</Badge>
                      {source.isAgency && (
                        <Badge variant="outline">Agency</Badge>
                      )}
                    </div>
                  </div>

                  {/* Listing Pacing */}
                  <div className="flex flex-col gap-2 rounded-md border border-border-subtle/70 bg-surface-2/40 p-2.5">
                    <div className="flex items-center justify-between gap-2">
                      <span className="text-[11px] font-semibold uppercase tracking-wide text-ink-primary">
                        Listing Pacing
                      </span>
                      <span className="text-[10px] text-ink-muted">
                        Search / category pages
                      </span>
                    </div>
                    <div className="grid grid-cols-2 gap-2.5">
                      <label className="grid gap-1 text-[11px] font-medium text-ink-secondary">
                        <span>Min Interval (s)</span>
                        <Input
                          type="number"
                          step="0.1"
                          min={0.1}
                          max={120}
                          aria-label={`${source.label} Listing Min Interval`}
                          value={draft.listing_interval_min_seconds}
                          onChange={(e) =>
                            updateField(
                              source.value,
                              'listing_interval_min_seconds',
                              e.target.value,
                            )
                          }
                          className="h-8 text-xs"
                        />
                      </label>
                      <label className="grid gap-1 text-[11px] font-medium text-ink-secondary">
                        <span>Max Interval (s)</span>
                        <Input
                          type="number"
                          step="0.1"
                          min={0.1}
                          max={120}
                          aria-label={`${source.label} Listing Max Interval`}
                          value={draft.listing_interval_max_seconds}
                          onChange={(e) =>
                            updateField(
                              source.value,
                              'listing_interval_max_seconds',
                              e.target.value,
                            )
                          }
                          className="h-8 text-xs"
                        />
                      </label>
                      <label className="grid gap-1 text-[11px] font-medium text-ink-secondary">
                        <span>Burst Size</span>
                        <Input
                          type="number"
                          step={1}
                          min={1}
                          max={1000}
                          aria-label={`${source.label} Listing Burst Size`}
                          value={draft.listing_burst_size}
                          onChange={(e) =>
                            updateField(
                              source.value,
                              'listing_burst_size',
                              e.target.value,
                            )
                          }
                          className="h-8 text-xs"
                        />
                      </label>
                      <label className="grid gap-1 text-[11px] font-medium text-ink-secondary">
                        <span>Burst Pause (s)</span>
                        <Input
                          type="number"
                          step="1"
                          min={0}
                          max={3600}
                          aria-label={`${source.label} Listing Burst Pause`}
                          value={draft.listing_burst_pause_seconds}
                          onChange={(e) =>
                            updateField(
                              source.value,
                              'listing_burst_pause_seconds',
                              e.target.value,
                            )
                          }
                          className="h-8 text-xs"
                        />
                      </label>
                      <label className="col-span-2 grid gap-1 text-[11px] font-medium text-ink-secondary">
                        <div className="flex items-center justify-between gap-2">
                          <span>Concurrency (1–{MAX_WORKER_CONCURRENCY})</span>
                          <span className="text-[10px] font-normal text-ink-muted">
                            Multi-target only; single target runs sequentially
                          </span>
                        </div>
                        <Input
                          type="number"
                          step={1}
                          min={1}
                          max={MAX_WORKER_CONCURRENCY}
                          aria-label={`${source.label} Listing Concurrency`}
                          value={draft.listing_concurrency}
                          onChange={(e) =>
                            updateField(
                              source.value,
                              'listing_concurrency',
                              e.target.value,
                            )
                          }
                          className="h-8 text-xs"
                        />
                      </label>
                    </div>
                  </div>

                  {/* Detail Pacing */}
                  <div className="flex flex-col gap-2 rounded-md border border-border-subtle/70 bg-surface-2/40 p-2.5">
                    <div className="flex items-center justify-between gap-2">
                      <span className="text-[11px] font-semibold uppercase tracking-wide text-ink-primary">
                        Detail Pacing
                      </span>
                      <span className="text-[10px] text-ink-muted">
                        Job detail pages
                      </span>
                    </div>
                    <div className="grid grid-cols-2 gap-2.5">
                      <label className="grid gap-1 text-[11px] font-medium text-ink-secondary">
                        <span>Min Interval (s)</span>
                        <Input
                          type="number"
                          step="0.1"
                          min={0.1}
                          max={60}
                          aria-label={`${source.label} Min Interval`}
                          value={draft.interval_min_seconds}
                          onChange={(e) =>
                            updateField(
                              source.value,
                              'interval_min_seconds',
                              e.target.value,
                            )
                          }
                          className="h-8 text-xs"
                        />
                      </label>
                      <label className="grid gap-1 text-[11px] font-medium text-ink-secondary">
                        <span>Max Interval (s)</span>
                        <Input
                          type="number"
                          step="0.1"
                          min={0.1}
                          max={60}
                          aria-label={`${source.label} Max Interval`}
                          value={draft.interval_max_seconds}
                          onChange={(e) =>
                            updateField(
                              source.value,
                              'interval_max_seconds',
                              e.target.value,
                            )
                          }
                          className="h-8 text-xs"
                        />
                      </label>
                      <label className="grid gap-1 text-[11px] font-medium text-ink-secondary">
                        <span>Burst Size</span>
                        <Input
                          type="number"
                          step={1}
                          min={1}
                          max={1000}
                          aria-label={`${source.label} Burst Size`}
                          value={draft.burst_size}
                          onChange={(e) =>
                            updateField(
                              source.value,
                              'burst_size',
                              e.target.value,
                            )
                          }
                          className="h-8 text-xs"
                        />
                      </label>
                      <label className="grid gap-1 text-[11px] font-medium text-ink-secondary">
                        <span>Burst Pause (s)</span>
                        <Input
                          type="number"
                          step="1"
                          min={0}
                          max={3600}
                          aria-label={`${source.label} Burst Pause`}
                          value={draft.burst_pause_seconds}
                          onChange={(e) =>
                            updateField(
                              source.value,
                              'burst_pause_seconds',
                              e.target.value,
                            )
                          }
                          className="h-8 text-xs"
                        />
                      </label>
                      <label className="col-span-2 grid gap-1 text-[11px] font-medium text-ink-secondary">
                        <div className="flex items-center justify-between gap-2">
                          <span>Concurrency (1–{MAX_WORKER_CONCURRENCY})</span>
                          <span className="text-[10px] font-normal text-ink-muted">
                            Isolated workers · zero shared state
                          </span>
                        </div>
                        <Input
                          type="number"
                          step={1}
                          min={1}
                          max={MAX_WORKER_CONCURRENCY}
                          aria-label={`${source.label} Detail Concurrency`}
                          value={draft.detail_concurrency}
                          onChange={(e) =>
                            updateField(
                              source.value,
                              'detail_concurrency',
                              e.target.value,
                            )
                          }
                          className="h-8 text-xs"
                        />
                      </label>
                    </div>
                  </div>

                  {/* Lightweight Page Mode */}
                  {browserBacked ? (
                    <div className="flex flex-col gap-1.5 rounded-md border border-border-subtle/70 bg-surface-2/40 p-2.5">
                      <div className="flex items-center justify-between gap-2">
                        <span className="text-[11px] font-semibold uppercase tracking-wide text-ink-primary">
                          Lightweight Page Mode
                        </span>
                        <Switch
                          aria-label={`${source.label} Lightweight Page Mode`}
                          checked={draft.lightweight_page_mode}
                          onCheckedChange={(checked) =>
                            updateField(source.value, 'lightweight_page_mode', checked)
                          }
                        />
                      </div>
                      <p className="text-[11px] text-ink-muted">
                        Blocks image, media, and font subresources only in
                        headless fresh-profile mode; automatically bypassed in
                        headed and Reuse Open Browser recovery modes.
                      </p>
                    </div>
                  ) : (
                    <div className="flex items-center justify-between gap-2 rounded-md border border-border-subtle/60 bg-surface-2/25 px-2.5 py-2 text-[11px] text-ink-muted">
                      <span className="font-medium text-ink-secondary">
                        Lightweight Page Mode
                      </span>
                      <span>HTTP-only (N/A)</span>
                    </div>
                  )}

                  {showHighConcurrencyWarning && (
                    <div
                      aria-label={`${source.label} high concurrency warning`}
                      className="flex items-start gap-1.5 rounded-md border border-status-warning/35 bg-status-warning/10 px-2.5 py-2 text-[11px] text-status-warning"
                    >
                      <AlertTriangle
                        className="mt-0.5 h-3.5 w-3.5 shrink-0"
                        aria-hidden="true"
                      />
                      <span>
                        High concurrency ({maxDraftWorkers} isolated workers):
                        up to ~{estimatedRamMb} MB RAM for browser sources and
                        elevated direct-IP rate-limit risk without a residential
                        proxy. Non-blocking — you can still save.
                      </span>
                    </div>
                  )}

                  {feedback && (
                    <div
                      role={feedback.kind === 'error' ? 'alert' : 'status'}
                      aria-live={feedback.kind === 'error' ? undefined : 'polite'}
                      className={`flex items-center gap-1.5 text-xs ${
                        feedback.kind === 'error'
                          ? 'text-status-danger'
                          : 'text-status-success'
                      }`}
                    >
                      {feedback.kind === 'error' ? (
                        <AlertCircle className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
                      ) : (
                        <CheckCircle2 className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
                      )}
                      <span>{feedback.text}</span>
                    </div>
                  )}

                  <div className="flex flex-col gap-0.5 text-[11px] text-ink-muted">
                    <div>
                      Balanced listing:{' '}
                      <span className="font-mono">
                        {balancedListingSummary} ({balancedPreset.listing_concurrency}w)
                      </span>
                    </div>
                    <div>
                      Balanced detail:{' '}
                      <span className="font-mono">
                        {balancedSummary} ({balancedPreset.detail_concurrency}w)
                      </span>
                    </div>
                    <div>
                      Polite listing:{' '}
                      <span className="font-mono">{politeListingSummary}</span>
                    </div>
                    <div>
                      Polite detail:{' '}
                      <span className="font-mono">{politeSummary}</span>
                    </div>
                  </div>

                  <div className="mt-auto flex flex-wrap items-center justify-end gap-2 pt-1">
                    <Button
                      size="sm"
                      variant="secondary"
                      aria-label={`Balanced Preset for ${source.label}`}
                      title={`Apply balanced preset (Listing ${balancedListingSummary} · ${balancedPreset.listing_concurrency}w · Detail ${balancedSummary} · ${balancedPreset.detail_concurrency}w)`}
                      disabled={isCardBusy}
                      onClick={() =>
                        void handleApplySourceBalancedPreset(source.value)
                      }
                    >
                      <Zap className="h-3.5 w-3.5" aria-hidden="true" />
                      Balanced Preset
                    </Button>
                    <Button
                      size="sm"
                      variant="secondary"
                      aria-label={`Polite Preset for ${source.label}`}
                      title={`Apply polite preset (Listing ${politeListingSummary} · Detail ${politeSummary})`}
                      disabled={isCardBusy}
                      onClick={() =>
                        void handleApplySourcePolitePreset(source.value)
                      }
                    >
                      <ShieldCheck
                        className="h-3.5 w-3.5"
                        aria-hidden="true"
                      />
                      Polite Preset
                    </Button>
                    <Button
                      size="sm"
                      variant="ghost"
                      aria-label={`Reset ${source.label} pacing`}
                      disabled={isCardBusy}
                      onClick={() => void handleResetPacing(source.value)}
                    >
                      <RotateCcw className="h-3.5 w-3.5" aria-hidden="true" />
                      Reset
                    </Button>
                    <Button
                      size="sm"
                      variant="primary"
                      aria-label={`Save ${source.label} pacing`}
                      disabled={isCardBusy}
                      onClick={() => void handleSavePacing(source.value)}
                    >
                      <Save className="h-3.5 w-3.5" aria-hidden="true" />
                      {isSaving ? 'Saving…' : 'Save'}
                    </Button>
                  </div>
                </div>
              );
            })}
          </div>
        )}
      </section>

      {/* Section 2: Source-Aware Proxy Policy */}
      <section aria-label="Proxy Policy" className="flex flex-col gap-3">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex items-center gap-2">
            <Shield className="h-4 w-4 text-brand" aria-hidden="true" />
            <h2 className="text-sm font-semibold text-ink-primary">
              Source-Aware Proxy Policy
            </h2>
          </div>
          <Button
            size="sm"
            variant="ghost"
            aria-label="Refresh proxy policy"
            onClick={() => void proxyPolicyQuery.refetch()}
            disabled={proxyPolicyQuery.isFetching}
          >
            <RefreshCw
              className={`h-3.5 w-3.5 ${proxyPolicyQuery.isFetching ? 'animate-spin' : ''}`}
              aria-hidden="true"
            />
          </Button>
        </div>

        {proxyError && (
          <div
            role="alert"
            className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-status-danger/40 bg-status-danger/10 p-3 text-sm text-status-danger"
          >
            <div className="flex min-w-0 flex-1 items-center gap-2">
              <AlertCircle className="h-4 w-4 shrink-0" aria-hidden="true" />
              <span className="min-w-0 break-words">{proxyError.message}</span>
            </div>
            <Button
              size="sm"
              variant="outline"
              className="shrink-0"
              disabled={proxyPolicyQuery.isFetching}
              onClick={() => void proxyPolicyQuery.refetch()}
            >
              {proxyPolicyQuery.isFetching ? 'Retrying...' : 'Retry'}
            </Button>
          </div>
        )}

        {proxyPolicyQuery.isLoading && !proxyPolicy ? (
          <div className="flex items-center gap-2 rounded-lg border border-border-subtle bg-surface-1 p-5 text-sm text-ink-secondary">
            <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
            <span>Loading proxy policy…</span>
          </div>
        ) : proxyPolicy ? (
          <>
            <div className="flex flex-wrap items-center gap-2 text-xs text-ink-secondary">
              <Badge
                variant={
                  proxyPolicy.residential_gateway_configured
                    ? 'success'
                    : 'secondary'
                }
              >
                Residential Gateway:{' '}
                {proxyPolicy.residential_gateway_configured
                  ? 'Configured'
                  : 'Not Configured'}
              </Badge>
              {typeof proxyPolicy.sticky_ttl_minutes === 'number' && (
                <Badge variant="outline">
                  Sticky TTL: {proxyPolicy.sticky_ttl_minutes}m
                </Badge>
              )}
              {typeof proxyPolicy.quarantine_minutes_challenge === 'number' && (
                <Badge variant="outline">
                  Challenge Quarantine:{' '}
                  {proxyPolicy.quarantine_minutes_challenge}m
                </Badge>
              )}
              {typeof proxyPolicy.quarantine_minutes_network === 'number' && (
                <Badge variant="outline">
                  Network Quarantine: {proxyPolicy.quarantine_minutes_network}m
                </Badge>
              )}
            </div>

            <div className="grid grid-cols-1 gap-3 md:grid-cols-2 xl:grid-cols-3">
              {visibleCatalogSources.map((entry) => {
                const source = toSourceMetadata(entry);
                const rawPolicy: ProxySourcePolicy | undefined =
                  proxyPolicy.sources[source.value];
                const mode = rawPolicy?.mode ?? entry.defaultProxyMode ?? 'direct';
                const allowedModes =
                  rawPolicy?.allowed_modes && rawPolicy.allowed_modes.length > 0
                    ? rawPolicy.allowed_modes
                    : entry.allowedProxyModes.length > 0
                      ? entry.allowedProxyModes
                      : (DEFAULT_ALLOWED_PROXY_MODES[source.value] ?? ['direct']);
                const activeLeases = rawPolicy?.active_lease_count ?? 0;
                const quarantinedLeases =
                  rawPolicy?.quarantined_lease_count ?? 0;
                const configured = rawPolicy?.configured ?? false;

                return (
                  <div
                    key={source.value}
                    aria-label={`${source.label} proxy policy`}
                    className="flex flex-col gap-3 rounded-lg border border-border-subtle bg-surface-1 p-4"
                  >
                    <div className="flex items-start justify-between gap-2">
                      <div>
                        <div className="text-sm font-semibold text-ink-primary">
                          {source.label}
                        </div>
                        <div className="mt-0.5 font-mono text-[11px] text-ink-muted">
                          {mode}
                        </div>
                      </div>
                      <Badge variant={getProxyModeBadgeVariant(mode)}>
                        {formatProxyModeLabel(mode)}
                      </Badge>
                    </div>

                    <div className="flex flex-wrap items-center gap-1.5 text-[11px]">
                      <span className="text-ink-muted">Allowed:</span>
                      {allowedModes.map((allowed) => (
                        <Badge key={allowed} variant="secondary">
                          {allowed}
                        </Badge>
                      ))}
                    </div>

                    <div className="grid grid-cols-2 gap-2 rounded-md border border-border-subtle bg-surface-0/70 p-2.5 text-xs">
                      <div>
                        <div className="text-[11px] text-ink-muted">
                          Active Leases
                        </div>
                        <div className="mt-0.5 font-semibold text-ink-primary">
                          {activeLeases}
                        </div>
                      </div>
                      <div>
                        <div className="text-[11px] text-ink-muted">
                          Quarantined Leases
                        </div>
                        <div
                          className={`mt-0.5 font-semibold ${
                            quarantinedLeases > 0
                              ? 'text-status-warning'
                              : 'text-ink-primary'
                          }`}
                        >
                          {quarantinedLeases}
                        </div>
                      </div>
                    </div>

                    <div className="flex items-center justify-between gap-2 text-[11px] text-ink-muted">
                      <span>
                        {configured ? 'Proxy endpoint configured' : 'Direct / unconfigured'}
                      </span>
                      {rawPolicy?.endpoint && (
                        <span className="truncate font-mono text-ink-secondary">
                          {rawPolicy.endpoint}
                        </span>
                      )}
                    </div>
                  </div>
                );
              })}
            </div>
          </>
        ) : null}
      </section>
    </div>
  );
}
