import { getSafeHttpUrl } from '@/lib/externalUrl';
import * as React from 'react';
import {
  AlertCircle,
  AlertTriangle,
  CheckCircle2,
  Clock,
  ExternalLink,
  Globe,
  Loader2,
  Play,
  Power,
  RefreshCw,
  Settings2,
  ShieldAlert,
  Sparkles,
} from 'lucide-react';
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
  Switch,
} from '@/components/ui';
import { useQueryClient } from '@tanstack/react-query';
import {
  aiLeadsKeys,
  isActiveSocialCaptureRun,
  useCloseLinkedInSocialBrowserMutation,
  useLinkedInSocialBrowserStatusQuery,
  useOpenLinkedInSocialBrowserMutation,
  useSocialCaptureConfigQuery,
  useSocialCaptureRunsQuery,
  useTriggerLeadTriageMutation,
  useTriggerSocialCaptureRunMutation,
  useUpdateSocialCaptureConfigMutation,
} from './useAiLeads';
import {
  extractApiError,
  type LinkedInSocialBrowserStatus,
  type SocialCaptureConfig,
  type SocialCaptureConfigUpdate,
  type SocialCaptureRun,
} from './types';

function formatBrowserStatusBadge(
  status: LinkedInSocialBrowserStatus['status'] | undefined,
): { label: string; variant: 'success' | 'warning' | 'danger' | 'secondary' } {
  switch (status) {
    case 'logged_in_ready':
      return { label: 'Logged In & Ready', variant: 'success' };
    case 'logged_out':
      return { label: 'Login Required', variant: 'warning' };
    case 'checkpoint_required':
      return { label: 'Checkpoint Required', variant: 'danger' };
    case 'open_unverified':
      return { label: 'Open · Navigate to Feed', variant: 'warning' };
    default:
      return { label: 'Browser Closed', variant: 'secondary' };
  }
}

function formatRunStatusBadge(
  status: SocialCaptureRun['status'],
): { label: string; variant: 'success' | 'warning' | 'danger' | 'secondary' | 'default' } {
  switch (status) {
    case 'completed':
      return { label: 'Completed', variant: 'success' };
    case 'running':
      return { label: 'Running', variant: 'default' };
    case 'queued':
      return { label: 'Queued', variant: 'default' };
    case 'skipped_browser_unavailable':
      return { label: 'Skipped · Browser Closed', variant: 'warning' };
    case 'paused_auth_required':
      return { label: 'Paused · Auth Required', variant: 'danger' };
    case 'rate_limited':
      return { label: 'Stopped · Rate Limited', variant: 'danger' };
    default:
      return { label: 'Failed', variant: 'danger' };
  }
}

interface WatchlistSettingsDraft {
  provider: SocialCaptureConfig['provider'];
  queriesText: string;
  date_posted: SocialCaptureConfig['date_posted'];
  sort_by: SocialCaptureConfig['sort_by'];
  include_home_feed: boolean;
  home_feed_prefilter_mode: SocialCaptureConfig['home_feed_prefilter_mode'];
  max_queries_per_run: string;
  max_posts_per_query: string;
  max_home_feed_posts: string;
  max_new_posts_per_run: string;
  max_runs_per_day: string;
  scroll_delay_min_s: string;
  scroll_delay_max_s: string;
  query_delay_min_s: string;
  query_delay_max_s: string;
  schedule_enabled: boolean;
  cron_expression: string;
  timezone: string;
}

function configToDraft(config: SocialCaptureConfig): WatchlistSettingsDraft {
  return {
    provider: config.provider,
    queriesText: (config.queries ?? []).join('\n'),
    date_posted: config.date_posted,
    sort_by: config.sort_by,
    include_home_feed: config.include_home_feed,
    home_feed_prefilter_mode: config.home_feed_prefilter_mode,
    max_queries_per_run: String(config.max_queries_per_run),
    max_posts_per_query: String(config.max_posts_per_query),
    max_home_feed_posts: String(config.max_home_feed_posts),
    max_new_posts_per_run: String(config.max_new_posts_per_run),
    max_runs_per_day: String(config.max_runs_per_day),
    scroll_delay_min_s: String(config.scroll_delay_min_s),
    scroll_delay_max_s: String(config.scroll_delay_max_s),
    query_delay_min_s: String(config.query_delay_min_s),
    query_delay_max_s: String(config.query_delay_max_s),
    schedule_enabled: config.schedule_enabled,
    cron_expression: config.cron_expression ?? '0 10,18 * * 1-5',
    timezone: config.timezone || 'Asia/Hong_Kong',
  };
}

interface WatchlistSettingsSheetProps {
  config: SocialCaptureConfig | null;
  open: boolean;
  onOpenChange: (open: boolean) => void;
  isSaving: boolean;
  errorMessage: string | null;
  onSave: (patch: SocialCaptureConfigUpdate) => void;
}

function WatchlistSettingsSheet({
  config,
  open,
  onOpenChange,
  isSaving,
  errorMessage,
  onSave,
}: WatchlistSettingsSheetProps) {
  const [draft, setDraft] = React.useState<WatchlistSettingsDraft | null>(
    config ? configToDraft(config) : null,
  );
  const [localError, setLocalError] = React.useState<string | null>(null);
  const hydratedForOpenRef = React.useRef(false);

  React.useEffect(() => {
    if (!open) {
      hydratedForOpenRef.current = false;
      return;
    }
    if (!hydratedForOpenRef.current && config) {
      setDraft(configToDraft(config));
      setLocalError(null);
      hydratedForOpenRef.current = true;
    }
  }, [open, config]);

  if (!config || !draft) {
    return null;
  }

  const handleApplyPresets = () => {
    const presets = config.watchlist_presets ?? [];
    if (presets.length === 0) return;
    const existing = draft.queriesText
      .split('\n')
      .map((line) => line.trim())
      .filter(Boolean);
    const merged = Array.from(new Set([...existing, ...presets]));
    setDraft({ ...draft, queriesText: merged.join('\n') });
  };

  const handleSubmit = (event: React.FormEvent) => {
    event.preventDefault();
    setLocalError(null);

    const queries = draft.queriesText
      .split('\n')
      .map((line) => line.trim())
      .filter(Boolean);

    const scrollMin = Number(draft.scroll_delay_min_s);
    const scrollMax = Number(draft.scroll_delay_max_s);
    const queryMin = Number(draft.query_delay_min_s);
    const queryMax = Number(draft.query_delay_max_s);

    if (
      !Number.isFinite(scrollMin) ||
      !Number.isFinite(scrollMax) ||
      scrollMax < scrollMin
    ) {
      setLocalError('Scroll delay max must be greater than or equal to min.');
      return;
    }
    if (
      !Number.isFinite(queryMin) ||
      !Number.isFinite(queryMax) ||
      queryMax < queryMin
    ) {
      setLocalError('Query delay max must be greater than or equal to min.');
      return;
    }
    if (draft.schedule_enabled && !draft.cron_expression.trim()) {
      setLocalError('Provide a 5-field cron expression when schedule is enabled.');
      return;
    }

    onSave({
      provider: draft.provider,
      queries,
      date_posted: draft.date_posted,
      sort_by: draft.sort_by,
      include_home_feed: draft.include_home_feed,
      home_feed_prefilter_mode: draft.home_feed_prefilter_mode,
      max_queries_per_run: Number(draft.max_queries_per_run) || 5,
      max_posts_per_query: Number(draft.max_posts_per_query) || 20,
      max_home_feed_posts: Number(draft.max_home_feed_posts) || 0,
      max_new_posts_per_run: Number(draft.max_new_posts_per_run) || 60,
      max_runs_per_day: Number(draft.max_runs_per_day) || 4,
      scroll_delay_min_s: scrollMin,
      scroll_delay_max_s: scrollMax,
      query_delay_min_s: queryMin,
      query_delay_max_s: queryMax,
      schedule_enabled: draft.schedule_enabled,
      cron_expression: draft.cron_expression.trim() || null,
      timezone: draft.timezone.trim() || 'Asia/Hong_Kong',
    });
  };

  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent
        side="right"
        className="flex h-full flex-col overflow-y-auto"
      >
        <SheetHeader>
          <SheetTitle>Watchlist, Safety Caps &amp; Schedule</SheetTitle>
          <SheetDescription>
            Configure saved LinkedIn hiring post search queries, Home Feed
            pre-filtering, conservative pacing caps, and optional low-frequency
            scheduling.
          </SheetDescription>
        </SheetHeader>

        <form
          id="social-capture-settings-form"
          onSubmit={handleSubmit}
          className="flex flex-1 flex-col gap-4 overflow-y-auto pr-1"
        >
          <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
            <div className="flex flex-col gap-1 sm:col-span-2">
              <label
                htmlFor="capture-provider"
                className="text-xs font-medium text-ink-secondary"
              >
                Primary Capture Provider
              </label>
              <NativeSelect
                id="capture-provider"
                value={draft.provider}
                onChange={(e) =>
                  setDraft({
                    ...draft,
                    provider: e.target.value as SocialCaptureConfig['provider'],
                  })
                }
              >
                <option value="linkedin_cdp">
                  Local LinkedIn Browser (CDP · Recommended)
                </option>
                <option value="serper">Serper (Cookieless SERP)</option>
                <option value="brave">Brave Search (Cookieless SERP)</option>
                <option value="apify">Apify (Cookieless Actor)</option>
              </NativeSelect>
            </div>

            <div className="flex flex-col gap-1">
              <label
                htmlFor="capture-date-posted"
                className="text-xs font-medium text-ink-secondary"
              >
                Freshness (Date Posted)
              </label>
              <NativeSelect
                id="capture-date-posted"
                value={draft.date_posted}
                onChange={(e) =>
                  setDraft({
                    ...draft,
                    date_posted: e.target
                      .value as SocialCaptureConfig['date_posted'],
                  })
                }
              >
                <option value="past-24h">Past 24 hours</option>
                <option value="past-week">Past week</option>
                <option value="past-month">Past month</option>
                <option value="any">Any time</option>
              </NativeSelect>
            </div>

            <div className="flex flex-col gap-1">
              <label
                htmlFor="capture-sort-by"
                className="text-xs font-medium text-ink-secondary"
              >
                Sort Order
              </label>
              <NativeSelect
                id="capture-sort-by"
                value={draft.sort_by}
                onChange={(e) =>
                  setDraft({
                    ...draft,
                    sort_by: e.target.value as SocialCaptureConfig['sort_by'],
                  })
                }
              >
                <option value="date_posted">Latest first</option>
                <option value="relevance">Top match</option>
              </NativeSelect>
            </div>
          </div>

          <div className="flex flex-col gap-1.5">
            <div className="flex items-center justify-between gap-2">
              <label
                htmlFor="capture-watchlist-queries"
                className="text-xs font-medium text-ink-secondary"
              >
                Watchlist Search Queries (one per line)
              </label>
              {(config.watchlist_presets ?? []).length > 0 && (
                <button
                  type="button"
                  onClick={handleApplyPresets}
                  className="text-[11px] font-medium text-brand hover:underline cursor-pointer"
                >
                  + Insert HK/SG presets
                </button>
              )}
            </div>
            <textarea
              id="capture-watchlist-queries"
              rows={4}
              value={draft.queriesText}
              onChange={(e) =>
                setDraft({ ...draft, queriesText: e.target.value })
              }
              placeholder={'"We are hiring" "Hong Kong" engineer\n"Hiring" "Hong Kong" developer OR data'}
              className="w-full rounded-md border border-border-strong bg-surface-0 px-3 py-2 text-xs text-ink-primary placeholder:text-ink-muted focus-visible:border-brand focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-brand/40"
            />
          </div>

          {/* Home Feed Capture */}
          <div className="flex flex-col gap-2.5 rounded-lg border border-border-subtle bg-surface-0/70 p-3">
            <div className="flex items-center justify-between gap-3">
              <div>
                <label
                  htmlFor="capture-include-home-feed"
                  className="text-xs font-medium text-ink-primary"
                >
                  Include Home Feed Capture
                </label>
                <p className="text-[11px] text-ink-muted">
                  Gently scroll your LinkedIn Home Feed to catch recruiter &amp;
                  network hiring posts (CDP provider only).
                </p>
              </div>
              <Switch
                id="capture-include-home-feed"
                checked={draft.include_home_feed}
                onCheckedChange={(checked) =>
                  setDraft({ ...draft, include_home_feed: checked })
                }
              />
            </div>

            {draft.include_home_feed && (
              <div className="flex flex-col gap-1">
                <label
                  htmlFor="capture-home-feed-prefilter"
                  className="text-xs font-medium text-ink-secondary"
                >
                  Home Feed Local Pre-Filter
                </label>
                <NativeSelect
                  id="capture-home-feed-prefilter"
                  value={draft.home_feed_prefilter_mode}
                  onChange={(e) =>
                    setDraft({
                      ...draft,
                      home_feed_prefilter_mode: e.target
                        .value as SocialCaptureConfig['home_feed_prefilter_mode'],
                    })
                  }
                >
                  <option value="broad_bilingual">
                    Broad Bilingual Hiring Signals (Recommended)
                  </option>
                  <option value="watchlist_only">
                    Watchlist Keywords Only
                  </option>
                  <option value="none">All Non-Ad Posts (Send to LLM)</option>
                </NativeSelect>
              </div>
            )}
          </div>

          {/* Safety Pacing Guardrails */}
          <div className="flex flex-col gap-2.5 rounded-lg border border-border-subtle bg-surface-0/70 p-3">
            <div className="text-xs font-semibold uppercase tracking-wider text-ink-secondary">
              Account Safety Caps (Single-Tab Serialized)
            </div>
            <div className="grid grid-cols-2 gap-2.5">
              <div className="flex flex-col gap-1">
                <label
                  htmlFor="capture-max-queries"
                  className="text-[11px] text-ink-secondary"
                >
                  Max Queries / Run (1–10)
                </label>
                <Input
                  id="capture-max-queries"
                  type="number"
                  min={1}
                  max={10}
                  value={draft.max_queries_per_run}
                  onChange={(e) =>
                    setDraft({ ...draft, max_queries_per_run: e.target.value })
                  }
                />
              </div>
              <div className="flex flex-col gap-1">
                <label
                  htmlFor="capture-max-per-query"
                  className="text-[11px] text-ink-secondary"
                >
                  Max Posts / Query (1–50)
                </label>
                <Input
                  id="capture-max-per-query"
                  type="number"
                  min={1}
                  max={50}
                  value={draft.max_posts_per_query}
                  onChange={(e) =>
                    setDraft({ ...draft, max_posts_per_query: e.target.value })
                  }
                />
              </div>
              <div className="flex flex-col gap-1">
                <label
                  htmlFor="capture-max-home-feed"
                  className="text-[11px] text-ink-secondary"
                >
                  Max Home Feed Posts (0–60)
                </label>
                <Input
                  id="capture-max-home-feed"
                  type="number"
                  min={0}
                  max={60}
                  value={draft.max_home_feed_posts}
                  onChange={(e) =>
                    setDraft({ ...draft, max_home_feed_posts: e.target.value })
                  }
                />
              </div>
              <div className="flex flex-col gap-1">
                <label
                  htmlFor="capture-max-runs-day"
                  className="text-[11px] text-ink-secondary"
                >
                  Max Runs / Day (1–8)
                </label>
                <Input
                  id="capture-max-runs-day"
                  type="number"
                  min={1}
                  max={8}
                  value={draft.max_runs_per_day}
                  onChange={(e) =>
                    setDraft({ ...draft, max_runs_per_day: e.target.value })
                  }
                />
              </div>
              <div className="flex flex-col gap-1">
                <label
                  htmlFor="capture-scroll-min"
                  className="text-[11px] text-ink-secondary"
                >
                  Scroll Delay Min (s)
                </label>
                <Input
                  id="capture-scroll-min"
                  type="number"
                  step="0.5"
                  min={1.5}
                  max={15}
                  value={draft.scroll_delay_min_s}
                  onChange={(e) =>
                    setDraft({ ...draft, scroll_delay_min_s: e.target.value })
                  }
                />
              </div>
              <div className="flex flex-col gap-1">
                <label
                  htmlFor="capture-scroll-max"
                  className="text-[11px] text-ink-secondary"
                >
                  Scroll Delay Max (s)
                </label>
                <Input
                  id="capture-scroll-max"
                  type="number"
                  step="0.5"
                  min={2}
                  max={20}
                  value={draft.scroll_delay_max_s}
                  onChange={(e) =>
                    setDraft({ ...draft, scroll_delay_max_s: e.target.value })
                  }
                />
              </div>
            </div>
          </div>

          {/* Optional Low-Frequency Schedule */}
          <div className="flex flex-col gap-2.5 rounded-lg border border-border-subtle bg-surface-0/70 p-3">
            <div className="flex items-center justify-between gap-3">
              <div>
                <label
                  htmlFor="capture-schedule-enabled"
                  className="text-xs font-medium text-ink-primary"
                >
                  Optional Low-Frequency Schedule
                </label>
                <p className="text-[11px] text-ink-muted">
                  Off by default. If the local browser is closed or signed out
                  when triggered, the run skips cleanly and posts an alert.
                </p>
              </div>
              <Switch
                id="capture-schedule-enabled"
                checked={draft.schedule_enabled}
                onCheckedChange={(checked) =>
                  setDraft({ ...draft, schedule_enabled: checked })
                }
              />
            </div>

            {draft.schedule_enabled && (
              <div className="grid grid-cols-1 gap-2.5 sm:grid-cols-2">
                <div className="flex flex-col gap-1">
                  <label
                    htmlFor="capture-cron"
                    className="text-[11px] text-ink-secondary"
                  >
                    5-Field Cron Expression
                  </label>
                  <Input
                    id="capture-cron"
                    value={draft.cron_expression}
                    placeholder="0 10,18 * * 1-5"
                    onChange={(e) =>
                      setDraft({ ...draft, cron_expression: e.target.value })
                    }
                  />
                </div>
                <div className="flex flex-col gap-1">
                  <label
                    htmlFor="capture-timezone"
                    className="text-[11px] text-ink-secondary"
                  >
                    Timezone
                  </label>
                  <Input
                    id="capture-timezone"
                    value={draft.timezone}
                    placeholder="Asia/Hong_Kong"
                    onChange={(e) =>
                      setDraft({ ...draft, timezone: e.target.value })
                    }
                  />
                </div>
              </div>
            )}
          </div>

          {(localError || errorMessage) && (
            <div
              role="alert"
              className="flex items-center gap-2 rounded-md border border-status-danger/40 bg-status-danger/10 px-3 py-2 text-xs text-ink-primary"
            >
              <AlertCircle
                className="h-4 w-4 shrink-0 text-status-danger"
                aria-hidden="true"
              />
              <span>{localError || errorMessage}</span>
            </div>
          )}
        </form>

        <SheetFooter>
          <Button
            type="button"
            variant="secondary"
            disabled={isSaving}
            onClick={() => onOpenChange(false)}
          >
            Cancel
          </Button>
          <Button
            type="submit"
            form="social-capture-settings-form"
            variant="primary"
            disabled={isSaving}
          >
            {isSaving ? (
              <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
            ) : (
              <CheckCircle2 className="h-4 w-4" aria-hidden="true" />
            )}
            Save Watchlist
          </Button>
        </SheetFooter>
      </SheetContent>
    </Sheet>
  );
}

export function SocialCapturePanel() {
  const queryClient = useQueryClient();
  const browserQuery = useLinkedInSocialBrowserStatusQuery();
  const configQuery = useSocialCaptureConfigQuery();
  const runsQuery = useSocialCaptureRunsQuery();

  const openBrowserMutation = useOpenLinkedInSocialBrowserMutation();
  const closeBrowserMutation = useCloseLinkedInSocialBrowserMutation();
  const updateConfigMutation = useUpdateSocialCaptureConfigMutation();
  const triggerRunMutation = useTriggerSocialCaptureRunMutation();
  const retryTriageMutation = useTriggerLeadTriageMutation();

  const [settingsOpen, setSettingsOpen] = React.useState(false);
  const [notice, setNotice] = React.useState<{
    message: string;
    prefectUrl?: string | null;
  } | null>(null);

  const browserStatus = browserQuery.data;
  const config = configQuery.data;
  const runsPayload = runsQuery.data;

  // Render gracefully when backend endpoints aren't mocked/mounted in older standalone tests.
  if (!browserStatus && !config && !runsPayload) {
    return null;
  }

  const latestRun = runsPayload?.items?.[0] ?? null;
  const latestPrefectUrl = getSafeHttpUrl(latestRun?.prefect_ui_url);
  const hasActiveRun = Boolean(
    runsPayload?.items?.some((run) => isActiveSocialCaptureRun(run)),
  );
  const activeProvider = config?.provider ?? 'linkedin_cdp';
  const browserBadge = formatBrowserStatusBadge(browserStatus?.status);
  const cdpReady = Boolean(browserStatus?.ready_for_capture);
  const runsToday = runsPayload?.runs_today ?? config?.runs_today ?? 0;
  const maxRunsPerDay =
    runsPayload?.max_runs_per_day ?? config?.max_runs_per_day ?? 4;
  const remainingRuns =
    runsPayload?.remaining_runs_today ??
    config?.remaining_runs_today ??
    Math.max(0, maxRunsPerDay - runsToday);
  const pendingPostsCount = runsPayload?.pending_posts_count ?? 0;
  const failedPostsCount = runsPayload?.failed_posts_count ?? 0;

  const hasTargets = Boolean(
    (config?.queries?.length ?? 0) > 0 ||
      (activeProvider === 'linkedin_cdp' &&
        config?.include_home_feed &&
        (config?.max_home_feed_posts ?? 0) > 0),
  );

  const canRunWatchlist =
    !hasActiveRun &&
    !triggerRunMutation.isPending &&
    remainingRuns > 0 &&
    hasTargets &&
    (activeProvider !== 'linkedin_cdp' || cdpReady);

  const panelError =
    openBrowserMutation.error ||
    closeBrowserMutation.error ||
    triggerRunMutation.error ||
    retryTriageMutation.error;

  const latestRunNeedsAlert =
    latestRun &&
    (latestRun.status === 'skipped_browser_unavailable' ||
      latestRun.status === 'paused_auth_required' ||
      latestRun.status === 'rate_limited' ||
      latestRun.status === 'failed' ||
      latestRun.stop_reason === 'daily_budget_exhausted');

  const handleRunWatchlist = () => {
    setNotice(null);
    triggerRunMutation.mutate(undefined, {
      onSuccess: (response) => {
        if (response.triggered) {
          setNotice({
            message: `Watchlist capture queued on crawler pool (${response.run.provider}).`,
            prefectUrl: getSafeHttpUrl(response.prefect_ui_url),
          });
        } else if (response.execution === 'inline') {
          setNotice({
            message: `Watchlist capture finished: ${response.run.posts_ingested} post(s) ingested · ${response.run.leads_created} lead(s) extracted.`,
          });
        } else {
          setNotice({
            message:
              response.run.error_message ||
              response.reason ||
              'Capture dispatch could not start.',
          });
        }
      },
    });
  };

  const handleSaveConfig = (patch: SocialCaptureConfigUpdate) => {
    setNotice(null);
    updateConfigMutation.mutate(patch, {
      onSuccess: (saved) => {
        setSettingsOpen(false);
        const queryCount = (saved.queries ?? []).length;
        const schedNote = saved.schedule_enabled
          ? ` · Schedule active (${saved.cron_expression})`
          : '';
        setNotice({
          message: `Saved watchlist (${queryCount} quer${queryCount === 1 ? 'y' : 'ies'}${saved.include_home_feed ? ' + Home Feed' : ''}${schedNote}).`,
        });
      },
    });
  };

  const handleRetryFailedTriage = () => {
    setNotice(null);
    retryTriageMutation.mutate(
      {
        queries: [],
        include_pending: true,
        retry_failed: true,
      },
      {
        onSuccess: (response) => {
          if (response.triggered) {
            setNotice({
              message: `Queued triage retry for ${failedPostsCount} failed post(s).`,
              prefectUrl: getSafeHttpUrl(
                'prefect_ui_url' in response &&
                  typeof response.prefect_ui_url === 'string'
                  ? response.prefect_ui_url
                  : null,
              ),
            });
          } else {
            const created =
              'leads_created' in response &&
              typeof response.leads_created === 'number'
                ? response.leads_created
                : 0;
            setNotice({
              message: `Triage retry finished: ${created} lead(s) extracted.`,
            });
          }
        },
      },
    );
  };

  const handleSeedPresets = () => {
    if (!config || !(config.watchlist_presets ?? []).length) return;
    updateConfigMutation.mutate(
      { queries: config.watchlist_presets },
      {
        onSuccess: (saved) => {
          const queryCount = (saved.queries ?? []).length;
          setNotice({
            message: `Loaded ${queryCount} starter HK/SG hiring queries into watchlist.`,
          });
        },
      },
    );
  };

  return (
    <section
      aria-label="Local LinkedIn Social Capture"
      className="flex flex-col gap-3 rounded-xl border border-border-subtle bg-surface-1 p-4"
    >
      {/* Row 1: Isolated LinkedIn Social Browser Controls */}
      <div className="flex flex-col gap-2.5 lg:flex-row lg:items-center lg:justify-between">
        <div className="flex flex-wrap items-center gap-2">
          <Globe className="h-4 w-4 text-brand" aria-hidden="true" />
          <span className="text-xs font-semibold text-ink-primary">
            Isolated LinkedIn Social Browser
          </span>
          <Badge variant={browserBadge.variant}>{browserBadge.label}</Badge>
          <span className="text-[11px] text-ink-muted">
            Profile: <code>linkedin-social-browser-profile</code> (isolated from
            LinkedIn Jobs)
          </span>
        </div>

        <div className="flex shrink-0 flex-wrap items-center gap-2">
          <Button
            type="button"
            size="sm"
            variant={cdpReady ? 'secondary' : 'primary'}
            disabled={openBrowserMutation.isPending}
            onClick={() =>
              openBrowserMutation.mutate({
                browser_profile_path: browserStatus?.browser_profile_path,
                browser_channel: browserStatus?.browser_channel,
              })
            }
          >
            {openBrowserMutation.isPending ? (
              <Loader2 className="h-3.5 w-3.5 animate-spin" aria-hidden="true" />
            ) : (
              <ExternalLink className="h-3.5 w-3.5" aria-hidden="true" />
            )}
            Open LinkedIn Browser
          </Button>
          <Button
            type="button"
            size="sm"
            variant="outline"
            disabled={browserQuery.isFetching}
            onClick={() => {
              void browserQuery.refetch();
              void queryClient.invalidateQueries({
                queryKey: aiLeadsKeys.leadProviders(),
              });
            }}
          >
            <RefreshCw
              className={`h-3.5 w-3.5 ${browserQuery.isFetching ? 'animate-spin' : ''}`}
              aria-hidden="true"
            />
            Refresh Status
          </Button>
          {browserStatus?.available && (
            <Button
              type="button"
              size="sm"
              variant="ghost"
              disabled={closeBrowserMutation.isPending}
              onClick={() =>
                closeBrowserMutation.mutate({
                  browser_profile_path: browserStatus?.browser_profile_path,
                  browser_channel: browserStatus?.browser_channel,
                })
              }
            >
              <Power className="h-3.5 w-3.5" aria-hidden="true" />
              Close Browser
            </Button>
          )}
        </div>
      </div>

      {browserStatus && !browserStatus.ready_for_capture && (
        <p className="text-xs text-ink-secondary">{browserStatus.message}</p>
      )}

      {/* Row 2: Saved Watchlist Execution & Settings */}
      {config && (
        <div className="flex flex-col gap-2 border-t border-border-subtle pt-3 lg:flex-row lg:items-center lg:justify-between">
          <div className="flex flex-wrap items-center gap-2 text-xs text-ink-secondary">
            <Badge variant="outline">
              {(config.queries ?? []).length} watchlist quer
              {(config.queries ?? []).length === 1 ? 'y' : 'ies'}
            </Badge>
            {config.include_home_feed && activeProvider === 'linkedin_cdp' && (
              <Badge variant="outline">
                Home Feed ({config.max_home_feed_posts} max)
              </Badge>
            )}
            <Badge variant="secondary">{config.date_posted}</Badge>
            <Badge variant={remainingRuns > 0 ? 'secondary' : 'warning'}>
              {remainingRuns}/{maxRunsPerDay} runs left today
            </Badge>
            {config.schedule_enabled && config.cron_expression && (
              <Badge variant="success">
                <Clock className="h-3 w-3" aria-hidden="true" />
                Scheduled: {config.cron_expression}
              </Badge>
            )}
          </div>

          <div className="flex flex-wrap items-center gap-2">
            {(config.queries ?? []).length === 0 &&
              (config.watchlist_presets ?? []).length > 0 && (
                <Button
                  type="button"
                  size="sm"
                  variant="outline"
                  disabled={updateConfigMutation.isPending}
                  onClick={handleSeedPresets}
                >
                  <Sparkles className="h-3.5 w-3.5" aria-hidden="true" />
                  Load HK/SG Presets
                </Button>
              )}

            <Button
              type="button"
              size="sm"
              variant="secondary"
              onClick={() => {
                updateConfigMutation.reset();
                setSettingsOpen(true);
              }}
            >
              <Settings2 className="h-3.5 w-3.5" aria-hidden="true" />
              Watchlist &amp; Schedule
            </Button>

            <Button
              type="button"
              size="sm"
              variant="primary"
              disabled={!canRunWatchlist}
              onClick={handleRunWatchlist}
            >
              {triggerRunMutation.isPending || hasActiveRun ? (
                <Loader2
                  className="h-3.5 w-3.5 animate-spin"
                  aria-hidden="true"
                />
              ) : (
                <Play className="h-3.5 w-3.5" aria-hidden="true" />
              )}
              {hasActiveRun ? 'Capture Running...' : 'Run Watchlist Capture'}
            </Button>
          </div>
        </div>
      )}

      {/* Latest Run Telemetry & Pending/Failed Triage Queue */}
      {(latestRun || failedPostsCount > 0 || pendingPostsCount > 0) && (
        <div className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-border-subtle bg-surface-0/70 px-3 py-2 text-xs">
          <div className="flex flex-wrap items-center gap-2">
            {latestRun && (
              <>
                <span className="font-medium text-ink-primary">
                  Latest Capture:
                </span>
                <Badge variant={formatRunStatusBadge(latestRun.status).variant}>
                  {formatRunStatusBadge(latestRun.status).label}
                </Badge>
                <span className="text-ink-secondary">
                  Scanned {latestRun.cards_scanned} · Filtered{' '}
                  {latestRun.skipped_promoted +
                    latestRun.skipped_duplicate +
                    latestRun.skipped_prefilter}{' '}
                  · Ingested {latestRun.posts_ingested} · Leads{' '}
                  {latestRun.leads_created}
                </span>
              </>
            )}
            {pendingPostsCount > 0 && (
              <Badge variant="secondary">
                {pendingPostsCount} pending triage
              </Badge>
            )}
            {failedPostsCount > 0 && (
              <Badge variant="warning">
                {failedPostsCount} failed triage
              </Badge>
            )}
          </div>
          <div className="flex flex-wrap items-center gap-2">
            {failedPostsCount > 0 && (
              <Button
                type="button"
                size="sm"
                variant="outline"
                disabled={retryTriageMutation.isPending}
                onClick={handleRetryFailedTriage}
              >
                {retryTriageMutation.isPending ? (
                  <Loader2
                    className="h-3.5 w-3.5 animate-spin"
                    aria-hidden="true"
                  />
                ) : (
                  <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
                )}
                Retry {failedPostsCount} Failed Triage
              </Button>
            )}
            {latestPrefectUrl && (
              <a
                href={latestPrefectUrl}
                target="_blank"
                rel="noopener noreferrer"
                className="inline-flex items-center gap-1 font-medium text-brand hover:underline"
              >
                Prefect Run
                <ExternalLink className="h-3 w-3" aria-hidden="true" />
              </a>
            )}
          </div>
        </div>
      )}

      {/* Actionable Alert for Skipped / Auth-Paused / Rate-Limited Runs */}
      {latestRunNeedsAlert && latestRun && (
        <div
          role="alert"
          className="flex items-start gap-2 rounded-md border border-status-warning/50 bg-status-warning/10 px-3 py-2 text-xs text-ink-primary"
        >
          {latestRun.status === 'paused_auth_required' ||
          latestRun.status === 'rate_limited' ? (
            <ShieldAlert
              className="mt-0.5 h-4 w-4 shrink-0 text-status-danger"
              aria-hidden="true"
            />
          ) : (
            <AlertTriangle
              className="mt-0.5 h-4 w-4 shrink-0 text-status-warning"
              aria-hidden="true"
            />
          )}
          <span>
            {latestRun.error_message ||
              `Capture stopped (${latestRun.stop_reason || latestRun.status}). Inspect the isolated LinkedIn browser before retrying.`}
          </span>
        </div>
      )}

      {notice && (
        <div
          role="status"
          aria-live="polite"
          className="flex flex-wrap items-center justify-between gap-2 rounded-md border border-status-success/40 bg-status-success/10 px-3 py-2 text-xs text-status-success"
        >
          <span className="inline-flex items-center gap-1.5">
            <CheckCircle2 className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
            {notice.message}
          </span>
          {notice.prefectUrl && (
            <a
              href={notice.prefectUrl}
              target="_blank"
              rel="noopener noreferrer"
              className="inline-flex items-center gap-1 font-medium underline"
            >
              Open in Prefect
              <ExternalLink className="h-3 w-3" aria-hidden="true" />
            </a>
          )}
        </div>
      )}

      {Boolean(panelError) && (
        <div
          role="alert"
          className="flex items-center gap-2 rounded-md border border-status-danger/40 bg-status-danger/10 px-3 py-2 text-xs text-ink-primary"
        >
          <AlertCircle
            className="h-4 w-4 shrink-0 text-status-danger"
            aria-hidden="true"
          />
          <span>{extractApiError(panelError).message}</span>
        </div>
      )}

      <WatchlistSettingsSheet
        config={config ?? null}
        open={settingsOpen}
        onOpenChange={setSettingsOpen}
        isSaving={updateConfigMutation.isPending}
        errorMessage={
          updateConfigMutation.error
            ? extractApiError(updateConfigMutation.error).message
            : null
        }
        onSave={handleSaveConfig}
      />
    </section>
  );
}
