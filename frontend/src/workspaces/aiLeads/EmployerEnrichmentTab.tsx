import { getSafeHttpUrl } from '@/lib/externalUrl';
import * as React from 'react';
import {
  AlertCircle,
  Building2,
  ExternalLink,
  Globe,
  Layers,
  Loader2,
  Play,
  RefreshCw,
  RotateCcw,
  Zap,
} from 'lucide-react';
import {
  Badge,
  Button,
  Input,
  NativeSelect,
  Switch,
  TechnicalDetails,
} from '@/components/ui';
import { cn } from '@/lib/utils';
import {
  isActiveCompanyRun,
  useAiCapabilitiesQuery,
  useCompanyRunItemsQuery,
  useCurrentCompanyRunQuery,
  useLaunchCompanyRunMutation,
  useRetryFailedCompanyRunMutation,
} from './useAiLeads';
import { extractApiError, type ExecutionMode } from './types';

export interface EmployerEnrichmentTabProps {
  pollIntervalMs?: number;
}

function formatStatusBadge(status: string): {
  label: string;
  variant: 'default' | 'secondary' | 'success' | 'warning' | 'danger';
} {
  const lower = String(status || '').toLowerCase();
  if (lower === 'running') return { label: 'Running', variant: 'default' };
  if (lower === 'pending') return { label: 'Queued', variant: 'default' };
  if (lower === 'completed') return { label: 'Completed', variant: 'success' };
  if (lower === 'completed_with_failures') {
    return { label: 'Completed with Failures', variant: 'warning' };
  }
  if (lower === 'failed') return { label: 'Failed', variant: 'danger' };
  return { label: status || 'Unknown', variant: 'secondary' };
}

export function EmployerEnrichmentTab({
  pollIntervalMs,
}: EmployerEnrichmentTabProps) {
  const currentRunQuery = useCurrentCompanyRunQuery({ pollIntervalMs });
  const capabilitiesQuery = useAiCapabilitiesQuery();
  const launchMutation = useLaunchCompanyRunMutation();
  const retryMutation = useRetryFailedCompanyRunMutation();

  const [executionMode, setExecutionMode] =
    React.useState<ExecutionMode>('interactive');
  const [webSearchEnabled, setWebSearchEnabled] = React.useState(false);
  const [mode, setMode] = React.useState<
    'generate_missing' | 'regenerate_existing'
  >('generate_missing');
  const [limitInput, setLimitInput] = React.useState('25');
  const [showItems, setShowItems] = React.useState(false);
  const [notice, setNotice] = React.useState<string | null>(null);

  const currentRun = currentRunQuery.data ?? null;
  const prefectUrl = getSafeHttpUrl(currentRun?.prefect_ui_url);
  const active = isActiveCompanyRun(currentRun);
  const itemsQuery = useCompanyRunItemsQuery(currentRun?.id ?? null, {
    enabled: showItems,
    isRunActive: active,
    pollIntervalMs,
  });

  const companyCapabilities = capabilitiesQuery.data?.ai?.companies;
  const webSearchAvailable = Boolean(
    companyCapabilities?.web_search?.available ?? false,
  );
  const webSearchReason = companyCapabilities?.web_search?.reason ?? null;

  const parsedLimit = React.useMemo(() => {
    const num = Number(limitInput);
    if (!Number.isFinite(num) || num < 1) return 25;
    return Math.min(Math.floor(num), 500);
  }, [limitInput]);

  const handleLaunch = () => {
    setNotice(null);
    retryMutation.reset();
    launchMutation.mutate(
      {
        execution_mode: executionMode,
        mode,
        requested_limit: parsedLimit,
        web_search_enabled: webSearchAvailable && webSearchEnabled,
        regenerate_confirmed: mode === 'regenerate_existing',
      },
      {
        onSuccess: (result) => {
          if (result && 'status' in result && result.status === 'empty') {
            setNotice('All canonical employers are already enriched.');
          }
        },
      },
    );
  };

  const actionError = launchMutation.error || retryMutation.error;
  const loadError = currentRunQuery.error;

  const total = Math.max(Number(currentRun?.total_items ?? 0), 0);
  const settled =
    Number(currentRun?.completed_items ?? 0) +
    Number(currentRun?.failed_items ?? 0);
  const progressPct =
    total > 0 ? Math.min(Math.round((settled / total) * 100), 100) : 0;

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
            disabled={currentRunQuery.isFetching}
            onClick={() => void currentRunQuery.refetch()}
          >
            <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
            {currentRunQuery.isFetching ? 'Retrying...' : 'Retry'}
          </Button>
        </div>
      )}

      {/* Launch Batch Employer Enrichment */}
      <section
        aria-label="Launch Canonical Employer Enrichment"
        className="flex flex-col gap-4 rounded-xl border border-border-subtle bg-surface-1 p-5"
      >
        <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
          <div>
            <h2 className="text-base font-semibold text-ink-primary">
              Canonical Employer AI Enrichment
            </h2>
            <p className="mt-0.5 text-xs text-ink-secondary">
              Classify Direct Employers vs Agencies, assign bilingual L1/L2
              industries, and synthesize employer profiles.
            </p>
          </div>

          <div
            role="group"
            aria-label="Employer Execution Mode"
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

        <div className="grid grid-cols-1 gap-4 sm:grid-cols-3">
          <div className="flex flex-col gap-1">
            <label
              htmlFor="employer-run-limit"
              className="text-xs font-medium text-ink-secondary"
            >
              Requested Limit
            </label>
            <Input
              id="employer-run-limit"
              type="number"
              min={1}
              max={500}
              value={limitInput}
              onChange={(event) => setLimitInput(event.target.value)}
            />
          </div>

          <div className="flex flex-col gap-1">
            <label
              htmlFor="employer-run-mode"
              className="text-xs font-medium text-ink-secondary"
            >
              Enrichment Scope
            </label>
            <NativeSelect
              id="employer-run-mode"
              value={mode}
              onChange={(event) =>
                setMode(
                  event.target.value === 'regenerate_existing'
                    ? 'regenerate_existing'
                    : 'generate_missing',
                )
              }
            >
              <option value="generate_missing">Generate Missing</option>
              <option value="regenerate_existing">Regenerate Existing</option>
            </NativeSelect>
          </div>

          <div className="flex flex-col justify-end gap-1">
            <div className="flex items-center justify-between rounded-md border border-border-subtle bg-surface-0 px-3 py-2">
              <div className="flex items-center gap-2">
                <Globe
                  className="h-4 w-4 text-ink-secondary"
                  aria-hidden="true"
                />
                <label
                  htmlFor="employer-web-search-switch"
                  className="text-xs font-medium text-ink-primary"
                >
                  Web Search
                </label>
              </div>
              <Switch
                id="employer-web-search-switch"
                aria-label="Enable Web Search"
                checked={webSearchAvailable && webSearchEnabled}
                disabled={!webSearchAvailable}
                onCheckedChange={setWebSearchEnabled}
              />
            </div>
            {!webSearchAvailable && webSearchReason && (
              <p className="text-[11px] text-ink-muted">{webSearchReason}</p>
            )}
          </div>
        </div>

        <div className="flex flex-wrap items-center gap-3">
          <Button
            variant="primary"
            onClick={handleLaunch}
            disabled={launchMutation.isPending || active}
          >
            {launchMutation.isPending ? (
              <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
            ) : (
              <Play className="h-4 w-4" aria-hidden="true" />
            )}
            Launch Employer Enrichment
          </Button>

          {notice && (
            <span
              className="text-xs text-ink-secondary"
              role="status"
              aria-live="polite"
            >
              {notice}
            </span>
          )}
        </div>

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

      {/* Current / Latest Employer Run */}
      <section
        aria-label="Current Employer Enrichment Run"
        className="flex flex-col gap-3 rounded-xl border border-border-subtle bg-surface-1 p-5"
      >
        <div className="flex items-center justify-between">
          <div className="flex items-center gap-2">
            <Building2
              className="h-4 w-4 text-ink-secondary"
              aria-hidden="true"
            />
            <h2 className="text-base font-semibold text-ink-primary">
              Current Employer Run
            </h2>
          </div>
          {active && (
            <span className="inline-flex items-center gap-1.5 text-xs text-brand">
              <Loader2 className="h-3.5 w-3.5 animate-spin" aria-hidden="true" />
              Polling run progress
            </span>
          )}
        </div>

        {currentRunQuery.isLoading ? (
          <div className="flex items-center gap-2 py-4 text-sm text-ink-secondary">
            <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
            <span>Loading employer enrichment run...</span>
          </div>
        ) : !currentRun ? (
          <p className="py-2 text-sm text-ink-secondary">
            No employer enrichment runs recorded yet. Launch a batch above to
            enrich canonical employers.
          </p>
        ) : (
          <div className="flex flex-col gap-3">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="flex flex-wrap items-center gap-2">
                <Badge variant={formatStatusBadge(currentRun.status).variant}>
                  {formatStatusBadge(currentRun.status).label}
                </Badge>
                <Badge
                  variant={
                    String(currentRun.execution_mode).toLowerCase() === 'batch'
                      ? 'default'
                      : 'secondary'
                  }
                >
                  {String(currentRun.execution_mode).toLowerCase() === 'batch'
                    ? 'Batch API'
                    : 'Interactive'}
                </Badge>
                {currentRun.web_search_enabled && (
                  <Badge variant="outline">Web Search</Badge>
                )}
                <span className="text-sm font-medium text-ink-primary">
                  {currentRun.completed_items} / {currentRun.total_items}{' '}
                  completed
                </span>
                {currentRun.failed_items > 0 && (
                  <Badge variant="danger">
                    {currentRun.failed_items} failed
                  </Badge>
                )}
              </div>

              <div className="flex flex-wrap items-center gap-2">
                {!active && currentRun.failed_items > 0 && (
                  <Button
                    size="sm"
                    variant="secondary"
                    disabled={retryMutation.isPending}
                    onClick={() => {
                      launchMutation.reset();
                      retryMutation.mutate(currentRun.id);
                    }}
                  >
                    <RotateCcw className="h-3.5 w-3.5" aria-hidden="true" />
                    Retry Failed
                  </Button>
                )}
                <Button
                  size="sm"
                  variant="ghost"
                  onClick={() => setShowItems((prev) => !prev)}
                >
                  {showItems ? 'Hide Items' : 'View Items'}
                </Button>
              </div>
            </div>

            {active && (
              <div className="flex flex-col gap-1.5">
                <div className="h-1.5 w-full overflow-hidden rounded-full bg-surface-3">
                  <div
                    className="h-full rounded-full bg-brand transition-all"
                    style={{ width: `${progressPct}%` }}
                  />
                </div>
                {currentRun.current_company_name && (
                  <p className="text-xs text-ink-secondary">
                    Processing: {currentRun.current_company_name}
                  </p>
                )}
              </div>
            )}

            {currentRun.error_message && (
              <p className="text-xs text-status-danger">
                {currentRun.error_message}
              </p>
            )}

            <TechnicalDetails label="Technical Details">
              <dl className="grid grid-cols-[auto_1fr] gap-x-4 gap-y-1.5">
                <dt className="text-ink-muted">Run ID</dt>
                <dd className="font-mono text-ink-primary">{currentRun.id}</dd>
                <dt className="text-ink-muted">Execution Mode</dt>
                <dd className="font-mono text-ink-primary">
                  {currentRun.execution_mode || 'interactive'}
                </dd>
                {currentRun.provider_batch_id && (
                  <>
                    <dt className="text-ink-muted">Provider Batch ID</dt>
                    <dd className="font-mono text-ink-primary">
                      {currentRun.provider_batch_id}
                    </dd>
                  </>
                )}
                {currentRun.prefect_flow_run_id && (
                  <>
                    <dt className="text-ink-muted">Prefect Flow Run</dt>
                    <dd className="flex items-center gap-2 font-mono text-ink-primary">
                      <span>{currentRun.prefect_flow_run_id}</span>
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
              </dl>
            </TechnicalDetails>

            {showItems && (
              <div className="mt-1">
                {itemsQuery.isLoading ? (
                  <div className="flex items-center gap-2 py-2 text-xs text-ink-secondary">
                    <Loader2
                      className="h-3.5 w-3.5 animate-spin"
                      aria-hidden="true"
                    />
                    <span>Loading employer items...</span>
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
                ) : (itemsQuery.data?.items ?? []).length === 0 ? (
                  <p className="text-xs text-ink-muted">
                    No employer items in this run.
                  </p>
                ) : (
                  <div className="max-h-60 overflow-y-auto rounded-md border border-border-subtle bg-surface-0/80">
                    <table className="w-full border-collapse text-left text-xs">
                      <thead className="sticky top-0 border-b border-border-subtle bg-surface-1 text-ink-muted">
                        <tr>
                          <th scope="col" className="px-3 py-2 font-medium">#</th>
                          <th scope="col" className="px-3 py-2 font-medium">Company ID</th>
                          <th scope="col" className="px-3 py-2 font-medium">Status</th>
                          <th scope="col" className="px-3 py-2 font-medium">Details</th>
                        </tr>
                      </thead>
                      <tbody className="divide-y divide-border-subtle text-ink-secondary">
                        {(itemsQuery.data?.items ?? []).map((item) => {
                          const meta = formatStatusBadge(item.status);
                          return (
                            <tr key={item.id}>
                              <td className="px-3 py-2 font-mono text-ink-muted">
                                {item.position}
                              </td>
                              <td className="px-3 py-2 font-mono text-ink-primary">
                                {item.company_id}
                              </td>
                              <td className="px-3 py-2">
                                <Badge variant={meta.variant}>
                                  {meta.label}
                                </Badge>
                              </td>
                              <td className="px-3 py-2 text-ink-muted">
                                {item.error_message || '—'}
                              </td>
                            </tr>
                          );
                        })}
                      </tbody>
                    </table>
                  </div>
                )}
              </div>
            )}
          </div>
        )}
      </section>
    </div>
  );
}
