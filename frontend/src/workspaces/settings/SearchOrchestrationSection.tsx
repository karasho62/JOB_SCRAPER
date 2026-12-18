import { getSafeHttpUrl } from '@/lib/externalUrl';
import {
  AlertCircle,
  ExternalLink,
  Loader2,
  RefreshCw,
  Search,
  Workflow,
} from 'lucide-react';
import { Badge, Button, TechnicalDetails } from '@/components/ui';
import { useRuntimeCapabilitiesQuery } from './useSettings';
import { extractSettingsError } from './types';

function AvailabilityBadge({ available }: { available?: boolean }) {
  return (
    <Badge variant={available ? 'success' : 'warning'}>
      {available ? 'Available' : 'Unavailable'}
    </Badge>
  );
}

export function SearchOrchestrationSection() {
  const capabilitiesQuery = useRuntimeCapabilitiesQuery();

  if (capabilitiesQuery.isLoading) {
    return (
      <div className="flex items-center gap-2 rounded-xl border border-border-subtle bg-surface-1 p-6 text-sm text-ink-secondary">
        <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
        <span>Loading search and orchestration status...</span>
      </div>
    );
  }

  if (capabilitiesQuery.isError) {
    return (
      <div
        role="alert"
        className="flex flex-wrap items-center justify-between gap-3 rounded-lg border border-status-danger/40 bg-status-danger/10 p-4 text-sm text-ink-primary"
      >
        <div className="flex items-center gap-2">
          <AlertCircle
            className="h-4 w-4 shrink-0 text-status-danger"
            aria-hidden="true"
          />
          <span>{extractSettingsError(capabilitiesQuery.error)}</span>
        </div>
        <Button
          size="sm"
          variant="secondary"
          disabled={capabilitiesQuery.isFetching}
          onClick={() => void capabilitiesQuery.refetch()}
        >
          <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
          {capabilitiesQuery.isFetching ? 'Retrying...' : 'Retry'}
        </Button>
      </div>
    );
  }

  const caps = capabilitiesQuery.data;
  const search = caps?.search;
  const orchestration = caps?.orchestration ?? caps?.scheduler;
  const prefectUiUrl = getSafeHttpUrl(
    caps?.orchestration?.ui_url ?? caps?.scheduler?.ui_url,
  );
  const prefectApiUrl =
    caps?.orchestration?.api_url ?? caps?.scheduler?.api_url ?? null;
  const defaultPool = caps?.crawl_workers?.default;
  const crawlerPool = caps?.crawl_workers?.crawler;

  return (
    <div className="grid grid-cols-1 gap-5 xl:grid-cols-2">
      {/* Meilisearch Card */}
      <article className="flex flex-col gap-4 rounded-xl border border-border-subtle bg-surface-1 p-5">
        <div className="flex items-center gap-2 border-b border-border-subtle pb-3">
          <Search className="h-4 w-4 text-brand" aria-hidden="true" />
          <div>
            <h2 className="text-base font-semibold text-ink-primary">
              Meilisearch Retrieval
            </h2>
            <p className="text-xs text-ink-secondary">
              Instant lexical and hybrid vector job search engine status.
            </p>
          </div>
        </div>

        <div className="flex flex-col divide-y divide-border-subtle text-sm">
          <div className="flex items-center justify-between py-2.5">
            <div>
              <div className="font-medium text-ink-primary">Lexical Search</div>
              <div className="text-xs text-ink-secondary">
                Keyword, facet, and typo-tolerant matching
              </div>
            </div>
            <AvailabilityBadge available={search?.lexical?.available} />
          </div>

          <div className="flex items-center justify-between py-2.5">
            <div>
              <div className="font-medium text-ink-primary">
                Hybrid Vector Search
              </div>
              <div className="text-xs text-ink-secondary">
                Combined lexical + semantic embedding ranking
              </div>
            </div>
            <AvailabilityBadge available={search?.hybrid?.available} />
          </div>

          <div className="flex items-center justify-between py-2.5">
            <div>
              <div className="font-medium text-ink-primary">
                Semantic Retrieval
              </div>
              <div className="text-xs text-ink-secondary">
                Dense vector similarity matching
              </div>
            </div>
            <AvailabilityBadge available={search?.semantic?.available} />
          </div>
        </div>
      </article>

      {/* Prefect 3 Orchestration Card */}
      <article className="flex flex-col gap-4 rounded-xl border border-border-subtle bg-surface-1 p-5">
        <div className="flex flex-wrap items-center justify-between gap-2 border-b border-border-subtle pb-3">
          <div className="flex items-center gap-2">
            <Workflow className="h-4 w-4 text-brand" aria-hidden="true" />
            <div>
              <h2 className="text-base font-semibold text-ink-primary">
                Prefect 3 Orchestration
              </h2>
              <p className="text-xs text-ink-secondary">
                Workflow scheduling, crawl runs, and AI batch execution.
              </p>
            </div>
          </div>

          <Badge
            variant={
              orchestration?.available || orchestration?.running
                ? 'success'
                : 'warning'
            }
          >
            {orchestration?.status
              ? orchestration.status
              : orchestration?.available
                ? 'Online'
                : 'Unavailable'}
          </Badge>
        </div>

        <div className="flex flex-col divide-y divide-border-subtle text-sm">
          <div className="flex items-center justify-between py-2.5">
            <div>
              <div className="font-medium text-ink-primary">Prefect Server</div>
              <div className="text-xs text-ink-secondary">
                {orchestration?.reason ||
                  (orchestration?.available
                    ? 'Connected and accepting flow dispatches'
                    : 'Not reachable')}
              </div>
            </div>
            <AvailabilityBadge available={orchestration?.available} />
          </div>

          {defaultPool && (
            <div className="flex items-center justify-between py-2.5">
              <div>
                <div className="font-medium text-ink-primary">
                  Default Work Pool
                </div>
                <div className="font-mono text-xs text-ink-muted">
                  {defaultPool.name || 'default-pool'}
                </div>
              </div>
              <AvailabilityBadge available={defaultPool.available} />
            </div>
          )}

          {crawlerPool && (
            <div className="flex items-center justify-between py-2.5">
              <div>
                <div className="font-medium text-ink-primary">
                  Crawler Work Pool
                </div>
                <div className="font-mono text-xs text-ink-muted">
                  {crawlerPool.name || 'crawler-pool'}
                </div>
              </div>
              <AvailabilityBadge available={crawlerPool.available} />
            </div>
          )}
        </div>

        {prefectUiUrl && (
          <div>
            <Button asChild variant="secondary" size="sm">
              <a href={prefectUiUrl} target="_blank" rel="noopener noreferrer">
                Open Prefect Web UI
                <ExternalLink className="h-3.5 w-3.5" aria-hidden="true" />
              </a>
            </Button>
          </div>
        )}

        {(prefectApiUrl || prefectUiUrl) && (
          <TechnicalDetails label="Technical Details">
            <dl className="grid grid-cols-[auto_1fr] gap-x-4 gap-y-1.5">
              {prefectApiUrl && (
                <>
                  <dt className="text-ink-muted">Prefect API URL</dt>
                  <dd className="min-w-0 break-all font-mono text-ink-primary">
                    {prefectApiUrl}
                  </dd>
                </>
              )}
              {prefectUiUrl && (
                <>
                  <dt className="text-ink-muted">Prefect UI URL</dt>
                  <dd className="min-w-0 break-all font-mono text-ink-primary">
                    {prefectUiUrl}
                  </dd>
                </>
              )}
            </dl>
          </TechnicalDetails>
        )}
      </article>
    </div>
  );
}
