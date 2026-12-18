import * as React from 'react';
import { AlertCircle, Loader2, RefreshCw, Shield } from 'lucide-react';
import { Badge, Button, TechnicalDetails } from '@/components/ui';
import {
  formatSourceDisplayLabel,
  groupSources,
  useSourceCatalog,
} from '@/lib/sourceCatalog';
import { useProxyPolicyQuery } from './useSettings';
import { extractSettingsError } from './types';

function formatRoutingMode(mode: string, rotatingForbidden?: boolean): {
  label: string;
  code: string;
  variant: 'default' | 'success' | 'warning' | 'secondary';
} {
  const lower = String(mode || 'direct').toLowerCase();
  if (lower === 'sticky_session') {
    return {
      label: 'Sticky Session',
      code: 'sticky_session',
      variant: 'default',
    };
  }
  if (lower === 'rotating_request') {
    return {
      label: 'Rotating Request',
      code: 'rotating_request',
      variant: 'warning',
    };
  }
  if (lower === 'direct_or_static_only' || rotatingForbidden) {
    return {
      label: 'Direct / Static Only',
      code:
        lower === 'direct_or_static_only'
          ? 'direct_or_static_only'
          : `${lower} (direct_or_static_only)`,
      variant: 'success',
    };
  }
  if (lower === 'static') {
    return { label: 'Static Proxy', code: 'static', variant: 'secondary' };
  }
  return { label: 'Direct', code: lower, variant: 'secondary' };
}

export function ProxyPolicySection() {
  const sourceCatalog = useSourceCatalog();
  const proxyQuery = useProxyPolicyQuery();
  const [activeGroup, setActiveGroup] = React.useState<string>('all');

  const policy = proxyQuery.data;
  const sourceEntries = React.useMemo(
    () =>
      Object.entries(policy?.sources ?? {}).map(([sourceKey, entry]) => ({
        source_site: sourceKey,
        entry,
      })),
    [policy?.sources],
  );

  const groupedEntries = React.useMemo(
    () => groupSources(sourceEntries, sourceCatalog),
    [sourceEntries, sourceCatalog],
  );

  const visibleGroups = React.useMemo(() => {
    if (activeGroup === 'all') return groupedEntries;
    return groupedEntries.filter((group) => group.key === activeGroup);
  }, [activeGroup, groupedEntries]);

  if (proxyQuery.isLoading) {
    return (
      <div className="flex items-center gap-2 rounded-xl border border-border-subtle bg-surface-1 p-6 text-sm text-ink-secondary">
        <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
        <span>Loading proxy routing policy...</span>
      </div>
    );
  }

  if (proxyQuery.isError) {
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
          <span>{extractSettingsError(proxyQuery.error)}</span>
        </div>
        <Button
          size="sm"
          variant="secondary"
          disabled={proxyQuery.isFetching}
          onClick={() => void proxyQuery.refetch()}
        >
          <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
          {proxyQuery.isFetching ? 'Retrying...' : 'Retry'}
        </Button>
      </div>
    );
  }

  return (
    <div className="flex flex-col gap-5">
      {/* Global Policy Summary */}
      <div className="grid grid-cols-2 gap-3 lg:grid-cols-4">
        <div className="rounded-xl border border-border-subtle bg-surface-1 p-4">
          <div className="text-xs font-medium text-ink-secondary">
            Residential Gateway
          </div>
          <div className="mt-2">
            <Badge
              variant={
                policy?.residential_gateway_configured ? 'success' : 'secondary'
              }
            >
              {policy?.residential_gateway_configured
                ? 'Configured'
                : 'Not Configured'}
            </Badge>
          </div>
        </div>

        <div className="rounded-xl border border-border-subtle bg-surface-1 p-4">
          <div className="text-xs font-medium text-ink-secondary">
            Sticky Session TTL
          </div>
          <div className="mt-1.5 text-xl font-bold tabular-nums text-ink-primary">
            {policy?.sticky_ttl_minutes != null
              ? `${policy.sticky_ttl_minutes} min`
              : '—'}
          </div>
        </div>

        <div className="rounded-xl border border-border-subtle bg-surface-1 p-4">
          <div className="text-xs font-medium text-ink-secondary">
            Challenge Quarantine
          </div>
          <div className="mt-1.5 text-xl font-bold tabular-nums text-ink-primary">
            {policy?.quarantine_minutes_challenge != null
              ? `${policy.quarantine_minutes_challenge} min`
              : '—'}
          </div>
        </div>

        <div className="rounded-xl border border-border-subtle bg-surface-1 p-4">
          <div className="text-xs font-medium text-ink-secondary">
            Network Quarantine
          </div>
          <div className="mt-1.5 text-xl font-bold tabular-nums text-ink-primary">
            {policy?.quarantine_minutes_network != null
              ? `${policy.quarantine_minutes_network} min`
              : '—'}
          </div>
        </div>
      </div>

      {/* Per-Source Routing Table */}
      <section
        aria-label="Per-Source Proxy Routing Rules"
        className="rounded-xl border border-border-subtle bg-surface-1 p-5"
      >
        <div className="mb-4 flex flex-wrap items-center justify-between gap-3">
          <div className="flex items-center gap-2">
            <Shield className="h-4 w-4 text-ink-secondary" aria-hidden="true" />
            <div>
              <h2 className="text-base font-semibold text-ink-primary">
                Per-Source Routing &amp; Lease Health
              </h2>
              <p className="text-xs text-ink-secondary">
                Environment-controlled proxy policies enforced per scraper source.
              </p>
            </div>
          </div>
          {groupedEntries.length > 1 && (
            <div
              role="group"
              aria-label="Filter proxy policy by source group"
              className="flex flex-wrap items-center gap-1.5"
            >
              <button
                type="button"
                aria-pressed={activeGroup === 'all'}
                onClick={() => setActiveGroup('all')}
                className={`inline-flex h-7 cursor-pointer items-center gap-1 rounded-full border px-2.5 text-xs font-medium transition-colors ${
                  activeGroup === 'all'
                    ? 'border-brand/50 bg-brand/15 text-ink-primary'
                    : 'border-border-subtle bg-surface-0 text-ink-secondary hover:border-border-strong hover:text-ink-primary'
                }`}
              >
                <span>All</span>
                <span className="text-[11px] text-ink-muted">
                  {sourceEntries.length}
                </span>
              </button>
              {groupedEntries.map((group) => (
                <button
                  key={group.key}
                  type="button"
                  aria-pressed={activeGroup === group.key}
                  onClick={() => setActiveGroup(group.key)}
                  className={`inline-flex h-7 cursor-pointer items-center gap-1 rounded-full border px-2.5 text-xs font-medium transition-colors ${
                    activeGroup === group.key
                      ? 'border-brand/50 bg-brand/15 text-ink-primary'
                      : 'border-border-subtle bg-surface-0 text-ink-secondary hover:border-border-strong hover:text-ink-primary'
                  }`}
                >
                  <span>{group.label}</span>
                  <span className="text-[11px] text-ink-muted">
                    {group.items.length}
                  </span>
                </button>
              ))}
            </div>
          )}
        </div>

        {sourceEntries.length === 0 ? (
          <p className="py-4 text-sm text-ink-muted">
            No source proxy policies reported.
          </p>
        ) : (
          <div className="overflow-x-auto">
            <table className="w-full border-collapse text-left text-sm">
              <thead className="border-b border-border-subtle text-xs text-ink-muted">
                <tr>
                  <th scope="col" className="py-2.5 pr-4 font-medium">Source</th>
                  <th scope="col" className="py-2.5 pr-4 font-medium">Routing Mode</th>
                  <th scope="col" className="py-2.5 pr-4 font-medium">Status</th>
                  <th scope="col" className="py-2.5 pr-4 font-medium">Active Leases</th>
                  <th scope="col" className="py-2.5 font-medium">Quarantined</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-border-subtle text-xs">
                {visibleGroups.map((group) => (
                  <React.Fragment key={group.key}>
                    {groupedEntries.length > 1 && (
                      <tr className="bg-surface-2/50">
                        <td
                          colSpan={5}
                          className="py-1.5 pr-4 text-[11px] font-semibold uppercase tracking-wide text-ink-secondary"
                        >
                          {group.label} ({group.items.length})
                        </td>
                      </tr>
                    )}
                    {group.items.map(({ source_site: sourceKey, entry }) => {
                      const rotatingForbidden =
                        'rotating_pool_forbidden' in entry
                          ? Boolean(entry.rotating_pool_forbidden)
                          : false;
                      const routing = formatRoutingMode(
                        entry.mode,
                        rotatingForbidden,
                      );
                      const activeLeases =
                        'active_lease_count' in entry
                          ? (entry.active_lease_count ?? 0)
                          : 0;
                      const quarantinedLeases =
                        'quarantined_lease_count' in entry
                          ? (entry.quarantined_lease_count ?? 0)
                          : 0;
                      const quarantinedTotal =
                        'quarantined_total' in entry
                          ? (entry.quarantined_total ?? 0)
                          : 0;

                      return (
                        <tr key={sourceKey}>
                          <td className="py-3 pr-4 font-medium text-ink-primary">
                            <div>
                              {formatSourceDisplayLabel(
                                sourceKey,
                                sourceCatalog,
                              )}
                            </div>
                            {rotatingForbidden && (
                              <div className="mt-0.5 text-[11px] text-ink-muted">
                                Rotating pool forbidden
                              </div>
                            )}
                          </td>
                          <td className="py-3 pr-4">
                            <div className="flex flex-wrap items-center gap-1.5">
                              <Badge variant={routing.variant}>
                                {routing.label}
                              </Badge>
                              <span className="font-mono text-[11px] text-ink-muted">
                                {routing.code}
                              </span>
                            </div>
                          </td>
                          <td className="py-3 pr-4">
                            <Badge
                              variant={
                                entry.configured ? 'success' : 'secondary'
                              }
                            >
                              {entry.configured ? 'Configured' : 'Direct'}
                            </Badge>
                          </td>
                          <td className="py-3 pr-4 font-mono text-ink-primary">
                            {activeLeases}
                          </td>
                          <td className="py-3">
                            <span
                              className={
                                quarantinedLeases > 0
                                  ? 'font-mono font-medium text-status-warning'
                                  : 'font-mono text-ink-secondary'
                              }
                            >
                              {quarantinedLeases}
                            </span>
                            {quarantinedTotal > 0 && (
                              <span className="ml-1.5 text-[11px] text-ink-muted">
                                ({quarantinedTotal} total)
                              </span>
                            )}
                          </td>
                        </tr>
                      );
                    })}
                  </React.Fragment>
                ))}
              </tbody>
            </table>
          </div>
        )}

        <TechnicalDetails label="Technical Details" className="mt-4">
          <dl className="grid grid-cols-[auto_1fr] gap-x-4 gap-y-1.5">
            {sourceEntries.map(({ source_site: sourceKey, entry }) => (
              <div key={sourceKey} className="contents">
                <dt className="text-ink-muted">
                  {formatSourceDisplayLabel(sourceKey, sourceCatalog)} endpoint
                </dt>
                <dd className="min-w-0 break-all font-mono text-ink-primary">
                  {('endpoint' in entry ? entry.endpoint : null) ||
                    'Direct / none'}
                </dd>
              </div>
            ))}
          </dl>
        </TechnicalDetails>
      </section>
    </div>
  );
}
