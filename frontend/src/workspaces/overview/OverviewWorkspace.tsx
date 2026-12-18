import * as React from 'react';
import { useRouter } from '@tanstack/react-router';
import {
  AlertCircle,
  AlertTriangle,
  ArrowRight,
  RefreshCw,
} from 'lucide-react';
import {
  Bar,
  BarChart,
  Cell,
  Pie,
  PieChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts';
import { Badge, Button } from '@/components/ui';
import { useMediaQuery } from '@/lib/useMediaQuery';
import {
  useManualActionCrawlTasksQuery,
  useOverviewAiQuery,
  useOverviewFacetsQuery,
  useOverviewSkillsQuery,
  useOverviewStatsQuery,
  usePendingLeadsSummaryQuery,
} from './useOverview';
import {
  extractOverviewErrorMessage,
  formatCompactAxisLabel,
  formatRegionLabel,
  formatSourceLabel,
  resolveOverviewChartLayout,
  type RegionChartDatum,
  type SkillChartDatum,
  type SourceChartDatum,
} from './types';

export interface OverviewWorkspaceProps {
  onNavigate?: (to: string, search?: Record<string, unknown>) => void;
}

const SOURCE_BAR_COLORS = [
  '#6aa5ff',
  '#4fbf8b',
  '#d8a657',
  '#a78bfa',
  '#38bdf8',
  '#f472b6',
  '#94a3b8',
];

const REGION_PIE_COLORS: Record<string, string> = {
  HK: '#6aa5ff',
  SG: '#4fbf8b',
};

const FALLBACK_PIE_COLORS = ['#d8a657', '#a78bfa', '#94a3b8'];

const TOOLTIP_CONTENT_STYLE: React.CSSProperties = {
  backgroundColor: '#17191d',
  border: '1px solid rgba(255, 255, 255, 0.16)',
  borderRadius: '8px',
  color: '#f4f6f8',
  fontSize: '12px',
};

interface RouterLike {
  navigate?: (options: {
    to: string;
    search?: Record<string, unknown>;
  }) => Promise<void> | void;
}

export function OverviewWorkspace({
  onNavigate,
}: OverviewWorkspaceProps = {}) {
  const router = useRouter({ warn: false }) as RouterLike | undefined;

  const statsQuery = useOverviewStatsQuery();
  const aiQuery = useOverviewAiQuery();
  const skillsQuery = useOverviewSkillsQuery();
  const facetsQuery = useOverviewFacetsQuery();
  const manualCrawlQuery = useManualActionCrawlTasksQuery();
  const pendingLeadsQuery = usePendingLeadsSummaryQuery();

  const navigateTo = React.useCallback(
    (to: string, search?: Record<string, unknown>) => {
      if (onNavigate) {
        onNavigate(to, search);
        return;
      }
      if (router && typeof router.navigate === 'function') {
        void router.navigate({ to, search });
      }
    },
    [onNavigate, router],
  );

  const failedAiJobs = Number(aiQuery.data?.failed_jobs ?? 0);
  const manualActionCrawlRuns = Number(manualCrawlQuery.data?.total ?? 0);
  const pendingLeadsCount = Number(
    pendingLeadsQuery.data?.counts_by_status?.pending_review ??
      pendingLeadsQuery.data?.total ??
      0,
  );

  const isCompactViewport = useMediaQuery('(width < 40rem)');
  const chartLayout = resolveOverviewChartLayout(isCompactViewport);

  const hasActionableAlerts =
    failedAiJobs > 0 || manualActionCrawlRuns > 0 || pendingLeadsCount > 0;

  const topSkills = React.useMemo<SkillChartDatum[]>(() => {
    const raw = skillsQuery.data?.skills ?? [];
    return raw.slice(0, 12).map((item) => ({
      code: item.code,
      name: item.name,
      category: item.category,
      count: item.count,
      prevalence: item.prevalence,
    }));
  }, [skillsQuery.data]);

  const sourceBreakdown = React.useMemo<SourceChartDatum[]>(() => {
    const raw = facetsQuery.data?.sources ?? [];
    return raw
      .filter((item) => item.count > 0)
      .map((item) => ({
        id: item.id,
        label: formatSourceLabel(item.id, item.label),
        count: item.count,
      }))
      .sort((a, b) => b.count - a.count);
  }, [facetsQuery.data]);

  const regionBreakdown = React.useMemo<RegionChartDatum[]>(() => {
    const raw = facetsQuery.data?.countries ?? [];
    const nonZero = raw.filter((item) => item.count > 0);
    const total = nonZero.reduce((sum, item) => sum + item.count, 0);
    return nonZero
      .map((item) => {
        const normalizedId = item.id.trim().toUpperCase();
        return {
          id: normalizedId,
          label: formatRegionLabel(normalizedId, item.label),
          count: item.count,
          share: total > 0 ? Math.round((item.count / total) * 100) : 0,
        };
      })
      .sort((a, b) => b.count - a.count);
  }, [facetsQuery.data]);

  const primaryLoadError =
    statsQuery.error ||
    skillsQuery.error ||
    facetsQuery.error ||
    aiQuery.error ||
    manualCrawlQuery.error ||
    pendingLeadsQuery.error;

  const isRetryingPrimary =
    (statsQuery.isFetching && Boolean(statsQuery.error)) ||
    (skillsQuery.isFetching && Boolean(skillsQuery.error)) ||
    (facetsQuery.isFetching && Boolean(facetsQuery.error)) ||
    (aiQuery.isFetching && Boolean(aiQuery.error)) ||
    (manualCrawlQuery.isFetching && Boolean(manualCrawlQuery.error)) ||
    (pendingLeadsQuery.isFetching && Boolean(pendingLeadsQuery.error));

  const activeJobsCount = statsQuery.data?.total_jobs;
  const enrichedJobsCount = statsQuery.data?.enriched_jobs;
  const pendingAiCount =
    statsQuery.data?.pending_enrichment ?? aiQuery.data?.pending_jobs;
  const skillMatchRate = skillsQuery.data?.match_coverage;

  const handleRetryAll = () => {
    if (statsQuery.error) void statsQuery.refetch();
    if (aiQuery.error) void aiQuery.refetch();
    if (skillsQuery.error) void skillsQuery.refetch();
    if (facetsQuery.error) void facetsQuery.refetch();
    if (manualCrawlQuery.error) void manualCrawlQuery.refetch();
    if (pendingLeadsQuery.error) void pendingLeadsQuery.refetch();
  };

  return (
    <section className="flex flex-col gap-6">
      <header className="flex flex-col gap-1 border-b border-border-subtle pb-4">
        <h1 className="text-2xl font-bold tracking-tight text-ink-primary">
          Overview
        </h1>
        <p className="text-sm text-ink-secondary">
          Published corpus coverage, skill prevalence, and actionable pipeline alerts across
          Hong Kong and Singapore.
        </p>
      </header>

      {/* Real API failure alert only */}
      {primaryLoadError && (
        <div
          role="alert"
          className="flex flex-wrap items-center justify-between gap-3 rounded-lg border border-status-danger/40 bg-status-danger/10 p-3.5 text-sm text-ink-primary"
        >
          <div className="flex items-center gap-2">
            <AlertCircle
              className="h-4 w-4 shrink-0 text-status-danger"
              aria-hidden="true"
            />
            <span>{extractOverviewErrorMessage(primaryLoadError)}</span>
          </div>
          <Button
            size="sm"
            variant="secondary"
            disabled={isRetryingPrimary}
            onClick={handleRetryAll}
          >
            <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
            {isRetryingPrimary ? 'Retrying...' : 'Retry'}
          </Button>
        </div>
      )}

      {/* Exception-First Operational Alert Strip — rendered ONLY when actionable items exist */}
      {hasActionableAlerts && (
        <div
          role="region"
          aria-label="Actionable Alerts"
          className="flex flex-wrap items-center gap-2.5 rounded-xl border border-status-warning/40 bg-status-warning/10 px-4 py-3"
        >
          <div className="flex items-center gap-2 text-xs font-semibold uppercase tracking-wider text-status-warning">
            <AlertTriangle className="h-4 w-4 shrink-0" aria-hidden="true" />
            <span>Needs Attention</span>
          </div>

          <div className="flex flex-wrap items-center gap-2">
            {failedAiJobs > 0 && (
              <button
                type="button"
                onClick={() => navigateTo('/ai-leads', { tab: 'jobs' })}
                className="inline-flex items-center gap-1.5 rounded-lg border border-status-warning/40 bg-surface-1 px-3 py-1.5 text-xs font-medium text-ink-primary transition-colors hover:border-brand hover:text-brand cursor-pointer"
              >
                <span>
                  {failedAiJobs} failed AI enrichment job
                  {failedAiJobs === 1 ? '' : 's'}
                </span>
                <ArrowRight className="h-3.5 w-3.5" aria-hidden="true" />
              </button>
            )}

            {manualActionCrawlRuns > 0 && (
              <button
                type="button"
                onClick={() => navigateTo('/collection', { tab: 'runs' })}
                className="inline-flex items-center gap-1.5 rounded-lg border border-status-warning/40 bg-surface-1 px-3 py-1.5 text-xs font-medium text-ink-primary transition-colors hover:border-brand hover:text-brand cursor-pointer"
              >
                <span>
                  {manualActionCrawlRuns} crawl run
                  {manualActionCrawlRuns === 1 ? ' needs' : 's need'} manual action
                </span>
                <ArrowRight className="h-3.5 w-3.5" aria-hidden="true" />
              </button>
            )}

            {pendingLeadsCount > 0 && (
              <button
                type="button"
                onClick={() => navigateTo('/ai-leads', { tab: 'leads' })}
                className="inline-flex items-center gap-1.5 rounded-lg border border-brand/40 bg-surface-1 px-3 py-1.5 text-xs font-medium text-ink-primary transition-colors hover:border-brand hover:text-brand cursor-pointer"
              >
                <span>
                  {pendingLeadsCount} hiring lead
                  {pendingLeadsCount === 1 ? '' : 's'} pending review
                </span>
                <ArrowRight className="h-3.5 w-3.5" aria-hidden="true" />
              </button>
            )}
          </div>
        </div>
      )}

      {/* Plain KPI Cards */}
      <div className="grid grid-cols-2 gap-3 sm:gap-4 lg:grid-cols-4">
        <div className="min-w-0 rounded-xl border border-border-subtle bg-surface-1 p-3.5 sm:p-5">
          <div className="text-xs font-medium text-ink-secondary">
            Published Jobs
          </div>
          <div className="mt-2 truncate text-2xl font-bold tabular-nums text-ink-primary sm:text-3xl">
            {activeJobsCount !== undefined
              ? activeJobsCount.toLocaleString()
              : '—'}
          </div>
        </div>

        <div className="min-w-0 rounded-xl border border-border-subtle bg-surface-1 p-3.5 sm:p-5">
          <div className="text-xs font-medium text-ink-secondary">Enriched</div>
          <div className="mt-2 truncate text-2xl font-bold tabular-nums text-ink-primary sm:text-3xl">
            {enrichedJobsCount !== undefined
              ? enrichedJobsCount.toLocaleString()
              : '—'}
          </div>
        </div>

        <div className="min-w-0 rounded-xl border border-border-subtle bg-surface-1 p-3.5 sm:p-5">
          <div className="text-xs font-medium text-ink-secondary">
            Pending AI
          </div>
          <div className="mt-2 truncate text-2xl font-bold tabular-nums text-ink-primary sm:text-3xl">
            {pendingAiCount !== undefined
              ? pendingAiCount.toLocaleString()
              : '—'}
          </div>
        </div>

        <div className="min-w-0 rounded-xl border border-border-subtle bg-surface-1 p-3.5 sm:p-5">
          <div className="text-xs font-medium text-ink-secondary">
            Skill Match Rate
          </div>
          <div className="mt-2 truncate text-2xl font-bold tabular-nums text-brand sm:text-3xl">
            {skillMatchRate !== undefined ? `${skillMatchRate}%` : '—'}
          </div>
        </div>
      </div>

      {/* Charts Grid */}
      <div className="grid grid-cols-1 gap-5 xl:grid-cols-3">
        {/* Top Skills Horizontal BarChart */}
        <article className="min-w-0 flex flex-col gap-4 rounded-xl border border-border-subtle bg-surface-1 p-4 sm:p-5 xl:col-span-2">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div className="min-w-0">
              <h2 className="text-base font-semibold text-ink-primary">
                Top Skills
              </h2>
              <p className="text-xs text-ink-secondary">
                Click any skill to filter Jobs immediately.
              </p>
            </div>
            <Badge variant="secondary" className="shrink-0">
              {topSkills.length} shown
            </Badge>
          </div>

          {topSkills.length === 0 ? (
            <p className="py-8 text-center text-sm text-ink-muted">
              No skill rankings available yet.
            </p>
          ) : (
            <>
              <div className="h-80 w-full">
                <ResponsiveContainer width="100%" height="100%">
                  <BarChart
                    data={topSkills}
                    layout="vertical"
                    margin={chartLayout.skillsMargin}
                  >
                    <XAxis
                      type="number"
                      stroke="#a0aab9"
                      fontSize={12}
                      tickLine={false}
                    />
                    <YAxis
                      type="category"
                      dataKey="name"
                      width={chartLayout.skillsAxisWidth}
                      interval={0}
                      stroke="#a7afbc"
                      fontSize={chartLayout.axisFontSize}
                      tickLine={false}
                      tickFormatter={(val) =>
                        formatCompactAxisLabel(
                          val,
                          chartLayout.skillsMaxTickChars,
                        )
                      }
                    />
                    <Tooltip
                      cursor={{ fill: 'rgba(106, 165, 255, 0.08)' }}
                      contentStyle={TOOLTIP_CONTENT_STYLE}
                      itemStyle={{ color: '#f4f6f8' }}
                      labelStyle={{ color: '#cbd5e1' }}
                    />
                    <Bar
                      dataKey="count"
                      name="Jobs"
                      fill="#6aa5ff"
                      minPointSize={4}
                      radius={[0, 4, 4, 0]}
                      className="cursor-pointer"
                      onClick={(entry) => {
                        const code =
                          entry &&
                          typeof entry === 'object' &&
                          'code' in entry &&
                          typeof entry.code === 'string'
                            ? entry.code
                            : null;
                        if (code) {
                          navigateTo('/jobs', { skill_ids: code });
                        }
                      }}
                    >
                      {topSkills.map((skill, index) => (
                        <Cell
                          key={skill.code}
                          fill={index === 0 ? '#6aa5ff' : '#4a85df'}
                        />
                      ))}
                    </Bar>
                  </BarChart>
                </ResponsiveContainer>
              </div>

              <div className="flex flex-wrap gap-1.5 border-t border-border-subtle pt-3">
                {topSkills.map((skill) => (
                  <button
                    key={skill.code}
                    type="button"
                    onClick={() =>
                      navigateTo('/jobs', { skill_ids: skill.code })
                    }
                    className="inline-flex items-center gap-1.5 rounded-full border border-border-subtle bg-surface-0 px-2.5 py-1 text-xs text-ink-secondary transition-colors hover:border-brand hover:text-ink-primary cursor-pointer"
                  >
                    <span>{skill.name}</span>
                    <span className="font-mono text-[11px] text-ink-muted">
                      {skill.count}
                    </span>
                  </button>
                ))}
              </div>
            </>
          )}
        </article>

        {/* HK vs SG Regions PieChart */}
        <article className="min-w-0 flex flex-col gap-4 rounded-xl border border-border-subtle bg-surface-1 p-4 sm:p-5">
          <div>
            <h2 className="text-base font-semibold text-ink-primary">
              HK vs SG Regions
            </h2>
            <p className="text-xs text-ink-secondary">
              Click a region to filter Jobs by market.
            </p>
          </div>

          {regionBreakdown.length === 0 ? (
            <p className="py-8 text-center text-sm text-ink-muted">
              No regional distribution available yet.
            </p>
          ) : (
            <>
              <div className="h-56 w-full">
                <ResponsiveContainer width="100%" height="100%">
                  <PieChart>
                    <Pie
                      data={regionBreakdown}
                      dataKey="count"
                      nameKey="label"
                      cx="50%"
                      cy="50%"
                      innerRadius={48}
                      outerRadius={80}
                      paddingAngle={2}
                      className="cursor-pointer"
                      onClick={(entry) => {
                        const country =
                          entry &&
                          typeof entry === 'object' &&
                          'id' in entry &&
                          typeof entry.id === 'string'
                            ? entry.id
                            : null;
                        if (country) {
                          navigateTo('/jobs', { country });
                        }
                      }}
                    >
                      {regionBreakdown.map((region, index) => (
                        <Cell
                          key={region.id}
                          fill={
                            REGION_PIE_COLORS[region.id] ??
                            FALLBACK_PIE_COLORS[
                              index % FALLBACK_PIE_COLORS.length
                            ]
                          }
                        />
                      ))}
                    </Pie>
                    <Tooltip
                      contentStyle={TOOLTIP_CONTENT_STYLE}
                      itemStyle={{ color: '#f4f6f8' }}
                      labelStyle={{ color: '#cbd5e1' }}
                    />
                  </PieChart>
                </ResponsiveContainer>
              </div>

              <div className="flex flex-col gap-2 border-t border-border-subtle pt-3">
                {regionBreakdown.map((region, index) => {
                  const swatch =
                    REGION_PIE_COLORS[region.id] ??
                    FALLBACK_PIE_COLORS[index % FALLBACK_PIE_COLORS.length];
                  return (
                    <button
                      key={region.id}
                      type="button"
                      onClick={() =>
                        navigateTo('/jobs', { country: region.id })
                      }
                      className="flex items-center justify-between rounded-lg border border-border-subtle bg-surface-0 px-3 py-2 text-xs transition-colors hover:border-brand cursor-pointer"
                    >
                      <span className="inline-flex items-center gap-2 font-medium text-ink-primary">
                        <span
                          className="h-2.5 w-2.5 rounded-full"
                          style={{ backgroundColor: swatch }}
                          aria-hidden="true"
                        />
                        {region.label}
                      </span>
                      <span className="font-mono text-ink-secondary">
                        {region.count.toLocaleString()} ({region.share}%)
                      </span>
                    </button>
                  );
                })}
              </div>
            </>
          )}
        </article>
      </div>

      {/* Jobs by Source BarChart */}
      <article className="min-w-0 flex flex-col gap-4 rounded-xl border border-border-subtle bg-surface-1 p-4 sm:p-5">
        <div>
          <h2 className="text-base font-semibold text-ink-primary">
            Jobs by Source
          </h2>
          <p className="text-xs text-ink-secondary">
            Click a source bar or pill to browse listings from that board.
          </p>
        </div>

        {sourceBreakdown.length === 0 ? (
          <p className="py-8 text-center text-sm text-ink-muted">
            No source distribution available yet.
          </p>
        ) : (
          <>
            <div
              className="w-full"
              style={{
                height: `${Math.max(256, sourceBreakdown.length * 26)}px`,
              }}
            >
              <ResponsiveContainer width="100%" height="100%">
                <BarChart
                  data={sourceBreakdown}
                  layout="vertical"
                  margin={chartLayout.sourcesMargin}
                >
                  <XAxis
                    type="number"
                    scale="sqrt"
                    domain={[0, 'auto']}
                    stroke="#a0aab9"
                    fontSize={12}
                    tickLine={false}
                  />
                  <YAxis
                    type="category"
                    dataKey="label"
                    width={chartLayout.sourcesAxisWidth}
                    interval={0}
                    stroke="#a7afbc"
                    fontSize={chartLayout.axisFontSize}
                    tickLine={false}
                    tickFormatter={(val) =>
                      formatCompactAxisLabel(
                        val,
                        chartLayout.sourcesMaxTickChars,
                      )
                    }
                  />
                  <Tooltip
                    cursor={{ fill: 'rgba(106, 165, 255, 0.08)' }}
                    contentStyle={TOOLTIP_CONTENT_STYLE}
                    itemStyle={{ color: '#f4f6f8' }}
                    labelStyle={{ color: '#cbd5e1' }}
                  />
                  <Bar
                    dataKey="count"
                    name="Jobs"
                    fill="#6aa5ff"
                    minPointSize={4}
                    radius={[0, 4, 4, 0]}
                    className="cursor-pointer"
                    onClick={(entry) => {
                      const sourceId =
                        entry &&
                        typeof entry === 'object' &&
                        'id' in entry &&
                        typeof entry.id === 'string'
                          ? entry.id
                          : null;
                      if (sourceId) {
                        navigateTo('/jobs', { source_site: sourceId });
                      }
                    }}
                  >
                    {sourceBreakdown.map((source, index) => (
                      <Cell
                        key={source.id}
                        fill={
                          SOURCE_BAR_COLORS[index % SOURCE_BAR_COLORS.length]
                        }
                      />
                    ))}
                  </Bar>
                </BarChart>
              </ResponsiveContainer>
            </div>

            <div className="flex flex-wrap gap-2 border-t border-border-subtle pt-3">
              {sourceBreakdown.map((source, index) => (
                <button
                  key={source.id}
                  type="button"
                  onClick={() =>
                    navigateTo('/jobs', { source_site: source.id })
                  }
                  className="inline-flex items-center gap-2 rounded-lg border border-border-subtle bg-surface-0 px-3 py-1.5 text-xs font-medium text-ink-primary transition-colors hover:border-brand cursor-pointer"
                >
                  <span
                    className="h-2 w-2 rounded-full"
                    style={{
                      backgroundColor:
                        SOURCE_BAR_COLORS[index % SOURCE_BAR_COLORS.length],
                    }}
                    aria-hidden="true"
                  />
                  <span>{source.label}</span>
                  <span className="font-mono text-ink-muted">
                    {source.count.toLocaleString()}
                  </span>
                </button>
              ))}
            </div>
          </>
        )}
      </article>
    </section>
  );
}

export default OverviewWorkspace;
