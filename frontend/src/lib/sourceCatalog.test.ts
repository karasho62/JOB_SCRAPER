import * as React from 'react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render, screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  CAPABILITIES_QUERY_KEY,
  FALLBACK_SOURCE_CATALOG,
  NON_SOURCE_ORIGINS,
  OTHER_ORIGINS_GROUP_KEY,
  SOURCE_GROUP_LABELS,
  SOURCE_GROUP_ORDER,
  formatSourceDisplayLabel,
  getFallbackAllowedProxyModes,
  getFallbackPacingPresets,
  groupSources,
  isBrowserBackedSourceKey,
  mergeCapabilitiesIntoSourceCatalog,
  useRuntimeCapabilitiesQuery as useSharedRuntimeCapabilitiesQuery,
  useSourceCatalog,
} from './sourceCatalog';
import {
  DEFAULT_AI_POLL_INTERVAL_MS,
  resolveAiPollInterval,
  useAiCapabilitiesQuery,
} from '@/workspaces/aiLeads/useAiLeads';
import {
  useProxyPolicyQuery as useSettingsProxyPolicyQuery,
  useRuntimeCapabilitiesQuery as useSettingsCapabilitiesQuery,
} from '@/workspaces/settings/useSettings';
import {
  ACTIVE_COLLECTION_POLL_INTERVAL_MS,
  resolveCollectionPollInterval,
  useProxyPolicyQuery as useCollectionProxyPolicyQuery,
} from '@/workspaces/collection/useCollectionQueries';

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });
}

function CatalogProbe() {
  const catalog = useSourceCatalog();
  return React.createElement(
    'div',
    null,
    React.createElement('div', { 'data-testid': 'count' }, catalog.sources.length),
    React.createElement(
      'div',
      { 'data-testid': 'live' },
      catalog.isLive ? 'live' : 'fallback',
    ),
    React.createElement(
      'div',
      { 'data-testid': 'groups' },
      catalog.groups.map((g) => `${g.key}:${g.label}`).join('|'),
    ),
    React.createElement(
      'ul',
      null,
      catalog.sources.map((src) =>
        React.createElement(
          'li',
          { key: src.key, 'data-testid': `src-${src.key}` },
          `${src.label} [${src.group}] (${src.isBrowserBacked ? 'browser' : 'http'})`,
        ),
      ),
    ),
  );
}

describe('sourceCatalog', () => {
  afterEach(() => {
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });

  it('provides all 30 active sources across 3 canonical groups plus 2 non-source origins', () => {
    expect(SOURCE_GROUP_ORDER).toEqual(['boards', 'ecosystems', 'agencies']);
    expect(SOURCE_GROUP_LABELS).toEqual({
      boards: 'Job Boards',
      ecosystems: 'HK Public & Tech Ecosystems',
      agencies: 'Recruitment Agencies',
    });

    expect(FALLBACK_SOURCE_CATALOG.sources).toHaveLength(30);
    expect(NON_SOURCE_ORIGINS.map((o) => o.key)).toEqual([
      'manual',
      'social_post',
    ]);

    const grouped = groupSources(FALLBACK_SOURCE_CATALOG.sources);
    expect(grouped.map((g) => [g.key, g.label, g.items.length])).toEqual([
      ['boards', 'Job Boards', 15],
      ['ecosystems', 'HK Public & Tech Ecosystems', 5],
      ['agencies', 'Recruitment Agencies', 10],
    ]);

    // Every source key is unique and indexed in byKey
    const keys = FALLBACK_SOURCE_CATALOG.sources.map((s) => s.key);
    expect(new Set(keys).size).toBe(30);
    for (const key of keys) {
      expect(FALLBACK_SOURCE_CATALOG.byKey[key]?.key).toBe(key);
    }
  });

  it('accurately identifies browser-backed vs HTTP-only sources, display labels, pacing presets, and proxy modes', () => {
    const browserSources = FALLBACK_SOURCE_CATALOG.sources
      .filter((s) => isBrowserBackedSourceKey(s.key))
      .map((s) => s.key);
    const httpSources = FALLBACK_SOURCE_CATALOG.sources
      .filter((s) => !isBrowserBackedSourceKey(s.key))
      .map((s) => s.key);

    expect(browserSources).toEqual([
      'jobsdb',
      'ctgoodjobs',
      'offertoday',
      'jobstreet_sg',
      'jump_mingpao',
      'wellfound',
      'cyberport',
      'robert_walters',
      'ambition_hk',
    ]);
    expect(httpSources).toHaveLength(21);
    expect(isBrowserBackedSourceKey('ambition_hk')).toBe(true);
    expect(FALLBACK_SOURCE_CATALOG.byKey.ambition_hk).toMatchObject({
      transport: 'browser',
      isBrowserBacked: true,
      defaultMaxPages: 5,
      defaultRunPageCap: 150,
      supportedCrawlModes: ['headless', 'headed'],
      defaultCrawlMode: 'headless',
    });
    expect(isBrowserBackedSourceKey('linkedin')).toBe(false);
    expect(isBrowserBackedSourceKey('hkstp')).toBe(false);
    expect(isBrowserBackedSourceKey('michael_page')).toBe(false);
    expect(isBrowserBackedSourceKey('unknown_future')).toBe(false);

    // Display labels (canonical vs originLabel vs non-source origins)
    expect(formatSourceDisplayLabel('jobsdb')).toBe('JobsDB');
    expect(formatSourceDisplayLabel('ctgoodjobs')).toBe('CTgoodjobs');
    expect(
      formatSourceDisplayLabel('ctgoodjobs', undefined, {
        useOriginLabel: true,
      }),
    ).toBe('CTGoodJobs');
    expect(formatSourceDisplayLabel('linkedin')).toBe('LinkedIn');
    expect(formatSourceDisplayLabel('gov_csb')).toBe(
      'HKSAR Civil Service (CSB)',
    );
    expect(formatSourceDisplayLabel('michael_page')).toBe('Michael Page HK');
    expect(formatSourceDisplayLabel('manual')).toBe('Manual');
    expect(formatSourceDisplayLabel('social_post')).toBe('Social Post');
    expect(
      formatSourceDisplayLabel('social_post', undefined, {
        pluralSocialPost: true,
      }),
    ).toBe('Social Posts');
    expect(formatSourceDisplayLabel(null, undefined, { emptyFallback: 'Source' })).toBe(
      'Source',
    );

    // Pacing presets cover all 30 sources matching registry.py
    const polite = getFallbackPacingPresets('polite');
    const balanced = getFallbackPacingPresets('balanced');
    expect(Object.keys(polite)).toHaveLength(30);
    expect(Object.keys(balanced)).toHaveLength(30);
    expect(polite.jobsdb.interval_min_seconds).toBe(4);
    expect(polite.gov_csb.interval_min_seconds).toBe(0.5);
    expect(balanced.gov_csb.interval_max_seconds).toBe(0.5);
    expect(balanced.linkedin.detail_concurrency).toBe(4);
    expect(balanced.robert_walters.detail_concurrency).toBe(2);
    expect(balanced.ambition_hk.detail_concurrency).toBe(2);
    expect(balanced.ambition_hk.listing_concurrency).toBe(1);
    expect(polite.ambition_hk.interval_min_seconds).toBe(3.5);
    expect(balanced.michael_page.detail_concurrency).toBe(4);

    // Allowed proxy modes cover all 30 sources
    const proxyModes = getFallbackAllowedProxyModes();
    expect(Object.keys(proxyModes)).toHaveLength(30);
    expect(proxyModes.jobsdb).toEqual(['direct', 'sticky_session']);
    expect(proxyModes.ctgoodjobs).toEqual(['direct', 'rotating_request']);
    expect(proxyModes.offertoday).toEqual(['direct', 'direct_or_static_only']);
    expect(proxyModes.michael_page).toEqual(['direct', 'rotating_request']);
    expect(proxyModes.robert_walters).toEqual(['direct', 'sticky_session']);
    expect(proxyModes.ambition_hk).toEqual(['direct', 'sticky_session']);
  });

  it('groups heterogeneous items and places non-source origins under Other Origins', () => {
    const grouped = groupSources(
      [
        { id: 'jobsdb' },
        { source_site: 'hkstp' },
        { value: 'michael_page' },
        { id: 'manual' },
        { id: 'social_post' },
      ],
      FALLBACK_SOURCE_CATALOG,
      { includeOtherGroup: true },
    );

    expect(grouped.map((g) => g.key)).toEqual([
      'boards',
      'ecosystems',
      'agencies',
      OTHER_ORIGINS_GROUP_KEY,
    ]);
    expect(grouped[3].label).toBe('Other Origins');
    expect(grouped[3].items.map((item) => item.id)).toEqual([
      'manual',
      'social_post',
    ]);
  });

  it('dynamically merges live /api/capabilities sources including a synthetic 31st backend source', async () => {
    const merged = mergeCapabilitiesIntoSourceCatalog({
      source_groups: [
        { key: 'boards', label: 'Job Boards' },
        { key: 'ecosystems', label: 'HK Public & Tech Ecosystems' },
        { key: 'agencies', label: 'Recruitment Agencies' },
      ],
      sources: {
        jobsdb: {
          label: 'JobsDB HK',
          supported_crawl_modes: ['headless', 'headed'],
        },
        future_talent_hk: {
          label: 'Future Talent HK',
          group: 'ecosystems',
          country_code: 'HK',
          transport: 'http',
          is_browser_backed: false,
          supported_crawl_modes: ['headless'],
          default_crawl_mode: 'headless',
          default_max_pages: 4,
          payload_hydrates_detail: true,
        },
      },
    });

    expect(merged.isLive).toBe(true);
    expect(merged.sources).toHaveLength(31);
    expect(merged.byKey.jobsdb.label).toBe('JobsDB HK');
    expect(merged.byKey.future_talent_hk).toMatchObject({
      key: 'future_talent_hk',
      label: 'Future Talent HK',
      group: 'ecosystems',
      groupLabel: 'HK Public & Tech Ecosystems',
      isBrowserBacked: false,
      payloadHydratesDetail: true,
      defaultMaxPages: 4,
      supportedCrawlModes: ['headless'],
    });
    expect(formatSourceDisplayLabel('future_talent_hk', merged)).toBe(
      'Future Talent HK',
    );
    expect(isBrowserBackedSourceKey('future_talent_hk', merged)).toBe(false);

    // Also verify live React hook hydration via GET /api/capabilities
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url === '/api/capabilities') {
        return jsonResponse({
          source_groups: [
            { key: 'boards', label: 'Job Boards' },
            { key: 'ecosystems', label: 'HK Public & Tech Ecosystems' },
            { key: 'agencies', label: 'Recruitment Agencies' },
          ],
          sources: {
            spencer_stuart_hk: {
              label: 'Spencer Stuart HK',
              group: 'agencies',
              is_agency: true,
              transport: 'browser',
              is_browser_backed: true,
              supported_crawl_modes: ['headless', 'headed'],
            },
          },
        });
      }
      return jsonResponse({ detail: 'not found' }, 404);
    });
    vi.stubGlobal('fetch', fetchMock);

    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    });

    render(
      React.createElement(
        QueryClientProvider,
        { client: queryClient },
        React.createElement(CatalogProbe),
      ),
    );

    // Initial synchronous paint has 30 fallback sources with zero flash
    expect(screen.getByTestId('count')).toHaveTextContent('30');
    expect(screen.getByTestId('live')).toHaveTextContent('fallback');

    // Once /api/capabilities resolves, synthetic 31st source merges automatically
    await waitFor(() => {
      expect(screen.getByTestId('count')).toHaveTextContent('31');
    });
    expect(screen.getByTestId('live')).toHaveTextContent('live');
    expect(screen.getByTestId('src-spencer_stuart_hk')).toHaveTextContent(
      'Spencer Stuart HK [agencies] (browser)',
    );
  });

  it('deduplicates GET /api/capabilities across sourceCatalog, aiLeads, settings, and collection proxy fallback onto a single cached request', async () => {
    expect(CAPABILITIES_QUERY_KEY).toEqual(['capabilities']);

    let capabilitiesFetchCount = 0;
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url === '/api/settings/proxy-policy') {
        return jsonResponse({ detail: 'Not Found' }, 404);
      }
      if (url === '/api/capabilities') {
        capabilitiesFetchCount += 1;
        return jsonResponse({
          source_groups: [
            { key: 'boards', label: 'Job Boards' },
            { key: 'ecosystems', label: 'HK Public & Tech Ecosystems' },
            { key: 'agencies', label: 'Recruitment Agencies' },
          ],
          sources: {
            spencer_stuart_hk: {
              label: 'Spencer Stuart HK',
              group: 'agencies',
              is_agency: true,
              transport: 'http',
            },
          },
          ai: {
            companies: {
              available: true,
              is_ready: true,
              provider: 'gemini',
            },
          },
          orchestration: {
            enabled: true,
            available: true,
            running: true,
          },
          proxy_policy: {
            residential_gateway_configured: true,
            sources: {
              jobsdb: {
                mode: 'sticky_session',
                configured: true,
              },
            },
          },
        });
      }
      return jsonResponse({ detail: 'not found' }, 404);
    });
    vi.stubGlobal('fetch', fetchMock);

    function MultiConsumerProbe() {
      const catalog = useSourceCatalog();
      const sharedCaps = useSharedRuntimeCapabilitiesQuery();
      const aiCaps = useAiCapabilitiesQuery();
      const settingsCaps = useSettingsCapabilitiesQuery();
      const settingsProxy = useSettingsProxyPolicyQuery();
      const collectionProxy = useCollectionProxyPolicyQuery();

      return React.createElement(
        'div',
        null,
        React.createElement(
          'div',
          { 'data-testid': 'catalog-has-31st' },
          catalog.byKey.spencer_stuart_hk ? 'yes' : 'no',
        ),
        React.createElement(
          'div',
          { 'data-testid': 'shared-loaded' },
          sharedCaps.data ? 'yes' : 'no',
        ),
        React.createElement(
          'div',
          { 'data-testid': 'ai-provider' },
          aiCaps.data?.ai?.companies?.provider ?? 'none',
        ),
        React.createElement(
          'div',
          { 'data-testid': 'orchestration-running' },
          settingsCaps.data?.orchestration?.running ? 'running' : 'stopped',
        ),
        React.createElement(
          'div',
          { 'data-testid': 'settings-proxy-mode' },
          settingsProxy.data?.sources?.jobsdb?.mode ?? 'none',
        ),
        React.createElement(
          'div',
          { 'data-testid': 'collection-proxy-mode' },
          collectionProxy.data?.sources?.jobsdb?.mode ?? 'none',
        ),
      );
    }

    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false, staleTime: 0 } },
    });

    render(
      React.createElement(
        QueryClientProvider,
        { client: queryClient },
        React.createElement(MultiConsumerProbe),
      ),
    );

    await waitFor(() => {
      expect(screen.getByTestId('catalog-has-31st')).toHaveTextContent('yes');
      expect(screen.getByTestId('shared-loaded')).toHaveTextContent('yes');
      expect(screen.getByTestId('ai-provider')).toHaveTextContent('gemini');
      expect(screen.getByTestId('orchestration-running')).toHaveTextContent(
        'running',
      );
      expect(screen.getByTestId('settings-proxy-mode')).toHaveTextContent(
        'sticky_session',
      );
      expect(screen.getByTestId('collection-proxy-mode')).toHaveTextContent(
        'sticky_session',
      );
    });

    expect(capabilitiesFetchCount).toBe(1);
  });

  it('uses 5000ms active Collection polling and error-aware polling backoff (15s-30s) in Collection and AI Leads queries', () => {
    expect(ACTIVE_COLLECTION_POLL_INTERVAL_MS).toBe(5_000);
    expect(DEFAULT_AI_POLL_INTERVAL_MS).toBe(5_000);

    // Inactive queries never poll, even on error
    expect(resolveCollectionPollInterval(false, 'success', 0)).toBe(false);
    expect(resolveCollectionPollInterval(false, 'error', 2)).toBe(false);
    expect(resolveAiPollInterval(false, 'success', 0, 5_000)).toBe(false);
    expect(resolveAiPollInterval(false, 'error', 2, 5_000)).toBe(false);

    // Active healthy queries poll at 5000ms (or caller-provided test interval)
    expect(resolveCollectionPollInterval(true, 'success', 0)).toBe(5_000);
    expect(resolveAiPollInterval(true, 'success', 0, 5_000)).toBe(5_000);
    expect(resolveAiPollInterval(true, 'success', 0, 40)).toBe(40);

    // Active queries in error state back off into 15s-30s window instead of hammering every 4s/5s
    const colErr1 = resolveCollectionPollInterval(true, 'error', 1);
    const colErr2 = resolveCollectionPollInterval(true, 'error', 2);
    const colErr5 = resolveCollectionPollInterval(true, 'error', 5);
    expect(colErr1).toBe(15_000);
    expect(colErr2).toBe(30_000);
    expect(colErr5).toBe(30_000);

    const aiErr1 = resolveAiPollInterval(true, 'error', 1, 5_000);
    const aiErr2 = resolveAiPollInterval(true, 'error', 2, 5_000);
    expect(aiErr1).toBe(15_000);
    expect(aiErr2).toBe(30_000);
  });

  it('recomputes default crawl modes, proxy modes, and pacing when live capabilities change a source transport', () => {
    const merged = mergeCapabilitiesIntoSourceCatalog({
      sources: {
        michael_page: {
          transport: 'browser',
        },
        ambition_hk: {
          transport: 'http',
        },
      },
    });

    expect(merged.byKey.michael_page).toMatchObject({
      transport: 'browser',
      isBrowserBacked: true,
      supportedCrawlModes: ['headless', 'headed'],
      allowedProxyModes: ['direct', 'sticky_session'],
    });
    expect(merged.byKey.michael_page.balancedPacing.detail_concurrency).toBe(2);

    expect(merged.byKey.ambition_hk).toMatchObject({
      transport: 'http',
      isBrowserBacked: false,
      supportedCrawlModes: ['headless'],
      allowedProxyModes: ['direct', 'rotating_request'],
    });
    expect(merged.byKey.ambition_hk.balancedPacing.detail_concurrency).toBe(4);
  });
});
