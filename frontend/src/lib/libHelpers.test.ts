import { act, renderHook } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { getSafeHttpUrl } from './externalUrl';
import {
  buildSourceLabelMap,
  FALLBACK_SOURCE_CATALOG,
  formatSourceDisplayLabel,
  getFallbackAllowedProxyModes,
  getFallbackPacingPresets,
  getSourceCountryCode,
  groupSources,
  isBrowserBackedSourceKey,
  mergeCapabilitiesIntoSourceCatalog,
} from './sourceCatalog';
import { useMediaQuery } from './useMediaQuery';
import { cn } from './utils';

describe('getSafeHttpUrl', () => {
  it('accepts valid http/https URLs and trims surrounding whitespace', () => {
    expect(getSafeHttpUrl('https://jobs.example.com/posting/42?ref=hk#top')).toBe(
      'https://jobs.example.com/posting/42?ref=hk#top',
    );
    expect(getSafeHttpUrl('  http://127.0.0.1:4200/runs/1  ')).toBe(
      'http://127.0.0.1:4200/runs/1',
    );
  });

  it('rejects empty, non-http, credential-bearing, protocol-relative, and malformed URLs', () => {
    expect(getSafeHttpUrl(null)).toBeNull();
    expect(getSafeHttpUrl(undefined)).toBeNull();
    expect(getSafeHttpUrl('   ')).toBeNull();
    expect(getSafeHttpUrl('javascript:alert(1)')).toBeNull();
    expect(getSafeHttpUrl('data:text/html,<script>alert(1)</script>')).toBeNull();
    expect(getSafeHttpUrl('ftp://files.example.com/jobs.csv')).toBeNull();
    expect(getSafeHttpUrl('file:///etc/passwd')).toBeNull();
    expect(getSafeHttpUrl('//evil.example.com/path')).toBeNull();
    expect(getSafeHttpUrl('http:\\\\evil.example.com')).toBeNull();
    expect(getSafeHttpUrl('https://user:pass@example.com/jobs')).toBeNull();
    expect(getSafeHttpUrl('https://token@example.com/jobs')).toBeNull();
    expect(getSafeHttpUrl('https://exa mple.com')).toBeNull();
  });
});

describe('cn', () => {
  it('merges conditional classes and resolves conflicting Tailwind utilities', () => {
    const isHidden = false;
    expect(
      cn('px-2 py-1 text-sm', isHidden && 'hidden', undefined, 'px-4 text-xs'),
    ).toBe('py-1 px-4 text-xs');
  });
});

describe('useMediaQuery', () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it('tracks initial breakpoint match, updates on change events, and cleans up listeners', () => {
    const originalMatchMedia = window.matchMedia;
    const listenersByQuery = new Map<string, Set<EventListener>>();
    const matchesByQuery = new Map<string, boolean>([
      ['(width < 40rem)', false],
      ['(min-width: 768px)', true],
    ]);

    window.matchMedia = vi.fn((query: string): MediaQueryList => {
      const listeners = listenersByQuery.get(query) ?? new Set<EventListener>();
      listenersByQuery.set(query, listeners);
      return {
        get matches() {
          return matchesByQuery.get(query) ?? false;
        },
        media: query,
        onchange: null,
        addEventListener: (_type: string, cb: EventListenerOrEventListenerObject | null) => {
          if (typeof cb === 'function') listeners.add(cb);
        },
        removeEventListener: (_type: string, cb: EventListenerOrEventListenerObject | null) => {
          if (typeof cb === 'function') listeners.delete(cb);
        },
        addListener: () => {},
        removeListener: () => {},
        dispatchEvent: () => true,
      };
    });

    try {
      const { result, rerender, unmount } = renderHook(
        ({ q }) => useMediaQuery(q),
        { initialProps: { q: '(width < 40rem)' } },
      );

      expect(result.current).toBe(false);
      expect(listenersByQuery.get('(width < 40rem)')?.size).toBe(1);

      act(() => {
        matchesByQuery.set('(width < 40rem)', true);
        for (const cb of listenersByQuery.get('(width < 40rem)') ?? []) {
          cb(new Event('change'));
        }
      });
      expect(result.current).toBe(true);

      rerender({ q: '(min-width: 768px)' });
      expect(result.current).toBe(true);
      expect(listenersByQuery.get('(width < 40rem)')?.size).toBe(0);
      expect(listenersByQuery.get('(min-width: 768px)')?.size).toBe(1);

      unmount();
      expect(listenersByQuery.get('(min-width: 768px)')?.size).toBe(0);
    } finally {
      window.matchMedia = originalMatchMedia;
    }
  });
});

describe('sourceCatalog helper edge branches', () => {
  it('handles display labels, country codes, browser-backed normalization, and null capabilities fallback', () => {
    expect(mergeCapabilitiesIntoSourceCatalog(null)).toBe(
      FALLBACK_SOURCE_CATALOG,
    );
    expect(
      formatSourceDisplayLabel('', FALLBACK_SOURCE_CATALOG, {
        emptyFallback: 'Unassigned',
        fallback: 'Other',
      }),
    ).toBe('Unassigned');
    expect(
      formatSourceDisplayLabel('social_post', FALLBACK_SOURCE_CATALOG, {
        pluralSocialPost: true,
      }),
    ).toBe('Social Posts');
    expect(
      formatSourceDisplayLabel('jobsdb', FALLBACK_SOURCE_CATALOG, {
        useOriginLabel: true,
      }),
    ).toBe(FALLBACK_SOURCE_CATALOG.byKey.jobsdb.originLabel);
    expect(formatSourceDisplayLabel('custom_partner_board')).toBe(
      'custom_partner_board',
    );

    expect(getSourceCountryCode('  JOBSTREET_SG ')).toBe('SG');
    expect(getSourceCountryCode('manual')).toBeNull();
    expect(getSourceCountryCode('')).toBeNull();

    expect(isBrowserBackedSourceKey('  JobsDB  ')).toBe(true);
    expect(isBrowserBackedSourceKey('indeed_hk')).toBe(false);
    expect(isBrowserBackedSourceKey('unknown_board')).toBe(false);
  });

  it('builds pacing presets, proxy modes, label maps, and custom groups cleanly', () => {
    const polite = getFallbackPacingPresets('polite');
    const balanced = getFallbackPacingPresets('balanced');
    expect(polite.jobsdb.listing_concurrency).toBeLessThanOrEqual(
      balanced.jobsdb.listing_concurrency,
    );

    const proxyModes = getFallbackAllowedProxyModes();
    expect(proxyModes.offertoday).toEqual(['direct', 'direct_or_static_only']);

    const labelsWithOrigins = buildSourceLabelMap(FALLBACK_SOURCE_CATALOG, {
      includeNonSourceOrigins: true,
      pluralSocialPost: true,
    });
    expect(labelsWithOrigins.manual).toBe('Manual');
    expect(labelsWithOrigins.social_post).toBe('Social Posts');

    const grouped = groupSources(
      [
        { key: 'manual' },
        { id: 'partner_x', group: 'partner_feeds' },
      ],
      FALLBACK_SOURCE_CATALOG,
      { includeEmptyGroups: true, includeOtherGroup: true },
    );
    expect(grouped.map((g) => g.key)).toEqual([
      'boards',
      'ecosystems',
      'agencies',
      'other',
      'partner_feeds',
    ]);
    expect(grouped.find((g) => g.key === 'other')?.items).toHaveLength(1);
    expect(grouped.find((g) => g.key === 'partner_feeds')?.label).toBe(
      'Partner Feeds',
    );
  });
});
