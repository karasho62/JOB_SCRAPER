import { act, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { createMemoryHistory, useNavigate, useSearch } from '@tanstack/react-router';
import { useContext, useEffect, useState } from 'react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import App from './App';
import { AppSidebar } from './components/layout/AppSidebar';
import { createAppRouter, normalizeLegacyHash } from './router';
import { ManualJobExitContext } from '@/workspaces/jobs/manualJobExitGuard';

vi.mock('@/workspaces/overview/OverviewWorkspace', () => ({
  default: () => <h2>Overview workspace</h2>,
}));

vi.mock('@/workspaces/jobs/JobsWorkspace', () => ({
  default: function MockJobsWorkspace() {
    const search = useSearch({ strict: false }) as Record<string, unknown>;
    const navigate = useNavigate();
    const registerExitGuard = useContext(ManualJobExitContext);
    const [draft, setDraft] = useState('');

    useEffect(() => {
      if (!registerExitGuard) return undefined;
      return registerExitGuard(() => {
        if (!draft) return true;
        return window.confirm('Discard unsaved draft?');
      });
    }, [draft, registerExitGuard]);

    const drawerOpen = search.drawer === 'add' || search.intake === '1';

    return (
      <div>
        <h2>Jobs workspace</h2>
        <div data-testid="jobs-search">{JSON.stringify(search)}</div>
        <button
          type="button"
          onClick={() =>
            void navigate({
              to: '/jobs',
              search: { q: 'updated-query' },
            })
          }
        >
          Apply Search Query
        </button>
        {drawerOpen && (
          <div role="dialog" aria-label="Add Job drawer">
            <label htmlFor="edge-job-title">Job Title</label>
            <input
              id="edge-job-title"
              value={draft}
              onChange={(event) => setDraft(event.target.value)}
            />
          </div>
        )}
      </div>
    );
  },
}));

vi.mock('@/workspaces/companies/CompaniesWorkspace', () => ({
  default: () => <h2>Companies workspace</h2>,
}));

vi.mock('@/workspaces/collection/CollectionWorkspace', () => ({
  default: ({
    initialTab = 'automations',
    onTabChange,
  }: {
    initialTab?: string;
    onTabChange?: (tab: string) => void;
  }) => (
    <div>
      <h2>Collection workspace {initialTab}</h2>
      <button type="button" onClick={() => onTabChange?.('runs')}>
        Switch Collection Tab
      </button>
    </div>
  ),
}));

vi.mock('@/workspaces/aiLeads/AiLeadsWorkspace', () => ({
  default: ({
    initialTab = 'jobs',
    initialRunId = null,
    onTabChange,
  }: {
    initialTab?: string;
    initialRunId?: string | null;
    onTabChange?: (tab: string) => void;
  }) => (
    <div>
      <h2>
        AI &amp; Leads workspace {initialTab}
        {initialRunId ? ` run:${initialRunId}` : ''}
      </h2>
      <button type="button" onClick={() => onTabChange?.('leads')}>
        Switch to Leads
      </button>
      <button type="button" onClick={() => onTabChange?.('jobs')}>
        Switch to Jobs
      </button>
    </div>
  ),
}));

vi.mock('@/workspaces/settings/SettingsWorkspace', () => ({
  default: ({
    initialSection = 'llm',
    onSectionChange,
  }: {
    initialSection?: string;
    onSectionChange?: (section: string) => void;
  }) => (
    <div>
      <h2>Settings workspace {initialSection}</h2>
      <button type="button" onClick={() => onSectionChange?.('proxy')}>
        Switch to Proxy
      </button>
    </div>
  ),
}));

beforeEach(() => {
  window.sessionStorage.clear();
  window.history.replaceState(null, '', '#');
  document.title = 'frontend';
  vi.spyOn(window, 'scrollTo').mockImplementation(() => {});
});

afterEach(() => {
  document.title = 'frontend';
  vi.restoreAllMocks();
});

describe('Workspace navigation, URL normalization, and keyboard drawer edge cases (Wave 17D)', () => {
  it('normalizes casing, repeated slashes, trailing empty query, and nested legacy hashes', () => {
    expect(normalizeLegacyHash('///JOBS///?q=ml')).toBe('/jobs?q=ml');
    expect(normalizeLegacyHash('#jobs?')).toBe('/jobs');
    expect(normalizeLegacyHash('#companies?')).toBe('/companies');
    expect(normalizeLegacyHash('#Overview')).toBe('/overview');
    expect(normalizeLegacyHash('#scheduler?source=jobsdb')).toBe(
      '/collection?tab=automations',
    );
    expect(normalizeLegacyHash('#add-job?q=ml&intake=0')).toBe(
      '/jobs?q=ml&intake=1',
    );
    expect(normalizeLegacyHash('#ai?tab=leads&run=run-7')).toBe(
      '/ai-leads?tab=leads&run=run-7',
    );
    expect(normalizeLegacyHash('#settings?section=proxy')).toBe(
      '/settings?section=proxy',
    );
    expect(normalizeLegacyHash('#unknown/deep/path?x=1')).toBe('/overview');
  });

  it('coerces Jobs boolean/enum search params and routes legacy /ai and deep fallback URLs via memory history', async () => {
    const jobsRouter = createAppRouter(
      createMemoryHistory({
        initialEntries: [
          '/jobs?direct_only=0&fold_duplicates=1&retrieval_mode=SEMANTIC&drawer=bogus&intake=false&sort_by=salary_asc',
        ],
      }),
    );

    const view = render(<App router={jobsRouter} />);
    await screen.findByRole('heading', { name: 'Jobs workspace' });
    expect(
      JSON.parse(screen.getByTestId('jobs-search').textContent || '{}'),
    ).toEqual({
      direct_only: false,
      fold_duplicates: true,
      retrieval_mode: 'semantic',
      sort_by: 'salary_asc',
    });
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    view.unmount();

    const invalidAiRouter = createAppRouter(
      createMemoryHistory({
        initialEntries: ['/ai?tab=bogus&run=run-77'],
      }),
    );
    const aiView = render(<App router={invalidAiRouter} />);
    await screen.findByRole('heading', {
      name: 'AI & Leads workspace jobs run:run-77',
    });
    expect(invalidAiRouter.state.location.pathname).toBe('/ai-leads');
    expect(invalidAiRouter.state.location.search).toEqual({
      tab: 'jobs',
      run: 'run-77',
    });
    aiView.unmount();

    const leadsAiRouter = createAppRouter(
      createMemoryHistory({
        initialEntries: ['/ai?tab=leads'],
      }),
    );
    const leadsView = render(<App router={leadsAiRouter} />);
    await screen.findByRole('heading', {
      name: 'AI & Leads workspace leads',
    });
    expect(leadsAiRouter.state.location.search).toEqual({ tab: 'leads' });
    leadsView.unmount();

    const deepFallbackRouter = createAppRouter(
      createMemoryHistory({
        initialEntries: ['/scheduler/sub/task', '/nonexistent/deep/page'],
      }),
    );
    render(<App router={deepFallbackRouter} />);
    await screen.findByRole('heading', { name: 'Overview workspace' });
    expect(deepFallbackRouter.state.location.pathname).toBe('/overview');
  });

  it('clears stale AI run params across tab switches, normalizes unknown Settings sections, and preserves scroll position within a workspace', async () => {
    const user = userEvent.setup();
    const router = createAppRouter(
      createMemoryHistory({
        initialEntries: ['/ai-leads?tab=jobs&run=run-42'],
      }),
    );

    render(<App router={router} />);
    await screen.findByRole('heading', {
      name: 'AI & Leads workspace jobs run:run-42',
    });

    const main = screen.getByRole('main');
    main.scrollTop = 275;

    // Switching off jobs clears stale run query param while keeping scrollTop
    await user.click(screen.getByRole('button', { name: 'Switch to Leads' }));
    await screen.findByRole('heading', { name: 'AI & Leads workspace leads' });
    expect(router.state.location.search).toEqual({ tab: 'leads' });
    expect(main.scrollTop).toBe(275);

    await user.click(screen.getByRole('button', { name: 'Switch to Jobs' }));
    await screen.findByRole('heading', { name: 'AI & Leads workspace jobs' });
    expect(router.state.location.search).toEqual({ tab: 'jobs' });
    expect(main.scrollTop).toBe(275);

    // Navigating via memory history to an unknown Settings section falls back cleanly to llm
    await act(async () => {
      await router.navigate({
        to: '/settings',
        search: { section: 'unknown-section' },
      });
    });
    await screen.findByRole('heading', { name: 'Settings workspace llm' });
    expect(main.scrollTop).toBe(0);

    main.scrollTop = 190;
    await user.click(screen.getByRole('button', { name: 'Switch to Proxy' }));
    await screen.findByRole('heading', { name: 'Settings workspace proxy' });
    expect(router.state.location.search).toEqual({ section: 'proxy' });
    expect(main.scrollTop).toBe(190);
  });

  it('supports browser Back/Forward history transitions across workspaces and updates title + active nav', async () => {
    const user = userEvent.setup();
    const memoryHistory = createMemoryHistory({ initialEntries: ['/overview'] });
    const router = createAppRouter(memoryHistory);

    render(<App router={router} />);
    await screen.findByRole('heading', { name: 'Overview workspace' });

    const nav = screen.getByRole('navigation', { name: 'Main navigation' });
    await user.click(within(nav).getByRole('link', { name: 'Companies' }));
    await screen.findByRole('heading', { name: 'Companies workspace' });
    expect(document.title).toBe('Companies | Job Intelligence');

    await user.click(within(nav).getByRole('link', { name: 'Collection' }));
    await screen.findByRole('heading', {
      name: 'Collection workspace automations',
    });
    expect(document.title).toBe('Collection | Job Intelligence');

    await act(async () => {
      memoryHistory.back();
    });
    await screen.findByRole('heading', { name: 'Companies workspace' });
    await waitFor(() =>
      expect(document.title).toBe('Companies | Job Intelligence'),
    );
    expect(within(nav).getByRole('link', { name: 'Companies' })).toHaveAttribute(
      'aria-current',
      'page',
    );

    await act(async () => {
      memoryHistory.forward();
    });
    await screen.findByRole('heading', {
      name: 'Collection workspace automations',
    });
    await waitFor(() =>
      expect(document.title).toBe('Collection | Job Intelligence'),
    );
    expect(
      within(nav).getByRole('link', { name: 'Collection' }),
    ).toHaveAttribute('aria-current', 'page');
  });

  it('skips exit confirmation on no-op same-path sidebar click but blocks dirty search transitions', async () => {
    const user = userEvent.setup();
    const confirmSpy = vi.spyOn(window, 'confirm').mockReturnValue(false);
    const router = createAppRouter(
      createMemoryHistory({ initialEntries: ['/jobs?intake=1'] }),
    );

    render(<App router={router} />);
    const titleInput = await screen.findByLabelText('Job Title');
    await user.type(titleInput, 'Staff Frontend Engineer');

    // Clicking the active workspace link in the sidebar returns early without prompting
    await user.click(
      within(
        screen.getByRole('navigation', { name: 'Main navigation' }),
      ).getByRole('link', { name: 'Jobs' }),
    );
    expect(confirmSpy).not.toHaveBeenCalled();
    expect(titleInput).toHaveValue('Staff Frontend Engineer');

    // Changing search params within /jobs triggers the exit blocker while draft is unsaved
    await user.click(screen.getByRole('button', { name: 'Apply Search Query' }));
    expect(confirmSpy).toHaveBeenCalledTimes(1);
    expect(router.state.location.search).toMatchObject({ intake: '1' });
    expect(titleInput).toHaveValue('Staff Frontend Engineer');
  });

  it('handles AppSidebar subpath matching, backdrop/header close focus, activePath change without focus theft, outside-focus Tab wrapping, modifier clicks, and legacy matchMedia listeners', async () => {
    const user = userEvent.setup();
    const onNavigate = vi.fn();

    const subView = render(
      <AppSidebar activePath="/jobs/42" onNavigate={onNavigate} />,
    );
    expect(
      screen.getByRole('button', { name: 'Open navigation menu' }),
    ).toHaveTextContent('Jobs');
    expect(screen.getByRole('link', { name: 'Jobs' })).toHaveAttribute(
      'aria-current',
      'page',
    );
    subView.unmount();

    const nonMatchView = render(
      <AppSidebar activePath="/jobs-archive" onNavigate={onNavigate} />,
    );
    expect(
      screen.getByRole('button', { name: 'Open navigation menu' }),
    ).toHaveTextContent('Overview');
    expect(
      screen
        .getByRole('navigation', { name: 'Main navigation' })
        .querySelectorAll('[aria-current="page"]'),
    ).toHaveLength(0);
    nonMatchView.unmount();

    // Test backdrop click focus restoration + header toggle close + outside Tab wrap + non-left/Alt clicks
    const renderSidebarTree = (activePath: string) => (
      <div>
        <button type="button">Outside target</button>
        <div>
          <AppSidebar activePath={activePath} onNavigate={onNavigate} />
          <main id="main-content">Content</main>
        </div>
      </div>
    );
    const { container, rerender } = render(renderSidebarTree('/jobs'));

    const openBtn = screen.getByRole('button', {
      name: 'Open navigation menu',
    });
    await user.click(openBtn);
    const backdrop = container.querySelector('.fixed.inset-0.z-40');
    expect(backdrop).not.toBeNull();

    await user.click(backdrop as Element);
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    expect(openBtn).toHaveFocus();
    expect(document.getElementById('main-content')).not.toHaveAttribute('inert');

    // Open again, move focus outside the drawer, then verify Tab wraps into first control inside drawer
    await user.click(openBtn);
    const outsideBtn = screen.getByRole('button', { name: 'Outside target' });
    outsideBtn.focus();
    await user.keyboard('{Tab}');
    expect(
      screen.getByRole('button', { name: 'Close navigation drawer' }),
    ).toHaveFocus();

    // Shift+Tab when outside focus occurs wraps to Settings
    outsideBtn.focus();
    await user.keyboard('{Shift>}{Tab}{/Shift}');
    expect(screen.getByRole('link', { name: 'Settings' })).toHaveFocus();

    // Middle-click and Alt+click do not call onNavigate or close drawer
    const companiesLink = screen.getByRole('link', { name: 'Companies' });
    fireEvent.click(companiesLink, { button: 1 });
    await user.keyboard('{Alt>}');
    await user.click(companiesLink);
    await user.keyboard('{/Alt}');
    expect(onNavigate).not.toHaveBeenCalled();
    expect(
      screen.getByRole('dialog', { name: 'Navigation menu' }),
    ).toBeInTheDocument();

    // Clicking the header toggle button closes drawer and restores focus to it
    await user.click(
      screen.getByRole('button', { name: 'Close navigation menu' }),
    );
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    expect(
      screen.getByRole('button', { name: 'Open navigation menu' }),
    ).toHaveFocus();

    // Changing activePath externally closes mobile drawer WITHOUT stealing focus back to toggle
    await user.click(openBtn);
    outsideBtn.focus();
    rerender(renderSidebarTree('/companies'));
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    expect(outsideBtn).toHaveFocus();

    // Legacy matchMedia addListener/removeListener fallback closes drawer on desktop breakpoint
    const legacyListeners = new Set<(event: MediaQueryListEvent) => void>();
    const originalMatchMedia = window.matchMedia;
    let isDesktop = false;
    window.matchMedia = vi.fn(
      (query: string): MediaQueryList =>
        ({
          matches: query === '(min-width: 768px)' ? isDesktop : false,
          media: query,
          onchange: null,
          addListener: (cb: ((event: MediaQueryListEvent) => void) | null) => {
            if (cb) legacyListeners.add(cb);
          },
          removeListener: (
            cb: ((event: MediaQueryListEvent) => void) | null,
          ) => {
            if (cb) legacyListeners.delete(cb);
          },
          dispatchEvent: () => true,
        }) as unknown as MediaQueryList,
    );

    try {
      await user.click(
        screen.getByRole('button', { name: 'Open navigation menu' }),
      );
      expect(
        screen.getByRole('dialog', { name: 'Navigation menu' }),
      ).toBeInTheDocument();

      act(() => {
        isDesktop = true;
        const event = {
          matches: true,
          media: '(min-width: 768px)',
        } as MediaQueryListEvent;
        for (const cb of legacyListeners) {
          cb(event);
        }
      });

      await waitFor(() =>
        expect(screen.queryByRole('dialog')).not.toBeInTheDocument(),
      );
      expect(legacyListeners.size).toBe(0);
    } finally {
      window.matchMedia = originalMatchMedia;
    }
  });
});
