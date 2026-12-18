import { StrictMode, useContext, useEffect, useState } from 'react';
import { act, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { createMemoryHistory, useSearch } from '@tanstack/react-router';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import App from './App';
import { WorkspaceErrorBoundary } from './components/ui';
import { createAppRouter, normalizeLegacyHash } from './router';
import { ManualJobExitContext } from '@/workspaces/jobs/manualJobExitGuard';

vi.mock('@/workspaces/overview/OverviewWorkspace', () => ({
  default: ({
    onNavigate,
  }: {
    onNavigate?: (to: string, search?: Record<string, unknown>) => void;
  }) => (
    <div>
      <h2>Overview workspace</h2>
      <button
        type="button"
        onClick={() => onNavigate?.('/jobs', { intake: '1' })}
      >
        Add a Manual Job
      </button>
      <button
        type="button"
        onClick={() => onNavigate?.('/collection', { tab: 'runs' })}
      >
        Open Crawl Runs
      </button>
      <button
        type="button"
        onClick={() => onNavigate?.('/ai-leads', { tab: 'leads' })}
      >
        Open Lead Inbox
      </button>
      <button
        type="button"
        onClick={() =>
          onNavigate?.('/jobs', { source_site: 'jobsdb', skill_ids: 'python' })
        }
      >
        Browse Python Jobs
      </button>
    </div>
  ),
}));

vi.mock('@/workspaces/jobs/JobsWorkspace', () => ({
  default: function MockJobsWorkspace() {
    const search = useSearch({ strict: false }) as {
      drawer?: string;
      intake?: string;
    };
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
        {drawerOpen && (
          <div role="dialog" aria-label="Add Job drawer">
            <h3>Add Job</h3>
            <label htmlFor="mock-job-title">Job Title</label>
            <input
              id="mock-job-title"
              value={draft}
              onChange={(event) => setDraft(event.target.value)}
            />
          </div>
        )}
      </div>
    );
  },
}));

let shouldThrowCompaniesError = false;

vi.mock('@/workspaces/companies/CompaniesWorkspace', () => ({
  default: () => {
    if (shouldThrowCompaniesError) {
      throw new Error('Chunk load interrupted');
    }
    return <h2>Companies workspace</h2>;
  },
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
      <div role="tablist" aria-label="Collection sections">
        {(['automations', 'runs', 'keywords', 'pacing'] as const).map((tab) => (
          <button
            key={tab}
            type="button"
            role="tab"
            aria-selected={initialTab === tab}
            onClick={() => onTabChange?.(tab)}
          >
            {tab}
          </button>
        ))}
      </div>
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
  shouldThrowCompaniesError = false;
  window.sessionStorage.clear();
  window.history.replaceState(null, '', '#');
  document.title = 'frontend';
  vi.spyOn(window, 'scrollTo').mockImplementation(() => {});
});

afterEach(() => {
  document.title = 'frontend';
  vi.restoreAllMocks();
});

describe('normalizeLegacyHash', () => {
  it('maps legacy unslashed hashes and canonical hashes cleanly', () => {
    expect(normalizeLegacyHash('')).toBe('/overview');
    expect(normalizeLegacyHash('#')).toBe('/overview');
    expect(normalizeLegacyHash('#dashboard')).toBe('/overview');
    expect(normalizeLegacyHash('#/overview')).toBe('/overview');
    expect(normalizeLegacyHash('#jobs')).toBe('/jobs');
    expect(
      normalizeLegacyHash('#jobs?skill_ids=python&source_site=jobsdb&q=react'),
    ).toBe('/jobs?skill_ids=python&source_site=jobsdb&q=react');
    expect(normalizeLegacyHash('#add-job')).toBe('/jobs?intake=1');
    expect(normalizeLegacyHash('#companies')).toBe('/companies');
    expect(normalizeLegacyHash('#scheduler')).toBe(
      '/collection?tab=automations',
    );
    expect(normalizeLegacyHash('#scheduler/automation/new?source=jobsdb')).toBe(
      '/collection?tab=automations',
    );
    expect(normalizeLegacyHash('#crawl-tasks')).toBe('/collection?tab=runs');
    expect(normalizeLegacyHash('#offertoday-keywords')).toBe(
      '/collection?tab=keywords',
    );
    expect(normalizeLegacyHash('#settings?section=scraper-pacing')).toBe(
      '/collection?tab=pacing',
    );
    expect(normalizeLegacyHash('#ai')).toBe('/ai-leads');
    expect(normalizeLegacyHash('#ai?')).toBe('/ai-leads');
    expect(normalizeLegacyHash('#ai?run=run-42')).toBe(
      '/ai-leads?tab=jobs&run=run-42',
    );
    expect(normalizeLegacyHash('#ai?run=run-42&tab=')).toBe(
      '/ai-leads?tab=jobs&run=run-42',
    );
    expect(normalizeLegacyHash('#add-job?q=engineer&source_site=jobsdb')).toBe(
      '/jobs?q=engineer&source_site=jobsdb&intake=1',
    );
    expect(normalizeLegacyHash('#settings')).toBe('/settings');
    expect(normalizeLegacyHash('#unknown-route')).toBe('/overview');
  });
});

describe('App 5-workspace shell', () => {
  it('rebrands away from JobsDB Ops and navigates across all 5 workspaces plus Settings', async () => {
    const user = userEvent.setup();
    render(<App />);

    await screen.findByRole('heading', { name: 'Overview workspace' });
    expect(document.title).toBe('Overview | Job Intelligence');
    expect(screen.getByText('Job Intelligence')).toBeInTheDocument();
    expect(screen.getByText('HK & SG Workstation')).toBeInTheDocument();
    expect(screen.queryByText(/JobsDB Ops/i)).not.toBeInTheDocument();

    const nav = screen.getByRole('navigation', { name: 'Main navigation' });
    expect(within(nav).getByRole('link', { name: 'Overview' })).toHaveAttribute(
      'aria-current',
      'page',
    );

    const destinations: Array<[string, string, string, string]> = [
      ['Jobs', 'Jobs workspace', 'Jobs | Job Intelligence', '#/jobs'],
      [
        'Companies',
        'Companies workspace',
        'Companies | Job Intelligence',
        '#/companies',
      ],
      [
        'Collection',
        'Collection workspace automations',
        'Collection | Job Intelligence',
        '#/collection',
      ],
      [
        'AI & Leads',
        'AI & Leads workspace jobs',
        'AI & Leads | Job Intelligence',
        '#/ai-leads',
      ],
      [
        'Settings',
        'Settings workspace llm',
        'Settings | Job Intelligence',
        '#/settings',
      ],
      [
        'Overview',
        'Overview workspace',
        'Overview | Job Intelligence',
        '#/overview',
      ],
    ];

    for (const [
      linkLabel,
      headingText,
      expectedTitle,
      expectedHash,
    ] of destinations) {
      await user.click(within(nav).getByRole('link', { name: linkLabel }));
      await screen.findByRole('heading', { name: headingText });
      await waitFor(() => expect(document.title).toBe(expectedTitle));
      expect(within(nav).getByRole('link', { name: linkLabel })).toHaveAttribute(
        'aria-current',
        'page',
      );
      expect(window.location.hash).toBe(expectedHash);
    }
  });

  it('redirects all legacy hashes cleanly on live hashchange and preserves params', async () => {
    window.history.replaceState(null, '', '#dashboard');
    render(<App />);

    await screen.findByRole('heading', { name: 'Overview workspace' });
    expect(document.title).toBe('Overview | Job Intelligence');

    const navigateViaLegacyHash = async (hash: string) => {
      await act(async () => {
        window.history.replaceState(null, '', hash);
        window.dispatchEvent(new HashChangeEvent('hashchange'));
      });
    };

    await navigateViaLegacyHash(
      '#jobs?source_site=jobsdb&skill_ids=python&company_id=42&q=backend&sort_by=salary_desc',
    );
    await screen.findByRole('heading', { name: 'Jobs workspace' });
    await waitFor(() => {
      const parsed = JSON.parse(
        screen.getByTestId('jobs-search').textContent || '{}',
      );
      expect(parsed).toMatchObject({
        source_site: 'jobsdb',
        skill_ids: 'python',
        company_id: '42',
        q: 'backend',
        sort_by: 'salary_desc',
      });
    });

    await navigateViaLegacyHash('#jobs?q=backend&sort_by=not_a_real_sort');
    await waitFor(() => {
      const parsed = JSON.parse(
        screen.getByTestId('jobs-search').textContent || '{}',
      );
      expect(parsed).toEqual({ q: 'backend' });
    });

    await navigateViaLegacyHash(
      '#jobs?q=backend&min_salary=-100&max_salary=-50',
    );
    await waitFor(() => {
      const parsed = JSON.parse(
        screen.getByTestId('jobs-search').textContent || '{}',
      );
      expect(parsed).toEqual({ q: 'backend' });
    });

    await navigateViaLegacyHash('#jobs?min_salary=0&max_salary=45000.9');
    await waitFor(() => {
      const parsed = JSON.parse(
        screen.getByTestId('jobs-search').textContent || '{}',
      );
      expect(parsed).toEqual({ min_salary: 0, max_salary: 45000 });
    });

    await navigateViaLegacyHash('#add-job');
    await screen.findByRole('dialog', { name: 'Add Job drawer' });
    expect(window.location.hash).toBe('#/jobs?intake=1');

    await navigateViaLegacyHash('#scheduler/automation/new?source=jobsdb');
    await screen.findByRole('heading', {
      name: 'Collection workspace automations',
    });
    expect(window.location.hash).toBe('#/collection?tab=automations');

    await navigateViaLegacyHash('#crawl-tasks');
    await screen.findByRole('heading', { name: 'Collection workspace runs' });
    expect(window.location.hash).toBe('#/collection?tab=runs');

    await navigateViaLegacyHash('#offertoday-keywords');
    await screen.findByRole('heading', {
      name: 'Collection workspace keywords',
    });
    expect(window.location.hash).toBe('#/collection?tab=keywords');

    await navigateViaLegacyHash('#settings?section=scraper-pacing');
    await screen.findByRole('heading', { name: 'Collection workspace pacing' });
    expect(window.location.hash).toBe('#/collection?tab=pacing');

    await navigateViaLegacyHash('#ai?run=run-99');
    await screen.findByRole('heading', {
      name: 'AI & Leads workspace jobs run:run-99',
    });
    expect(window.location.hash).toBe('#/ai-leads?tab=jobs&run=run-99');

    await navigateViaLegacyHash('#settings');
    await screen.findByRole('heading', { name: 'Settings workspace llm' });
    expect(document.title).toBe('Settings | Job Intelligence');
  });

  it('supports createAppRouter with createMemoryHistory for legacy redirects and Collection tabs', async () => {
    const user = userEvent.setup();
    const memoryHistory = createMemoryHistory({
      initialEntries: ['/settings?section=scraper-pacing'],
    });
    const router = createAppRouter(memoryHistory);

    render(<App router={router} />);

    await screen.findByRole('heading', { name: 'Collection workspace pacing' });
    expect(router.state.location.pathname).toBe('/collection');
    expect(router.state.location.search).toMatchObject({ tab: 'pacing' });

    await user.click(screen.getByRole('tab', { name: 'runs' }));
    await screen.findByRole('heading', { name: 'Collection workspace runs' });
    expect(router.state.location.search).toMatchObject({ tab: 'runs' });

    await user.click(screen.getByRole('tab', { name: 'keywords' }));
    await screen.findByRole('heading', {
      name: 'Collection workspace keywords',
    });
  });

  it('preserves valid query params and strips negative salaries on /add-job memory redirect', async () => {
    const memoryHistory = createMemoryHistory({
      initialEntries: ['/add-job?q=engineer&min_salary=-50&max_salary=80000'],
    });
    const router = createAppRouter(memoryHistory);

    render(<App router={router} />);

    await screen.findByRole('dialog', { name: 'Add Job drawer' });
    expect(router.state.location.pathname).toBe('/jobs');
    expect(router.state.location.search).toEqual({
      q: 'engineer',
      max_salary: 80000,
      intake: '1',
    });
  });

  it('routes Overview actions into Jobs drawer, filtered Jobs, Collection, and AI & Leads', async () => {
    const user = userEvent.setup();
    const memoryHistory = createMemoryHistory({ initialEntries: ['/'] });
    const router = createAppRouter(memoryHistory);

    render(<App router={router} />);

    await screen.findByRole('heading', { name: 'Overview workspace' });
    await user.click(screen.getByRole('button', { name: 'Add a Manual Job' }));
    await screen.findByRole('dialog', { name: 'Add Job drawer' });

    await user.click(screen.getByRole('link', { name: 'Overview' }));
    await screen.findByRole('heading', { name: 'Overview workspace' });
    await user.click(
      screen.getByRole('button', { name: 'Browse Python Jobs' }),
    );
    await screen.findByRole('heading', { name: 'Jobs workspace' });
    expect(
      JSON.parse(screen.getByTestId('jobs-search').textContent || '{}'),
    ).toEqual({
      source_site: 'jobsdb',
      skill_ids: 'python',
    });

    await user.click(screen.getByRole('link', { name: 'Overview' }));
    await screen.findByRole('heading', { name: 'Overview workspace' });
    await user.click(screen.getByRole('button', { name: 'Open Crawl Runs' }));
    await screen.findByRole('heading', { name: 'Collection workspace runs' });

    await user.click(screen.getByRole('link', { name: 'Overview' }));
    await screen.findByRole('heading', { name: 'Overview workspace' });
    await user.click(screen.getByRole('button', { name: 'Open Lead Inbox' }));
    await screen.findByRole('heading', {
      name: 'AI & Leads workspace leads',
    });
  });

  it('preserves Skip to main content, main scroll resets on workspace change, and ManualJobExitContext dirty guard', async () => {
    const user = userEvent.setup();
    const confirmSpy = vi.spyOn(window, 'confirm').mockReturnValue(false);
    window.history.replaceState(null, '', '#add-job');

    render(<App />);

    const titleInput = await screen.findByLabelText('Job Title');
    const main = screen.getByRole('main');
    main.scrollTop = 420;

    await user.type(titleInput, 'Unsaved manual role');
    await user.click(
      screen.getByRole('link', { name: 'Skip to main content' }),
    );
    expect(main).toHaveFocus();
    expect(main.scrollTop).toBe(0);
    expect(titleInput).toHaveValue('Unsaved manual role');
    expect(confirmSpy).not.toHaveBeenCalled();

    main.scrollTop = 300;
    await user.click(screen.getByRole('link', { name: 'Overview' }));
    expect(confirmSpy).toHaveBeenCalledTimes(1);
    expect(titleInput).toHaveValue('Unsaved manual role');
    expect(main.scrollTop).toBe(300);

    confirmSpy.mockReturnValue(true);
    await user.click(screen.getByRole('link', { name: 'Overview' }));
    await screen.findByRole('heading', { name: 'Overview workspace' });
    expect(confirmSpy).toHaveBeenCalledTimes(2);
    expect(main.scrollTop).toBe(0);
  });

  it('mounts and renders cleanly under React StrictMode', async () => {
    window.history.replaceState(null, '', '#dashboard');
    render(
      <StrictMode>
        <App />
      </StrictMode>,
    );

    await screen.findByRole('heading', { name: 'Overview workspace' });
    expect(window.location.hash).toBe('#/overview');
  });

  it('isolates workspace render errors inside WorkspaceErrorBoundary with Retry view and route-change recovery', async () => {
    const user = userEvent.setup();
    const errorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
    shouldThrowCompaniesError = true;
    window.history.replaceState(null, '', '#/companies');

    render(<App />);

    const alert = await screen.findByRole('alert');
    expect(
      within(alert).getByRole('heading', { name: 'Unable to render this view' }),
    ).toBeInTheDocument();
    expect(
      errorSpy.mock.calls.some(
        ([label]) =>
          typeof label === 'string' &&
          label.includes('APP_MONITOR workspace.render_error'),
      ),
    ).toBe(true);

    // Retry view re-renders the failed workspace once the error clears
    shouldThrowCompaniesError = false;
    await user.click(within(alert).getByRole('button', { name: 'Retry view' }));
    await screen.findByRole('heading', { name: 'Companies workspace' });

    // Navigating away from a failing view resets the error boundary cleanly
    shouldThrowCompaniesError = true;
    await user.click(screen.getByRole('link', { name: 'Overview' }));
    await screen.findByRole('heading', { name: 'Overview workspace' });
    await user.click(screen.getByRole('link', { name: 'Companies' }));
    await screen.findByRole('heading', { name: 'Unable to render this view' });

    await user.click(screen.getByRole('link', { name: 'Overview' }));
    await screen.findByRole('heading', { name: 'Overview workspace' });
    expect(screen.queryByRole('alert')).not.toBeInTheDocument();
  });

  it('recovers via Retry view and resetKey updates in WorkspaceErrorBoundary directly', async () => {
    const user = userEvent.setup();
    vi.spyOn(console, 'error').mockImplementation(() => {});
    let shouldFail = true;

    function FlakyChild() {
      if (shouldFail) {
        throw new Error('Lazy chunk import error');
      }
      return <div>Healthy child view</div>;
    }

    const { rerender } = render(
      <WorkspaceErrorBoundary resetKey="/jobs">
        <FlakyChild />
      </WorkspaceErrorBoundary>,
    );

    expect(
      screen.getByRole('heading', { name: 'Unable to render this view' }),
    ).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Technical Details' }));
    expect(screen.getByText('Lazy chunk import error')).toBeInTheDocument();

    shouldFail = false;
    await user.click(screen.getByRole('button', { name: 'Retry view' }));
    expect(screen.getByText('Healthy child view')).toBeInTheDocument();

    shouldFail = true;
    rerender(
      <WorkspaceErrorBoundary resetKey="/companies">
        <FlakyChild />
      </WorkspaceErrorBoundary>,
    );
    expect(
      screen.getByRole('heading', { name: 'Unable to render this view' }),
    ).toBeInTheDocument();

    shouldFail = false;
    rerender(
      <WorkspaceErrorBoundary resetKey="/overview">
        <FlakyChild />
      </WorkspaceErrorBoundary>,
    );
    expect(screen.getByText('Healthy child view')).toBeInTheDocument();
  });
});
