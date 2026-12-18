/* eslint-disable react-refresh/only-export-components */
import * as React from 'react';
import {
  Suspense,
  createContext,
  lazy,
  useCallback,
  useContext,
  useEffect,
  useLayoutEffect,
  useRef,
} from 'react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import {
  Outlet,
  RouterProvider,
  createHashHistory,
  createRootRoute,
  createRoute,
  createRouter,
  redirect,
  useBlocker,
  useNavigate,
  useRouterState,
  useSearch,
  type RouterHistory,
} from '@tanstack/react-router';
import { appQueryClient } from '@/api/openapiClient';
import { AppSidebar, type WorkspacePath } from '@/components/layout/AppSidebar';
import { logError } from '@/monitoring';
import {
  WorkspaceErrorBoundary,
  WorkspaceErrorFallback,
} from '@/components/ui';
import {
  ManualJobExitContext,
  type ExitGuardFn,
  type RegisterExitGuardFn,
} from '@/workspaces/jobs/manualJobExitGuard';
import type { AiLeadsTab } from '@/workspaces/aiLeads/types';
import type { CollectionTab } from '@/workspaces/collection/types';
import type { JobsSortBy } from '@/workspaces/jobs/types';
import type { SettingsSection } from '@/workspaces/settings/types';

const OverviewWorkspace = lazy(
  () => import('@/workspaces/overview/OverviewWorkspace'),
);
const JobsWorkspace = lazy(() => import('@/workspaces/jobs/JobsWorkspace'));
const CompaniesWorkspace = lazy(
  () => import('@/workspaces/companies/CompaniesWorkspace'),
);
const CollectionWorkspace = lazy(
  () => import('@/workspaces/collection/CollectionWorkspace'),
);
const AiLeadsWorkspace = lazy(
  () => import('@/workspaces/aiLeads/AiLeadsWorkspace'),
);
const SettingsWorkspace = lazy(
  () => import('@/workspaces/settings/SettingsWorkspace'),
);

export type { AiLeadsTab, CollectionTab, SettingsSection };

export interface JobsRouteSearch {
  q?: string;
  retrieval_mode?: 'hybrid' | 'lexical' | 'semantic';
  sort_by?: JobsSortBy;
  source_site?: string;
  country?: string;
  skill_ids?: string;
  company_id?: string;
  company_name?: string;
  industry?: string;
  sub_industry?: string;
  direct_only?: boolean;
  fold_duplicates?: boolean;
  currency?: string;
  min_salary?: number;
  max_salary?: number;
  category?: string;
  drawer?: 'add' | 'edit';
  intake?: string;
  job_id?: string;
}

export interface CompaniesRouteSearch {
  q?: string;
  company_id?: string;
  country?: string;
  employer_kind?: string;
  industry?: string;
}

export interface CollectionRouteSearch {
  tab?: CollectionTab;
}

export interface AiLeadsRouteSearch {
  tab?: AiLeadsTab;
  run?: string;
}

export interface SettingsRouteSearch {
  section?: string;
}

export const WORKSPACE_DOCUMENT_TITLES: Record<WorkspacePath, string> = {
  '/overview': 'Overview | Job Intelligence',
  '/jobs': 'Jobs | Job Intelligence',
  '/companies': 'Companies | Job Intelligence',
  '/collection': 'Collection | Job Intelligence',
  '/ai-leads': 'AI & Leads | Job Intelligence',
  '/settings': 'Settings | Job Intelligence',
};

interface ShellExitGuardController {
  registerExitGuard: RegisterExitGuardFn;
  confirmNavigation: () => boolean;
}

const ShellExitGuardContext = createContext<ShellExitGuardController | null>(
  null,
);

function readStringParam(value: unknown): string | undefined {
  if (typeof value === 'string') {
    const trimmed = value.trim();
    return trimmed ? trimmed : undefined;
  }
  if (typeof value === 'number' && Number.isFinite(value)) {
    return String(value);
  }
  if (Array.isArray(value)) {
    const joined = value
      .map((item) => readStringParam(item))
      .filter((item): item is string => Boolean(item))
      .join(',');
    return joined || undefined;
  }
  return undefined;
}

function readNumberParam(value: unknown): number | undefined {
  if (typeof value === 'number' && Number.isFinite(value)) {
    return value;
  }
  if (typeof value === 'string' && value.trim() !== '') {
    const parsed = Number(value);
    return Number.isFinite(parsed) ? parsed : undefined;
  }
  return undefined;
}

function readNonNegativeIntParam(value: unknown): number | undefined {
  const parsed = readNumberParam(value);
  if (parsed === undefined || parsed < 0) {
    return undefined;
  }
  const floored = Math.floor(parsed);
  return floored === 0 ? 0 : floored;
}

function readBooleanParam(value: unknown): boolean | undefined {
  if (typeof value === 'boolean') return value;
  if (value === 'true' || value === '1' || value === 1) return true;
  if (value === 'false' || value === '0' || value === 0) return false;
  return undefined;
}

function normalizeCollectionTab(value: unknown): CollectionTab {
  if (
    value === 'automations' ||
    value === 'runs' ||
    value === 'keywords' ||
    value === 'pacing'
  ) {
    return value;
  }
  return 'automations';
}

function normalizeAiLeadsTab(value: unknown): AiLeadsTab {
  if (value === 'jobs' || value === 'employers' || value === 'leads') {
    return value;
  }
  return 'jobs';
}

function normalizeSettingsSection(value: unknown): SettingsSection {
  if (
    value === 'llm' ||
    value === 'proxy' ||
    value === 'search' ||
    value === 'leads'
  ) {
    return value;
  }
  return 'llm';
}

export function normalizeLegacyHash(rawHash: string): string {
  const trimmed = String(rawHash || '').trim();
  const withoutHash = trimmed.startsWith('#') ? trimmed.slice(1) : trimmed;
  if (!withoutHash || withoutHash === '/') {
    return '/overview';
  }

  const queryIndex = withoutHash.indexOf('?');
  const rawPath =
    queryIndex >= 0 ? withoutHash.slice(0, queryIndex) : withoutHash;
  const rawQuery = queryIndex >= 0 ? withoutHash.slice(queryIndex + 1) : '';
  const cleanedPath = rawPath.replace(/^\/+/, '').replace(/\/+$/, '');
  const segments = cleanedPath.split('/').filter(Boolean);
  const first = (segments[0] || '').toLowerCase();

  if (!first || first === 'dashboard' || first === 'overview') {
    return '/overview';
  }

  if (first === 'jobs') {
    return rawQuery ? `/jobs?${rawQuery}` : '/jobs';
  }

  if (first === 'add-job') {
    const params = new URLSearchParams(rawQuery);
    params.set('intake', '1');
    return `/jobs?${params.toString()}`;
  }

  if (first === 'companies') {
    return rawQuery ? `/companies?${rawQuery}` : '/companies';
  }

  if (first === 'scheduler') {
    return '/collection?tab=automations';
  }

  if (first === 'crawl-tasks') {
    return '/collection?tab=runs';
  }

  if (first === 'offertoday-keywords') {
    return '/collection?tab=keywords';
  }

  if (first === 'collection') {
    return rawQuery ? `/collection?${rawQuery}` : '/collection';
  }

  if (first === 'ai') {
    if (!rawQuery) {
      return '/ai-leads';
    }
    const incoming = new URLSearchParams(rawQuery);
    const serialized = incoming.toString();
    if (!serialized) {
      return '/ai-leads';
    }
    const run = incoming.get('run')?.trim();
    const hasTab = Boolean(incoming.get('tab')?.trim());
    if (run && !hasTab) {
      const ordered = new URLSearchParams();
      ordered.set('tab', 'jobs');
      for (const [key, value] of incoming.entries()) {
        if (key === 'tab' && !value.trim()) continue;
        ordered.append(key, value);
      }
      return `/ai-leads?${ordered.toString()}`;
    }
    return `/ai-leads?${serialized}`;
  }

  if (first === 'ai-leads') {
    return rawQuery ? `/ai-leads?${rawQuery}` : '/ai-leads';
  }

  if (first === 'settings') {
    if (rawQuery) {
      const params = new URLSearchParams(rawQuery);
      if (params.get('section') === 'scraper-pacing') {
        return '/collection?tab=pacing';
      }
      return `/settings?${rawQuery}`;
    }
    return '/settings';
  }

  return '/overview';
}

export interface HashHistoryWindow {
  location: {
    hash: string;
    pathname: string;
    search: string;
  };
  history: {
    state: unknown;
    replaceState: (
      data: unknown,
      unused: string,
      url?: string | URL | null,
    ) => void;
  };
  addEventListener: (
    type: string,
    listener: () => void,
    options?: boolean,
  ) => void;
  removeEventListener: (
    type: string,
    listener: () => void,
    options?: boolean,
  ) => void;
}

function hasRecordProperty<K extends string>(
  obj: object,
  key: K,
): obj is Record<K, unknown> {
  return key in obj;
}

function isHashHistoryWindow(value: unknown): value is HashHistoryWindow {
  if (typeof value !== 'object' || value === null) return false;
  if (
    !hasRecordProperty(value, 'addEventListener') ||
    typeof value.addEventListener !== 'function' ||
    !hasRecordProperty(value, 'removeEventListener') ||
    typeof value.removeEventListener !== 'function' ||
    !hasRecordProperty(value, 'location') ||
    typeof value.location !== 'object' ||
    value.location === null ||
    !hasRecordProperty(value, 'history') ||
    typeof value.history !== 'object' ||
    value.history === null
  ) {
    return false;
  }
  return (
    hasRecordProperty(value.history, 'replaceState') &&
    typeof value.history.replaceState === 'function'
  );
}

function getBrowserWindow(): HashHistoryWindow | undefined {
  return isHashHistoryWindow(globalThis) ? globalThis : undefined;
}

export function createNormalizedHashHistory(
  win: HashHistoryWindow | undefined = getBrowserWindow(),
): RouterHistory {
  const nativeReplaceState = win
    ? win.history.replaceState.bind(win.history)
    : null;

  const normalizeRawHash = () => {
    if (!win || !nativeReplaceState) return;
    const canonical = normalizeLegacyHash(win.location.hash);
    const expectedHash = `#${canonical}`;
    if (win.location.hash !== expectedHash) {
      nativeReplaceState(
        win.history.state,
        '',
        `${win.location.pathname}${win.location.search}${expectedHash}`,
      );
    }
  };

  if (win && nativeReplaceState) {
    normalizeRawHash();
    win.addEventListener('popstate', normalizeRawHash, true);
  }

  const history = createHashHistory({
    window: win,
  });
  if (!win || !nativeReplaceState) {
    return history;
  }

  let handlingHashChange = false;
  const syncHash = () => {
    if (handlingHashChange) return;
    const currentHash = win.location.hash;
    const canonical = normalizeLegacyHash(currentHash);
    const expectedHash = `#${canonical}`;
    const previousHref = history.location.href;
    if (previousHref === canonical && currentHash === expectedHash) {
      return;
    }

    handlingHashChange = true;
    try {
      history.replace(canonical);
      queueMicrotask(() => {
        const activeHref = history.location.href;
        const activeExpectedHash = `#${activeHref}`;
        if (
          activeHref === previousHref &&
          win.location.hash !== activeExpectedHash
        ) {
          nativeReplaceState(
            win.history.state,
            '',
            `${win.location.pathname}${win.location.search}${activeExpectedHash}`,
          );
        }
      });
    } finally {
      handlingHashChange = false;
    }
  };

  win.addEventListener('hashchange', syncHash);
  const originalDestroy = history.destroy;
  history.destroy = () => {
    win.removeEventListener('popstate', normalizeRawHash, true);
    win.removeEventListener('hashchange', syncHash);
    originalDestroy();
  };

  return history;
}

function resolveWorkspacePath(pathname: string): WorkspacePath {
  if (pathname.startsWith('/jobs')) return '/jobs';
  if (pathname.startsWith('/companies')) return '/companies';
  if (pathname.startsWith('/collection')) return '/collection';
  if (pathname.startsWith('/ai-leads')) return '/ai-leads';
  if (pathname.startsWith('/settings')) return '/settings';
  return '/overview';
}

function RootLayout(): React.ReactElement {
  const mainRef = useRef<HTMLElement | null>(null);
  const committedPathnameRef = useRef<string | null>(null);
  const exitGuardController = useContext(ShellExitGuardContext);
  const navigate = useNavigate();
  const pathname = useRouterState({
    select: (state) => state.location.pathname,
  });
  const activeWorkspacePath = resolveWorkspacePath(pathname);

  useBlocker({
    shouldBlockFn: ({ current, next }) => {
      if (!exitGuardController) return false;
      const sameDestination =
        current.pathname === next.pathname &&
        JSON.stringify(current.search) === JSON.stringify(next.search);
      if (sameDestination) {
        return false;
      }
      return !exitGuardController.confirmNavigation();
    },
    enableBeforeUnload: false,
  });

  useEffect(() => {
    if (typeof document !== 'undefined') {
      document.title = WORKSPACE_DOCUMENT_TITLES[activeWorkspacePath];
    }
  }, [activeWorkspacePath]);

  useLayoutEffect(() => {
    if (committedPathnameRef.current === activeWorkspacePath) {
      return;
    }
    committedPathnameRef.current = activeWorkspacePath;
    if (mainRef.current) {
      mainRef.current.scrollTop = 0;
    }
  }, [activeWorkspacePath]);

  const handleSidebarNavigate = useCallback(
    (to: WorkspacePath) => {
      if (to === activeWorkspacePath && pathname === to) {
        return;
      }
      void navigate({ to, resetScroll: false });
    },
    [activeWorkspacePath, navigate, pathname],
  );

  return (
    <div className="flex h-screen w-screen min-w-[320px] flex-col overflow-hidden bg-surface-0 text-ink-primary md:flex-row">
      <a
        className="fixed left-3 top-3 z-[200] max-w-[calc(100vw-1.5rem)] -translate-y-[calc(100%+1rem)] break-words rounded-md border border-brand bg-surface-1 px-4 py-3 text-sm font-semibold text-ink-primary focus:translate-y-0 focus:outline-2 focus:outline-offset-2 focus:outline-brand"
        href="#main-content"
        onClick={(event) => {
          event.preventDefault();
          mainRef.current?.focus({ preventScroll: true });
          if (mainRef.current) {
            mainRef.current.scrollTop = 0;
          }
        }}
      >
        Skip to main content
      </a>

      <AppSidebar
        activePath={activeWorkspacePath}
        onNavigate={handleSidebarNavigate}
      />

      <main
        ref={mainRef}
        id="main-content"
        className="relative min-h-0 min-w-0 flex-1 overflow-y-auto bg-surface-0 focus-visible:outline-2 focus-visible:-outline-offset-4 focus-visible:outline-brand md:h-screen"
        tabIndex={-1}
      >
        <div className="mx-auto min-h-full w-full max-w-[1480px] p-4 sm:p-6">
          <WorkspaceErrorBoundary resetKey={pathname}>
            <Suspense
              fallback={
                <div
                  className="flex min-h-[260px] items-center justify-center gap-3 text-sm text-ink-secondary"
                  role="status"
                  aria-live="polite"
                  aria-label="Loading view"
                >
                  Loading view...
                </div>
              }
            >
              <Outlet />
            </Suspense>
          </WorkspaceErrorBoundary>
        </div>
      </main>
    </div>
  );
}

function OverviewRouteView(): React.ReactElement {
  const navigate = useNavigate();

  const handleOverviewNavigate = useCallback(
    (to: string, search?: Record<string, unknown>) => {
      const target = resolveWorkspacePath(to);
      switch (target) {
        case '/jobs':
          void navigate({
            to: '/jobs',
            search: validateJobsSearch(search ?? {}),
            resetScroll: false,
          });
          return;
        case '/companies':
          void navigate({
            to: '/companies',
            search: validateCompaniesSearch(search ?? {}),
            resetScroll: false,
          });
          return;
        case '/collection':
          void navigate({
            to: '/collection',
            search: validateCollectionSearch(search ?? {}),
            resetScroll: false,
          });
          return;
        case '/ai-leads':
          void navigate({
            to: '/ai-leads',
            search: validateAiLeadsSearch(search ?? {}),
            resetScroll: false,
          });
          return;
        case '/settings':
          void navigate({
            to: '/settings',
            search: validateSettingsSearch(search ?? {}),
            resetScroll: false,
          });
          return;
        case '/overview':
        default:
          void navigate({ to: '/overview', resetScroll: false });
      }
    },
    [navigate],
  );

  return <OverviewWorkspace onNavigate={handleOverviewNavigate} />;
}

function CollectionRouteView(): React.ReactElement {
  const search = useSearch({ from: '/collection' });
  const navigate = useNavigate();
  const activeTab = normalizeCollectionTab(search.tab);

  const handleTabChange = useCallback(
    (nextValue: string) => {
      const nextTab = normalizeCollectionTab(nextValue);
      void navigate({
        to: '/collection',
        search: { tab: nextTab },
        replace: true,
        resetScroll: false,
      });
    },
    [navigate],
  );

  return (
    <CollectionWorkspace
      initialTab={activeTab}
      onTabChange={handleTabChange}
    />
  );
}

function AiLeadsRouteView(): React.ReactElement {
  const search = useSearch({ from: '/ai-leads' });
  const navigate = useNavigate();
  const activeTab = normalizeAiLeadsTab(search.tab);

  const handleTabChange = useCallback(
    (nextValue: string) => {
      const nextTab = normalizeAiLeadsTab(nextValue);
      void navigate({
        to: '/ai-leads',
        search: {
          tab: nextTab,
          ...(nextTab === 'jobs' && search.run ? { run: search.run } : {}),
        },
        replace: true,
        resetScroll: false,
      });
    },
    [navigate, search.run],
  );

  return (
    <AiLeadsWorkspace
      initialTab={activeTab}
      initialRunId={search.run ?? null}
      onTabChange={handleTabChange}
    />
  );
}

function SettingsRouteView(): React.ReactElement {
  const search = useSearch({ from: '/settings' });
  const navigate = useNavigate();
  const activeSection = normalizeSettingsSection(search.section);

  const handleSectionChange = useCallback(
    (nextValue: string) => {
      const nextSection = normalizeSettingsSection(nextValue);
      void navigate({
        to: '/settings',
        search: { section: nextSection },
        replace: true,
        resetScroll: false,
      });
    },
    [navigate],
  );

  return (
    <SettingsWorkspace
      initialSection={activeSection}
      onSectionChange={handleSectionChange}
    />
  );
}

const rootRoute = createRootRoute({
  component: RootLayout,
});

const indexRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/',
  beforeLoad: () => {
    throw redirect({ to: '/overview', replace: true });
  },
});

const overviewRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/overview',
  component: OverviewRouteView,
});

function validateJobsSearch(raw: Record<string, unknown>): JobsRouteSearch {
  const search: JobsRouteSearch = {};
  const assignString = (
    key:
      | 'q'
      | 'source_site'
      | 'country'
      | 'skill_ids'
      | 'company_id'
      | 'company_name'
      | 'industry'
      | 'sub_industry'
      | 'currency'
      | 'category'
      | 'job_id',
  ) => {
    const value = readStringParam(raw[key]);
    if (value) {
      search[key] = value;
    } else if (key in raw) {
      search[key] = undefined;
    }
  };

  assignString('q');
  assignString('source_site');
  assignString('country');
  assignString('skill_ids');
  assignString('company_id');
  assignString('company_name');
  assignString('industry');
  assignString('sub_industry');

  const directOnly = readBooleanParam(raw.direct_only);
  if (directOnly !== undefined) {
    search.direct_only = directOnly;
  } else if ('direct_only' in raw) {
    search.direct_only = undefined;
  }

  const foldDuplicates = readBooleanParam(raw.fold_duplicates);
  if (foldDuplicates !== undefined) {
    search.fold_duplicates = foldDuplicates;
  } else if ('fold_duplicates' in raw) {
    search.fold_duplicates = undefined;
  }

  const retrievalMode = readStringParam(raw.retrieval_mode)?.toLowerCase();
  if (
    retrievalMode === 'hybrid' ||
    retrievalMode === 'lexical' ||
    retrievalMode === 'semantic'
  ) {
    search.retrieval_mode = retrievalMode;
  } else if ('retrieval_mode' in raw) {
    search.retrieval_mode = undefined;
  }

  const sortBy = readStringParam(raw.sort_by)?.toLowerCase();
  if (
    sortBy === 'relevance' ||
    sortBy === 'posted_date_desc' ||
    sortBy === 'posted_date_asc' ||
    sortBy === 'salary_desc' ||
    sortBy === 'salary_asc' ||
    sortBy === 'created_at_desc' ||
    sortBy === 'experience_asc' ||
    sortBy === 'experience_desc'
  ) {
    search.sort_by = sortBy;
  } else if ('sort_by' in raw) {
    search.sort_by = undefined;
  }

  assignString('currency');

  const minSalary = readNonNegativeIntParam(raw.min_salary);
  if (minSalary !== undefined) {
    search.min_salary = minSalary;
  } else if ('min_salary' in raw) {
    search.min_salary = undefined;
  }

  const maxSalary = readNonNegativeIntParam(raw.max_salary);
  if (maxSalary !== undefined) {
    search.max_salary = maxSalary;
  } else if ('max_salary' in raw) {
    search.max_salary = undefined;
  }

  assignString('category');

  if (raw.drawer === 'add' || raw.drawer === 'edit') {
    search.drawer = raw.drawer;
  } else if ('drawer' in raw) {
    search.drawer = undefined;
  }

  const intake = readStringParam(raw.intake);
  if (intake === '1' || intake === 'true' || raw.intake === true) {
    search.intake = '1';
  } else if ('intake' in raw) {
    search.intake = undefined;
  }

  assignString('job_id');
  return search;
}

const jobsRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/jobs',
  validateSearch: validateJobsSearch,
  component: JobsWorkspace,
});

function validateCompaniesSearch(
  raw: Record<string, unknown>,
): CompaniesRouteSearch {
  const search: CompaniesRouteSearch = {};
  const q = readStringParam(raw.q);
  if (q) search.q = q;
  const companyId = readStringParam(raw.company_id);
  if (companyId) search.company_id = companyId;
  const country = readStringParam(raw.country);
  if (country) search.country = country;
  const employerKind = readStringParam(raw.employer_kind);
  if (employerKind) search.employer_kind = employerKind;
  const industry = readStringParam(raw.industry);
  if (industry) search.industry = industry;
  return search;
}

function validateCollectionSearch(
  raw: Record<string, unknown>,
): CollectionRouteSearch {
  const search: CollectionRouteSearch = {};
  if (
    raw.tab === 'automations' ||
    raw.tab === 'runs' ||
    raw.tab === 'keywords' ||
    raw.tab === 'pacing'
  ) {
    search.tab = raw.tab;
  }
  return search;
}

function validateAiLeadsSearch(
  raw: Record<string, unknown>,
): AiLeadsRouteSearch {
  const search: AiLeadsRouteSearch = {};
  if (raw.tab === 'jobs' || raw.tab === 'employers' || raw.tab === 'leads') {
    search.tab = raw.tab;
  }
  const run = readStringParam(raw.run);
  if (run) {
    search.run = run;
  }
  return search;
}

function validateSettingsSearch(
  raw: Record<string, unknown>,
): SettingsRouteSearch {
  const search: SettingsRouteSearch = {};
  const section = readStringParam(raw.section);
  if (section) search.section = section;
  return search;
}

const companiesRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/companies',
  validateSearch: validateCompaniesSearch,
  component: CompaniesWorkspace,
});

const collectionRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/collection',
  validateSearch: validateCollectionSearch,
  component: CollectionRouteView,
});

const aiLeadsRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/ai-leads',
  validateSearch: validateAiLeadsSearch,
  component: AiLeadsRouteView,
});

const settingsRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/settings',
  validateSearch: validateSettingsSearch,
  beforeLoad: ({ search }) => {
    if (search.section === 'scraper-pacing') {
      throw redirect({
        to: '/collection',
        search: { tab: 'pacing' },
        replace: true,
      });
    }
  },
  component: SettingsRouteView,
});

// Legacy path redirect routes (ensures both HashHistory and MemoryHistory redirect cleanly)
const legacyDashboardRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/dashboard',
  beforeLoad: () => {
    throw redirect({ to: '/overview', replace: true });
  },
});

const legacyAddJobRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/add-job',
  beforeLoad: ({ location }) => {
    const raw = location.searchStr.startsWith('?')
      ? location.searchStr.slice(1)
      : location.searchStr;
    const params = Object.fromEntries(new URLSearchParams(raw).entries());
    const search = validateJobsSearch({ ...params, intake: '1' });
    throw redirect({ to: '/jobs', search, replace: true });
  },
});

const legacySchedulerRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/scheduler',
  beforeLoad: () => {
    throw redirect({
      to: '/collection',
      search: { tab: 'automations' },
      replace: true,
    });
  },
});

const legacySchedulerSubRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/scheduler/$',
  beforeLoad: () => {
    throw redirect({
      to: '/collection',
      search: { tab: 'automations' },
      replace: true,
    });
  },
});

const legacyCrawlTasksRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/crawl-tasks',
  beforeLoad: () => {
    throw redirect({
      to: '/collection',
      search: { tab: 'runs' },
      replace: true,
    });
  },
});

const legacyOfferTodayKeywordsRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/offertoday-keywords',
  beforeLoad: () => {
    throw redirect({
      to: '/collection',
      search: { tab: 'keywords' },
      replace: true,
    });
  },
});

const legacyAiRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/ai',
  beforeLoad: ({ location }) => {
    const raw = location.searchStr.startsWith('?')
      ? location.searchStr.slice(1)
      : location.searchStr;
    const params = new URLSearchParams(raw);
    const run = readStringParam(params.get('run'));
    const rawTab = params.get('tab');
    const search: AiLeadsRouteSearch = {};
    if (rawTab === 'jobs' || rawTab === 'employers' || rawTab === 'leads') {
      search.tab = rawTab;
    } else if (run) {
      search.tab = 'jobs';
    }
    if (run) {
      search.run = run;
    }
    throw redirect({ to: '/ai-leads', search, replace: true });
  },
});

const fallbackRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '$',
  beforeLoad: () => {
    throw redirect({ to: '/overview', replace: true });
  },
});

export const routeTree = rootRoute.addChildren([
  indexRoute,
  overviewRoute,
  jobsRoute,
  companiesRoute,
  collectionRoute,
  aiLeadsRoute,
  settingsRoute,
  legacyDashboardRoute,
  legacyAddJobRoute,
  legacySchedulerRoute,
  legacySchedulerSubRoute,
  legacyCrawlTasksRoute,
  legacyOfferTodayKeywordsRoute,
  legacyAiRoute,
  fallbackRoute,
]);

function RouterErrorFallback({
  error,
  reset,
}: {
  error: unknown;
  reset: () => void;
}): React.ReactElement {
  useEffect(() => {
    logError('workspace.render_error', { error });
  }, [error]);

  return <WorkspaceErrorFallback error={error} onReset={reset} />;
}

export function createAppRouter(history?: RouterHistory) {
  return createRouter({
    routeTree,
    history: history ?? createNormalizedHashHistory(),
    defaultPreload: 'intent',
    defaultErrorComponent: RouterErrorFallback,
  });
}

export type AppRouter = ReturnType<typeof createAppRouter>;

declare module '@tanstack/react-router' {
  interface Register {
    router: AppRouter;
  }
}

export interface AppRouterShellProps {
  router?: AppRouter;
  history?: RouterHistory;
  queryClient?: QueryClient;
}

export function AppRouterShell({
  router: routerProp,
  history: historyProp,
  queryClient = appQueryClient,
}: AppRouterShellProps) {
  const exitGuardsRef = useRef<Set<ExitGuardFn>>(new Set());
  const registerExitGuard = useCallback<RegisterExitGuardFn>((guard) => {
    exitGuardsRef.current.add(guard);
    return () => {
      exitGuardsRef.current.delete(guard);
    };
  }, []);
  const confirmNavigation = useCallback(
    () => [...exitGuardsRef.current].every((guard) => guard()),
    [],
  );

  const ownsRouter = !routerProp;
  const [routerState, setRouterState] = React.useState<{
    router: AppRouter | null;
    version: number;
  }>(() => ({
    router: routerProp ? null : createAppRouter(historyProp),
    version: 0,
  }));
  const destroyedRef = useRef(false);

  useEffect(() => {
    if (!ownsRouter) return undefined;
    if (destroyedRef.current) {
      destroyedRef.current = false;
      setRouterState((prev) => ({
        router: createAppRouter(historyProp),
        version: prev.version + 1,
      }));
      return undefined;
    }
    const routerToClean = routerState.router;
    return () => {
      destroyedRef.current = true;
      routerToClean?.history.destroy();
    };
  }, [ownsRouter, historyProp, routerState.router]);

  const activeRouter = routerProp ?? routerState.router;
  const guardController = React.useMemo<ShellExitGuardController>(
    () => ({ registerExitGuard, confirmNavigation }),
    [registerExitGuard, confirmNavigation],
  );

  if (!activeRouter) {
    return null;
  }

  return (
    <QueryClientProvider client={queryClient}>
      <ShellExitGuardContext.Provider value={guardController}>
        <ManualJobExitContext.Provider value={registerExitGuard}>
          <RouterProvider key={routerState.version} router={activeRouter} />
        </ManualJobExitContext.Provider>
      </ShellExitGuardContext.Provider>
    </QueryClientProvider>
  );
}
