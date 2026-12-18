import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import * as React from 'react';
import { afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import { MultiSourceLaunchDialog } from './collection/MultiSourceLaunchDialog';
import { EmployerDetailSheet } from './companies/EmployerDetailSheet';
import type {
  ApiErrorInfo,
  CanonicalEmployerView,
  CompanyIndustryGroup,
} from './companies/types';
import { JobIntakeSheet } from './jobs/JobIntakeSheet';

class ResizeObserverShim {
  observe() {}
  unobserve() {}
  disconnect() {}
}

beforeAll(() => {
  if (typeof globalThis.ResizeObserver === 'undefined') {
    globalThis.ResizeObserver =
      ResizeObserverShim as unknown as typeof ResizeObserver;
  }
  if (!Element.prototype.scrollIntoView) {
    Element.prototype.scrollIntoView = () => {};
  }
});

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(body === null ? 'null' : JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });
}

function makeTestClient() {
  return new QueryClient({
    defaultOptions: {
      queries: { retry: false, gcTime: 0 },
      mutations: { retry: false },
    },
  });
}

function makeEmployer(
  overrides: Partial<CanonicalEmployerView> = {},
): CanonicalEmployerView {
  return {
    key: 'emp-1',
    primaryCompanyId: 'comp-1',
    canonicalEmployerId: 'canon-1',
    name: 'Acme Cloud HK',
    employerKind: 'direct',
    industryL1Code: 'tech',
    industryL1Label: 'Technology',
    industryL2Code: 'tech_saas',
    industryL2Label: 'SaaS',
    primaryIndustryCode: 'tech_saas',
    rawIndustryText: 'SaaS',
    industryOverrideByOperator: false,
    employerKindOverrideByOperator: false,
    aiDescription: null,
    aiDescriptionUpdatedAt: null,
    website: 'https://acme.example.com',
    locations: ['Hong Kong'],
    sourceSites: ['jobsdb'],
    countries: ['HK'],
    jobCount: 3,
    linkedCompanies: [],
    rawRecords: [],
    createdAt: '2026-06-01T00:00:00Z',
    updatedAt: '2026-06-01T00:00:00Z',
    ...overrides,
  };
}

const INDUSTRY_CATALOG: CompanyIndustryGroup[] = [
  {
    code: 'tech',
    label: 'Technology',
    subSectors: [
      { code: 'tech_saas', label: 'SaaS' },
      { code: 'tech_ai', label: 'AI & Data' },
    ],
  },
  {
    code: 'fin',
    label: 'Financial Services',
    subSectors: [{ code: 'fin_banking', label: 'Banking' }],
  },
];

describe('Drawer and Dialog validation, submission-lock, and error-banner reset edges (Wave 16D)', () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it('validates JobIntakeSheet bounds, blocks double-submit & in-flight close, clears errors on edit, and supports 409 confirmation', async () => {
    const user = userEvent.setup();
    const client = makeTestClient();
    const manualPostBodies: Array<Record<string, unknown>> = [];
    const idempotencyKeys: Array<string | null> = [];
    let releaseFirstPost!: (response: Response) => void;
    let callIndex = 0;

    vi.stubGlobal(
      'fetch',
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = new URL(
          typeof input === 'string'
            ? input
            : input instanceof URL
              ? input.href
              : input.url,
          'http://localhost',
        );
        if (url.pathname === '/api/jobs/manual') {
          callIndex += 1;
          const headers = new Headers(init?.headers);
          idempotencyKeys.push(headers.get('Idempotency-Key'));
          manualPostBodies.push(
            JSON.parse(String(init?.body ?? '{}')) as Record<string, unknown>,
          );
          if (callIndex === 1) {
            return await new Promise<Response>((resolve) => {
              releaseFirstPost = resolve;
            });
          }
          if (callIndex === 2) {
            return jsonResponse(
              {
                detail: {
                  message: 'Possible duplicate posting detected.',
                  duplicate_confirmation: 'a'.repeat(64),
                },
              },
              409,
            );
          }
          return jsonResponse({
            id: 'manual-job-1',
            job_id: 'manual:1',
            title: 'Staff SRE',
            company_id: 'comp-new',
            company_name: 'Nova Labs',
            location: 'Hong Kong',
            country_code: 'HK',
            source_site: 'manual',
            employer_kind: 'direct',
            salary_range: 'Competitive',
            posted_date: '2026-06-15T00:00:00Z',
            skills: [],
          });
        }
        return jsonResponse({});
      }),
    );

    const onOpenChange = vi.fn();
    const onSaved = vi.fn();
    const confirmSpy = vi.spyOn(window, 'confirm').mockReturnValue(false);

    render(
      <QueryClientProvider client={client}>
        <JobIntakeSheet
          open={true}
          mode="add"
          onOpenChange={onOpenChange}
          onSaved={onSaved}
        />
      </QueryClientProvider>,
    );

    const form = document.getElementById('jobs-intake-form') as HTMLFormElement;
    expect(form).toBeTruthy();

    // Whitespace title rejected with zero API calls
    await user.type(screen.getByLabelText(/Job Title \*/i), '   ');
    fireEvent.submit(form);
    expect(screen.getByText('Job title is required.')).toBeInTheDocument();
    expect(manualPostBodies).toHaveLength(0);

    // Switching to Existing Company without selecting clears title error and enforces selection
    await user.clear(screen.getByLabelText(/Job Title \*/i));
    await user.type(screen.getByLabelText(/Job Title \*/i), 'Staff SRE');
    await user.click(screen.getByRole('button', { name: 'Existing Company' }));
    expect(screen.queryByText('Job title is required.')).not.toBeInTheDocument();
    fireEvent.submit(form);
    expect(
      screen.getByText('Select an existing company or switch to New Company.'),
    ).toBeInTheDocument();

    // Switch back to New Company, verify empty company name + salary & experience bounds
    await user.click(screen.getByRole('button', { name: 'New Company' }));
    fireEvent.submit(form);
    expect(screen.getByText('Company name is required.')).toBeInTheDocument();

    await user.type(screen.getByLabelText(/Company Name \*/i), 'Nova Labs');
    fireEvent.change(screen.getByLabelText('Min Salary'), {
      target: { value: '90000' },
    });
    fireEvent.change(screen.getByLabelText('Max Salary'), {
      target: { value: '70000' },
    });
    fireEvent.submit(form);
    expect(
      screen.getByText('Minimum salary cannot exceed maximum salary.'),
    ).toBeInTheDocument();

    fireEvent.change(screen.getByLabelText('Max Salary'), {
      target: { value: '120000' },
    });
    fireEvent.change(screen.getByLabelText(/Experience Min/i), {
      target: { value: '1.5' },
    });
    fireEvent.submit(form);
    expect(
      screen.getByText('Experience years must be non-negative whole numbers.'),
    ).toBeInTheDocument();

    fireEvent.change(screen.getByLabelText(/Experience Min/i), {
      target: { value: '8' },
    });
    fireEvent.change(screen.getByLabelText(/Experience Max/i), {
      target: { value: '3' },
    });
    fireEvent.submit(form);
    expect(
      screen.getByText('Minimum experience cannot exceed maximum experience.'),
    ).toBeInTheDocument();
    expect(manualPostBodies).toHaveLength(0);

    // Fix bounds -> synchronous double-submit fires strictly 1 POST and blocks Cancel close while pending
    fireEvent.change(screen.getByLabelText(/Experience Max/i), {
      target: { value: '10' },
    });
    const saveButton = screen.getByRole('button', { name: 'Save Job' });
    fireEvent.click(saveButton);
    fireEvent.click(saveButton);
    await waitFor(() => expect(manualPostBodies).toHaveLength(1));

    await user.click(screen.getByRole('button', { name: 'Cancel' }));
    expect(onOpenChange).not.toHaveBeenCalled();

    // Resolve first POST as 500 -> shows error & Retry Save; edit regenerates Idempotency-Key and clears error
    releaseFirstPost(jsonResponse({ detail: 'Manual intake error' }, 500));
    expect(await screen.findByText('Manual intake error')).toBeInTheDocument();

    await user.type(screen.getByLabelText(/^Location$/i), 'Central');
    expect(screen.queryByText('Manual intake error')).not.toBeInTheDocument();

    // Dirty close confirmation: cancelled confirm keeps dialog open
    fireEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    expect(confirmSpy).toHaveBeenCalledWith('Discard unsaved job changes?');
    expect(onOpenChange).not.toHaveBeenCalled();

    // Next submit hits 409 duplicate confirmation -> Save Anyway succeeds on retry
    fireEvent.click(screen.getByRole('button', { name: 'Save Job' }));
    const saveAnyway = await screen.findByRole('button', {
      name: 'Save Anyway',
    });
    await user.click(saveAnyway);
    await waitFor(() => expect(onSaved).toHaveBeenCalledTimes(1));
    expect(onOpenChange).toHaveBeenCalledWith(false);
    expect(manualPostBodies).toHaveLength(3);
    expect(manualPostBodies[2]?.duplicate_confirmation).toBe('a'.repeat(64));
    expect(idempotencyKeys[0]).toBeTruthy();
    expect(idempotencyKeys[1]).not.toBe(idempotencyKeys[0]);
  });

  it('prevents EmployerDetailSheet synchronous double-submit and dismisses stale saveError on classification edits', async () => {
    const user = userEvent.setup();
    let releaseSave!: () => void;
    let releaseEnrich!: () => void;
    const onSaveClassification = vi.fn(
      () =>
        new Promise<void>((resolve) => {
          releaseSave = resolve;
        }),
    );
    const onEnrichDescription = vi.fn(
      () =>
        new Promise<void>((resolve) => {
          releaseEnrich = resolve;
        }),
    );

    function Harness() {
      const [saveError, setSaveError] = React.useState<ApiErrorInfo | null>({
        message: 'Previous classification conflict',
        status: 409,
        code: 'conflict',
        requestId: 'req-emp-1',
      });
      const [tick, setTick] = React.useState(0);

      return (
        <div>
          <button
            type="button"
            data-testid="harness-rerender"
            onClick={() => setTick((t) => t + 1)}
          >
            Rerender ({tick})
          </button>
          <button
            type="button"
            data-testid="harness-trigger-error"
            onClick={() =>
              setSaveError({
                message: 'Updated conflict error',
                status: 409,
                code: 'conflict',
                requestId: 'req-emp-2',
              })
            }
          >
            Trigger New Error
          </button>
          <EmployerDetailSheet
            employer={makeEmployer()}
            open={true}
            onOpenChange={vi.fn()}
            industryCatalog={INDUSTRY_CATALOG}
            onViewJobs={vi.fn()}
            buildJobsHref={() => '/jobs'}
            onEnrichDescription={onEnrichDescription}
            isEnrichingDescription={false}
            enrichError={null}
            onSaveClassification={onSaveClassification}
            isSavingClassification={false}
            saveError={saveError}
          />
        </div>
      );
    }

    render(<Harness />);

    // Initial saveError renders cleanly; changing Employer Kind dismisses stale error
    expect(
      screen.getByText('Previous classification conflict'),
    ).toBeInTheDocument();
    await user.selectOptions(
      screen.getByLabelText('Employer Kind'),
      'agency',
    );
    expect(
      screen.queryByText('Previous classification conflict'),
    ).not.toBeInTheDocument();

    // Unrelated parent re-render keeps dismissed error hidden
    fireEvent.click(screen.getByTestId('harness-rerender'));
    expect(
      screen.queryByText('Previous classification conflict'),
    ).not.toBeInTheDocument();

    // Synchronous double-click on Save Classification invokes onSaveClassification strictly once
    const saveBtn = screen.getByRole('button', {
      name: /Save Classification/i,
    });
    fireEvent.click(saveBtn);
    fireEvent.click(saveBtn);
    expect(onSaveClassification).toHaveBeenCalledTimes(1);

    // Synchronous double-click on Enrich Description invokes onEnrichDescription strictly once
    const enrichBtn = screen.getByRole('button', {
      name: /Enrich Description/i,
    });
    fireEvent.click(enrichBtn);
    fireEvent.click(enrichBtn);
    expect(onEnrichDescription).toHaveBeenCalledTimes(1);

    releaseSave();
    releaseEnrich();
    await waitFor(() =>
      expect(screen.getByText('Classification saved')).toBeInTheDocument(),
    );

    // Changing sub-industry clears "Classification saved" status
    await user.selectOptions(
      screen.getByLabelText('Sub-Industry'),
      'tech_ai',
    );
    expect(screen.queryByText('Classification saved')).not.toBeInTheDocument();

    // Clicking Save Classification resets dismissal so a newly surfaced saveError is visible again
    fireEvent.click(screen.getByTestId('harness-trigger-error'));
    fireEvent.click(
      screen.getByRole('button', { name: /Save Classification/i }),
    );
    expect(screen.getByText('Updated conflict error')).toBeInTheDocument();
    releaseSave();
  });

  it('enforces MultiSourceLaunchDialog numeric bounds, clears validation errors on edit/phase change, and deduplicates preview/dispatch clicks', async () => {
    const user = userEvent.setup();
    const client = makeTestClient();
    let previewCalls = 0;
    let dispatchCalls = 0;
    let releasePreview!: (res: Response) => void;
    let releaseDispatch!: (res: Response) => void;

    vi.stubGlobal(
      'fetch',
      vi.fn(async (input: RequestInfo | URL) => {
        const url = new URL(
          typeof input === 'string'
            ? input
            : input instanceof URL
              ? input.href
              : input.url,
          'http://localhost',
        );
        if (url.pathname === '/api/dispatch-plans/multi-source/backlog-summary') {
          return jsonResponse({
            global_browser_worker_budget: 4,
            active_browser_workers: 0,
            queued_browser_workers: 0,
            sources: [
              {
                source_site: 'jobsdb',
                label: 'JobsDB',
                pending_detail_count: 15,
                has_active_detail_conflict: false,
                active_detail_crawl_job_id: null,
                active_run_count: 0,
                default_crawl_mode: 'headless',
                supported_crawl_modes: ['headless', 'headed'],
                default_max_pages: 3,
                listing_concurrency: 2,
                detail_concurrency: 3,
                lightweight_page_mode: true,
                is_browser_backed: true,
              },
            ],
          });
        }
        if (url.pathname === '/api/dispatch-plans/multi-source/preview') {
          previewCalls += 1;
          return await new Promise<Response>((resolve) => {
            releasePreview = resolve;
          });
        }
        if (url.pathname === '/api/dispatch-plans/multi-source/dispatch') {
          dispatchCalls += 1;
          return await new Promise<Response>((resolve) => {
            releaseDispatch = resolve;
          });
        }
        return jsonResponse({});
      }),
    );

    const onOpenChange = vi.fn();
    const renderDialog = (open: boolean) => (
      <QueryClientProvider client={client}>
        <MultiSourceLaunchDialog
          open={open}
          onOpenChange={onOpenChange}
          onInspectRun={vi.fn()}
        />
      </QueryClientProvider>
    );

    const { rerender } = render(renderDialog(true));
    const jobsdbCheckbox = await screen.findByRole('checkbox', {
      name: 'Select JobsDB',
    });
    await user.click(jobsdbCheckbox);

    // Detail Cap bounds (0, 100001, 2.5) fail locally with zero preview API calls
    const detailCap = screen.getByLabelText('JobsDB Detail Cap');
    for (const invalidCap of ['0', '100001', '2.5']) {
      fireEvent.change(detailCap, { target: { value: invalidCap } });
      await user.click(
        screen.getByRole('button', { name: /Preview Launch Plans/i }),
      );
      expect(
        screen.getByText(/JobsDB Detail Cap must be a whole number/i),
      ).toBeInTheDocument();
    }
    expect(previewCalls).toBe(0);

    // Editing Detail Cap clears validationError immediately
    fireEvent.change(detailCap, { target: { value: '25' } });
    expect(
      screen.queryByText(/JobsDB Detail Cap must be a whole number/i),
    ).not.toBeInTheDocument();

    // Switching Launch Phase -> Listing Only exposes Max Pages and validates 1..100
    await user.selectOptions(
      screen.getByLabelText('Launch Phase'),
      'listing',
    );
    const maxPages = screen.getByLabelText('JobsDB Max Pages');
    fireEvent.change(maxPages, { target: { value: '101' } });
    await user.click(
      screen.getByRole('button', { name: /Preview Launch Plans/i }),
    );
    expect(
      screen.getByText(/JobsDB Max Pages must be a whole number between 1 and 100\./i),
    ).toBeInTheDocument();
    expect(previewCalls).toBe(0);

    // Valid Max Pages + synchronous double-click Preview sends strictly 1 preview request
    fireEvent.change(maxPages, { target: { value: '5' } });
    const previewBtn = screen.getByRole('button', {
      name: /Preview Launch Plans/i,
    });
    fireEvent.click(previewBtn);
    fireEvent.click(previewBtn);
    await waitFor(() => expect(previewCalls).toBe(1));

    releasePreview(
      jsonResponse({
        phase: 'listing',
        global_browser_worker_budget: 4,
        active_browser_workers: 0,
        total_browser_slots_requested: 2,
        ready_count: 1,
        skipped_count: 0,
        rows: [
          {
            source_site: 'jobsdb',
            label: 'JobsDB',
            status: 'ready',
            reason: null,
            plan_id: 'plan-1',
            confirmation_token: 'tok-1',
            plan_fingerprint: 'fp-1',
            expires_at: new Date(Date.now() + 600_000).toISOString(),
            browser_slots_requested: 2,
            is_browser_backed: true,
            crawl_mode: 'headless',
            max_pages: 5,
            detail_run_cap: null,
          },
        ],
      }),
    );

    const dispatchBtn = await screen.findByRole('button', {
      name: /Dispatch Ready Plans/i,
    });
    // Synchronous double-click Dispatch sends strictly 1 dispatch request
    fireEvent.click(dispatchBtn);
    fireEvent.click(dispatchBtn);
    await waitFor(() => expect(dispatchCalls).toBe(1));

    // Hiding while dispatch is in progress keeps receipt available upon reopen
    rerender(renderDialog(false));
    releaseDispatch(
      jsonResponse({
        dispatched_count: 1,
        unconfirmed_count: 0,
        skipped_count: 0,
        failed_count: 0,
        results: [
          {
            source_site: 'jobsdb',
            label: 'JobsDB',
            status: 'dispatched',
            crawl_job_id: 'run-new-1',
            reason: null,
          },
        ],
      }),
    );
    rerender(renderDialog(true));
    expect(
      await screen.findByText('Multi-Source Launch Dispatch Summary'),
    ).toBeInTheDocument();
  });
});
