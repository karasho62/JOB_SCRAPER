import {
  act,
  render,
  screen,
  waitFor,
  within,
} from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { AiLeadsWorkspace, type AiLeadsWorkspaceProps } from './AiLeadsWorkspace';
import { MANUAL_ACTION_HELPER_URL } from '@/workspaces/collection/types';

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(body === null ? 'null' : JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });
}

function renderAiLeadsWorkspace(props?: AiLeadsWorkspaceProps) {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: { retry: false, gcTime: 0 },
      mutations: { retry: false },
    },
  });

  return {
    queryClient,
    ...render(
      <QueryClientProvider client={queryClient}>
        <AiLeadsWorkspace {...props} />
      </QueryClientProvider>,
    ),
  };
}

function makeSampleLeads() {
  return [
    {
      id: 'lead-1',
      post_id: 'post-1',
      activity_urn: 'urn:li:activity:123456',
      provider: 'linkedin_posts',
      role_index: 0,
      status: 'pending_review' as const,
      confidence: 0.92,
      title: 'Senior Backend Engineer',
      company_name: 'Acme Cloud',
      matched_company_id: null,
      matched_canonical_employer_id: null,
      matched_employer_kind: 'direct' as const,
      matched_employer_name: 'Acme Cloud',
      location: 'Central, Hong Kong',
      country_code: 'HK',
      description: 'Building distributed Python and Go services.',
      salary_range: 'HKD 65,000 - 80,000',
      salary_min: 65000,
      salary_max: 80000,
      salary_currency: 'HKD',
      employment_type_codes: ['full_time'],
      experience_min_years: 5,
      experience_max_years: 8,
      hiring_contact_evidence: {
        author_name: 'Grace Wong',
        author_headline: 'VP of Engineering at Acme Cloud',
        author_profile_url: 'https://linkedin.com/in/grace-wong',
        post_url: 'https://linkedin.com/feed/update/urn:li:activity:123456',
        application_cta: 'DM Grace or email jobs@acmecloud.hk',
      },
      operator_edited_fields: [],
      promoted_job_id: null,
      auto_promoted: false,
      published_at: '2026-11-28T08:00:00Z',
      created_at: '2026-11-28T09:00:00Z',
      updated_at: '2026-11-28T09:00:00Z',
      reviewed_at: null,
    },
    {
      id: 'lead-2',
      post_id: 'post-2',
      activity_urn: 'urn:li:activity:789012',
      provider: 'linkedin_posts',
      role_index: 0,
      status: 'pending_review' as const,
      confidence: 0.84,
      title: 'Cloud Architect',
      company_name: 'Talent Partners HK',
      matched_company_id: 'comp-agency-1',
      matched_canonical_employer_id: 'ce-agency-1',
      matched_employer_kind: 'agency' as const,
      matched_employer_name: 'Talent Partners HK',
      location: 'Singapore',
      country_code: 'SG',
      description: 'Client role in fintech.',
      salary_range: 'SGD 10,000 - 13,000',
      salary_min: 10000,
      salary_max: 13000,
      salary_currency: 'SGD',
      employment_type_codes: ['full_time'],
      experience_min_years: 6,
      experience_max_years: null,
      hiring_contact_evidence: {
        author_name: 'Alex Tan',
        author_headline: 'Principal Recruiter at Talent Partners',
        author_profile_url: 'https://linkedin.com/in/alex-tan',
        post_url: 'https://linkedin.com/feed/update/urn:li:activity:789012',
        application_cta: 'Send CV to alex@talentpartners.sg',
      },
      operator_edited_fields: [],
      promoted_job_id: null,
      auto_promoted: false,
      published_at: '2026-11-28T07:00:00Z',
      created_at: '2026-11-28T07:30:00Z',
      updated_at: '2026-11-28T07:30:00Z',
      reviewed_at: null,
    },
  ];
}

class MockResizeObserver {
  observe() {}
  unobserve() {}
  disconnect() {}
}

describe('AiLeadsWorkspace', () => {
  beforeEach(() => {
    vi.restoreAllMocks();
    vi.stubGlobal('ResizeObserver', MockResizeObserver);
  });

  afterEach(() => {
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });

  it('launches Job AI run in Batch API mode without lockout walls, shows TechnicalDetails metadata, and handles Stop / Retry Failed', async () => {
    const user = userEvent.setup();
    const launchPayloads: Array<Record<string, unknown>> = [];
    const stoppedRunIds: string[] = [];
    const retriedRunIds: string[] = [];

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      const method = (init?.method || 'GET').toUpperCase();

      if (url.pathname === '/api/ai/overview') {
        return jsonResponse({
          total_jobs: 500,
          enriched_jobs: 380,
          pending_jobs: 120,
          running_runs: 1,
          active_runs: 1,
          failed_jobs: 4,
          failed_items: 4,
        });
      }

      if (url.pathname === '/api/ai/pending/filter-options') {
        return jsonResponse({
          sources: [
            {
              source_site: 'jobsdb',
              classifications: [
                {
                  id: 'cls-it',
                  source_site: 'jobsdb',
                  name: 'Information & Communication Technology',
                  subclassification_options: [
                    {
                      id: 'sub-eng',
                      source_site: 'jobsdb',
                      name: 'Software Engineering',
                    },
                  ],
                },
              ],
            },
          ],
        });
      }

      if (url.pathname === '/api/ai/pending/preview' && method === 'POST') {
        return jsonResponse({
          matching_pending_count: 120,
          selected_item_count: 50,
          effective_item_count: 48,
          excluded_item_count: 2,
          excluded_items: [],
        });
      }

      if (url.pathname === '/api/ai/runs' && method === 'GET') {
        return jsonResponse({
          runs: [
            {
              id: 'run-active-batch',
              status: 'running',
              total_items: 50,
              pending_items: 20,
              completed_items: 30,
              failed_items: 0,
              excluded_items: 0,
              execution_mode: 'batch',
              provider_batch_id: 'msgbatch_01XYZ',
              prefect_flow_run_id: 'pf-flow-101',
              prefect_ui_url: 'http://prefect.local/runs/flow-run/pf-flow-101',
              current_job_title: 'Staff Data Engineer',
            },
            {
              id: 'run-failed-1',
              status: 'completed_with_failures',
              total_items: 20,
              pending_items: 0,
              completed_items: 16,
              failed_items: 4,
              excluded_items: 0,
              execution_mode: 'interactive',
              provider_batch_id: null,
              prefect_flow_run_id: 'pf-flow-099',
              prefect_ui_url: 'http://prefect.local/runs/flow-run/pf-flow-099',
            },
          ],
        });
      }

      if (url.pathname === '/api/ai/runs' && method === 'POST') {
        const parsed = JSON.parse(String(init?.body || '{}')) as Record<
          string,
          unknown
        >;
        launchPayloads.push(parsed);
        return jsonResponse({
          id: 'run-new-batch',
          status: 'pending',
          total_items: 50,
          pending_items: 50,
          completed_items: 0,
          failed_items: 0,
          execution_mode: parsed.execution_mode,
        });
      }

      if (url.pathname === '/api/ai/runs/run-active-batch/stop' && method === 'POST') {
        stoppedRunIds.push('run-active-batch');
        return jsonResponse({
          id: 'run-active-batch',
          status: 'stopping',
          total_items: 50,
          pending_items: 20,
          completed_items: 30,
          failed_items: 0,
          execution_mode: 'batch',
        });
      }

      if (url.pathname === '/api/ai/runs/run-failed-1/retry-failed' && method === 'POST') {
        retriedRunIds.push('run-failed-1');
        return jsonResponse({
          id: 'run-retry-2',
          status: 'pending',
          total_items: 4,
          pending_items: 4,
          completed_items: 0,
          failed_items: 0,
          execution_mode: 'interactive',
        });
      }

      if (url.pathname === '/api/ai/runs/run-active-batch/items') {
        return jsonResponse({
          items: [
            {
              id: 'item-1',
              run_id: 'run-active-batch',
              job_id: 'job-uuid-001',
              position: 1,
              status: 'completed',
              error_message: null,
            },
          ],
        });
      }

      if (url.pathname === '/api/leads') {
        return jsonResponse({
          items: [],
          total: 2,
          page: 1,
          page_size: 1,
          counts_by_status: { pending_review: 2, promoted: 0, dismissed: 0 },
          auto_promote_high_confidence_leads: false,
        });
      }

      return jsonResponse({});
    });

    renderAiLeadsWorkspace({ pollIntervalMs: 60_000 });

    // Wait for KPIs & runs to render
    expect(await screen.findByText('120')).toBeInTheDocument();
    expect(screen.getByText('380')).toBeInTheDocument();
    expect(screen.getByText('Batch API')).toBeInTheDocument();

    // STRICT Quiet Health assertions: zero defensive lockout copy
    expect(
      screen.queryByText(/I have reviewed current runs/i),
    ).not.toBeInTheDocument();
    expect(
      screen.queryByText(/AI overview read status/i),
    ).not.toBeInTheDocument();

    // Provider batch ID and Prefect link are tucked inside collapsed Technical Details
    expect(screen.queryByText('msgbatch_01XYZ')).not.toBeInTheDocument();
    const techButtons = screen.getAllByRole('button', {
      name: /Technical Details/i,
    });
    await user.click(techButtons[0]);
    expect(await screen.findByText('msgbatch_01XYZ')).toBeInTheDocument();
    const prefectLink = screen.getByRole('link', { name: /Open in Prefect/i });
    expect(prefectLink).toHaveAttribute(
      'href',
      'http://prefect.local/runs/flow-run/pf-flow-101',
    );

    // Preview Scope
    await user.click(screen.getByRole('button', { name: /Preview Scope/i }));
    expect(await screen.findByText(/48/)).toBeInTheDocument();

    // Toggle Batch API (50% Cost) and Launch Run
    await user.click(
      screen.getByRole('button', { name: /Batch API \(50% Cost\)/i }),
    );
    await user.click(screen.getByRole('button', { name: /Launch Run/i }));

    await waitFor(() => expect(launchPayloads).toHaveLength(1));
    expect(launchPayloads[0]).toMatchObject({
      execution_mode: 'batch',
      limit: 100,
      all_pending_acknowledged: true,
    });

    // Stop active run & Retry Failed run
    await user.click(screen.getByRole('button', { name: /^Stop$/i }));
    await waitFor(() => expect(stoppedRunIds).toEqual(['run-active-batch']));

    await user.click(screen.getByRole('button', { name: /Retry Failed/i }));
    await waitFor(() => expect(retriedRunIds).toEqual(['run-failed-1']));
  });

  it('allows launching a 10,000-job enrichment run and exposes Force Stop for stopping runs', async () => {
    const launchPayloads: Array<Record<string, unknown>> = [];
    const stoppedRunIds: string[] = [];

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      const method = (init?.method ?? 'GET').toUpperCase();

      if (url.pathname === '/api/ai/overview') {
        return jsonResponse({
          total_jobs: 39000,
          enriched_jobs: 21000,
          pending_jobs: 18000,
          running_runs: 0,
          active_runs: 1,
          failed_jobs: 0,
          failed_items: 0,
        });
      }
      if (url.pathname === '/api/ai/pending/filter-options') {
        return jsonResponse({ sources: [] });
      }
      if (url.pathname === '/api/ai/runs' && method === 'GET') {
        return jsonResponse({
          runs: [
            {
              id: 'run-stuck-stopping',
              source_type: 'manual_pending',
              status: 'stopping',
              total_items: 1000,
              pending_items: 148,
              completed_items: 833,
              failed_items: 9,
              cancelled_items: 0,
              excluded_items: 0,
              current_job_title: 'ERP Engineer / System Developer',
              error_message:
                'Stop requested by operator; in-flight items are finishing',
              execution_mode: 'interactive',
              prefect_flow_run_id: 'pf-stuck-1',
            },
          ],
        });
      }
      if (url.pathname === '/api/ai/runs/run-stuck-stopping/stop' && method === 'POST') {
        stoppedRunIds.push('run-stuck-stopping');
        return jsonResponse({
          id: 'run-stuck-stopping',
          status: 'cancelled',
          total_items: 1000,
          pending_items: 0,
          completed_items: 833,
          failed_items: 9,
          cancelled_items: 158,
          execution_mode: 'interactive',
        });
      }
      if (url.pathname === '/api/ai/runs' && method === 'POST') {
        const parsed = JSON.parse(String(init?.body || '{}')) as Record<
          string,
          unknown
        >;
        launchPayloads.push(parsed);
        return jsonResponse({
          id: 'run-10k',
          status: 'pending',
          total_items: 10000,
          pending_items: 10000,
          completed_items: 0,
          failed_items: 0,
          execution_mode: parsed.execution_mode,
        });
      }
      if (url.pathname === '/api/leads') {
        return jsonResponse({ items: [], total: 0, page: 1, page_size: 1 });
      }
      return jsonResponse({});
    });

    const user = userEvent.setup();
    renderAiLeadsWorkspace({ pollIntervalMs: 60_000 });

    const limitInput = await screen.findByLabelText(/Job Limit/i);
    expect(limitInput).toHaveAttribute('max', '10000');
    await user.clear(limitInput);
    await user.type(limitInput, '10000');
    await user.click(screen.getByRole('button', { name: /Launch Run/i }));

    await waitFor(() => expect(launchPayloads).toHaveLength(1));
    expect(launchPayloads[0]).toMatchObject({
      limit: 10000,
      all_pending_acknowledged: true,
    });

    await user.click(screen.getByRole('button', { name: /Force Stop/i }));
    await waitFor(() => expect(stoppedRunIds).toEqual(['run-stuck-stopping']));
  });

  it('auto-stops polling once active job runs finish', async () => {
    let runFetchCount = 0;

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      if (url.pathname === '/api/ai/overview') {
        return jsonResponse({
          total_jobs: 10,
          enriched_jobs: runFetchCount >= 2 ? 10 : 5,
          pending_jobs: runFetchCount >= 2 ? 0 : 5,
          running_runs: runFetchCount >= 2 ? 0 : 1,
          active_runs: runFetchCount >= 2 ? 0 : 1,
          failed_jobs: 0,
          failed_items: 0,
        });
      }
      if (url.pathname === '/api/ai/pending/filter-options') {
        return jsonResponse({ sources: [] });
      }
      if (url.pathname === '/api/ai/runs') {
        runFetchCount += 1;
        return jsonResponse({
          runs: [
            {
              id: 'run-poll-1',
              status: runFetchCount >= 2 ? 'completed' : 'running',
              total_items: 5,
              pending_items: runFetchCount >= 2 ? 0 : 2,
              completed_items: runFetchCount >= 2 ? 5 : 3,
              failed_items: 0,
              execution_mode: 'interactive',
            },
          ],
        });
      }
      if (url.pathname === '/api/leads') {
        return jsonResponse({
          items: [],
          total: 0,
          page: 1,
          page_size: 1,
          counts_by_status: { pending_review: 0, promoted: 0, dismissed: 0 },
          auto_promote_high_confidence_leads: false,
        });
      }
      return jsonResponse({});
    });

    renderAiLeadsWorkspace({ pollIntervalMs: 40 });

    // Wait for run to transition from running -> completed
    expect(await screen.findByText('Completed')).toBeInTheDocument();
    const countAfterCompleted = runFetchCount;

    // Wait >3 poll intervals and confirm polling stopped
    await new Promise((resolve) => setTimeout(resolve, 160));
    expect(runFetchCount).toBe(countAfterCompleted);
  });

  it('launches Canonical Employer AI batch run with execution_mode, web search, and retry-failed', async () => {
    const user = userEvent.setup();
    const companyRunPayloads: Array<Record<string, unknown>> = [];
    const retriedIds: string[] = [];

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      const method = (init?.method || 'GET').toUpperCase();

      if (url.pathname === '/api/capabilities') {
        return jsonResponse({
          ai: {
            companies: {
              available: true,
              is_ready: true,
              web_search: { available: true, reason: null },
            },
          },
        });
      }

      if (url.pathname === '/api/companies/enrichment-runs/current') {
        return jsonResponse({
          id: 'comp-run-1',
          status: 'completed_with_failures',
          total_items: 10,
          pending_items: 0,
          completed_items: 8,
          failed_items: 2,
          mode: 'generate_missing',
          requested_limit: 10,
          web_search_enabled: true,
          execution_mode: 'interactive',
          provider_batch_id: null,
          prefect_flow_run_id: 'pf-comp-1',
          prefect_ui_url: 'http://prefect.local/runs/flow-run/pf-comp-1',
        });
      }

      if (url.pathname === '/api/companies/enrichment-runs' && method === 'POST') {
        const body = JSON.parse(String(init?.body || '{}')) as Record<
          string,
          unknown
        >;
        companyRunPayloads.push(body);
        return jsonResponse({
          id: 'comp-run-2',
          status: 'completed',
          total_items: 40,
          pending_items: 0,
          completed_items: 40,
          failed_items: 0,
          mode: body.mode,
          requested_limit: body.requested_limit,
          web_search_enabled: body.web_search_enabled,
          execution_mode: body.execution_mode,
        });
      }

      if (
        url.pathname === '/api/companies/enrichment-runs/comp-run-1/retry-failed' &&
        method === 'POST'
      ) {
        retriedIds.push('comp-run-1');
        return jsonResponse({
          id: 'comp-run-retry',
          status: 'completed',
          total_items: 2,
          pending_items: 0,
          completed_items: 2,
          failed_items: 0,
          mode: 'generate_missing',
          requested_limit: 2,
          web_search_enabled: true,
          execution_mode: 'interactive',
        });
      }

      if (url.pathname === '/api/leads') {
        return jsonResponse({
          items: [],
          total: 0,
          page: 1,
          page_size: 1,
          counts_by_status: { pending_review: 0, promoted: 0, dismissed: 0 },
          auto_promote_high_confidence_leads: false,
        });
      }

      return jsonResponse({});
    });

    renderAiLeadsWorkspace({ initialTab: 'employers', pollIntervalMs: 60_000 });

    expect(await screen.findByText('8 / 10 completed')).toBeInTheDocument();

    // Retry Failed on existing failed run
    await user.click(screen.getByRole('button', { name: /Retry Failed/i }));
    await waitFor(() => expect(retriedIds).toEqual(['comp-run-1']));

    // Configure Batch API + Web Search + Limit 40 and launch
    await user.click(
      screen.getByRole('button', { name: /Batch API \(50% Cost\)/i }),
    );
    const limitInput = screen.getByLabelText(/Requested Limit/i);
    await user.clear(limitInput);
    await user.type(limitInput, '40');
    await user.click(screen.getByRole('switch', { name: /Enable Web Search/i }));
    await user.click(
      screen.getByRole('button', { name: /Launch Employer Enrichment/i }),
    );

    await waitFor(() => expect(companyRunPayloads).toHaveLength(1));
    expect(companyRunPayloads[0]).toEqual({
      execution_mode: 'batch',
      mode: 'generate_missing',
      requested_limit: 40,
      web_search_enabled: true,
      regenerate_confirmed: false,
    });
  });

  it('renders untrusted evidence and manual posts as plain text, keeping valid links', async () => {
    const [lead, valid] = makeSampleLeads();
    const unsafe = {
      ...lead,
      hiring_contact_evidence: {
        ...lead.hiring_contact_evidence,
        author_profile_url: 'javascript:alert(1)',
        post_url: 'manual://pasted-hiring-post',
      },
      outbound_job_matches: [
        { source_site: 'jobsdb', source_job_id: '382', url: 'data:text/html,unsafe' },
      ],
    };
    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url = new URL(String(input), 'http://localhost');
      return jsonResponse(url.pathname === '/api/leads' ? { items: [unsafe, valid], total: 2 } : {});
    });
    renderAiLeadsWorkspace({ initialTab: 'leads' });
    expect((await screen.findByText('Grace Wong')).closest('a')).toBeNull();
    expect(screen.getByText(/#382/).closest('a')).toBeNull();
    expect(screen.getByRole('link', { name: 'Alex Tan' })).toHaveAttribute(
      'href', valid.hiring_contact_evidence.author_profile_url,
    );
    expect(screen.getByRole('link', { name: /Source Post/ })).toHaveAttribute(
      'href', valid.hiring_contact_evidence.post_url,
    );
  });

  it('triages LinkedIn Leads: displays evidence, toggles auto-promote, promotes ONLY modified fields in Review Sheet, and supports 1-click Promote/Dismiss', async () => {
    const user = userEvent.setup();
    const leads = makeSampleLeads();
    const settingsPutPayloads: Array<Record<string, unknown>> = [];
    const promoteCalls: Array<{ id: string; body: Record<string, unknown> }> = [];
    const dismissCalls: string[] = [];
    let autoPromoteSetting = false;

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      const method = (init?.method || 'GET').toUpperCase();

      if (url.pathname === '/api/settings/ai' && method === 'GET') {
        return jsonResponse({
          persisted_config: {
            auto_promote_high_confidence_leads: autoPromoteSetting,
          },
          effective_config: {
            auto_promote_high_confidence_leads: autoPromoteSetting,
          },
        });
      }

      if (url.pathname === '/api/settings/ai' && method === 'PUT') {
        const body = JSON.parse(String(init?.body || '{}')) as Record<
          string,
          unknown
        >;
        settingsPutPayloads.push(body);
        autoPromoteSetting = Boolean(body.auto_promote_high_confidence_leads);
        return jsonResponse({
          persisted_config: {
            auto_promote_high_confidence_leads: autoPromoteSetting,
          },
          effective_config: {
            auto_promote_high_confidence_leads: autoPromoteSetting,
          },
        });
      }

      if (url.pathname === '/api/leads') {
        const status = url.searchParams.get('status') || 'pending_review';
        const filtered = leads.filter((l) => l.status === status);
        return jsonResponse({
          items: filtered,
          total: filtered.length,
          page: 1,
          page_size: 20,
          counts_by_status: {
            pending_review: 2,
            promoted: 1,
            dismissed: 0,
          },
          auto_promote_high_confidence_leads: autoPromoteSetting,
        });
      }

      if (url.pathname === '/api/companies') {
        return jsonResponse({
          items: [
            {
              id: 'comp-acme-uuid',
              name: 'Acme Cloud HK',
              canonical_employer_id: 'ce-acme-cloud',
              canonical_employer_name: 'Acme Cloud',
              employer_kind: 'direct',
              location: 'Central, Hong Kong',
            },
          ],
          total: 1,
        });
      }

      if (url.pathname.endsWith('/promote') && method === 'POST') {
        const leadId = url.pathname.split('/')[3];
        const body = JSON.parse(String(init?.body || '{}')) as Record<
          string,
          unknown
        >;
        promoteCalls.push({ id: leadId, body });
        return jsonResponse({
          already_promoted: false,
          operator_authored_fields: Object.keys(body),
          lead: { ...leads[0], id: leadId, status: 'promoted' },
          job: { id: 'job-new-1', title: body.title ?? leads[0].title },
        });
      }

      if (url.pathname.endsWith('/dismiss') && method === 'POST') {
        const leadId = url.pathname.split('/')[3];
        dismissCalls.push(leadId);
        return jsonResponse({
          lead: { ...leads[1], id: leadId, status: 'dismissed' },
        });
      }

      return jsonResponse({});
    });

    renderAiLeadsWorkspace({ initialTab: 'leads' });

    // Verify cards render role, confidence, employer kind, country, salary, and Hiring Contact Evidence
    expect(
      await screen.findByText('Senior Backend Engineer'),
    ).toBeInTheDocument();
    expect(screen.getByText('92%')).toBeInTheDocument();
    expect(screen.getByText('Direct')).toBeInTheDocument();
    expect(screen.getByText('Agency')).toBeInTheDocument();
    expect(screen.getByText('Grace Wong')).toBeInTheDocument();
    expect(
      screen.getByText(/DM Grace or email jobs@acmecloud.hk/i),
    ).toBeInTheDocument();

    // Auto-promote switch defaults to false, toggle sends PUT /api/settings/ai
    const autoPromoteSwitch = screen.getByRole('switch', {
      name: /Auto-Promote High-Confidence Leads/i,
    });
    expect(autoPromoteSwitch).toHaveAttribute('aria-checked', 'false');
    await user.click(autoPromoteSwitch);
    await waitFor(() =>
      expect(settingsPutPayloads).toEqual([
        { auto_promote_high_confidence_leads: true },
      ]),
    );

    // Open Review & Match Sheet for Lead 1, edit ONLY title + match employer
    const reviewButtons = screen.getAllByRole('button', {
      name: /Review & Match/i,
    });
    await user.click(reviewButtons[0]);

    const dialog = await screen.findByRole('dialog');
    const titleInput = within(dialog).getByLabelText(/Role Title/i);
    await user.clear(titleInput);
    await user.type(titleInput, 'Staff Backend Engineer');

    // Match employer search
    const employerSearchInput = within(dialog).getByLabelText(/Match Employer/i);
    await user.type(employerSearchInput, 'Acme');
    const matchOption = await within(dialog).findByRole('button', {
      name: /Acme Cloud/i,
    });
    await user.click(matchOption);

    await user.click(
      within(dialog).getByRole('button', { name: /Promote to Jobs/i }),
    );

    // Verify ONLY operator-modified fields were sent! Untouched fields (salary_range, location, description, etc.) MUST NOT be sent.
    await waitFor(() => expect(promoteCalls).toHaveLength(1));
    expect(promoteCalls[0]).toEqual({
      id: 'lead-1',
      body: {
        title: 'Staff Backend Engineer',
        matched_company_id: 'comp-acme-uuid',
        matched_canonical_employer_id: 'ce-acme-cloud',
      },
    });
    expect(promoteCalls[0].body).not.toHaveProperty('salary_range');
    expect(promoteCalls[0].body).not.toHaveProperty('description');
    expect(promoteCalls[0].body).not.toHaveProperty('location');

    // 1-click Promote on Lead 2 sends empty overrides object
    const quickPromoteButtons = screen.getAllByRole('button', {
      name: /^Promote$/i,
    });
    await user.click(quickPromoteButtons[1]);
    await waitFor(() => expect(promoteCalls).toHaveLength(2));
    expect(promoteCalls[1]).toEqual({ id: 'lead-2', body: {} });

    // 1-click Dismiss on Lead 2
    const dismissButtons = screen.getAllByRole('button', {
      name: /^Dismiss$/i,
    });
    await user.click(dismissButtons[1]);
    await waitFor(() => expect(dismissCalls).toEqual(['lead-2']));
  });

  it('preserves full AiSettingsResponse in [settings, ai] cache, supports Lead Inbox pagination, canonical-only match clearing, discovery triage, and manual post import', async () => {
    const user = userEvent.setup();
    const leadsPagesRequested: Array<{ status: string; page: string }> = [];
    const triagePayloads: Array<Record<string, unknown>> = [];
    const ingestPayloads: Array<Record<string, unknown>> = [];
    const promoteCalls: Array<{ id: string; body: Record<string, unknown> }> =
      [];

    const canonicalOnlyLead = {
      ...makeSampleLeads()[0],
      id: 'lead-canonical-only',
      title: 'Principal Infrastructure Engineer',
      matched_company_id: null,
      matched_canonical_employer_id: 'ce-canonical-only',
      matched_employer_name: 'Harbour Cloud Group',
    };

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      const method = (init?.method || 'GET').toUpperCase();

      if (url.pathname === '/api/settings/ai' && method === 'GET') {
        return jsonResponse({
          persisted_config: {
            llm_provider: 'anthropic',
            auto_promote_high_confidence_leads: false,
          },
          effective_config: {
            llm_provider: 'anthropic',
            auto_promote_high_confidence_leads: false,
          },
          runtime_status: { is_ready: true },
        });
      }

      if (url.pathname === '/api/settings/ai' && method === 'PUT') {
        const body = JSON.parse(String(init?.body || '{}')) as Record<
          string,
          unknown
        >;
        return jsonResponse({
          persisted_config: {
            llm_provider: 'anthropic',
            auto_promote_high_confidence_leads: Boolean(
              body.auto_promote_high_confidence_leads,
            ),
          },
          effective_config: {
            llm_provider: 'anthropic',
            auto_promote_high_confidence_leads: Boolean(
              body.auto_promote_high_confidence_leads,
            ),
          },
          runtime_status: { is_ready: true },
        });
      }

      if (url.pathname === '/api/leads/providers' && method === 'GET') {
        return jsonResponse({
          configured_providers: ['serper'],
          default_provider: 'serper',
          providers: {
            serper: { configured: true, env_var: 'SERPER_API_KEY' },
            brave: { configured: false, env_var: 'BRAVE_SEARCH_API_KEY' },
            apify: { configured: false, env_var: 'APIFY_API_TOKEN' },
          },
          linkedin_live_browser: { available: true, status: 'live' },
          manual_ingest_available: true,
        });
      }

      if (url.pathname === '/api/leads/triage' && method === 'POST') {
        const body = JSON.parse(String(init?.body || '{}')) as Record<
          string,
          unknown
        >;
        triagePayloads.push(body);
        return jsonResponse({
          status: 'completed',
          triggered: false,
          execution: 'inline',
          provider: body.provider ?? 'serper',
          leads_created: 3,
          auto_promoted_count: 1,
        });
      }

      if (url.pathname === '/api/leads/ingest-posts' && method === 'POST') {
        const body = JSON.parse(String(init?.body || '{}')) as Record<
          string,
          unknown
        >;
        ingestPayloads.push(body);
        return jsonResponse({
          ingested_count: 1,
          duplicate_count: 0,
          skipped: [],
          post_ids: ['post-manual-1'],
          triage_results: [{ leads_created: 2, auto_promoted_count: 0 }],
          leads_created: 2,
          auto_promoted_count: 0,
        });
      }

      if (url.pathname === '/api/leads' && method === 'GET') {
        const status = url.searchParams.get('status') || 'pending_review';
        const page = url.searchParams.get('page') || '1';
        leadsPagesRequested.push({ status, page });
        return jsonResponse({
          items:
            page === '2'
              ? [{ ...canonicalOnlyLead, id: 'lead-page-2', title: 'Page Two Lead' }]
              : [canonicalOnlyLead],
          total: status === 'pending_review' ? 45 : 1,
          page: Number(page),
          page_size: 20,
          counts_by_status: {
            pending_review: 45,
            promoted: 1,
            dismissed: 0,
          },
          auto_promote_high_confidence_leads: false,
        });
      }

      if (url.pathname === '/api/companies') {
        return jsonResponse({
          items: [
            {
              id: 'comp-standalone-1',
              name: 'Standalone Startup',
              canonical_employer_id: null,
              employer_kind: 'direct',
            },
          ],
          total: 1,
        });
      }

      if (url.pathname.endsWith('/promote') && method === 'POST') {
        const leadId = url.pathname.split('/')[3];
        const body = JSON.parse(String(init?.body || '{}')) as Record<
          string,
          unknown
        >;
        promoteCalls.push({ id: leadId, body });
        return jsonResponse({
          already_promoted: false,
          operator_authored_fields: Object.keys(body),
          lead: { ...canonicalOnlyLead, id: leadId, status: 'promoted' },
          job: { id: 'job-new-2', title: canonicalOnlyLead.title },
        });
      }

      return jsonResponse({});
    });

    const { queryClient } = renderAiLeadsWorkspace({ initialTab: 'leads' });

    expect(
      await screen.findByText('Principal Infrastructure Engineer'),
    ).toBeInTheDocument();

    // Provider badges from GET /api/leads/providers render cleanly
    expect(await screen.findByText(/Serper: Configured/i)).toBeInTheDocument();
    expect(screen.getByText('Live Browser Ready')).toBeInTheDocument();

    // Toggle Auto-Promote -> ['settings', 'ai'] cache stores full AiSettingsResponse object (NOT boolean)
    const autoPromoteSwitch = screen.getByRole('switch', {
      name: /Auto-Promote High-Confidence Leads/i,
    });
    await user.click(autoPromoteSwitch);
    await waitFor(() => {
      const cached = queryClient.getQueryData(['settings', 'ai']);
      expect(typeof cached).toBe('object');
      expect(cached).toMatchObject({
        effective_config: {
          llm_provider: 'anthropic',
          auto_promote_high_confidence_leads: true,
        },
      });
    });

    // Review Sheet shows Matched banner & Clear match button when only matched_canonical_employer_id is set
    await user.click(screen.getByRole('button', { name: /Review & Match/i }));
    const reviewDialog = await screen.findByRole('dialog');
    expect(
      within(reviewDialog).getByText(/Matched: Harbour Cloud Group/i),
    ).toBeInTheDocument();
    expect(
      within(reviewDialog).getByRole('button', { name: /Clear match/i }),
    ).toBeInTheDocument();

    // Picking a company with canonical_employer_id: null clears matched_canonical_employer_id to null
    await user.type(
      within(reviewDialog).getByLabelText(/Match Employer/i),
      'Standalone',
    );
    await user.click(
      await within(reviewDialog).findByRole('button', {
        name: /Standalone Startup/i,
      }),
    );
    await user.click(
      within(reviewDialog).getByRole('button', { name: /Promote to Jobs/i }),
    );
    await waitFor(() => expect(promoteCalls).toHaveLength(1));
    expect(promoteCalls[0].body).toEqual({
      matched_company_id: 'comp-standalone-1',
      matched_canonical_employer_id: null,
    });

    // Pagination: Page 1 of 3 -> Next loads page 2 -> switching status resets to page 1
    expect(screen.getByText(/Page 1 of 3 \(45 total\)/i)).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: /^Next$/i }));
    expect(await screen.findByText('Page Two Lead')).toBeInTheDocument();
    expect(leadsPagesRequested).toContainEqual({
      status: 'pending_review',
      page: '2',
    });

    await user.click(screen.getByRole('button', { name: /Promoted/i }));
    await waitFor(() =>
      expect(leadsPagesRequested).toContainEqual({
        status: 'promoted',
        page: '1',
      }),
    );

    // Discover & Triage Posts calls POST /api/leads/triage
    await user.type(
      screen.getByLabelText(/Discovery Query/i),
      'hiring platform engineer HK',
    );
    await user.selectOptions(
      screen.getByLabelText(/Discovery Provider/i),
      'serper',
    );
    await user.click(
      screen.getByRole('button', { name: /Discover & Triage Posts/i }),
    );
    await waitFor(() => expect(triagePayloads).toHaveLength(1));
    expect(triagePayloads[0]).toEqual({
      queries: ['hiring platform engineer HK'],
      provider: 'serper',
      include_pending: true,
    });
    expect(
      await screen.findByText(/3 leads extracted, 1 auto-promoted/i),
    ).toBeInTheDocument();

    // Import Post modal calls POST /api/leads/ingest-posts
    await user.click(screen.getByRole('button', { name: /Import Post/i }));
    const importDialog = await screen.findByRole('dialog');
    await user.type(
      within(importDialog).getByLabelText(/LinkedIn Post URL/i),
      'https://www.linkedin.com/posts/grace-hiring-123',
    );
    await user.type(
      within(importDialog).getByLabelText(/Hiring Post Text/i),
      'Hiring Staff Go Engineer in HK, 80k HKD/mo.',
    );
    await user.type(
      within(importDialog).getByLabelText(/Author Name/i),
      'Grace Wong',
    );
    await user.click(
      within(importDialog).getByRole('button', {
        name: /Import & Extract Leads/i,
      }),
    );
    await waitFor(() => expect(ingestPayloads).toHaveLength(1));
    expect(ingestPayloads[0]).toEqual({
      posts: [
        {
          post_url: 'https://www.linkedin.com/posts/grace-hiring-123',
          raw_text: 'Hiring Staff Go Engineer in HK, 80k HKD/mo.',
          author_name: 'Grace Wong',
          author_headline: null,
        },
      ],
      run_triage: true,
    });
    expect(
      await screen.findByText(/Imported 1 post.*2 leads extracted/i),
    ).toBeInTheDocument();
  });

  it('supports isolated LinkedIn Social CDP browser control, watchlist capture, alert banner, and outbound job cross-references', async () => {
    const user = userEvent.setup();
    const helperCalls: Array<{ url: string; method: string }> = [];
    const savedConfigPatches: Array<Record<string, unknown>> = [];
    const retryTriagePayloads: Array<Record<string, unknown>> = [];
    let triggerCaptureCalls = 0;

    let browserStatusPayload = {
      status: 'browser_closed',
      available: false,
      ready_for_capture: false,
      browser_profile_path: '/app/.host_browser_profiles/linkedin-social-browser-profile',
      browser_channel: 'chromium',
      debug_port: null as number | null,
      active_url: null as string | null,
      active_title: null as string | null,
      message: 'Isolated LinkedIn Social browser is not open.',
    };

    let captureConfigPayload = {
      provider: 'linkedin_cdp',
      queries: ['"We are hiring" "Hong Kong" engineer'],
      date_posted: 'past-week',
      sort_by: 'date_posted',
      include_home_feed: true,
      home_feed_prefilter_mode: 'broad_bilingual',
      max_queries_per_run: 5,
      max_posts_per_query: 20,
      max_home_feed_posts: 30,
      max_new_posts_per_run: 60,
      max_runs_per_day: 4,
      scroll_delay_min_s: 2.5,
      scroll_delay_max_s: 6.0,
      query_delay_min_s: 6.0,
      query_delay_max_s: 12.0,
      schedule_enabled: false,
      cron_expression: null as string | null,
      timezone: 'Asia/Hong_Kong',
      runs_today: 1,
      remaining_runs_today: 3,
      watchlist_presets: ['"We are hiring" "Hong Kong" engineer'],
      prefect_schedule_sync: null,
      updated_at: '2026-12-06T02:00:00Z',
    };

    const captureRunsPayload = {
      items: [
        {
          id: 'run-social-1',
          trigger_source: 'scheduled',
          provider: 'linkedin_cdp',
          status: 'paused_auth_required',
          config_snapshot: {},
          prefect_flow_run_id: null,
          prefect_ui_url: null,
          queries_executed: 1,
          cards_scanned: 14,
          skipped_promoted: 2,
          skipped_duplicate: 3,
          skipped_prefilter: 7,
          posts_ingested: 2,
          leads_created: 1,
          auto_promoted_count: 0,
          stop_reason: 'logged_out',
          error_message: 'LinkedIn sign-in expired during capture. Sign in again before retrying.',
          started_at: '2026-12-06T01:00:00Z',
          completed_at: '2026-12-06T01:01:00Z',
          created_at: '2026-12-06T01:00:00Z',
          updated_at: '2026-12-06T01:01:00Z',
        },
      ],
      runs_today: 1,
      max_runs_per_day: 4,
      remaining_runs_today: 3,
      pending_posts_count: 0,
      failed_posts_count: 3,
    };

    const leadWithOutbound = {
      ...makeSampleLeads()[0],
      id: 'lead-outbound-1',
      title: 'Lead Data Engineer (Hays Post)',
      outbound_job_matches: [
        {
          source_site: 'linkedin',
          source_job_id: '4123456789',
          url: 'https://www.linkedin.com/jobs/view/4123456789/',
          existing_job_id: 'job-existing-1',
          existing_job_title: 'Lead Data Engineer',
          existing_company_name: 'Hays Hong Kong',
        },
        {
          source_site: 'jobsdb',
          source_job_id: '88899900',
          url: 'https://hk.jobsdb.com/job/88899900',
          existing_job_id: null,
          existing_job_title: null,
          existing_company_name: null,
        },
      ],
    };

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = typeof input === 'string' ? input : input.toString();
      const method = (init?.method || 'GET').toUpperCase();

      if (url === `${MANUAL_ACTION_HELPER_URL}/manual-actions/linkedin-social/open-browser` && method === 'POST') {
        helperCalls.push({ url, method });
        browserStatusPayload = {
          ...browserStatusPayload,
          status: 'logged_in_ready',
          available: true,
          ready_for_capture: true,
          debug_port: 49222,
          active_url: 'https://www.linkedin.com/feed/',
          active_title: 'Feed | LinkedIn',
          message: 'Isolated LinkedIn Social browser is connected and signed in.',
        };
        return jsonResponse(browserStatusPayload);
      }

      if (url.includes('/api/leads/browser-session')) {
        return jsonResponse(browserStatusPayload);
      }
      if (url.includes('/api/leads/capture-config') && method === 'GET') {
        return jsonResponse(captureConfigPayload);
      }
      if (url.includes('/api/leads/capture-config') && method === 'PUT') {
        const body = JSON.parse(String(init?.body ?? '{}')) as Record<string, unknown>;
        savedConfigPatches.push(body);
        captureConfigPayload = {
          ...captureConfigPayload,
          ...body,
        };
        return jsonResponse(captureConfigPayload);
      }
      if (url.includes('/api/leads/capture-runs') && method === 'GET') {
        return jsonResponse(captureRunsPayload);
      }
      if (url.includes('/api/leads/capture-runs') && method === 'POST') {
        triggerCaptureCalls += 1;
        return jsonResponse({
          run: {
            ...captureRunsPayload.items[0],
            id: 'run-social-2',
            trigger_source: 'manual',
            status: 'queued',
            stop_reason: null,
            error_message: null,
          },
          execution: 'prefect',
          triggered: true,
          prefect_ui_url: 'http://127.0.0.1:4200/runs/flow-run/social-2',
        });
      }
      if (url.includes('/api/leads/triage') && method === 'POST') {
        const body = JSON.parse(String(init?.body ?? '{}')) as Record<string, unknown>;
        retryTriagePayloads.push(body);
        return jsonResponse({
          status: 'completed',
          triggered: false,
          execution: 'inline',
          leads_created: 2,
          auto_promoted_count: 0,
        });
      }
      if (url.includes('/api/leads/providers')) {
        return jsonResponse({
          configured_providers: browserStatusPayload.ready_for_capture ? ['linkedin_cdp'] : [],
          default_provider: 'serper',
          providers: {
            linkedin_cdp: {
              configured: browserStatusPayload.ready_for_capture,
              env_var: 'LINKEDIN_SOCIAL_BROWSER_USER_DATA_DIR',
              status: browserStatusPayload.status,
            },
            serper: { configured: false, env_var: 'SERPER_API_KEY' },
            brave: { configured: false, env_var: 'BRAVE_SEARCH_API_KEY' },
            apify: { configured: false, env_var: 'APIFY_API_TOKEN' },
          },
          linkedin_social_browser: browserStatusPayload,
          manual_ingest_available: true,
        });
      }
      if (url.includes('/api/leads?')) {
        return jsonResponse({
          items: [leadWithOutbound],
          total: 1,
          page: 1,
          page_size: 20,
          counts_by_status: { pending_review: 1, promoted: 0, dismissed: 0 },
          auto_promote_high_confidence_leads: false,
        });
      }
      if (url.includes('/api/settings/ai')) {
        return jsonResponse({
          persisted_config: { auto_promote_high_confidence_leads: false },
          effective_config: { auto_promote_high_confidence_leads: false },
        });
      }
      return jsonResponse({});
    });

    renderAiLeadsWorkspace({ initialTab: 'leads' });

    // Panel shows isolated browser closed + alert banner for paused auth run + outbound badges
    const captureRegion = await screen.findByRole('region', {
      name: /Local LinkedIn Social Capture/i,
    });
    expect(within(captureRegion).getByText('Isolated LinkedIn Social Browser')).toBeInTheDocument();
    expect(within(captureRegion).getByText('Browser Closed')).toBeInTheDocument();
    expect(
      within(captureRegion).getByText(/LinkedIn sign-in expired during capture/i),
    ).toBeInTheDocument();

    // Run button is disabled while browser is closed
    const runBtn = screen.getByRole('button', { name: /Run Watchlist Capture/i });
    expect(runBtn).toBeDisabled();

    // Outbound job cross-reference badges appear alongside Hiring Contact Evidence
    const alreadyInJobsLink = screen.getByRole('link', {
      name: /Already in Jobs · LinkedIn #4123456789/i,
    });
    expect(alreadyInJobsLink).toHaveAttribute('href', '#/jobs?job_id=job-existing-1');
    const externalJobsDbLink = screen.getByRole('link', {
      name: /JobsDB #88899900/i,
    });
    expect(externalJobsDbLink).toHaveAttribute(
      'href',
      'https://hk.jobsdb.com/job/88899900',
    );

    // Click Open LinkedIn Browser -> calls host helper and unlocks Run button
    await user.click(
      screen.getByRole('button', { name: /Open LinkedIn Browser/i }),
    );
    await waitFor(() => expect(helperCalls).toHaveLength(1));
    expect(await screen.findByText(/Logged In & Ready/i)).toBeInTheDocument();
    await waitFor(() => expect(runBtn).not.toBeDisabled());

    // Open Watchlist & Schedule sheet and save updated queries
    await user.click(
      screen.getByRole('button', { name: /Watchlist & Schedule/i }),
    );
    const sheet = await screen.findByRole('dialog');
    const queryBox = within(sheet).getByLabelText(/Watchlist Search Queries/i);
    await user.clear(queryBox);
    await user.type(queryBox, '"Hiring" "Hong Kong" Go\n"Hiring" "Singapore" Python');
    await user.click(within(sheet).getByRole('button', { name: /Save Watchlist/i }));
    await waitFor(() => expect(savedConfigPatches).toHaveLength(1));
    expect(savedConfigPatches[0].queries).toEqual([
      '"Hiring" "Hong Kong" Go',
      '"Hiring" "Singapore" Python',
    ]);

    // Trigger Run Watchlist Capture -> dispatches POST /api/leads/capture-runs
    await user.click(runBtn);
    await waitFor(() => expect(triggerCaptureCalls).toBe(1));
    expect(
      await screen.findByText(/Watchlist capture queued on crawler pool/i),
    ).toBeInTheDocument();

    // Retry Failed Triage button sends retry_failed: true without re-scraping
    const retryFailedBtn = screen.getByRole('button', {
      name: /Retry 3 Failed Triage/i,
    });
    await user.click(retryFailedBtn);
    await waitFor(() => expect(retryTriagePayloads).toHaveLength(1));
    expect(retryTriagePayloads[0]).toEqual({
      queries: [],
      include_pending: true,
      retry_failed: true,
    });
  });

  it('auto-refreshes expanded RunItemsPanel while Job AI run is active and clears collectionNotice / renders promoted job link in LeadInboxTab', async () => {
    const user = userEvent.setup({ delay: null });
    let itemFetchCount = 0;
    let itemCompleted = false;

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      if (url.pathname === '/api/ai/overview') {
        return jsonResponse({
          total_jobs: 10,
          enriched_jobs: 5,
          pending_jobs: 5,
          running_runs: 1,
          active_runs: 1,
          failed_jobs: 0,
        });
      }
      if (url.pathname === '/api/ai/pending/filter-options') {
        return jsonResponse({ sources: [] });
      }
      if (url.pathname === '/api/ai/runs') {
        return jsonResponse({
          runs: [
            {
              id: 'run-live-items',
              status: 'running',
              total_items: 1,
              pending_items: 1,
              completed_items: 0,
              failed_items: 0,
              excluded_items: 0,
              execution_mode: 'interactive',
            },
          ],
        });
      }
      if (url.pathname === '/api/ai/runs/run-live-items/items') {
        itemFetchCount += 1;
        return jsonResponse({
          items: [
            {
              id: 'item-live-1',
              run_id: 'run-live-items',
              job_id: 'job-live-1',
              position: 1,
              status: itemCompleted ? 'completed' : 'pending',
              error_message: null,
            },
          ],
        });
      }
      if (url.pathname === '/api/leads/ingest-posts') {
        return jsonResponse({
          ingested_count: 1,
          duplicate_count: 0,
          leads_created: 1,
          skipped: [],
        });
      }
      if (url.pathname === '/api/leads') {
        const status = url.searchParams.get('status') ?? 'pending_review';
        return jsonResponse({
          items:
            status === 'promoted'
              ? [
                  {
                    ...makeSampleLeads()[0],
                    id: 'lead-promoted-1',
                    status: 'promoted',
                    promoted_job_id: 'job-promoted-42',
                  },
                ]
              : [],
          total: status === 'promoted' ? 1 : 0,
          page: 1,
          page_size: 20,
          counts_by_status: { pending_review: 0, promoted: 1, dismissed: 0 },
          auto_promote_high_confidence_leads: false,
        });
      }
      if (url.pathname === '/api/settings/ai') {
        return jsonResponse({
          persisted_config: { auto_promote_high_confidence_leads: false },
          effective_config: { auto_promote_high_confidence_leads: false },
        });
      }
      return jsonResponse({});
    });

    renderAiLeadsWorkspace({
      initialTab: 'jobs',
      initialRunId: 'run-live-items',
      pollIntervalMs: 40,
    });

    const itemsTable = await screen.findByRole('table');
    expect(within(itemsTable).getByText('Queued')).toBeInTheDocument();
    itemCompleted = true;
    expect(
      await within(itemsTable).findByText('Completed'),
    ).toBeInTheDocument();
    expect(itemFetchCount).toBeGreaterThanOrEqual(2);

    // Switch to Lead Inbox, import post -> notice appears, then switch to Promoted -> notice clears & View Promoted Job link shows
    await user.click(screen.getByRole('tab', { name: /LinkedIn Lead Inbox/i }));
    await user.click(screen.getByRole('button', { name: /Import Post/i }));
    const importDialog = await screen.findByRole('dialog');
    await user.type(
      within(importDialog).getByLabelText(/Hiring Post Text/i),
      'Hiring Staff Engineer in HK',
    );
    await user.click(
      within(importDialog).getByRole('button', {
        name: /Import & Extract Leads/i,
      }),
    );
    expect(
      await screen.findByText(/Imported 1 post · 1 lead extracted/i),
    ).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /Promoted/i }));
    expect(
      screen.queryByText(/Imported 1 post · 1 lead extracted/i),
    ).not.toBeInTheDocument();

    const jumpLink = await screen.findByRole('link', {
      name: /View Promoted Job/i,
    });
    expect(jumpLink).toHaveAttribute('href', '#/jobs?job_id=job-promoted-42');
  });

  it('auto-refreshes expanded EmployerEnrichmentTab items while company run is active and invalidates on completion', async () => {
    const user = userEvent.setup({ delay: null });
    let runDone = false;
    let itemCompleted = false;
    let itemFetchCount = 0;

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      if (url.pathname === '/api/capabilities') {
        return jsonResponse({
          ai: {
            companies: {
              available: true,
              is_ready: true,
              web_search: { available: false, reason: null },
            },
          },
        });
      }
      if (url.pathname === '/api/companies/enrichment-runs/current') {
        return jsonResponse({
          id: 'comp-run-live',
          status: runDone ? 'completed' : 'running',
          total_items: 1,
          pending_items: runDone ? 0 : 1,
          completed_items: runDone ? 1 : 0,
          failed_items: 0,
          mode: 'generate_missing',
          requested_limit: 1,
          web_search_enabled: false,
          execution_mode: 'interactive',
          current_company_name: runDone ? null : 'Acme Cloud',
        });
      }
      if (
        url.pathname ===
        '/api/companies/enrichment-runs/comp-run-live/items'
      ) {
        itemFetchCount += 1;
        return jsonResponse({
          items: [
            {
              id: 'comp-item-live-1',
              run_id: 'comp-run-live',
              company_id: 'comp-acme-uuid',
              position: 1,
              status: itemCompleted ? 'completed' : 'pending',
              error_message: null,
            },
          ],
        });
      }
      if (url.pathname === '/api/leads') {
        return jsonResponse({
          items: [],
          total: 0,
          page: 1,
          page_size: 20,
          counts_by_status: { pending_review: 0, promoted: 0, dismissed: 0 },
          auto_promote_high_confidence_leads: false,
        });
      }
      return jsonResponse({});
    });

    renderAiLeadsWorkspace({ initialTab: 'employers', pollIntervalMs: 40 });

    const viewItemsBtn = await screen.findByRole('button', {
      name: /View Items/i,
    });
    await user.click(viewItemsBtn);

    const itemsTable = await screen.findByRole('table');
    expect(within(itemsTable).getByText('Queued')).toBeInTheDocument();
    itemCompleted = true;
    expect(
      await within(itemsTable).findByText('Completed'),
    ).toBeInTheDocument();
    expect(itemFetchCount).toBeGreaterThanOrEqual(2);

    runDone = true;
    await waitFor(() =>
      expect(screen.queryByText(/Polling run progress/i)).not.toBeInTheDocument(),
    );
    const settledFetchCount = itemFetchCount;
    await new Promise((resolve) => setTimeout(resolve, 160));
    expect(itemFetchCount).toBeLessThanOrEqual(settledFetchCount + 1);
  });

  it('preserves WatchlistSettingsSheet operator edits across background capture-config refetches and re-hydrates on reopen', async () => {
    const user = userEvent.setup({ delay: null });
    let configFetchCount = 0;

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      if (url.pathname === '/api/leads/browser-session') {
        return jsonResponse({
          status: 'browser_closed',
          available: false,
          ready_for_capture: false,
          browser_profile_path: '/tmp/profile',
          browser_channel: 'chromium',
          debug_port: null,
          active_url: null,
          active_title: null,
          message: 'Closed',
        });
      }
      if (url.pathname === '/api/leads/capture-config') {
        configFetchCount += 1;
        return jsonResponse({
          provider: 'linkedin_cdp',
          queries:
            configFetchCount >= 2
              ? ['"We are hiring" "Hong Kong" platform']
              : ['"We are hiring" "Hong Kong" engineer'],
          date_posted: 'past-week',
          sort_by: 'date_posted',
          include_home_feed: true,
          home_feed_prefilter_mode: 'broad_bilingual',
          max_queries_per_run: 5,
          max_posts_per_query: 20,
          max_home_feed_posts: 30,
          max_new_posts_per_run: 60,
          max_runs_per_day: 4,
          scroll_delay_min_s: 2.5,
          scroll_delay_max_s: 6.0,
          query_delay_min_s: 6.0,
          query_delay_max_s: 12.0,
          schedule_enabled: false,
          cron_expression: null,
          timezone: 'Asia/Hong_Kong',
          runs_today: configFetchCount,
          remaining_runs_today: Math.max(0, 4 - configFetchCount),
          watchlist_presets: ['"We are hiring" "Hong Kong" engineer'],
          prefect_schedule_sync: null,
          updated_at: `2026-12-06T02:0${configFetchCount}:00Z`,
        });
      }
      if (url.pathname === '/api/leads/capture-runs') {
        return jsonResponse({
          items: [],
          runs_today: 1,
          max_runs_per_day: 4,
          remaining_runs_today: 3,
          pending_posts_count: 0,
          failed_posts_count: 0,
        });
      }
      if (url.pathname === '/api/leads/providers') {
        return jsonResponse({ configured_providers: [], providers: {} });
      }
      if (url.pathname === '/api/leads') {
        return jsonResponse({
          items: [],
          total: 0,
          page: 1,
          page_size: 20,
          counts_by_status: { pending_review: 0, promoted: 0, dismissed: 0 },
          auto_promote_high_confidence_leads: false,
        });
      }
      if (url.pathname === '/api/settings/ai') {
        return jsonResponse({
          persisted_config: { auto_promote_high_confidence_leads: false },
          effective_config: { auto_promote_high_confidence_leads: false },
        });
      }
      return jsonResponse({});
    });

    const { queryClient } = renderAiLeadsWorkspace({ initialTab: 'leads' });

    const configBtn = await screen.findByRole('button', {
      name: /Watchlist & Schedule/i,
    });
    await user.click(configBtn);

    const dialog = await screen.findByRole('dialog');
    const queriesField = within(dialog).getByLabelText(
      /Watchlist Search Queries/i,
    );
    expect(queriesField).toHaveValue('"We are hiring" "Hong Kong" engineer');

    await user.clear(queriesField);
    await user.type(queriesField, '"Hiring" "Singapore" rust');
    expect(queriesField).toHaveValue('"Hiring" "Singapore" rust');

    // Simulate background config poll updating config reference while sheet is open
    await queryClient.invalidateQueries({
      queryKey: ['ai-leads', 'social-capture-config'],
    });
    await waitFor(() => expect(configFetchCount).toBeGreaterThanOrEqual(2));

    expect(
      within(screen.getByRole('dialog')).getByLabelText(
        /Watchlist Search Queries/i,
      ),
    ).toHaveValue('"Hiring" "Singapore" rust');

    // Closing and reopening re-hydrates from latest server config
    await user.keyboard('{Escape}');
    await waitFor(() =>
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument(),
    );

    await user.click(
      screen.getByRole('button', { name: /Watchlist & Schedule/i }),
    );
    const reopenedDialog = await screen.findByRole('dialog');
    expect(
      within(reopenedDialog).getByLabelText(/Watchlist Search Queries/i),
    ).toHaveValue('"We are hiring" "Hong Kong" platform');
  });

  it('auto-recovers LeadInboxTab from an emptied out-of-range page back to page 1 and suppresses empty-state on error', async () => {
    const user = userEvent.setup({ delay: null });
    let dismissedPage2 = false;
    let shouldError = false;
    const requestedPages: number[] = [];

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      const method = (init?.method || 'GET').toUpperCase();

      if (url.pathname === '/api/leads/browser-session') {
        return jsonResponse({
          status: 'browser_closed',
          available: false,
          ready_for_capture: false,
          browser_profile_path: '/tmp/profile',
          browser_channel: 'chromium',
          debug_port: null,
          active_url: null,
          active_title: null,
          message: 'Closed',
        });
      }
      if (url.pathname === '/api/leads/capture-config') {
        return jsonResponse({
          provider: 'linkedin_cdp',
          queries: [],
          date_posted: 'past-week',
          sort_by: 'date_posted',
          include_home_feed: false,
          home_feed_prefilter_mode: 'broad_bilingual',
          max_queries_per_run: 5,
          max_posts_per_query: 20,
          max_home_feed_posts: 30,
          max_new_posts_per_run: 60,
          max_runs_per_day: 4,
          scroll_delay_min_s: 2.5,
          scroll_delay_max_s: 6.0,
          query_delay_min_s: 6.0,
          query_delay_max_s: 12.0,
          schedule_enabled: false,
          cron_expression: null,
          timezone: 'Asia/Hong_Kong',
          runs_today: 0,
          remaining_runs_today: 4,
          watchlist_presets: [],
          prefect_schedule_sync: null,
          updated_at: null,
        });
      }
      if (url.pathname === '/api/leads/capture-runs') {
        return jsonResponse({
          items: [],
          runs_today: 0,
          max_runs_per_day: 4,
          remaining_runs_today: 4,
          pending_posts_count: 0,
          failed_posts_count: 0,
        });
      }
      if (url.pathname === '/api/leads/providers') {
        return jsonResponse({ configured_providers: [], providers: {} });
      }
      if (url.pathname === '/api/settings/ai') {
        return jsonResponse({
          persisted_config: { auto_promote_high_confidence_leads: false },
          effective_config: { auto_promote_high_confidence_leads: false },
        });
      }
      if (url.pathname === '/api/leads/lead-page2-last/dismiss' && method === 'POST') {
        dismissedPage2 = true;
        return jsonResponse({
          lead: {
            ...makeSampleLeads()[0],
            id: 'lead-page2-last',
            status: 'dismissed',
          },
        });
      }
      if (url.pathname === '/api/leads') {
        if (shouldError) {
          return jsonResponse({ detail: 'Leads backend unavailable' }, 503);
        }
        const reqPage = Number(url.searchParams.get('page') ?? '1');
        requestedPages.push(reqPage);
        if (reqPage === 2 && !dismissedPage2) {
          return jsonResponse({
            items: [
              {
                ...makeSampleLeads()[0],
                id: 'lead-page2-last',
                title: 'Page 2 Final Lead',
              },
            ],
            total: 21,
            page: 2,
            page_size: 20,
            counts_by_status: { pending_review: 21, promoted: 0, dismissed: 0 },
            auto_promote_high_confidence_leads: false,
          });
        }
        if (reqPage === 2 && dismissedPage2) {
          return jsonResponse({
            items: [],
            total: 20,
            page: 2,
            page_size: 20,
            counts_by_status: { pending_review: 20, promoted: 0, dismissed: 1 },
            auto_promote_high_confidence_leads: false,
          });
        }
        return jsonResponse({
          items: [
            {
              ...makeSampleLeads()[0],
              id: 'lead-page1-first',
              title: 'Page 1 Lead',
            },
          ],
          total: dismissedPage2 ? 20 : 21,
          page: 1,
          page_size: 20,
          counts_by_status: {
            pending_review: dismissedPage2 ? 20 : 21,
            promoted: 0,
            dismissed: dismissedPage2 ? 1 : 0,
          },
          auto_promote_high_confidence_leads: false,
        });
      }
      return jsonResponse({});
    });

    const { queryClient } = renderAiLeadsWorkspace({ initialTab: 'leads' });

    expect(await screen.findByText('Page 1 Lead')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: /Next/i }));
    expect(await screen.findByText('Page 2 Final Lead')).toBeInTheDocument();

    // Dismissing the sole lead on Page 2 shrinks totalPages -> 1 and auto-recovers back to Page 1
    await user.click(screen.getByRole('button', { name: /^Dismiss$/i }));
    expect(await screen.findByText('Page 1 Lead')).toBeInTheDocument();
    expect(screen.queryByText(/No leads in/i)).not.toBeInTheDocument();
    expect(requestedPages[requestedPages.length - 1]).toBe(1);

    // On subsequent error with empty cache, error banner renders without misleading empty-state text
    shouldError = true;
    await queryClient.resetQueries({ queryKey: ['ai-leads', 'leads'] });
    expect(
      await screen.findByText(/Leads backend unavailable/i),
    ).toBeInTheDocument();
    expect(screen.queryByText(/No leads in Pending Review/i)).not.toBeInTheDocument();
  });

  it('surfaces failed_items attempt context, filters recent runs with failures, and filters failed items in RunItemsPanel', async () => {
    const user = userEvent.setup({ delay: null });
    const runQueries: string[] = [];
    const itemQueries: string[] = [];

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      if (url.pathname === '/api/ai/overview') {
        return jsonResponse({
          total_jobs: 5000,
          enriched_jobs: 4550,
          pending_jobs: 450,
          running_runs: 0,
          active_runs: 0,
          failed_jobs: 402,
          failed_items: 2142,
        });
      }
      if (url.pathname === '/api/ai/pending/filter-options') {
        return jsonResponse({ sources: [] });
      }
      if (url.pathname === '/api/ai/runs') {
        runQueries.push(url.search);
        const statusParam = url.searchParams.get('status') ?? '';
        if (statusParam.includes('failed')) {
          return jsonResponse({
            runs: [
              {
                id: 'run-failed-old',
                status: 'failed',
                total_items: 50,
                pending_items: 0,
                completed_items: 0,
                failed_items: 50,
                excluded_items: 0,
                execution_mode: 'interactive',
                error_message: '50 item(s) failed',
              },
            ],
          });
        }
        return jsonResponse({
          runs: [
            {
              id: 'run-latest-clean',
              status: 'completed',
              total_items: 10,
              pending_items: 0,
              completed_items: 10,
              failed_items: 0,
              excluded_items: 0,
              execution_mode: 'interactive',
            },
          ],
        });
      }
      if (url.pathname === '/api/ai/runs/run-failed-old/items') {
        itemQueries.push(url.search);
        const statusParam = url.searchParams.get('status');
        return jsonResponse({
          items:
            statusParam === 'failed'
              ? [
                  {
                    id: 'item-fail-1',
                    run_id: 'run-failed-old',
                    job_id: 'job-fail-uuid-1',
                    position: 0,
                    status: 'failed',
                    attempt_count: 1,
                    error_code: 'rate_limited',
                    error_message: 'Upstream 429',
                  },
                  {
                    id: 'item-interrupted',
                    run_id: 'run-failed-old',
                    job_id: 'job-interrupted',
                    position: 1,
                    status: 'failed',
                    error_code: 'worker_interrupted',
                    error_message: 'Process exited',
                    attempt_count: 1,
                  },
                  {
                    id: 'item-not-started',
                    run_id: 'run-failed-old',
                    job_id: 'job-not-started',
                    position: 2,
                    status: 'failed',
                    attempt_count: 0,
                    error_message: 'Run aborted',
                  },
                ]
              : [
                  {
                    id: 'item-ok-1',
                    run_id: 'run-failed-old',
                    job_id: 'job-ok-uuid-1',
                    position: 0,
                    status: 'completed',
                    error_message: null,
                  },
                ],
        });
      }
      return jsonResponse({});
    });

    renderAiLeadsWorkspace({ initialTab: 'jobs' });

    expect(await screen.findByText('402')).toBeInTheDocument();
    expect(screen.getByText(/2,142 failed items across all runs/i)).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /With Failures/i }));
    expect(await screen.findByText(/50 failed/i)).toBeInTheDocument();
    expect(
      runQueries.some((q) => q.includes('status=failed%2Ccompleted_with_failures')),
    ).toBe(true);

    await user.click(screen.getByRole('button', { name: /View Items/i }));
    expect(await screen.findByText('job-ok-uuid-1')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /^Failed Items$/i }));
    expect(await screen.findByText('job-fail-uuid-1')).toBeInTheDocument();
    expect(screen.getByText(/\[rate_limited\] Upstream 429/i)).toBeInTheDocument();
    expect(
      screen.getByText(/Check the saved result and provider charges/i),
    ).toBeInTheDocument();
    expect(screen.getByText(/No processing attempt was recorded/i)).toBeInTheDocument();
    expect(itemQueries.some((q) => q.includes('status=failed'))).toBe(true);
  });

  it('supports ArrowRight/ArrowLeft keyboard navigation across workspace tabs and renders empty states on all 3 tabs', async () => {
    const user = userEvent.setup();

    vi.stubGlobal('fetch', async (input: RequestInfo | URL) => {
      const url = new URL(
        typeof input === 'string' ? input : input instanceof URL ? input.href : input.url,
        'http://localhost',
      );

      if (url.pathname === '/api/settings/ai') {
        return jsonResponse({
          provider: 'anthropic',
          enabled: true,
          batch_size: 25,
          auto_promote_high_confidence_leads: false,
        });
      }
      if (url.pathname === '/api/ai/overview') {
        return jsonResponse({
          total_jobs: 0,
          enriched_jobs: 0,
          pending_jobs: 0,
          running_runs: 0,
          active_runs: 0,
          failed_jobs: 0,
          failed_items: 0,
        });
      }
      if (url.pathname === '/api/ai/pending/filter-options') {
        return jsonResponse({ sources: [] });
      }
      if (url.pathname === '/api/ai/runs') {
        return jsonResponse({ runs: [] });
      }
      if (url.pathname === '/api/companies/enrichment-runs/current') {
        return jsonResponse(null);
      }
      if (url.pathname === '/api/leads') {
        return jsonResponse({
          items: [],
          total: 0,
          page: 1,
          page_size: 20,
          counts_by_status: {
            pending_review: 0,
            promoted: 0,
            dismissed: 0,
          },
          auto_promote_high_confidence_leads: false,
        });
      }
      if (url.pathname === '/api/social/capture/config') {
        return jsonResponse({
          enabled: false,
          watchlist_targets: [],
          poll_interval_minutes: 60,
        });
      }
      if (url.pathname === '/api/social/capture/runs') {
        return jsonResponse({ runs: [] });
      }
      return jsonResponse({});
    });

    renderAiLeadsWorkspace({ initialTab: 'jobs' });

    // 1. Job AI Enrichment empty state & With Failures filter empty state
    expect(
      await screen.findByText(
        'No enrichment runs yet. Launch a run above to enrich pending jobs.',
      ),
    ).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /With Failures/i }));
    expect(
      await screen.findByText('No enrichment runs with failures found.'),
    ).toBeInTheDocument();

    // 2. Keyboard ArrowRight across workspace tablist -> Canonical Employer AI -> LinkedIn Lead Inbox
    const tablist = screen.getByRole('tablist', {
      name: 'AI and Leads sections',
    });
    const jobsTab = within(tablist).getByRole('tab', {
      name: /Job AI Enrichment/i,
    });
    jobsTab.focus();

    await user.keyboard('{ArrowRight}');
    const employersTab = within(tablist).getByRole('tab', {
      name: /Canonical Employer AI/i,
    });
    expect(employersTab).toHaveAttribute('aria-selected', 'true');
    expect(
      await screen.findByText(
        /No employer enrichment runs recorded yet\. Launch a batch above to enrich canonical employers\./i,
      ),
    ).toBeInTheDocument();

    await user.keyboard('{ArrowRight}');
    const leadsTab = within(tablist).getByRole('tab', {
      name: /LinkedIn Lead Inbox/i,
    });
    expect(leadsTab).toHaveAttribute('aria-selected', 'true');
    expect(
      await screen.findByText(/No leads in Pending Review\./i),
    ).toBeInTheDocument();

    // ArrowLeft returns cleanly to Canonical Employer AI
    await user.keyboard('{ArrowLeft}');
    expect(employersTab).toHaveAttribute('aria-selected', 'true');
  });

  it('targets only errored JobEnrichmentTab queries on Retry with Retrying state and clears sibling preview errors on launch', async () => {
    const user = userEvent.setup();
    let overviewCalls = 0;
    let runsCalls = 0;
    let resolveRunsRetry!: (res: Response) => void;
    let resolveLaunch!: (res: Response) => void;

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
        const method = (init?.method ?? 'GET').toUpperCase();

        if (url.pathname === '/api/settings/ai') {
          return jsonResponse({
            provider: 'anthropic',
            enabled: true,
            batch_size: 25,
            auto_promote_high_confidence_leads: false,
          });
        }
        if (url.pathname === '/api/ai/overview') {
          overviewCalls += 1;
          return jsonResponse({
            total_jobs: 10,
            enriched_jobs: 4,
            pending_jobs: 6,
            running_runs: 0,
            active_runs: 0,
            failed_jobs: 0,
            failed_items: 0,
          });
        }
        if (url.pathname === '/api/ai/pending/filter-options') {
          return jsonResponse({ sources: [] });
        }
        if (url.pathname === '/api/ai/runs' && method === 'GET') {
          runsCalls += 1;
          if (runsCalls === 1) {
            return jsonResponse(
              { detail: { message: 'AI runs feed temporarily unavailable' } },
              503,
            );
          }
          if (runsCalls === 2) {
            return await new Promise<Response>((resolve) => {
              resolveRunsRetry = resolve;
            });
          }
          return jsonResponse({ runs: [] });
        }
        if (url.pathname === '/api/ai/pending/preview' && method === 'POST') {
          return jsonResponse(
            { detail: { message: 'Preview estimation timed out' } },
            422,
          );
        }
        if (url.pathname === '/api/ai/runs' && method === 'POST') {
          return await new Promise<Response>((resolve) => {
            resolveLaunch = resolve;
          });
        }
        return jsonResponse({});
      }),
    );

    renderAiLeadsWorkspace({ initialTab: 'jobs' });

    const loadErrorText = await screen.findByText(
      'AI runs feed temporarily unavailable',
    );
    const loadAlert = loadErrorText.closest('[role="alert"]') as HTMLElement;
    expect(overviewCalls).toBe(1);

    await user.click(within(loadAlert).getByRole('button', { name: 'Retry' }));
    await waitFor(() => expect(runsCalls).toBe(2));
    expect(overviewCalls).toBe(1);

    await act(async () => {
      resolveRunsRetry(jsonResponse({ runs: [] }));
    });
    await waitFor(() => {
      expect(
        screen.queryByText('AI runs feed temporarily unavailable'),
      ).not.toBeInTheDocument();
    });
    expect(
      await screen.findByText(
        'No enrichment runs yet. Launch a run above to enrich pending jobs.',
      ),
    ).toBeInTheDocument();
    expect(overviewCalls).toBe(1);

    // Sibling preview error clears as soon as Launch Batch starts
    await user.click(
      screen.getByRole('button', { name: /Preview Scope/i }),
    );
    expect(
      await screen.findByText('Preview estimation timed out'),
    ).toBeInTheDocument();

    await user.click(
      screen.getByRole('button', { name: /Launch Run/i }),
    );
    await waitFor(() => {
      expect(
        screen.queryByText('Preview estimation timed out'),
      ).not.toBeInTheDocument();
    });

    await act(async () => {
      resolveLaunch(jsonResponse({ status: 'empty' }));
    });
  });
});
