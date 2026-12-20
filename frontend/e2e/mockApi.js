import { disabledJobAutomation } from './jobAutomationFixture';
import { expect } from '@playwright/test';

const CATALOG_FINGERPRINT = 'a'.repeat(64);
const MUTATION_HASH = 'b'.repeat(64);

function makeAuthority(sourceSite, dispatchPlanId = `dp-${sourceSite}-001`) {
  return {
    authority_kind: 'dispatch_plan',
    dispatch_plan_id: dispatchPlanId,
    dispatch_plan_fingerprint: `fp-sha256-${sourceSite}-001`,
    plan_state: 'consumed',
    authored_scope: { source_site: sourceSite, mode: 'all', classification_ids: [] },
    readiness: { status: 'ready', checked_at: '2026-11-29T07:00:00Z' },
    resolved_scope: {
      source_site: sourceSite,
      authored_scope: { source_site: sourceSite, mode: 'all', classification_ids: [] },
      classification_expansion_hash: 'eh1',
      query_target_count: 10,
      query_targets: [],
      selected_classifications: [],
    },
  };
}

function makeFullPacingEntry(sourceSite, overrides = {}) {
  return {
    source_site: sourceSite,
    interval_min_seconds: 1,
    interval_max_seconds: 3,
    burst_size: 20,
    burst_pause_seconds: 30,
    listing_interval_min_seconds: 3,
    listing_interval_max_seconds: 6,
    listing_burst_size: 15,
    listing_burst_pause_seconds: 30,
    listing_concurrency: 1,
    detail_concurrency: 1,
    lightweight_page_mode: false,
    ...overrides,
  };
}

export function createMockWorkspaceState(options = {}) {
  const alertsEnabled = Boolean(options.alertsEnabled);

  const industries = [
    {
      code: 'tech_software',
      name_en: 'Technology & Software',
      name_zh_hk: '科技與軟件',
      children: [
        {
          code: 'tech_enterprise_saas',
          name_en: 'Enterprise Software & SaaS',
          name_zh_hk: '企業軟件與 SaaS',
        },
        {
          code: 'tech_ai_data',
          name_en: 'AI, Data & Cloud',
          name_zh_hk: '人工智能、數據與雲端',
        },
      ],
    },
    {
      code: 'fintech_financial_services',
      name_en: 'FinTech & Financial Services',
      name_zh_hk: '金融科技與金融服務',
      children: [
        {
          code: 'fintech_payments',
          name_en: 'Digital Payments & Wallets',
          name_zh_hk: '數碼支付與電子錢包',
        },
      ],
    },
    {
      code: 'recruitment_staffing',
      name_en: 'Recruitment & Staffing',
      name_zh_hk: '招聘與人力資源',
      children: [
        {
          code: 'recruit_executive_search',
          name_en: 'Executive Search & Headhunting',
          name_zh_hk: '高管獵頭與人才搜尋',
        },
      ],
    },
  ].map((group, groupIndex) => ({
    ...group,
    level: 1,
    sort_order: groupIndex,
    parent_code: null,
    children: group.children.map((industry, index) => ({
      ...industry,
      level: 2,
      parent_code: group.code,
      sort_order: index,
      children: [],
    })),
  }));

  const jobs = [
    {
      id: '11111111-1111-4111-8111-111111111111',
      job_id: 'jobsdb:8001',
      title: 'Staff Python Platform Engineer',
      company_id: 'aaaa1111-1111-4111-8111-111111111111',
      company_name: 'FinCore Labs',
      company_industry_code: 'tech_enterprise_saas',
      location: 'Central, Hong Kong',
      country_code: 'HK',
      source_site: 'jobsdb',
      origin: 'source',
      employer_kind: 'direct',
      effective_salary_currency: 'HKD',
      currency_inferred: true,
      normalized_monthly_salary_min: 65000,
      normalized_monthly_salary_max: 85000,
      posted_date: '2026-06-15T00:00:00Z',
      ai_summary: 'Leads Python distributed trading data pipelines across HK and SG.',
      skills: ['Python', 'PostgreSQL'],
      employment_types: [],
      alternate_sources: [
        {
          id: 'dup-1',
          job_id: 'jobstreet_sg:9901',
          source_site: 'jobstreet_sg',
          country_code: 'SG',
          title: 'Staff Python Platform Engineer',
          original_job_url: 'https://sg.jobstreet.com/job/9901',
          similarity: 0.94,
        },
      ],
      description: '<p>Build resilient <strong>Python</strong> distributed services.</p>',
      original_job_url: 'https://hk.jobsdb.com/job/8001',
      created_at: '2026-06-15T00:00:00Z',
      updated_at: '2026-06-16T00:00:00Z',
      enrichment_eligibility: 'pending',
      job_intelligence_freshness: 'current',
      manual_editable: false,
      skill_state: {
        job_id: '11111111-1111-4111-8111-111111111111',
        skills: [
          { code: 'python', name: 'Python', confidence: 0.96, mention_count: 3, provenance: {}, source: 'ai' },
          { code: 'postgresql', name: 'PostgreSQL', confidence: 0.9, mention_count: 2, provenance: {}, source: 'ai' },
        ],
      },
    },
    {
      id: '22222222-2222-4222-8222-222222222222',
      job_id: 'social_post:li-42',
      title: 'Founding AI Engineer (Hiring Direct)',
      company_id: 'bbbb2222-2222-4222-8222-222222222222',
      company_name: 'Harbour AI',
      company_industry_code: 'tech_ai_data',
      location: 'Marina Bay, Singapore',
      country_code: 'SG',
      source_site: 'linkedin',
      origin: 'social_post',
      employer_kind: 'direct',
      effective_salary_currency: 'SGD',
      currency_inferred: false,
      normalized_monthly_salary_min: 11000,
      normalized_monthly_salary_max: 14500,
      posted_date: '2026-06-18T00:00:00Z',
      ai_summary: 'Build production RAG pipelines with the CTO.',
      skills: ['TypeScript', 'Python'],
      employment_types: [],
      alternate_sources: [],
      hiring_contact_evidence: {
        author_name: 'Alex Chan',
        author_headline: 'CTO & Co-Founder at Harbour AI',
        author_profile_url: 'https://www.linkedin.com/in/alex-chan-cto',
        post_url: 'https://www.linkedin.com/feed/update/urn:li:activity:999',
        application_cta: 'DM Alex on LinkedIn or email jobs@harbour.ai.',
      },
      description: '<p>Join our small engineering team building vertical AI agents.</p>',
      created_at: '2026-06-18T00:00:00Z',
      updated_at: '2026-06-18T00:00:00Z',
      enrichment_eligibility: 'pending',
      job_intelligence_freshness: 'not_enriched',
      manual_editable: false,
    },
  ];

  if (options.includeManualJob) {
    jobs.push({
      id: '33333333-3333-4333-8333-333333333333',
      job_id: 'manual:seed-1',
      title: 'Principal Go Architect',
      company_id: 'aaaa1111-1111-4111-8111-111111111111',
      company_name: 'FinCore Labs',
      company_industry_code: 'fintech_payments',
      location: 'Central, Hong Kong',
      country_code: 'HK',
      source_site: 'manual',
      origin: 'manual_entry',
      employer_kind: 'direct',
      salary_currency: 'HKD',
      salary_min: 75000,
      salary_max: 95000,
      effective_salary_currency: 'HKD',
      currency_inferred: false,
      normalized_monthly_salary_min: 75000,
      normalized_monthly_salary_max: 95000,
      posted_date: '2026-06-19T00:00:00Z',
      skills: ['Go'],
      employment_types: [{ code: 'full_time', label: 'Full-time', order: 1 }],
      alternate_sources: [],
      description: '<p>Architect low-latency payment clearing pipelines in Go.</p>',
      created_at: '2026-06-19T00:00:00Z',
      updated_at: '2026-06-19T00:00:00Z',
      enrichment_eligibility: 'pending',
      job_intelligence_freshness: 'not_enriched',
      manual_editable: true,
    });
  }

  const companies = [
    {
      id: '11111111-1111-4111-8111-111111111111',
      company_id: '998877',
      name: 'Acme Cloud HK',
      canonical_employer_id: 'ce-acme-cloud',
      canonical_employer_name: 'Acme Cloud',
      employer_kind: 'direct',
      source_site: 'jobsdb',
      grouped_sources: ['jobsdb', 'jobstreet_sg'],
      countries: ['HK', 'SG'],
      location: 'Central, Hong Kong',
      website: 'https://acmecloud.example.com',
      primary_industry_code: 'tech_enterprise_saas',
      primary_industry_label: 'Enterprise Software & SaaS',
      primary_industry_label_zh_hk: '企業軟件與 SaaS',
      industry_override_by_operator: false,
      employer_kind_override_by_operator: false,
      job_count: 14,
      ai_description: 'Enterprise cloud infrastructure and SaaS platform.',
      ai_description_updated_at: '2026-11-28T10:00:00Z',
      created_at: '2026-11-20T00:00:00Z',
      updated_at: '2026-11-28T10:00:00Z',
    },
    {
      id: '22222222-2222-4222-8222-222222222222',
      company_id: 'jobstreet_sg:998877',
      name: 'Acme Cloud SG',
      canonical_employer_id: 'ce-acme-cloud',
      canonical_employer_name: 'Acme Cloud',
      employer_kind: 'direct',
      source_site: 'jobstreet_sg',
      grouped_sources: ['jobsdb', 'jobstreet_sg'],
      countries: ['HK', 'SG'],
      location: 'Raffles Place, Singapore',
      website: 'https://acmecloud.example.com',
      primary_industry_code: 'tech_enterprise_saas',
      primary_industry_label: 'Enterprise Software & SaaS',
      primary_industry_label_zh_hk: '企業軟件與 SaaS',
      industry_override_by_operator: false,
      employer_kind_override_by_operator: false,
      job_count: 8,
      ai_description: null,
      ai_description_updated_at: null,
      created_at: '2026-11-21T00:00:00Z',
      updated_at: '2026-11-28T10:00:00Z',
    },
    {
      id: '33333333-3333-4333-8333-333333333333',
      company_id: 'ctgoodjobs:mp-001',
      name: 'Michael Page',
      canonical_employer_id: 'ce-michael-page',
      canonical_employer_name: 'Michael Page',
      employer_kind: 'agency',
      source_site: 'ctgoodjobs',
      grouped_sources: ['ctgoodjobs', 'linkedin'],
      countries: ['HK', 'SG'],
      location: 'Admiralty, Hong Kong',
      primary_industry_code: 'recruit_executive_search',
      primary_industry_label: 'Executive Search & Headhunting',
      primary_industry_label_zh_hk: '高管獵頭與人才搜尋',
      industry_override_by_operator: false,
      employer_kind_override_by_operator: false,
      job_count: 31,
      ai_description: null,
      ai_description_updated_at: null,
      created_at: '2026-11-22T00:00:00Z',
      updated_at: '2026-11-28T10:00:00Z',
    },
  ];

  const offerTodayKeywords = [
    {
      id: 'ot-kw-1',
      classification_id: 'offertoday:it',
      classification_label: 'Information Technology',
      keyword: 'cloud engineer',
      normalized_keyword: 'cloud engineer',
      enabled: true,
      notes: 'Core HK cloud role',
      last_new_job_ids: 14,
      last_duplicate_rate: 0.2,
      last_run_at: '2026-11-28T09:00:00Z',
      updated_at: '2026-11-28T09:00:00Z',
    },
  ];

  const linkedInKeywords = [
    {
      id: 'li-kw-1',
      classification_id: 'linkedin:it',
      classification_label: 'Information Technology',
      keyword: 'platform engineer',
      normalized_keyword: 'platform engineer',
      enabled: true,
      notes: 'LinkedIn HK/SG sweep',
      last_new_job_ids: 22,
      last_duplicate_rate: 0.15,
      last_run_at: '2026-11-28T11:00:00Z',
      updated_at: '2026-11-28T11:00:00Z',
    },
  ];

  const aiRuns = options.initialAiRuns
    ? [...options.initialAiRuns]
    : [
        {
          id: 'run-active-batch',
          status: 'completed',
          total_items: 50,
          pending_items: 0,
          completed_items: 50,
          failed_items: 0,
          excluded_items: 0,
          execution_mode: 'batch',
          provider_batch_id: 'msgbatch_01XYZ',
          prefect_flow_run_id: 'pf-flow-101',
          prefect_ui_url: 'http://127.0.0.1:4200/runs/flow-run/pf-flow-101',
          current_job_title: 'Staff Python Platform Engineer',
        },
      ];

  const leads = [
    {
      id: 'lead-1',
      post_id: 'post-1',
      activity_urn: 'urn:li:activity:123456',
      provider: 'linkedin_posts',
      role_index: 0,
      status: 'pending_review',
      confidence: 0.92,
      title: 'Senior Backend Engineer',
      company_name: 'Acme Cloud',
      matched_company_id: null,
      matched_canonical_employer_id: null,
      matched_employer_kind: 'direct',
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
      status: 'pending_review',
      confidence: 0.84,
      title: 'Cloud Architect',
      company_name: 'Talent Partners HK',
      matched_company_id: '33333333-3333-4333-8333-333333333333',
      matched_canonical_employer_id: 'ce-michael-page',
      matched_employer_kind: 'agency',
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

  const pacingItems = [
    makeFullPacingEntry('jobsdb', { interval_min_seconds: 1, interval_max_seconds: 3, burst_size: 20, burst_pause_seconds: 30 }),
    makeFullPacingEntry('jobstreet_sg', { interval_min_seconds: 1.5, interval_max_seconds: 3.5, burst_size: 20, burst_pause_seconds: 30 }),
    makeFullPacingEntry('ctgoodjobs', { interval_min_seconds: 2, interval_max_seconds: 4, burst_size: 15, burst_pause_seconds: 40 }),
    makeFullPacingEntry('offertoday', { interval_min_seconds: 1, interval_max_seconds: 2, burst_size: 25, burst_pause_seconds: 25 }),
    makeFullPacingEntry('linkedin', { interval_min_seconds: 2, interval_max_seconds: 5, burst_size: 10, burst_pause_seconds: 60 }),
  ];

  let browserBudget = {
    global_browser_worker_budget: 6,
    active_browser_workers: 2,
    queued_browser_workers: 1,
  };

  const proxyPolicy = {
    residential_gateway_configured: true,
    sticky_ttl_minutes: 25,
    quarantine_minutes_challenge: 30,
    quarantine_minutes_network: 10,
    sources: {
      jobsdb: {
        source_site: 'jobsdb',
        mode: 'sticky_session',
        allowed_modes: ['direct', 'sticky_session'],
        configured: true,
        endpoint: 'http://gw.proxy.local:8080',
        active_lease_count: 2,
        quarantined_lease_count: 0,
        quarantined_total: 1,
      },
      jobstreet_sg: {
        source_site: 'jobstreet_sg',
        mode: 'sticky_session',
        allowed_modes: ['direct', 'sticky_session'],
        configured: true,
        endpoint: 'http://gw.proxy.local:8080',
        active_lease_count: 1,
        quarantined_lease_count: 0,
        quarantined_total: 0,
      },
      linkedin: {
        source_site: 'linkedin',
        mode: 'rotating_request',
        allowed_modes: ['direct', 'rotating_request'],
        configured: true,
        endpoint: 'http://gw.proxy.local:8080',
        active_lease_count: 4,
        quarantined_lease_count: 1,
        quarantined_total: 3,
      },
      offertoday: {
        source_site: 'offertoday',
        mode: 'direct_or_static_only',
        allowed_modes: ['direct', 'direct_or_static_only'],
        configured: false,
        rotating_pool_forbidden: true,
        endpoint: null,
        active_lease_count: 0,
        quarantined_lease_count: 0,
        quarantined_total: 0,
      },
    },
  };

  let autoPromote = false;
  let companyEnrichmentRun = options.initialCompanyEnrichmentRun ?? null;
  let helperOnline = options.helperOnline !== undefined ? Boolean(options.helperOnline) : true;
  let socialBrowserStatus = options.initialSocialBrowserStatus ?? {
    status: 'logged_out',
    available: true,
    ready_for_capture: false,
    browser_channel: 'msedge',
    browser_profile_path: '/tmp/linkedin-social-browser-profile',
    debug_port: 9223,
    message: 'Sign in to LinkedIn inside the isolated browser window, then click Refresh Status.',
  };
  let socialCaptureConfig = options.initialSocialCaptureConfig ?? {
    provider: 'linkedin_cdp',
    queries: ['"We are hiring" "Hong Kong" engineer'],
    watchlist_presets: ['"Hiring" "Singapore" backend', '"We are hiring" "HK" AI'],
    date_posted: 'past-week',
    sort_by: 'date_posted',
    include_home_feed: true,
    home_feed_prefilter_mode: 'broad_bilingual',
    max_queries_per_run: 5,
    max_posts_per_query: 20,
    max_home_feed_posts: 25,
    max_new_posts_per_run: 60,
    max_runs_per_day: 4,
    runs_today: 1,
    remaining_runs_today: 3,
    scroll_delay_min_s: 2,
    scroll_delay_max_s: 4,
    query_delay_min_s: 4,
    query_delay_max_s: 8,
    schedule_enabled: false,
    cron_expression: '0 10,18 * * 1-5',
    timezone: 'Asia/Hong_Kong',
    updated_at: '2026-11-29T06:00:00Z',
  };
  const socialCaptureRuns = [];

  const automations = [
    {
      automation_id: 'auto-1',
      name: 'Morning jobsdb sweep',
      description: 'Seeded daily sweep',
      source_site: 'jobsdb',
      crawl_phase: 'listing',
      crawl_mode: 'headless',
      lifecycle_state: 'active',
      authored_scope: { source_site: 'jobsdb', mode: 'all', classification_ids: [] },
      resolved_scope_summary: { selected_classification_count: 3, query_target_count: 3 },
      listing_settings: { crawl_mode: 'headless', page_depth: 3, run_page_cap: 500 },
      detail_settings: null,
      schedule: {
        cron_expression: '0 4 * * *',
        human_summary: 'Every day at 04:00',
        timezone: 'Asia/Hong_Kong',
        next_run_at: '2026-11-30T04:00:00+08:00',
      },
      created_at: '2026-11-01T00:00:00Z',
      updated_at: '2026-11-28T00:00:00Z',
    },
  ];

  const crawlTasks = [
    {
      crawl_job_id: 'run-1',
      source_site: 'linkedin',
      crawl_phase: 'listing',
      crawl_mode: 'headless',
      status: 'completed',
      persisted_status: 'completed',
      updated_at: '2026-11-29T07:10:00Z',
      queued_at: '2026-11-29T07:00:00Z',
      dispatch_plan_id: 'dp-linkedin-001',
      dispatch_plan_fingerprint: 'fp-sha256-linkedin-001',
      prefect_flow_run_id: 'flow-run-abc-123',
      prefect_ui_url: 'http://127.0.0.1:4200/runs/flow-run/flow-run-abc-123',
      authority: makeAuthority('linkedin', 'dp-linkedin-001'),
      listing_completed: true,
      listing_partial: false,
      listing_condition_count: 10,
      listing_natural_condition_count: 10,
      listing_capped_condition_count: 0,
      actions: [],
    },
  ];

  if (options.includeManualActionRun) {
    crawlTasks.unshift({
      crawl_job_id: 'run-manual-1',
      source_site: 'jobsdb',
      crawl_phase: 'listing',
      crawl_mode: 'headed',
      status: 'manual_action_required',
      persisted_status: 'manual_action_required',
      updated_at: '2026-11-29T07:20:00Z',
      queued_at: '2026-11-29T07:15:00Z',
      dispatch_plan_id: 'dp-jobsdb-manual',
      dispatch_plan_fingerprint: 'fp-dp-jobsdb-manual',
      authority: makeAuthority('jobsdb', 'dp-jobsdb-manual'),
      manual_action_guidance: {
        message: 'Complete Cloudflare verification in the local desktop browser, then resume.',
        instructions: ['Click Open Verification Browser', 'Solve the check in the browser', 'Click Resume Run'],
        resume_strategies: ['fresh_profile', 'reuse_open_browser'],
        reset_supported: true,
        worker_count: 1,
        retry_after_utc: null,
      },
      actions: [
        { action: 'resume_manual_action', enabled: true },
        { action: 'reset_browser_profile', enabled: true },
        { action: 'cancel', enabled: true },
      ],
    });
  }

  const recorded = {
    jobSearchPayloads: [],
    jobExportPayloads: [],
    jobEnrichPayloads: [],
    manualJobPayloads: [],
    manualJobPatches: [],
    companyClassificationPatches: [],
    companyEnrichSingles: [],
    companyEnrichStarts: [],
    companyEnrichRetries: [],
    keywordPatches: [],
    keywordPosts: [],
    keywordCsvPreviews: [],
    keywordCsvConfirms: [],
    politePresetPosts: [],
    balancedPresetPosts: [],
    browserBudgetPuts: [],
    aiRunPosts: [],
    aiRunStops: [],
    aiRunRetries: [],
    leadPromotes: [],
    leadDismisses: [],
    leadIngests: [],
    leadTriages: [],
    socialCaptureConfigs: [],
    socialCaptureTriggers: 0,
    aiSettingsPuts: [],
    automationReviews: [],
    automationCreates: [],
    automationUpdates: [],
    automationLifecycle: [],
    automationDeletes: [],
    dispatchPlanPrepares: [],
    dispatchPlanDispatches: [],
    crawlResumes: [],
  };

  const makeAiSettings = () => ({
    persisted_config: {
      llm_provider: 'anthropic',
      company_llm_provider: 'gemini',
      ai_enrichment_run_concurrency: 5,
      company_ai_enrichment_run_concurrency: 3,
      auto_promote_high_confidence_leads: autoPromote,
      anthropic: {
        model: 'claude-sonnet-4-5',
        base_url: 'https://api.anthropic.com',
        has_api_key: true,
        api_key_preview: 'sk-a••••1234',
        api_key_unreadable: false,
      },
      company_gemini: {
        model: 'gemini-2.5-flash',
        has_api_key: true,
        api_key_preview: 'AIza••••9876',
        api_key_unreadable: false,
      },
    },
    effective_config: {
      llm_provider: 'anthropic',
      company_llm_provider: 'gemini',
      ai_enrichment_run_concurrency: 5,
      company_ai_enrichment_run_concurrency: 3,
      auto_promote_high_confidence_leads: autoPromote,
      anthropic: {
        model: 'claude-sonnet-4-5',
        base_url: 'https://api.anthropic.com',
        has_api_key: true,
      },
      company_gemini: {
        model: 'gemini-2.5-flash',
        has_api_key: true,
        api_key_preview: 'AIza••••9876',
      },
    },
    runtime_status: {
      is_ready: true,
      requires_test: false,
      provider: 'anthropic',
      model: 'claude-sonnet-4-5',
    },
    company_runtime_status: {
      is_ready: true,
      requires_test: false,
      provider: 'gemini',
      model: 'gemini-2.5-flash',
      web_search: { available: true, reason: null, last_test_status: 'passed' },
    },
  });

  const buildAutomationActions = (row) => {
    if (row.lifecycle_state === 'archived') {
      return [
        { action: 'restore', enabled: true },
        { action: 'delete_review', enabled: true },
      ];
    }
    if (row.lifecycle_state === 'paused') {
      return [
        { action: 'run_now', enabled: true },
        { action: 'resume', enabled: true },
        { action: 'edit', enabled: true },
        { action: 'archive', enabled: true },
      ];
    }
    return [
      { action: 'run_now', enabled: true },
      { action: 'pause', enabled: true },
      { action: 'edit', enabled: true },
      { action: 'archive', enabled: true },
    ];
  };

  const toAutomationRow = (row, sourceSite) => ({
    automation_id: row.automation_id,
    name: row.name || `Morning ${sourceSite} sweep`,
    source_site: row.source_site,
    crawl_phase: row.crawl_phase,
    crawl_mode: row.crawl_mode,
    lifecycle_state: row.lifecycle_state,
    authored_scope: row.authored_scope,
    resolved_scope_summary: row.resolved_scope_summary,
    schedule: row.schedule,
    created_at: row.created_at,
    updated_at: row.updated_at,
    actions: buildAutomationActions(row),
  });

  const toAutomationProjection = (row) => ({
    snapshot: {
      automation_id: row.automation_id,
      lifecycle_state: row.lifecycle_state,
      configuration: {
        name: row.name,
        description: row.description ?? null,
        cron_expression: row.schedule.cron_expression,
        timezone: row.schedule.timezone,
        scope: row.authored_scope,
        listing_settings: row.listing_settings,
        detail_settings: row.detail_settings,
      },
    },
    created_at: row.created_at,
    updated_at: row.updated_at,
    last_run_at: null,
    next_run_at: row.schedule.next_run_at ?? null,
  });

  const makeBoard = (sourceSite) => {
    const matching = automations.filter((item) => item.source_site === sourceSite);
    const upcoming = matching
      .filter((item) => item.lifecycle_state !== 'archived')
      .map((item) => toAutomationRow(item, sourceSite));
    const archived_automations = matching
      .filter((item) => item.lifecycle_state === 'archived')
      .map((item) => toAutomationRow(item, sourceSite));

    return {
      selected_source: sourceSite,
      all_clear: !alertsEnabled,
      refreshed_at: '2026-11-29T07:30:00Z',
      source_summaries: [
        { source_site: 'jobsdb', state: 'all_clear', active_run_count: 0, attention_count: 0, upcoming_count: upcoming.length },
        { source_site: 'jobstreet_sg', state: 'all_clear', active_run_count: 0, attention_count: 0, upcoming_count: 1 },
        { source_site: 'ctgoodjobs', state: 'all_clear', active_run_count: 0, attention_count: 0, upcoming_count: 0 },
        { source_site: 'offertoday', state: 'all_clear', active_run_count: 0, attention_count: 0, upcoming_count: 0 },
        { source_site: 'linkedin', state: 'all_clear', active_run_count: 0, attention_count: 0, upcoming_count: 1 },
      ],
      needs_attention: [],
      active_runs: [],
      upcoming,
      archived_automations,
    };
  };

  return {
    alertsEnabled,
    industries,
    jobs,
    companies,
    offerTodayKeywords,
    linkedInKeywords,
    aiRuns,
    leads,
    pacingItems,
    getBrowserBudget: () => browserBudget,
    setBrowserBudget: (next) => {
      browserBudget = { ...browserBudget, ...next };
    },
    proxyPolicy,
    automations,
    crawlTasks,
    recorded,
    getAutoPromote: () => autoPromote,
    setAutoPromote: (val) => {
      autoPromote = Boolean(val);
    },
    getCompanyEnrichmentRun: () => companyEnrichmentRun,
    setCompanyEnrichmentRun: (run) => {
      companyEnrichmentRun = run;
    },
    getHelperOnline: () => helperOnline,
    setHelperOnline: (val) => {
      helperOnline = Boolean(val);
    },
    getSocialBrowserStatus: () => socialBrowserStatus,
    setSocialBrowserStatus: (val) => {
      socialBrowserStatus = val;
    },
    getSocialCaptureConfig: () => socialCaptureConfig,
    setSocialCaptureConfig: (val) => {
      socialCaptureConfig = val;
    },
    socialCaptureRuns,
    makeAiSettings,
    makeBoard,
    toAutomationProjection,
  };
}

export async function installMockApi(page, options = {}) {
  const state = createMockWorkspaceState(options);
  const similarRecommendations = options.similarRecommendations ?? {};
  const aiRunItemsByRunId = options.aiRunItemsByRunId ?? {};
  const companyRunItemsByRunId = options.companyRunItemsByRunId ?? {};

  const politePresetsBySource = {
    jobsdb: { interval_min_seconds: 4, interval_max_seconds: 8, burst_size: 10, burst_pause_seconds: 60 },
    jobstreet_sg: { interval_min_seconds: 4, interval_max_seconds: 8, burst_size: 10, burst_pause_seconds: 60 },
    ctgoodjobs: { interval_min_seconds: 3.5, interval_max_seconds: 7, burst_size: 12, burst_pause_seconds: 60 },
    linkedin: { interval_min_seconds: 5, interval_max_seconds: 10, burst_size: 8, burst_pause_seconds: 90 },
    offertoday: { interval_min_seconds: 2.5, interval_max_seconds: 5, burst_size: 15, burst_pause_seconds: 45 },
  };

  const balancedPresetsBySource = {
    jobsdb: { interval_min_seconds: 1.5, interval_max_seconds: 3, burst_size: 25, burst_pause_seconds: 20, listing_concurrency: 2, detail_concurrency: 3, lightweight_page_mode: true },
    jobstreet_sg: { interval_min_seconds: 1.5, interval_max_seconds: 3, burst_size: 25, burst_pause_seconds: 20, listing_concurrency: 2, detail_concurrency: 3 },
    ctgoodjobs: { interval_min_seconds: 2, interval_max_seconds: 4, burst_size: 20, burst_pause_seconds: 25, listing_concurrency: 2, detail_concurrency: 2 },
    linkedin: { interval_min_seconds: 2.5, interval_max_seconds: 5, burst_size: 12, burst_pause_seconds: 45, listing_concurrency: 1, detail_concurrency: 2 },
    offertoday: { interval_min_seconds: 1, interval_max_seconds: 2.5, burst_size: 30, burst_pause_seconds: 15, listing_concurrency: 2, detail_concurrency: 2 },
  };

  await page.route('http://127.0.0.1:47652/**', async (route) => {
    const reqUrl = new URL(route.request().url());
    const pathname = reqUrl.pathname;
    if (pathname === '/health') {
      if (!state.getHelperOnline()) {
        return route.abort('connectionrefused');
      }
      return route.fulfill({
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify({
          status: 'ok',
          total_sessions: 0,
          live_sessions: 0,
          stale_sessions: 0,
        }),
      });
    }
    if (pathname === '/manual-actions/open-browser') {
      return route.fulfill({
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify({
          browser_channel: 'msedge',
          browser_profile_path: '/tmp/profile',
          blocked_url: 'https://hk.jobsdb.com/jobs',
          debug_port: 9222,
          status: 'live',
        }),
      });
    }
    if (pathname === '/manual-actions/reuse-status') {
      return route.fulfill({
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify({ available: true, debug_port: 9222, status: 'live' }),
      });
    }
    if (pathname === '/manual-actions/close-profile-windows') {
      return route.fulfill({
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify({ matched_processes: 1, closed_processes: 1 }),
      });
    }
    if (pathname === '/manual-actions/linkedin-social/open-browser') {
      const nextStatus = {
        status: 'logged_in_ready',
        available: true,
        ready_for_capture: true,
        browser_channel: 'msedge',
        browser_profile_path: '/tmp/linkedin-social-browser-profile',
        debug_port: 9223,
        message: 'LinkedIn social browser is signed in and ready for capture.',
      };
      state.setSocialBrowserStatus(nextStatus);
      return route.fulfill({
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify(nextStatus),
      });
    }
    if (pathname === '/manual-actions/linkedin-social/close-profile-windows') {
      return route.fulfill({
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify({ matched_processes: 1, closed_processes: 1 }),
      });
    }
    return route.fulfill({
      status: 404,
      contentType: 'application/json',
      body: JSON.stringify({ detail: 'Unhandled helper route' }),
    });
  });

  await page.route(
    (url) => url.pathname === '/api' || url.pathname.startsWith('/api/'),
    async (route) => {
      const request = route.request();
      const url = new URL(request.url());
      const pathname = url.pathname;
      const method = request.method().toUpperCase();

      let body = {};
      const rawBody = request.postData();
      if (rawBody && rawBody.trim().startsWith('{')) {
        try {
          body = JSON.parse(rawBody);
        } catch {
          body = {};
        }
      }

      const fulfillJson = (payload, status = 200) =>
        route.fulfill({
          status,
          contentType: 'application/json',
          headers: { 'X-Request-ID': 'req-e2e-001' },
          body: payload === null ? 'null' : JSON.stringify(payload),
        });

      // Overview & Capabilities
      if (pathname === '/api/stats/overview') {
        return fulfillJson({
          total_jobs: 1420,
          enriched_jobs: 1180,
          eligible_enriched_jobs: 1150,
          ai_eligible_jobs: 1300,
          ineligible_jobs: 120,
          pending_enrichment: 150,
        });
      }

      if (pathname === '/api/stats/skills') {
        return fulfillJson({
          processed_total: 1180,
          matched_job_total: 1038,
          match_coverage: 88,
          skills: [
            { code: 'python', name: 'Python', category: 'Programming', count: 420, prevalence: 36, dashboard_bucket: 'Programming' },
            { code: 'typescript', name: 'TypeScript', category: 'Programming', count: 310, prevalence: 26, dashboard_bucket: 'Programming' },
          ],
        });
      }

      if (pathname === '/api/capabilities') {
        return fulfillJson({
          search: {
            lexical: { available: true, reason: null },
            semantic: { available: true, reason: null },
            hybrid: { available: true, reason: null },
          },
          ai: {
            jobs: { available: true, is_ready: true },
            companies: {
              available: true,
              is_ready: true,
              web_search: { available: true, reason: null },
            },
          },
          orchestration: {
            enabled: true,
            available: true,
            running: true,
            status: 'healthy',
            api_url: 'http://prefect-server:4200/api',
            ui_url: 'http://127.0.0.1:4200',
          },
          proxy_policy: state.proxyPolicy,
        });
      }

      // Jobs workspace
      if (pathname === '/api/jobs/search/facets' && method === 'POST') {
        return fulfillJson({
          sources: [
            { id: 'jobsdb', label: 'JobsDB', count: 650, is_selectable: true, order: 0 },
            { id: 'jobstreet_sg', label: 'JobStreet SG', count: 380, is_selectable: true, order: 1 },
            { id: 'ctgoodjobs', label: 'CTgoodjobs', count: 190, is_selectable: true, order: 2 },
            { id: 'offertoday', label: 'OfferToday', count: 90, is_selectable: true, order: 3 },
            { id: 'linkedin', label: 'LinkedIn', count: 80, is_selectable: true, order: 4 },
          ],
          countries: [
            { id: 'HK', label: 'Hong Kong', count: 960, is_selectable: true, order: 0 },
            { id: 'SG', label: 'Singapore', count: 460, is_selectable: true, order: 1 },
          ],
          employer_kinds: [
            { id: 'direct', label: 'Direct Employers', count: 1120, is_selectable: true, order: 0 },
            { id: 'agency', label: 'Recruitment Agencies', count: 300, is_selectable: true, order: 1 },
          ],
        });
      }

      if (pathname === '/api/jobs/search/export' && method === 'POST') {
        state.recorded.jobExportPayloads.push(body);
        const csvLines = [
          'id,title,company_name,country_code',
          ...state.jobs.map((j) => `${j.id},"${j.title}","${j.company_name}",${j.country_code}`),
        ].join('\n');
        return route.fulfill({
          status: 200,
          contentType: 'text/csv; charset=utf-8',
          headers: {
            'Content-Disposition': 'attachment; filename="jobs-export.csv"',
            'X-Request-ID': 'req-e2e-export',
          },
          body: csvLines,
        });
      }

      if (pathname === '/api/jobs/search' && method === 'POST') {
        state.recorded.jobSearchPayloads.push(body);
        const primaryLayer = body.scope?.layers?.[0] || {};
        const structured = primaryLayer.structured_filters || {};
        const q = String(primaryLayer.text_expression || body.q || '').trim().toLowerCase();
        const countryFilter = structured.country_code
          ? String(structured.country_code).toUpperCase()
          : null;
        const directOnly = Boolean(
          structured.direct_employers_only || structured.employer_kind === 'direct',
        );
        const industryFilter = structured.company_industry_code
          ? String(structured.company_industry_code).trim().toLowerCase()
          : null;
        const skillFilters = Array.isArray(structured.skill_ids)
          ? structured.skill_ids.map((s) => String(s).toLowerCase())
          : [];

        const filtered = state.jobs.filter((job) => {
          if (q && !`${job.title} ${job.company_name} ${job.description}`.toLowerCase().includes(q)) {
            return false;
          }
          if (countryFilter && job.country_code !== countryFilter) {
            return false;
          }
          if (directOnly && job.employer_kind !== 'direct') {
            return false;
          }
          if (industryFilter) {
            const jobIndustry = String(job.company_industry_code || '').toLowerCase();
            if (jobIndustry !== industryFilter && !jobIndustry.startsWith(industryFilter.split('_')[0] + '_')) {
              return false;
            }
          }
          if (skillFilters.length > 0) {
            const jobSkills = (job.skills || []).map((s) => String(s).toLowerCase());
            if (!skillFilters.every((s) => jobSkills.includes(s))) {
              return false;
            }
          }
          return true;
        });

        return fulfillJson({
          jobs: filtered,
          total: filtered.length,
          page: 1,
          page_size: 25,
          total_pages: 1,
          result_kind: 'exhaustive',
          export_max_rows: 10000,
          facets: {
            sources: [
              { id: 'jobsdb', label: 'JobsDB', count: 12, is_selectable: true, order: 1 },
              { id: 'jobstreet_sg', label: 'JobStreet SG', count: 9, is_selectable: true, order: 2 },
              { id: 'linkedin', label: 'LinkedIn', count: 5, is_selectable: true, order: 3 },
            ],
            countries: [
              { id: 'HK', label: 'HK', count: 1, is_selectable: true, order: 1 },
              { id: 'SG', label: 'SG', count: 1, is_selectable: true, order: 2 },
            ],
            employer_kinds: [
              { id: 'direct', label: 'Direct Employers', count: 2, is_selectable: true, order: 1 },
            ],
          },
        });
      }

      if (pathname === '/api/jobs/filters') {
        return fulfillJson({
          locations: ['Central, Hong Kong', 'Marina Bay, Singapore'],
          regions: ['HK', 'SG'],
          location_hierarchy: [],
          employment_types: [
            { code: 'full_time', label: 'Full-time', order: 1 },
            { code: 'contract', label: 'Contract', order: 2 },
          ],
          source_classifications: [],
          industries: [],
        });
      }

      if (pathname === '/api/job-intelligence/skills/tree') {
        return fulfillJson({
          taxonomy: 'skill',
          nodes: [
            { code: 'python', parent_code: null, level: 'skill', is_assignable: true, order: 0, labels: { en: 'Python' } },
            { code: 'typescript', parent_code: null, level: 'skill', is_assignable: true, order: 1, labels: { en: 'TypeScript' } },
          ],
        });
      }

      if (pathname === '/api/jobs/manual' && method === 'POST') {
        state.recorded.manualJobPayloads.push({
          body,
          idempotencyKey: request.headers()['idempotency-key'] || null,
        });
        const created = {
          id: '99999999-9999-4999-8999-999999999999',
          job_id: 'manual:e2e-1',
          title: body.title || 'Manual Role',
          company_id: 'cccc3333-3333-4333-8333-333333333333',
          company_name: body.company?.name || 'Manual Employer',
          location: body.location || 'Hong Kong',
          country_code: 'HK',
          source_site: 'manual',
          origin: 'manual_entry',
          employer_kind: 'direct',
          manual_editable: true,
          description: body.description || '',
          salary_currency: body.salary_currency || 'HKD',
          salary_min: body.salary_min ?? null,
          salary_max: body.salary_max ?? null,
          effective_salary_currency: body.salary_currency || 'HKD',
          currency_inferred: false,
          alternate_sources: [],
          skills: [],
          employment_types: [],
          posted_date: '2026-11-29T00:00:00Z',
          created_at: '2026-11-29T00:00:00Z',
          updated_at: '2026-11-29T00:00:00Z',
        };
        state.jobs.unshift(created);
        return fulfillJson(created, 201);
      }

      const manualPatchMatch = pathname.match(/^\/api\/jobs\/manual\/([^/]+)$/);
      if (manualPatchMatch && method === 'PATCH') {
        const jobId = decodeURIComponent(manualPatchMatch[1]);
        state.recorded.manualJobPatches.push({
          jobId,
          body,
          idempotencyKey: request.headers()['idempotency-key'] || null,
        });
        const target = state.jobs.find((j) => j.id === jobId);
        if (!target) return fulfillJson({ detail: 'Not found' }, 404);
        if (body.title) target.title = body.title;
        if (body.location !== undefined) target.location = body.location;
        if (body.description !== undefined) target.description = body.description;
        if (body.salary_min !== undefined) target.salary_min = body.salary_min;
        if (body.salary_max !== undefined) target.salary_max = body.salary_max;
        target.updated_at = '2026-11-29T09:00:00Z';
        return fulfillJson(target);
      }

      if (pathname === '/api/ai/enrich' && method === 'POST') {
        state.recorded.jobEnrichPayloads.push(body);
        return fulfillJson({
          run_id: 'run-single-job-1',
          task_id: 'task-single-1',
          status: 'queued',
          total_items: 1,
        });
      }

      const similarMatch = pathname.match(/^\/api\/jobs\/([^/]+)\/similar$/);
      if (similarMatch) {
        const sourceId = decodeURIComponent(similarMatch[1]);
        return fulfillJson({
          recommendations: similarRecommendations[sourceId] ?? [],
          result_source: 'similarity',
          source_job_id: sourceId,
        });
      }

      const jobDetailMatch = pathname.match(/^\/api\/jobs\/([^/]+)$/);
      if (jobDetailMatch && method === 'GET') {
        const found = state.jobs.find((item) => item.id === decodeURIComponent(jobDetailMatch[1]));
        return found ? fulfillJson(found) : fulfillJson({ detail: 'Not found' }, 404);
      }

      // Companies workspace
      if (pathname === '/api/companies/industries') {
        return fulfillJson({ industries: state.industries });
      }

      if (pathname === '/api/companies/enrichment-runs/current' && method === 'GET') {
        return fulfillJson(state.getCompanyEnrichmentRun());
      }

      if (pathname === '/api/companies/enrichment-runs' && method === 'POST') {
        state.recorded.companyEnrichStarts.push(body);
        const createdRun = options.companyEnrichmentRunFactory
          ? options.companyEnrichmentRunFactory(body)
          : {
              id: 'comp-run-1',
              status: 'completed_with_failures',
              mode: body.mode || 'generate_missing',
              execution_mode: body.execution_mode || 'interactive',
              requested_limit: body.requested_limit ?? 10,
              total_items: 3,
              completed_items: 2,
              failed_items: 1,
              web_search_enabled: Boolean(body.web_search_enabled),
              error_message: '1 company failed rate limit check',
            };
        state.setCompanyEnrichmentRun(createdRun);
        return fulfillJson(createdRun, 201);
      }

      const compRunItemsMatch = pathname.match(/^\/api\/companies\/enrichment-runs\/([^/]+)\/items$/);
      if (compRunItemsMatch && method === 'GET') {
        const runId = decodeURIComponent(compRunItemsMatch[1]);
        return fulfillJson({
          items: companyRunItemsByRunId[runId] ?? [
            {
              id: 'comp-item-1',
              run_id: runId,
              company_id: '22222222-2222-4222-8222-222222222222',
              position: 1,
              status: 'failed',
              error_message: 'Temporary provider timeout',
            },
          ],
        });
      }

      const compRetryMatch = pathname.match(/^\/api\/companies\/enrichment-runs\/([^/]+)\/retry-failed$/);
      if (compRetryMatch && method === 'POST') {
        const runId = decodeURIComponent(compRetryMatch[1]);
        state.recorded.companyEnrichRetries.push(runId);
        const retriedRun = {
          ...(state.getCompanyEnrichmentRun() || {}),
          id: runId,
          status: 'completed',
          total_items: 3,
          completed_items: 3,
          failed_items: 0,
          error_message: null,
        };
        state.setCompanyEnrichmentRun(retriedRun);
        return fulfillJson(retriedRun);
      }

      const compEnrichSingleMatch = pathname.match(/^\/api\/companies\/([^/]+)\/enrich-description$/);
      if (compEnrichSingleMatch && method === 'POST') {
        const companyId = decodeURIComponent(compEnrichSingleMatch[1]);
        state.recorded.companyEnrichSingles.push({
          companyId,
          force: url.searchParams.get('force') === 'true',
        });
        const target = state.companies.find((c) => c.id === companyId);
        const desc = 'Cloud-native engineering employer operating across HK and SG.';
        const updatedAt = '2026-11-29T10:00:00Z';
        if (target) {
          target.ai_description = desc;
          target.ai_description_updated_at = updatedAt;
        }
        return fulfillJson({
          company_id: companyId,
          ai_description: desc,
          ai_description_updated_at: updatedAt,
        });
      }

      if (pathname === '/api/companies' && method === 'GET') {
        const q = (url.searchParams.get('q') || '').trim().toLowerCase();
        const filtered = state.companies.filter(
          (c) => !q || `${c.name} ${c.canonical_employer_name}`.toLowerCase().includes(q),
        );
        return fulfillJson({
          items: filtered,
          total: filtered.length,
          page: 1,
          page_size: 25,
          total_pages: filtered.length === 0 ? 0 : 1,
        });
      }

      const companyPatchMatch = pathname.match(/^\/api\/companies\/([^/]+)\/classification$/);
      if (companyPatchMatch && method === 'PATCH') {
        const companyId = decodeURIComponent(companyPatchMatch[1]);
        state.recorded.companyClassificationPatches.push({ companyId, body });
        for (const comp of state.companies) {
          if (comp.id === companyId || comp.canonical_employer_id === 'ce-acme-cloud') {
            if (body.employer_kind) {
              comp.employer_kind = body.employer_kind;
              comp.employer_kind_override_by_operator = true;
            }
            if (body.primary_industry_code) {
              comp.primary_industry_code = body.primary_industry_code;
              comp.primary_industry_label = 'Digital Payments & Wallets';
              comp.industry_override_by_operator = true;
            }
          }
        }
        const updated = state.companies.find((c) => c.id === companyId) || state.companies[0];
        return fulfillJson(updated);
      }

      const companyDetailMatch = pathname.match(/^\/api\/companies\/([^/]+)$/);
      if (companyDetailMatch && method === 'GET') {
        const found = state.companies.find((c) => c.id === decodeURIComponent(companyDetailMatch[1]));
        return found ? fulfillJson(found) : fulfillJson({ detail: 'Not found' }, 404);
      }

      // Collection workspace: Task Control Board & Automations CRUD
      if (pathname === '/api/task-control-board') {
        const sourceSite = url.searchParams.get('source_site') || 'jobsdb';
        return fulfillJson(state.makeBoard(sourceSite));
      }

      if (pathname === '/api/automations/reviews' && method === 'POST') {
        state.recorded.automationReviews.push(body);
        const cfg = body.configuration;
        return fulfillJson({
          input_fingerprint: `rev-fp-${state.recorded.automationReviews.length}`,
          automation_id: body.automation_id ?? null,
          before: null,
          authored_scope: cfg.scope,
          resolved_scope: {
            source_site: cfg.scope.source_site,
            authored_scope: cfg.scope,
            classification_expansion_hash: 'eh-rev',
            query_target_count: 5,
            query_targets: [],
            selected_classifications: [],
          },
          schedule_summary: {
            cron_expression: cfg.cron_expression,
            timezone: cfg.timezone,
            human_summary: `Cron ${cfg.cron_expression}`,
            next_run_at: '2026-11-30T04:00:00+08:00',
          },
          readiness: {
            status: 'ready',
            checked_at: '2026-11-29T08:00:00Z',
            blocking_errors: [],
            warnings: [],
          },
          listing_workload: cfg.listing_settings
            ? {
                query_target_count: 5,
                page_depth: cfg.listing_settings.page_depth,
                estimated_max_pages: 5 * cfg.listing_settings.page_depth,
                run_page_cap: cfg.listing_settings.run_page_cap,
                system_run_page_cap: 1000,
              }
            : null,
        });
      }

      if (pathname === '/api/automations' && method === 'POST') {
        state.recorded.automationCreates.push(body);
        const cfg = body.configuration;
        const newRow = {
          automation_id: `auto-${state.automations.length + 1}`,
          name: cfg.name,
          description: cfg.description ?? null,
          source_site: cfg.scope.source_site,
          crawl_phase: cfg.listing_settings ? 'listing' : 'detail',
          crawl_mode: cfg.listing_settings?.crawl_mode ?? cfg.detail_settings?.crawl_mode ?? 'headless',
          lifecycle_state: body.initial_state === 'active' ? 'active' : 'paused',
          authored_scope: cfg.scope,
          resolved_scope_summary: { selected_classification_count: 2, query_target_count: 5 },
          listing_settings: cfg.listing_settings ?? null,
          detail_settings: cfg.detail_settings ?? null,
          schedule: {
            cron_expression: cfg.cron_expression,
            human_summary: `Cron ${cfg.cron_expression}`,
            timezone: cfg.timezone,
            next_run_at: '2026-11-30T04:00:00+08:00',
          },
          created_at: '2026-11-29T08:00:00Z',
          updated_at: '2026-11-29T08:00:00Z',
        };
        state.automations.push(newRow);
        return fulfillJson(state.toAutomationProjection(newRow), 201);
      }

      const automationLifecycleMatch = pathname.match(/^\/api\/automations\/([^/]+)\/(pause|resume|archive|restore)$/);
      if (automationLifecycleMatch && method === 'POST') {
        const automationId = decodeURIComponent(automationLifecycleMatch[1]);
        const action = automationLifecycleMatch[2];
        state.recorded.automationLifecycle.push({ automationId, action });
        const target = state.automations.find((a) => a.automation_id === automationId);
        if (!target) return fulfillJson({ detail: 'Not found' }, 404);
        if (action === 'pause') target.lifecycle_state = 'paused';
        else if (action === 'resume') target.lifecycle_state = 'active';
        else if (action === 'archive') target.lifecycle_state = 'archived';
        else if (action === 'restore') target.lifecycle_state = body.activate ? 'active' : 'paused';
        target.updated_at = '2026-11-29T08:10:00Z';
        return fulfillJson(state.toAutomationProjection(target));
      }

      const automationDeleteReviewMatch = pathname.match(/^\/api\/automations\/([^/]+)\/delete-reviews$/);
      if (automationDeleteReviewMatch && method === 'POST') {
        const automationId = decodeURIComponent(automationDeleteReviewMatch[1]);
        return fulfillJson({
          review_token: `del-token-${automationId}`,
          expires_at: new Date(Date.now() + 600_000).toISOString(),
          impact: {
            automation_id: automationId,
            schedule_execution_count: 2,
            crawl_job_count: 3,
            removed_records: ['automation'],
            preserved_records: ['crawl_jobs', 'jobs'],
          },
        });
      }

      const automationItemMatch = pathname.match(/^\/api\/automations\/([^/]+)$/);
      if (automationItemMatch) {
        const automationId = decodeURIComponent(automationItemMatch[1]);
        const idx = state.automations.findIndex((a) => a.automation_id === automationId);
        const target = idx >= 0 ? state.automations[idx] : null;
        if (!target) return fulfillJson({ detail: 'Not found' }, 404);

        if (method === 'GET') {
          return fulfillJson(state.toAutomationProjection(target));
        }
        if (method === 'PUT') {
          state.recorded.automationUpdates.push({ automationId, body });
          const cfg = body.configuration;
          target.name = cfg.name;
          target.description = cfg.description ?? null;
          target.authored_scope = cfg.scope;
          target.listing_settings = cfg.listing_settings ?? null;
          target.detail_settings = cfg.detail_settings ?? null;
          target.schedule.cron_expression = cfg.cron_expression;
          target.schedule.timezone = cfg.timezone;
          target.schedule.human_summary = `Cron ${cfg.cron_expression}`;
          target.updated_at = '2026-11-29T08:05:00Z';
          return fulfillJson(state.toAutomationProjection(target));
        }
        if (method === 'DELETE') {
          state.recorded.automationDeletes.push({ automationId, body });
          state.automations.splice(idx, 1);
          return fulfillJson({
            automation_id: automationId,
            schedule_execution_count: 2,
            crawl_job_count: 3,
            removed_records: ['automation'],
            preserved_records: ['crawl_jobs', 'jobs'],
          });
        }
      }

      // Single-source Dispatch Plans (Run Once)
      if (pathname === '/api/dispatch-plans' && method === 'POST') {
        state.recorded.dispatchPlanPrepares.push(body);
        const sourceSite = body.scope?.source_site || 'jobsdb';
        const crawlPhase = body.listing_settings ? 'listing' : 'detail';
        return fulfillJson({
          confirmation_token: 'confirm-one-off-1',
          plan: {
            plan_id: 'plan-one-off-1',
            state: 'prepared',
            plan_fingerprint: 'fp-one-off-1',
            confirmation_required: true,
            prepared_by: 'operator',
            prepared_at: '2026-11-29T08:00:00Z',
            expires_at: new Date(Date.now() + 900_000).toISOString(),
            detail_target_count: crawlPhase === 'detail' ? 20 : 0,
            readiness: { status: 'ready', blocking_errors: [], warnings: [] },
            content: {
              crawl_phase: crawlPhase,
              resolved_scope: {
                source_site: sourceSite,
                query_target_count: 4,
              },
            },
          },
        }, 201);
      }

      const dispatchPlanMatch = pathname.match(/^\/api\/dispatch-plans\/([^/]+)\/dispatch$/);
      if (dispatchPlanMatch && method === 'POST') {
        const planId = decodeURIComponent(dispatchPlanMatch[1]);
        state.recorded.dispatchPlanDispatches.push({ planId, body });
        const newRunId = 'run-one-off-1';
        const newTask = {
          crawl_job_id: newRunId,
          source_site: 'jobsdb',
          crawl_phase: 'listing',
          crawl_mode: 'headless',
          status: 'queued',
          persisted_status: 'queued',
          updated_at: '2026-11-29T08:01:00Z',
          queued_at: '2026-11-29T08:01:00Z',
          dispatch_plan_id: planId,
          dispatch_plan_fingerprint: body.expected_plan_fingerprint,
          prefect_flow_run_id: 'pf-one-off-1',
          prefect_ui_url: 'http://127.0.0.1:4200/runs/flow-run/pf-one-off-1',
          authority: makeAuthority('jobsdb', planId),
          actions: [{ action: 'cancel', enabled: true }],
        };
        state.crawlTasks.unshift(newTask);
        return fulfillJson({
          plan: {
            plan_id: planId,
            state: 'consumed',
            plan_fingerprint: body.expected_plan_fingerprint,
            confirmation_required: true,
            prepared_by: 'operator',
            prepared_at: '2026-11-29T08:00:00Z',
            expires_at: new Date(Date.now() + 900_000).toISOString(),
            detail_target_count: 0,
            readiness: { status: 'ready' },
            content: { crawl_phase: 'listing', resolved_scope: { source_site: 'jobsdb', query_target_count: 4 } },
          },
          run: newTask,
        }, 202);
      }

      if (pathname.startsWith('/api/source-classifications/')) {
        const source = decodeURIComponent(pathname.replace('/api/source-classifications/', ''));
        return fulfillJson({
          source_site: source,
          classifications: [
            { id: `${source}:it`, label: 'Information Technology', native_id: 'it', active: true },
            { id: `${source}:finance`, label: 'Banking & Finance', native_id: 'finance', active: true },
          ],
        });
      }

      if (pathname === '/api/crawl-jobs/tasks' && method === 'GET') {
        const statusFilter = url.searchParams.get('status');
        const filtered = statusFilter && statusFilter !== 'all'
          ? state.crawlTasks.filter((t) => {
              if (statusFilter === 'manual_action_required') {
                return t.status === 'manual_action_required' || state.alertsEnabled;
              }
              return t.status === statusFilter;
            })
          : state.crawlTasks;

        const items =
          statusFilter === 'manual_action_required' && state.alertsEnabled && filtered.length === 0
            ? [
                {
                  crawl_job_id: 'run-manual-1',
                  source_site: 'jobsdb',
                  crawl_phase: 'listing',
                  status: 'manual_action_required',
                  persisted_status: 'manual_action_required',
                  updated_at: '2026-11-29T07:20:00Z',
                  authority: makeAuthority('jobsdb', 'dp-jobsdb-manual'),
                },
              ]
            : filtered;

        return fulfillJson({
          items,
          total: items.length,
          page: 1,
          page_size: 20,
          refreshed_at: '2026-11-29T07:30:00Z',
        });
      }

      const taskDetailMatch = pathname.match(/^\/api\/crawl-jobs\/tasks\/([^/]+)$/);
      if (taskDetailMatch && method === 'GET') {
        const runId = decodeURIComponent(taskDetailMatch[1]);
        const task = state.crawlTasks.find((t) => t.crawl_job_id === runId);
        if (!task) return fulfillJson({ detail: 'Not found' }, 404);
        return fulfillJson({
          run: task,
          persisted_status: task.persisted_status,
          queued_at: task.queued_at ?? '2026-11-29T07:00:00Z',
          updated_at: task.updated_at ?? '2026-11-29T07:10:00Z',
          prefect_flow_run_id: task.prefect_flow_run_id ?? null,
          prefect_ui_url: task.prefect_ui_url ?? null,
          manual_action_guidance: task.manual_action_guidance ?? null,
          actions: task.actions ?? [],
        });
      }

      const resumeCrawlMatch = pathname.match(/^\/api\/crawl-jobs\/([^/]+)\/resume$/);
      if (resumeCrawlMatch && method === 'POST') {
        const crawlJobId = decodeURIComponent(resumeCrawlMatch[1]);
        state.recorded.crawlResumes.push({ crawlJobId, body });
        const task = state.crawlTasks.find((t) => t.crawl_job_id === crawlJobId);
        if (task) {
          task.status = 'running';
          task.persisted_status = 'running';
          task.updated_at = '2026-11-29T08:15:00Z';
          task.actions = [{ action: 'cancel', enabled: true }];
        }
        return fulfillJson({
          id: crawlJobId,
          source_site: task?.source_site ?? 'jobsdb',
          trigger_type: 'manual',
          schedule_id: null,
          status: 'running',
          request_payload: {},
          requested_by: 'operator',
          queued_at: task?.queued_at ?? '2026-11-29T07:15:00Z',
          started_at: '2026-11-29T08:15:00Z',
          completed_at: null,
          error_message: null,
          metrics: {},
          created_at: '2026-11-29T07:15:00Z',
          updated_at: '2026-11-29T08:15:00Z',
        });
      }

      if (/^\/api\/crawl-jobs\/[^/]+\/events$/.test(pathname)) {
        return fulfillJson({ events: [], total: 0 });
      }

      // Keywords
      if (pathname === '/api/offertoday-keyword-packs' && method === 'GET') {
        const enabledCount = state.offerTodayKeywords.filter((item) => item.enabled).length;
        return fulfillJson({
          items: state.offerTodayKeywords,
          enabled_counts: { 'offertoday:it': enabledCount },
          catalog_fingerprint: CATALOG_FINGERPRINT,
          catalog_updated_at: '2026-11-29T08:00:00Z',
        });
      }

      if (pathname === '/api/offertoday-keyword-packs/entries' && method === 'POST') {
        state.recorded.keywordPosts.push(body);
        const entry = {
          id: `ot-kw-${state.offerTodayKeywords.length + 1}`,
          classification_id: body.classification_id || 'offertoday:it',
          classification_label: 'Information Technology',
          keyword: body.keyword,
          normalized_keyword: String(body.keyword || '').toLowerCase(),
          enabled: body.enabled ?? true,
          notes: body.notes ?? '',
          last_new_job_ids: 0,
          last_duplicate_rate: null,
          last_run_at: null,
          updated_at: '2026-11-29T08:00:00Z',
        };
        state.offerTodayKeywords.push(entry);
        const enabledCount = state.offerTodayKeywords.filter((item) => item.enabled).length;
        return fulfillJson({
          action: 'add',
          entry,
          mutation_hash: MUTATION_HASH,
          enabled_counts: { 'offertoday:it': enabledCount },
          catalog_fingerprint: CATALOG_FINGERPRINT,
        }, 201);
      }

      const otPatchMatch = pathname.match(/^\/api\/offertoday-keyword-packs\/entries\/([^/]+)$/);
      if (otPatchMatch && method === 'PATCH') {
        const entryId = decodeURIComponent(otPatchMatch[1]);
        state.recorded.keywordPatches.push({ entryId, body });
        const target = state.offerTodayKeywords.find((k) => k.id === entryId);
        if (target) {
          if (typeof body.enabled === 'boolean') target.enabled = body.enabled;
          if (typeof body.keyword === 'string') target.keyword = body.keyword;
          if (typeof body.notes === 'string') target.notes = body.notes;
        }
        const enabledCount = state.offerTodayKeywords.filter((item) => item.enabled).length;
        return fulfillJson({
          action: 'update',
          entry: target ?? null,
          mutation_hash: MUTATION_HASH,
          enabled_counts: { 'offertoday:it': enabledCount },
          catalog_fingerprint: CATALOG_FINGERPRINT,
        });
      }

      if (pathname === '/api/offertoday-keyword-packs/csv/preview' && method === 'POST') {
        state.recorded.keywordCsvPreviews.push(body);
        return fulfillJson({
          valid: true,
          csv_hash: 'c'.repeat(64),
          confirmation_token: 'csv-confirm-token-1',
          expires_at: new Date(Date.now() + 900_000).toISOString(),
          errors: [],
          warnings: [],
          diff: [
            {
              row: 2,
              action: 'add',
              classification_id: 'offertoday:it',
              keyword: 'devops engineer',
              enabled: true,
              notes: 'CSV imported role',
            },
          ],
          resulting_enabled_counts: { 'offertoday:it': state.offerTodayKeywords.filter((i) => i.enabled).length + 1 },
          workload_impact: { added: 1, updated: 0, disabled: 0 },
        });
      }

      if (pathname === '/api/offertoday-keyword-packs/csv/confirm' && method === 'POST') {
        state.recorded.keywordCsvConfirms.push(body);
        state.offerTodayKeywords.push({
          id: `ot-kw-${state.offerTodayKeywords.length + 1}`,
          classification_id: 'offertoday:it',
          classification_label: 'Information Technology',
          keyword: 'devops engineer',
          normalized_keyword: 'devops engineer',
          enabled: true,
          notes: 'CSV imported role',
          last_new_job_ids: 0,
          last_duplicate_rate: null,
          last_run_at: null,
          updated_at: '2026-11-29T08:30:00Z',
        });
        const enabledCount = state.offerTodayKeywords.filter((i) => i.enabled).length;
        return fulfillJson({
          added: 1,
          updated: 0,
          disabled: 0,
          csv_hash: body.csv_hash || 'c'.repeat(64),
          resulting_enabled_counts: { 'offertoday:it': enabledCount },
        });
      }

      if (pathname === '/api/linkedin-keyword-packs' && method === 'GET') {
        const enabledCount = state.linkedInKeywords.filter((item) => item.enabled).length;
        return fulfillJson({
          items: state.linkedInKeywords,
          enabled_counts: { 'linkedin:it': enabledCount },
          catalog_fingerprint: CATALOG_FINGERPRINT,
          catalog_updated_at: '2026-11-29T08:00:00Z',
        });
      }

      // Scraper Pacing & Worker Budget
      if (pathname === '/api/dispatch-plans/multi-source/backlog-summary' && method === 'GET') {
        return fulfillJson({
          ...state.getBrowserBudget(),
          sources: [],
        });
      }

      if (pathname === '/api/settings/scraper-pacing' && method === 'GET') {
        return fulfillJson({
          active_detail_task_count: 0,
          ...state.getBrowserBudget(),
          items: state.pacingItems,
        });
      }

      if (pathname === '/api/settings/scraper-pacing/browser-budget' && method === 'PUT') {
        state.recorded.browserBudgetPuts.push(body);
        state.setBrowserBudget({ global_browser_worker_budget: body.global_browser_worker_budget });
        return fulfillJson(state.getBrowserBudget());
      }

      if (pathname === '/api/settings/scraper-pacing/polite-preset' && method === 'POST') {
        state.recorded.politePresetPosts.push({ scope: 'all' });
        state.pacingItems.forEach((item) => {
          const preset = politePresetsBySource[item.source_site];
          if (preset) Object.assign(item, preset, { listing_concurrency: 1, detail_concurrency: 1, lightweight_page_mode: false });
        });
        return fulfillJson({
          active_detail_task_count: 0,
          ...state.getBrowserBudget(),
          items: state.pacingItems,
        });
      }

      if (pathname === '/api/settings/scraper-pacing/balanced-preset' && method === 'POST') {
        state.recorded.balancedPresetPosts.push({ scope: 'all' });
        state.pacingItems.forEach((item) => {
          const preset = balancedPresetsBySource[item.source_site];
          if (preset) Object.assign(item, preset);
        });
        return fulfillJson({
          active_detail_task_count: 0,
          ...state.getBrowserBudget(),
          items: state.pacingItems,
        });
      }

      const politeSourceMatch = pathname.match(/^\/api\/settings\/scraper-pacing\/([^/]+)\/polite-preset$/);
      if (politeSourceMatch && method === 'POST') {
        const sourceSite = decodeURIComponent(politeSourceMatch[1]);
        state.recorded.politePresetPosts.push({ scope: sourceSite });
        const target = state.pacingItems.find((item) => item.source_site === sourceSite);
        const preset = politePresetsBySource[sourceSite];
        if (target && preset) Object.assign(target, preset);
        return fulfillJson(target ?? makeFullPacingEntry(sourceSite, preset || {}));
      }

      if (pathname === '/api/settings/proxy-policy' && method === 'GET') {
        return fulfillJson(state.proxyPolicy);
      }

      // AI & Leads workspace
      if (pathname === '/api/ai/automation' && method === 'GET') {
        return fulfillJson(disabledJobAutomation());
      }

      if (pathname === '/api/ai/overview') {
        const activeCount = state.aiRuns.filter((r) => ['pending', 'running', 'stopping'].includes(r.status)).length;
        return fulfillJson({
          total_jobs: 1420,
          enriched_jobs: 1180,
          pending_jobs: 150,
          running_runs: activeCount,
          active_runs: activeCount,
          failed_jobs: state.alertsEnabled ? 3 : 0,
          failed_items: state.alertsEnabled ? 3 : 0,
        });
      }

      if (pathname === '/api/ai/pending/filter-options') {
        return fulfillJson({
          sources: [
            {
              source_site: 'jobsdb',
              classifications: [
                { id: 'cls-it', source_site: 'jobsdb', name: 'Information Technology', subclassification_options: [] },
              ],
            },
          ],
        });
      }

      if (pathname === '/api/ai/pending/preview' && method === 'POST') {
        return fulfillJson({
          matching_pending_count: 150,
          selected_item_count: 50,
          effective_item_count: 50,
          excluded_item_count: 0,
          excluded_items: [],
        });
      }

      if (pathname === '/api/ai/runs' && method === 'GET') {
        return fulfillJson({ runs: state.aiRuns });
      }

      if (pathname === '/api/ai/runs' && method === 'POST') {
        state.recorded.aiRunPosts.push(body);
        const newRun = {
          id: 'run-new-batch-e2e',
          status: 'completed',
          total_items: body.limit ?? 50,
          pending_items: 0,
          completed_items: body.limit ?? 50,
          failed_items: 0,
          excluded_items: 0,
          execution_mode: body.execution_mode ?? 'batch',
          provider_batch_id: 'msgbatch_e2e_999',
          prefect_flow_run_id: 'pf-flow-e2e',
          prefect_ui_url: 'http://127.0.0.1:4200/runs/flow-run/pf-flow-e2e',
        };
        state.aiRuns.unshift(newRun);
        return fulfillJson(newRun, 201);
      }

      const aiStopMatch = pathname.match(/^\/api\/ai\/runs\/([^/]+)\/stop$/);
      if (aiStopMatch && method === 'POST') {
        const runId = decodeURIComponent(aiStopMatch[1]);
        state.recorded.aiRunStops.push(runId);
        const target = state.aiRuns.find((r) => r.id === runId);
        if (target) {
          target.status = 'stopped';
          target.pending_items = 0;
        }
        return fulfillJson(target ?? { id: runId, status: 'stopped' });
      }

      const aiRetryMatch = pathname.match(/^\/api\/ai\/runs\/([^/]+)\/retry-failed$/);
      if (aiRetryMatch && method === 'POST') {
        const runId = decodeURIComponent(aiRetryMatch[1]);
        state.recorded.aiRunRetries.push(runId);
        const target = state.aiRuns.find((r) => r.id === runId);
        if (target) {
          target.status = 'completed';
          target.completed_items = target.total_items;
          target.failed_items = 0;
        }
        return fulfillJson(target ?? { id: runId, status: 'completed' });
      }

      const aiItemsMatch = pathname.match(/^\/api\/ai\/runs\/([^/]+)\/items$/);
      if (aiItemsMatch) {
        const runId = decodeURIComponent(aiItemsMatch[1]);
        const items = aiRunItemsByRunId[runId] ?? [];
        return fulfillJson({ items, total: items.length, page: 1, page_size: 20 });
      }

      // Social Capture & Lead Inbox
      if (pathname === '/api/leads/browser-session' && method === 'GET') {
        return fulfillJson(state.getSocialBrowserStatus());
      }

      if (pathname === '/api/leads/capture-config' && method === 'GET') {
        return fulfillJson(state.getSocialCaptureConfig());
      }

      if (pathname === '/api/leads/capture-config' && method === 'PUT') {
        const updated = {
          ...state.getSocialCaptureConfig(),
          ...body,
          updated_at: '2026-11-29T09:00:00Z',
        };
        state.recorded.socialCaptureConfigs.push(body);
        state.setSocialCaptureConfig(updated);
        return fulfillJson(updated);
      }

      if (pathname === '/api/leads/capture-runs' && method === 'GET') {
        return fulfillJson({
          items: state.socialCaptureRuns,
          runs_today: state.getSocialCaptureConfig().runs_today,
          max_runs_per_day: state.getSocialCaptureConfig().max_runs_per_day,
          remaining_runs_today: state.getSocialCaptureConfig().remaining_runs_today,
          pending_posts_count: 0,
          failed_posts_count: 0,
        });
      }

      if (pathname === '/api/leads/capture-runs' && method === 'POST') {
        state.recorded.socialCaptureTriggers += 1;
        const run = {
          id: `social-run-${state.recorded.socialCaptureTriggers}`,
          provider: state.getSocialCaptureConfig().provider,
          status: 'completed',
          cards_scanned: 12,
          skipped_promoted: 1,
          skipped_duplicate: 2,
          skipped_prefilter: 6,
          posts_ingested: 3,
          leads_created: 2,
          created_at: '2026-11-29T09:05:00Z',
          updated_at: '2026-11-29T09:05:30Z',
        };
        state.socialCaptureRuns.unshift(run);
        return fulfillJson({
          run,
          execution: 'inline',
          triggered: false,
          prefect_ui_url: null,
        });
      }

      if (pathname === '/api/leads/providers' && method === 'GET') {
        return fulfillJson({
          configured_providers: ['linkedin_cdp', 'serper'],
          providers: {
            linkedin_cdp: { configured: true },
            serper: { configured: true },
            brave: { configured: false },
            apify: { configured: false },
          },
          linkedin_live_browser: { available: state.getSocialBrowserStatus().ready_for_capture },
        });
      }

      if (pathname === '/api/leads/ingest-posts' && method === 'POST') {
        state.recorded.leadIngests.push(body);
        const newLead = {
          id: `lead-ingested-${state.leads.length + 1}`,
          post_id: `post-ingested-${state.leads.length + 1}`,
          activity_urn: 'urn:li:activity:999888',
          provider: 'manual',
          role_index: 0,
          status: 'pending_review',
          confidence: 0.95,
          title: 'Principal ML Systems Engineer',
          company_name: 'Harbour AI',
          matched_company_id: null,
          matched_canonical_employer_id: null,
          matched_employer_kind: 'direct',
          matched_employer_name: 'Harbour AI',
          location: 'Hong Kong',
          country_code: 'HK',
          description: body.posts?.[0]?.raw_text || 'Imported hiring post',
          hiring_contact_evidence: {
            author_name: body.posts?.[0]?.author_name || 'Grace Wong',
            author_headline: body.posts?.[0]?.author_headline || null,
            post_url: body.posts?.[0]?.post_url || 'manual://pasted-hiring-post',
          },
          operator_edited_fields: [],
          promoted_job_id: null,
          auto_promoted: false,
          published_at: '2026-11-29T09:10:00Z',
          created_at: '2026-11-29T09:10:00Z',
          updated_at: '2026-11-29T09:10:00Z',
          reviewed_at: null,
        };
        state.leads.unshift(newLead);
        return fulfillJson({
          ingested_count: 1,
          leads_created: 1,
          skipped: [],
        }, 201);
      }

      if (pathname === '/api/leads/triage' && method === 'POST') {
        state.recorded.leadTriages.push(body);
        return fulfillJson({
          status: 'completed',
          triggered: false,
          provider: body.provider || 'serper',
          leads_created: 1,
          auto_promoted_count: 0,
          prefect_ui_url: null,
        });
      }

      if (pathname === '/api/leads' && method === 'GET') {
        const requestedStatus = url.searchParams.get('status') || 'pending_review';
        const activeLeads = state.alertsEnabled || options.enableLeads ? state.leads : [];
        const pendingItems = activeLeads.filter((l) => l.status === 'pending_review');
        const promotedItems = activeLeads.filter((l) => l.status === 'promoted');
        const dismissedItems = activeLeads.filter((l) => l.status === 'dismissed');
        const activeItems = activeLeads.filter((l) => l.status === requestedStatus);
        return fulfillJson({
          items: activeItems,
          total: activeItems.length,
          page: 1,
          page_size: 20,
          counts_by_status: {
            pending_review: pendingItems.length,
            promoted: promotedItems.length,
            dismissed: dismissedItems.length,
          },
          auto_promote_high_confidence_leads: state.getAutoPromote(),
        });
      }

      const promoteMatch = pathname.match(/^\/api\/leads\/([^/]+)\/promote$/);
      if (promoteMatch && method === 'POST') {
        const leadId = decodeURIComponent(promoteMatch[1]);
        state.recorded.leadPromotes.push({ leadId, body });
        const target = state.leads.find((l) => l.id === leadId);
        if (target) {
          target.status = 'promoted';
          target.promoted_job_id = '88888888-8888-4888-8888-888888888888';
        }
        const promotedJob = {
          id: '88888888-8888-4888-8888-888888888888',
          job_id: `social_post:${leadId}`,
          title: body.title || target?.title || 'Promoted Role',
          company_id: 'aaaa1111-1111-4111-8111-111111111111',
          company_name: body.company_name || target?.company_name || 'Acme Cloud',
          origin: 'social_post',
          alternate_sources: [],
          skills: [],
          employment_types: [],
          created_at: '2026-11-29T09:15:00Z',
          updated_at: '2026-11-29T09:15:00Z',
        };
        return fulfillJson({
          lead: target,
          job: promotedJob,
          operator_authored_fields: Object.keys(body || {}),
          already_promoted: false,
        });
      }

      const dismissMatch = pathname.match(/^\/api\/leads\/([^/]+)\/dismiss$/);
      if (dismissMatch && method === 'POST') {
        const leadId = decodeURIComponent(dismissMatch[1]);
        state.recorded.leadDismisses.push({ leadId, body });
        const target = state.leads.find((l) => l.id === leadId);
        if (target) {
          target.status = 'dismissed';
        }
        return fulfillJson({ lead: target });
      }

      // Settings workspace
      if (pathname === '/api/settings/ai' && method === 'GET') {
        return fulfillJson(state.makeAiSettings());
      }

      if (pathname === '/api/settings/ai' && method === 'PUT') {
        state.recorded.aiSettingsPuts.push(body);
        if (typeof body.auto_promote_high_confidence_leads === 'boolean') {
          state.setAutoPromote(body.auto_promote_high_confidence_leads);
        }
        return fulfillJson(state.makeAiSettings());
      }

      return route.fallback();
    },
  );

  return state;
}

export async function expectWorkspaceToFit(container, label) {
  await expect(container).toBeVisible();
  const overflow = await container.evaluate((element) => {
    const width = element.clientWidth;
    const left = element.getBoundingClientRect().left;
    const clipped = Array.from(element.querySelectorAll('button, a, [role="tab"], input, select'))
      .filter((node) => {
        const box = node.getBoundingClientRect();
        if (!box.width || !box.height || node.closest('[aria-hidden="true"]')) return false;
        let parent = node.parentElement;
        while (parent && parent !== element) {
          if (parent.scrollWidth > parent.clientWidth && getComputedStyle(parent).overflowX === 'auto') return false;
          parent = parent.parentElement;
        }
        return box.left < left - 1 || box.right > left + width + 1;
      })
      .map((node) => node.getAttribute('aria-label') || node.textContent.trim() || node.tagName);
    return { clipped, extra: Math.max(0, element.scrollWidth - width - 1), scrollLeft: element.scrollLeft };
  });
  expect.soft(overflow, label).toEqual({ clipped: [], extra: 0, scrollLeft: 0 });
}
