import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render, screen } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { getSafeHttpUrl } from '@/lib/externalUrl';
import { buildSafeDescriptionHtml, stripHtmlToSnippet } from './jobDescription';
import { JobDetailPane } from './JobDetailPane';
import {
  formatExperienceRange,
  formatJobSalary,
  formatShortDate,
} from './jobsModel';
import type { JobDetailRecord, JobListItem } from './types';

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(body === null ? 'null' : JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });
}

describe('Jobs detail sheet, URL sanitization, and formatting safety (Wave 19C)', () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it('rejects ASCII control chars, whitespace injection, credentials, and non-HTTP schemes in getSafeHttpUrl', () => {
    const malicious = [
      'https://evil.example.com/\njavascript:alert(1)',
      'https://evil.example.com/\r\nSet-Cookie: a=1',
      'https://evil.example.com/\tjobs',
      'https://evil.example.com/\u0000null',
      'https://evil.example.com/\u007fdel',
      'javascript:alert(1)',
      'data:text/html,<script>alert(1)</script>',
      'vbscript:msgbox(1)',
      '//evil.example.com/path',
      'https://user:pass@example.com/apply',
      'http://',
      '   ',
      null,
      undefined,
    ];
    for (const raw of malicious) {
      expect(getSafeHttpUrl(raw)).toBeNull();
    }

    expect(getSafeHttpUrl('  https://jobs.example.com/roles/42?src=hk#apply  ')).toBe(
      'https://jobs.example.com/roles/42?src=hk#apply',
    );
    expect(getSafeHttpUrl('http://127.0.0.1:4200/runs/99')).toBe(
      'http://127.0.0.1:4200/runs/99',
    );
  });

  it('sanitizes hostile HTML, collapses empty stripped tags to "", and escapes plain-text angle brackets', () => {
    expect(buildSafeDescriptionHtml('<p><script>alert(1)</script></p>')).toBe('');
    expect(buildSafeDescriptionHtml('<style>body{color:red}</style>')).toBe('');
    expect(buildSafeDescriptionHtml('   \n\t  ')).toBe('');

    const plainTextHtml = buildSafeDescriptionHtml(
      'Requires C++ < 17 & Rust\nMust know Go\n\nSend details > 3 yrs',
    );
    expect(plainTextHtml).toContain('&lt; 17 &amp; Rust<br>Must know Go');
    expect(plainTextHtml).toContain('<p>Send details &gt; 3 yrs</p>');

    const mixedHtml = buildSafeDescriptionHtml(
      '<p>Apply <a href="https://evil.com/\nfoo">bad newline</a> or ' +
        '<a href="javascript:alert(1)">bad js</a> or ' +
        '<a href="https://careers.example.org/jobs/9">safe link</a>' +
        '<svg onload="alert(1)"></svg><iframe src="https://x.test"></iframe></p>',
    );
    const doc = new DOMParser().parseFromString(mixedHtml, 'text/html');
    expect(doc.querySelector('svg, iframe, script')).toBeNull();
    const links = doc.querySelectorAll('a');
    expect(links).toHaveLength(1);
    expect(links[0]?.getAttribute('href')).toBe(
      'https://careers.example.org/jobs/9',
    );
    expect(links[0]?.getAttribute('rel')).toBe('noopener noreferrer');
    expect(mixedHtml).toContain('bad newline');
    expect(mixedHtml).toContain('bad js');

    expect(
      stripHtmlToSnippet('<div>First</div><div><script>x()</script>Second &amp; Third</div>'),
    ).toBe('First Second & Third');
  });

  it('guards formatJobSalary, formatExperienceRange, and formatShortDate against NaN, Infinity, negative numbers, inverted bounds, and invalid dates', () => {
    const baseJob = {
      id: 'j-1',
      job_id: 'jobsdb:1',
      title: 'Engineer',
      company_name: 'Acme',
      salary_currency: 'HKD',
    } as JobListItem;

    expect(
      formatJobSalary({
        ...baseJob,
        salary_min: Number.NaN,
        salary_max: Number.POSITIVE_INFINITY,
        normalized_monthly_salary_min: -100,
        normalized_monthly_salary_max: Number.NEGATIVE_INFINITY,
      }),
    ).toBeNull();

    expect(
      formatJobSalary({
        ...baseJob,
        salary_min: Number.NaN,
        salary_range: 'Competitive package',
      })?.text,
    ).toBe('Competitive package');

    expect(
      formatJobSalary({
        ...baseJob,
        salary_min: 80000,
        salary_max: 50000,
      })?.text,
    ).toBe('HKD 50k–80k');

    expect(formatExperienceRange(Number.NaN, Number.POSITIVE_INFINITY)).toBeNull();
    expect(formatExperienceRange(-2, -1)).toBeNull();
    expect(formatExperienceRange(-2, 4)).toBe('Up to 4 yrs');
    expect(formatExperienceRange(7, 3)).toBe('3–7 yrs');
    expect(formatExperienceRange(1, 1)).toBe('1 yr');

    expect(formatShortDate(null)).toBeNull();
    expect(formatShortDate('   ')).toBeNull();
    expect(formatShortDate('not-a-date')).toBeNull();
    expect(formatShortDate('99999-99-99')).toBeNull();
    expect(formatShortDate('2026-06-15T00:00:00Z')).toContain('2026');
  });

  it('renders JobDetailPane safely with hostile URLs, stripped-empty HTML, NaN salaries, and invalid posted dates', async () => {
    const corruptedJob = {
      id: 'job-corrupt-1',
      job_id: 'social_post:1',
      title: 'Staff Systems Engineer',
      company_id: 'comp-1',
      company_name: 'Shield Tech',
      location: 'Hong Kong',
      country_code: 'HK',
      source_site: 'social_post',
      job_origin: 'social_post',
      employer_kind: 'direct',
      salary_currency: 'HKD',
      salary_min: Number.NaN,
      salary_max: Number.POSITIVE_INFINITY,
      normalized_monthly_salary_min: -500,
      salary_range: 'N/A',
      experience_min_years: Number.NaN,
      experience_max_years: -3,
      posted_date: 'not-a-real-date',
      original_job_url: 'javascript:alert(1)',
      description: '<p><script>alert(1)</script><iframe src="https://bad.test"></iframe></p>',
      hiring_contact_evidence: {
        author_name: 'Alice Recruiter',
        author_profile_url: 'https://linkedin.com/in/\nalice',
        post_url: 'data:text/html,boom',
        application_cta: 'Email jobs@example.com',
      },
      alternate_sources: [
        {
          id: 'alt-1',
          source_site: 'jobsdb',
          title: 'Alt unsafe link',
          original_job_url: 'https://user:secret@example.com/job',
        },
        {
          id: 'alt-2',
          source_site: 'ctgoodjobs',
          title: 'Alt safe link',
          original_job_url: 'https://www.ctgoodjobs.hk/job/123',
        },
      ],
      skills: [],
    } as unknown as JobDetailRecord;

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      if (url.pathname === '/api/jobs/job-corrupt-1/similar') {
        return jsonResponse({ recommendations: [] });
      }
      if (url.pathname === '/api/jobs/job-corrupt-1') {
        return jsonResponse(corruptedJob);
      }
      return jsonResponse({});
    });

    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false, gcTime: 0 },
        mutations: { retry: false },
      },
    });

    const { container } = render(
      <QueryClientProvider client={queryClient}>
        <JobDetailPane
          selectedJobId="job-corrupt-1"
          selectedSummary={corruptedJob}
          activeSkillIds={[]}
          searchRequestId="req-safe-1"
          onFilterByCompany={vi.fn()}
          onNavigateToCompany={vi.fn()}
          onToggleSkillFilter={vi.fn()}
          onSelectJobById={vi.fn()}
          onEditJob={vi.fn()}
        />
      </QueryClientProvider>,
    );

    expect(
      await screen.findByRole('heading', { name: 'Staff Systems Engineer' }),
    ).toBeInTheDocument();
    expect(
      await screen.findByText('No job description recorded.'),
    ).toBeInTheDocument();
    expect(container.textContent).not.toMatch(/NaN|Infinity|Invalid Date|not-a-real-date/);

    // Only the safe https://ctgoodjobs.hk link is rendered as an anchor; unsafe URLs are omitted
    const anchors = Array.from(container.querySelectorAll('a'));
    expect(anchors).toHaveLength(1);
    expect(anchors[0]?.getAttribute('href')).toBe(
      'https://www.ctgoodjobs.hk/job/123',
    );
  });
});
