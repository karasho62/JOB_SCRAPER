import { describe, expect, it } from 'vitest';
import { buildSafeDescriptionHtml, stripHtmlToSnippet } from './jobDescription';
import {
  formatJobSalary,
  getSafeHttpUrl,
  jobPageSummary,
  parseStrictOptionalNonNegativeInt,
} from './jobsModel';
import { decodeJobSearchResponse } from './useJobsSearch';
import type { JobListItem } from './types';

describe('formatJobSalary', () => {
  const job = { effective_salary_currency: 'HKD', currency_inferred: true } as JobListItem;

  it('keeps a fixed raw amount exact and separates currency inference from frequency', () => {
    expect(formatJobSalary({ ...job, salary_min: 600000, salary_max: 600000 })).toMatchObject({
      text: 'HKD 600k',
      inferredBadge: '~HKD',
      isNormalizedMonthly: false,
      rawSalaryEvidence: null,
    });
    expect(formatJobSalary({ ...job, salary_min: 150 })?.text).toBe('HKD 150+');
  });

  it('omits placeholder salaries while preserving useful free text', () => {
    expect(formatJobSalary({ ...job, salary_range: ' N/A ' })).toBeNull();
    expect(formatJobSalary({ ...job, salary_range: 'Negotiable' })?.text).toBe('Negotiable');
  });

  it('never mixes a raw bound with monthly amounts and preserves raw salary evidence', () => {
    const monthly = { ...job, salary_min: 480000, normalized_monthly_salary_max: 50000 };
    expect(formatJobSalary(monthly)?.text).toBe('HKD Up to 50k/mo');
    expect(formatJobSalary({ ...monthly, normalized_monthly_salary_min: 50000 })?.text)
      .toBe('HKD 50k/mo');
    expect(formatJobSalary({ ...monthly, normalized_monthly_salary_min: 40000 })).toMatchObject({
      text: 'HKD 40k–50k/mo',
      isNormalizedMonthly: true,
      rawSalaryEvidence: '480k+',
    });
    expect(
      formatJobSalary({
        ...job,
        salary_currency: 'SGD',
        effective_salary_currency: 'SGD',
        currency_inferred: false,
        salary_min: 72000,
        salary_max: 84000,
        salary_period: 'year',
        salary_range: 'SGD 72,000 - 84,000 per annum',
        normalized_monthly_salary_min: 6000,
        normalized_monthly_salary_max: 7000,
      }),
    ).toMatchObject({
      text: 'SGD 6k–7k/mo',
      isNormalizedMonthly: true,
      rawSalaryEvidence: 'SGD 72,000 - 84,000 per annum',
    });
  });

  it('validates strict optional non-negative integers without silent drop', () => {
    expect(parseStrictOptionalNonNegativeInt('')).toEqual({ valid: true, value: null });
    expect(parseStrictOptionalNonNegativeInt(' 50000 ')).toEqual({ valid: true, value: 50000 });
    expect(parseStrictOptionalNonNegativeInt('-100')).toEqual({ valid: false, value: null });
    expect(parseStrictOptionalNonNegativeInt('12.5')).toEqual({ valid: false, value: null });
    expect(parseStrictOptionalNonNegativeInt('abc')).toEqual({ valid: false, value: null });
  });
});

describe('getSafeHttpUrl', () => {
  it.each(['javascript:alert(1)', 'data:text/html,test', 'manual://post', '//host', 'https:///',
    'https://name:password@host', 'http://', 'not a url', null, undefined])('rejects %s', (raw) => {
    expect(getSafeHttpUrl(raw)).toBeNull();
  });

  it('preserves the query string and fragment of HTTP(S) links', () => {
    expect(getSafeHttpUrl(' HTTPS://Example.COM/jobs?id=123#apply '))
      .toBe('https://example.com/jobs?id=123#apply');
  });
});


describe('scraped descriptions', () => {
  it('decodes entities as text, removes script bodies and preserves block boundaries', () => {
    expect(stripHtmlToSnippet(
      '<p>R&amp;D&nbsp;&#x5DE5;程師</p><p>3 &lt; 5</p><script>untrusted()</script>',
    )).toBe('R&D 工程師 3 < 5');
    expect(stripHtmlToSnippet('C++\n and   SQL')).toBe('C++ and SQL');
  });

  it('keeps formatting and public links without importing styling, forms or tracking pixels', () => {
    const html = buildSafeDescriptionHtml(
      '<style>body{display:none}</style><p style="position:fixed"><strong>Engineer</strong>' +
      '<a href="javascript:alert(1)">bad</a><a href="manual://test">local</a>' +
      '<a href="https://jobs.example.org/apply?a=2&amp;b=3">apply</a>' +
      '<img src="https://example.org/pixel"><form><input></form></p>',
    );
    const doc = new DOMParser().parseFromString(html, 'text/html');
    expect(doc.querySelector('strong')?.textContent).toBe('Engineer');
    expect(doc.querySelector('style, [style], img, input, form, script')).toBeNull();
    expect(doc.querySelectorAll('a')).toHaveLength(1);
    const link = doc.querySelector('a');
    expect(link?.href).toBe('https://jobs.example.org/apply?a=2&b=3');
    expect(link?.target).toBe('_blank');
    expect(link?.rel).toBe('noopener noreferrer');
  });
});


describe('jobPageSummary', () => {
  it('ends pagination when the first page accounts for every posting including alternates', () => {
    const jobs = [
      { job_id: 'jobsdb:1', alternate_sources: [{ job_id: 'other:1' }] },
      { job_id: 'jobsdb:2' },
    ] as JobListItem[];
    expect(jobPageSummary(jobs, 3, 1, 2, 2)).toEqual({
      label: '2 cards on this page · 3 source postings',
      pageCount: 1,
    });
    expect(jobPageSummary(jobs, 4, 1, 2, 2).pageCount).toBe(2);
  });

  it('never emits inverted ranges like Showing 51–25 on out-of-range empty pages', () => {
    expect(jobPageSummary([], 25, 3, 25, 1)).toEqual({
      label: '0 cards on this page · 25 source postings',
      pageCount: 1,
    });
  });
});

describe('decodeJobSearchResponse', () => {
  const row1 = { id: 'job-1', title: 'Engineer 1' } as JobListItem;
  const row2 = { id: 'job-2', title: 'Engineer 2' } as JobListItem;

  it('preserves valid exhaustive, ranked, empty, legacy, and empty out-of-range responses', () => {
    const valid = decodeJobSearchResponse(
      {
        jobs: [row1, row2],
        total: 50,
        page: 1,
        page_size: 2,
        total_pages: 25,
        result_kind: 'ranked',
        result_limit: 1000,
        ranked_candidate_count: 120,
      },
      { page: 1, pageSize: 25 },
      'req-ok',
    );
    expect(valid.jobs[0]).toBe(row1);
    expect(valid.total_pages).toBe(25);

    const legacyEmpty = decodeJobSearchResponse(
      { jobs: [], total: 0, page: 1, page_size: 25, total_pages: 1 },
      { page: 1, pageSize: 25 },
    );
    expect(legacyEmpty.total).toBe(0);

    const emptyOutOfRange = decodeJobSearchResponse(
      { jobs: [], total: 25, page: 3, page_size: 25, total_pages: 1 },
      { page: 3, pageSize: 25 },
    );
    expect(emptyOutOfRange.total_pages).toBe(1);
  });

  it('rejects contradictory pagination, duplicate IDs, and ranked bounds', () => {
    const invalidCases: Array<[string, unknown]> = [
      ['non-object', null],
      ['duplicate ids', { jobs: [row1, row1], total: 2, page: 1, page_size: 25, total_pages: 1 }],
      ['wrong ceil', { jobs: [row1], total: 25, page: 1, page_size: 24, total_pages: 1 }],
      ['positive total zero pages', { jobs: [row1], total: 1, page: 1, page_size: 25, total_pages: 0 }],
      ['rows exceed total', { jobs: [row1, row2], total: 1, page: 1, page_size: 25, total_pages: 1 }],
      ['rows exceed page_size', { jobs: [row1, row2], total: 2, page: 1, page_size: 1, total_pages: 2 }],
      ['non-empty past last page', { jobs: [row1], total: 25, page: 2, page_size: 25, total_pages: 1 }],
      ['ranked exceeds limit', { jobs: [row1], total: 1001, page: 1, page_size: 25, total_pages: 41, result_kind: 'ranked', result_limit: 1000 }],
      ['ranked exceeds candidates', { jobs: [row1], total: 2, page: 1, page_size: 25, total_pages: 1, result_kind: 'ranked', ranked_candidate_count: 0 }],
    ];

    for (const [label, payload] of invalidCases) {
      expect(
        () => decodeJobSearchResponse(payload, { page: 1, pageSize: 25 }, 'req-bad'),
        label,
      ).toThrow(/Invalid job search response/);
    }
  });
});
