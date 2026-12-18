import { describe, expect, it } from 'vitest';
import { buildSafeDescriptionHtml, stripHtmlToSnippet } from './jobDescription';
import {
  formatJobSalary,
  getSafeHttpUrl,
  jobPageSummary,
  parseStrictOptionalNonNegativeInt,
} from './jobsModel';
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
});
