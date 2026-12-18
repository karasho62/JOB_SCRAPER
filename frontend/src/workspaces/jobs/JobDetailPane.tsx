import * as React from 'react';
import { buildSafeDescriptionHtml } from './jobDescription';
import {
  AlertCircle,
  ArrowUpRight,
  Building2,
  Calendar,
  ChevronDown,
  ChevronRight,
  ExternalLink,
  Layers,
  MapPin,
  Pencil,
  RefreshCw,
  Sparkles,
  UserCheck,
} from 'lucide-react';
import { Badge, Button, TechnicalDetails } from '@/components/ui';
import { cn } from '@/lib/utils';
import type { CompanyIndustryGroup } from '@/workspaces/companies/types';
import {
  extractRequestError,
  formatExperienceRange,
  formatJobSalary,
  formatShortDate,
  formatSourceLabel,
  getAlternateSources,
  getJobSkillChips,
  getSafeHttpUrl,
  isManualEditableJob,
  isSocialPostJob,
  resolveJobCountry,
  resolveJobIndustryLabel,
  resolveJobSourceKey,
} from './jobsModel';
import {
  useEnrichJobMutation,
  useJobDetailQuery,
  useSimilarJobsQuery,
} from './useJobsSearch';
import type { JobDetailRecord, JobListItem } from './types';

export interface JobDetailPaneProps {
  selectedJobId: string | null;
  selectedSummary: JobListItem | null;
  activeSkillIds: string[];
  industryCatalog?: readonly CompanyIndustryGroup[];
  searchRequestId: string | null;
  onFilterByCompany: (companyId: string, companyName: string) => void;
  onNavigateToCompany: (companyName: string, companyId?: string | null) => void;
  onToggleSkillFilter: (skillId: string) => void;
  onSelectJobById: (jobId: string) => void;
  onEditJob: (job: JobDetailRecord) => void;
}

const SIMILAR_JOBS_DEBOUNCE_MS = 120;

export function JobDetailPane({
  selectedJobId,
  selectedSummary,
  activeSkillIds,
  industryCatalog,
  searchRequestId,
  onFilterByCompany,
  onNavigateToCompany,
  onToggleSkillFilter,
  onSelectJobById,
  onEditJob,
}: JobDetailPaneProps) {
  const [debouncedSimilarJobId, setDebouncedSimilarJobId] = React.useState<
    string | null
  >(selectedJobId);

  React.useEffect(() => {
    if (!selectedJobId) {
      setDebouncedSimilarJobId(null);
      return undefined;
    }
    const timer = setTimeout(() => {
      setDebouncedSimilarJobId(selectedJobId);
    }, SIMILAR_JOBS_DEBOUNCE_MS);
    return () => clearTimeout(timer);
  }, [selectedJobId]);

  const detailQuery = useJobDetailQuery(selectedJobId);
  const similarQuery = useSimilarJobsQuery(debouncedSimilarJobId);
  const enrichMutation = useEnrichJobMutation();

  const [alternatesExpanded, setAlternatesExpanded] = React.useState(true);
  const enrichLockRef = React.useRef(false);
  const [enrichFeedback, setEnrichFeedback] = React.useState<{
    jobId: string;
    tone: 'success' | 'error';
    message: string;
    requestId?: string | null;
  } | null>(null);

  const job: JobDetailRecord | JobListItem | null =
    detailQuery.data?.data ?? selectedSummary;
  const fullDetail: JobDetailRecord | null = detailQuery.data?.data ?? null;
  const detailError = detailQuery.error
    ? extractRequestError(detailQuery.error, 'Could not load job details.')
    : null;
  const similarError =
    debouncedSimilarJobId === selectedJobId && similarQuery.isError
      ? extractRequestError(
          similarQuery.error,
          'Could not load related jobs.',
        )
      : null;

  const visibleFeedback =
    enrichFeedback && enrichFeedback.jobId === selectedJobId
      ? enrichFeedback
      : null;

  const sanitizedDescription = React.useMemo(
    () => buildSafeDescriptionHtml(job?.description),
    [job?.description],
  );

  if (!selectedJobId && !job) {
    return (
      <section
        aria-label="Job detail preview"
        className="flex min-h-[420px] min-w-0 flex-1 flex-col items-center justify-center rounded-lg border border-border-subtle bg-surface-1 p-8 text-center"
      >
        <p className="m-0 text-sm font-medium text-ink-primary">
          Select a job to inspect details
        </p>
        <p className="mt-1 text-xs text-ink-muted">
          Use J and K keys to step through results.
        </p>
      </section>
    );
  }

  const handleEnrich = async () => {
    if (!selectedJobId || enrichLockRef.current || enrichMutation.isPending) {
      return;
    }
    enrichLockRef.current = true;
    setEnrichFeedback(null);
    try {
      const result = await enrichMutation.mutateAsync({ jobId: selectedJobId });
      const statusText =
        result?.status === 'no_jobs'
          ? 'No pending enrichment needed for this job.'
          : 'Enrichment queued for this job.';
      setEnrichFeedback({
        jobId: selectedJobId,
        tone: 'success',
        message: statusText,
      });
    } catch (error) {
      const parsed = extractRequestError(error, 'Failed to queue enrichment.');
      setEnrichFeedback({
        jobId: selectedJobId,
        tone: 'error',
        message: parsed.message,
        requestId: parsed.requestId ?? null,
      });
    } finally {
      enrichLockRef.current = false;
    }
  };

  if (!job && detailError) {
    return (
      <section
        aria-label="Job detail preview"
        className="flex min-h-[420px] min-w-0 flex-1 flex-col gap-3 rounded-lg border border-border-subtle bg-surface-1 p-5"
      >
        <div
          role="alert"
          className="flex flex-col gap-3 rounded-md border border-status-danger/40 bg-status-danger/10 p-4"
        >
          <div className="flex flex-wrap items-start justify-between gap-3">
            <div className="flex min-w-0 flex-1 items-start gap-2">
              <AlertCircle
                className="mt-0.5 h-4 w-4 shrink-0 text-status-danger"
                aria-hidden="true"
              />
              <div className="min-w-0 flex-1">
                <p className="m-0 text-sm font-semibold text-ink-primary">
                  Could not load job details
                </p>
                <p className="mt-1 break-words text-xs text-ink-secondary">
                  {detailError.message}
                </p>
              </div>
            </div>
            <Button
              variant="secondary"
              size="sm"
              className="shrink-0"
              disabled={detailQuery.isFetching}
              aria-busy={detailQuery.isFetching}
              onClick={() => void detailQuery.refetch()}
            >
              <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
              {detailQuery.isFetching ? 'Retrying...' : 'Retry'}
            </Button>
          </div>
          {detailError.requestId && (
            <TechnicalDetails>
              <span className="block break-all font-mono">
                Diagnostic ID: {detailError.requestId}
              </span>
            </TechnicalDetails>
          )}
        </div>
      </section>
    );
  }

  if (!job) {
    return (
      <section
        aria-label="Job detail preview"
        className="flex min-h-[420px] min-w-0 flex-1 flex-col gap-3 rounded-lg border border-border-subtle bg-surface-1 p-5"
      >
        <div className="h-7 w-2/3 animate-pulse rounded bg-surface-2" />
        <div className="h-4 w-1/3 animate-pulse rounded bg-surface-2" />
        <div className="mt-4 h-40 animate-pulse rounded bg-surface-2/70" />
      </section>
    );
  }

  const companyName = job.company_name || 'Unknown company';
  const companyId = job.company_id ?? null;
  const country = resolveJobCountry(job);
  const sourceKey = resolveJobSourceKey(job);
  const industryLabel = resolveJobIndustryLabel(job, industryCatalog);
  const salary = formatJobSalary(job);
  const experience = formatExperienceRange(
    job.experience_min_years,
    job.experience_max_years,
  );
  const postedDate = formatShortDate(job.posted_date);
  const originalUrl = getSafeHttpUrl(job.original_job_url);
  const detailAlternates = fullDetail ? getAlternateSources(fullDetail) : [];
  const summaryAlternates =
    selectedSummary && selectedSummary.id === job.id
      ? getAlternateSources(selectedSummary)
      : [];
  const alternates =
    detailAlternates.length > 0 ? detailAlternates : summaryAlternates;
  const skillChips = getJobSkillChips(job);
  const showHiringContact = isSocialPostJob(job);
  const contact = job.hiring_contact_evidence ?? null;
  const authorProfileUrl = getSafeHttpUrl(contact?.author_profile_url);
  const postUrl = getSafeHttpUrl(contact?.post_url);
  const canEdit = isManualEditableJob(job);
  const diagnosticId = detailQuery.data?.requestId ?? searchRequestId;
  const recommendations =
    debouncedSimilarJobId === selectedJobId
      ? (similarQuery.data?.recommendations ?? [])
      : [];

  return (
    <section
      aria-label="Job detail preview"
      className="flex min-h-[420px] min-w-0 flex-1 flex-col gap-5 overflow-y-auto rounded-lg border border-border-subtle bg-surface-1 p-4 [overflow-wrap:anywhere] sm:p-5 xl:max-h-[calc(100vh-180px)]"
    >
      {/* Inline read error if detail refresh failed while summary is displayed */}
      {detailError && (
        <div
          role="alert"
          className="flex flex-col gap-2 rounded-md border border-status-danger/40 bg-status-danger/10 p-3"
        >
          <div className="flex flex-wrap items-center justify-between gap-2">
            <span className="min-w-0 flex-1 break-words text-xs text-ink-primary">
              {detailError.message}
            </span>
            <Button
              variant="secondary"
              size="sm"
              className="shrink-0"
              disabled={detailQuery.isFetching}
              aria-busy={detailQuery.isFetching}
              onClick={() => void detailQuery.refetch()}
            >
              {detailQuery.isFetching ? 'Retrying...' : 'Retry'}
            </Button>
          </div>
          {detailError.requestId && (
            <TechnicalDetails>
              <span className="block break-all font-mono">
                Diagnostic ID: {detailError.requestId}
              </span>
            </TechnicalDetails>
          )}
        </div>
      )}

      {/* Header */}
      <header className="flex flex-col gap-3 border-b border-border-subtle pb-4">
        <div className="flex flex-wrap items-start justify-between gap-3">
          <div className="min-w-0 flex-[1_1_190px]">
            <h2 className="text-xl font-bold leading-snug text-ink-primary">
              {job.title}
            </h2>

            <div className="mt-1.5 flex flex-wrap items-center gap-2 text-sm">
              {companyId ? (
                <button
                  type="button"
                  onClick={() => onFilterByCompany(companyId, companyName)}
                  className="inline-flex min-h-7 items-center gap-1.5 rounded border-0 bg-transparent px-1 py-0 text-sm font-semibold text-brand hover:bg-brand/10 hover:text-brand-hover"
                >
                  <Building2 className="h-4 w-4 shrink-0" aria-hidden="true" />
                  <span>{companyName}</span>
                </button>
              ) : (
                <span className="inline-flex items-center gap-1.5 font-semibold text-ink-primary">
                  <Building2 className="h-4 w-4 shrink-0 text-ink-muted" aria-hidden="true" />
                  <span>{companyName}</span>
                </span>
              )}

              {job.company_name && (
                <button
                  type="button"
                  onClick={() => onNavigateToCompany(companyName, companyId)}
                  className="inline-flex h-6 min-h-6 items-center gap-1 rounded border border-border-subtle bg-surface-0 px-2 py-0 text-xs font-medium text-ink-secondary hover:border-border-strong hover:text-ink-primary"
                >
                  <span>Companies</span>
                  <ArrowUpRight className="h-3 w-3" aria-hidden="true" />
                </button>
              )}
            </div>
          </div>

          {/* Primary actions */}
          <div className="flex flex-wrap items-center gap-2">
            <Button
              variant="secondary"
              size="sm"
              disabled={enrichMutation.isPending}
              onClick={() => void handleEnrich()}
            >
              <Sparkles className="h-3.5 w-3.5 text-accent-gold" aria-hidden="true" />
              {enrichMutation.isPending ? 'Enriching...' : 'Enrich This Job'}
            </Button>

            {canEdit && fullDetail && (
              <Button
                variant="outline"
                size="sm"
                onClick={() => onEditJob(fullDetail)}
              >
                <Pencil className="h-3.5 w-3.5" aria-hidden="true" />
                Edit Job
              </Button>
            )}

            {originalUrl && (
              <Button variant="ghost" size="sm" asChild>
                <a href={originalUrl} target="_blank" rel="noopener noreferrer">
                  Original
                  <ExternalLink className="h-3.5 w-3.5" aria-hidden="true" />
                </a>
              </Button>
            )}
          </div>
        </div>

        {/* Metadata strip */}
        <div className="flex flex-wrap items-center gap-2 text-xs text-ink-secondary">
          {country && <Badge variant="outline">{country}</Badge>}
          {sourceKey && (
            <Badge variant="secondary">{formatSourceLabel(sourceKey)}</Badge>
          )}
          {job.employer_kind === 'direct' && (
            <Badge variant="success">Direct Employer</Badge>
          )}
          {job.employer_kind === 'agency' && (
            <Badge variant="warning">Agency</Badge>
          )}
          {industryLabel && <Badge variant="secondary">{industryLabel}</Badge>}
          {salary && (
            <span
              className="font-semibold text-status-success"
              title={
                salary.isNormalizedMonthly
                  ? 'Normalized Monthly Salary derived from source pay bounds and period'
                  : undefined
              }
            >
              {salary.text}
            </span>
          )}
          {salary?.isNormalizedMonthly && salary.rawSalaryEvidence && (
            <span
              className="text-ink-muted"
              title="Original posted salary evidence"
            >
              ({salary.rawSalaryEvidence})
            </span>
          )}
          {salary?.inferredBadge && (
            <Badge
              variant="warning"
              title="Currency inferred from posting country (bare $ without explicit currency symbol)"
            >
              {salary.inferredBadge}
            </Badge>
          )}
          {job.location && (
            <span className="inline-flex items-center gap-1">
              <MapPin className="h-3.5 w-3.5 text-ink-muted" aria-hidden="true" />
              {job.location}
            </span>
          )}
          {experience && <span>{experience}</span>}
          {postedDate && (
            <span className="inline-flex items-center gap-1">
              <Calendar className="h-3.5 w-3.5 text-ink-muted" aria-hidden="true" />
              {postedDate}
            </span>
          )}
          {(job.employment_types ?? []).map((type) => (
            <Badge key={type.code} variant="secondary">
              {type.label}
            </Badge>
          ))}
        </div>

        {visibleFeedback && (
          <div
            role={visibleFeedback.tone === 'error' ? 'alert' : 'status'}
            className={cn(
              'flex flex-col gap-2 rounded-md border px-3 py-2 text-xs',
              visibleFeedback.tone === 'error'
                ? 'border-status-danger/40 bg-status-danger/10 text-status-danger'
                : 'border-status-success/40 bg-status-success/10 text-status-success',
            )}
          >
            <span className="min-w-0 break-words">{visibleFeedback.message}</span>
            {visibleFeedback.tone === 'error' && visibleFeedback.requestId && (
              <TechnicalDetails>
                <span className="block break-all font-mono">
                  Diagnostic ID: {visibleFeedback.requestId}
                </span>
              </TechnicalDetails>
            )}
          </div>
        )}
      </header>

      {/* Hiring Contact Evidence card slot (social_post jobs) */}
      {showHiringContact && (
        <section
          aria-label="Hiring Contact Evidence"
          className="flex flex-col gap-2.5 rounded-md border border-brand/35 bg-brand/10 p-3.5"
        >
          <div className="flex items-center gap-2 text-xs font-semibold uppercase tracking-wider text-brand">
            <UserCheck className="h-4 w-4" aria-hidden="true" />
            <span>Hiring Contact Evidence</span>
          </div>
          {contact?.author_name ||
          contact?.author_headline ||
          contact?.application_cta ||
          authorProfileUrl ||
          postUrl ? (
            <div className="flex flex-col gap-1 text-sm">
              {contact?.author_name && (
                <div className="font-semibold text-ink-primary">
                  {contact.author_name}
                </div>
              )}
              {contact?.author_headline && (
                <div className="text-xs text-ink-secondary">
                  {contact.author_headline}
                </div>
              )}
              {contact?.application_cta && (
                <p className="mt-1 rounded bg-surface-0/70 px-2.5 py-2 text-xs text-ink-primary">
                  {contact.application_cta}
                </p>
              )}
              {(authorProfileUrl || postUrl) && (
                <div className="mt-1.5 flex flex-wrap gap-3 text-xs">
                  {authorProfileUrl && (
                    <a
                      href={authorProfileUrl}
                      target="_blank"
                      rel="noopener noreferrer"
                      className="inline-flex items-center gap-1 text-brand hover:text-brand-hover"
                    >
                      Author Profile
                      <ExternalLink className="h-3 w-3" aria-hidden="true" />
                    </a>
                  )}
                  {postUrl && (
                    <a
                      href={postUrl}
                      target="_blank"
                      rel="noopener noreferrer"
                      className="inline-flex items-center gap-1 text-brand hover:text-brand-hover"
                    >
                      Original Post
                      <ExternalLink className="h-3 w-3" aria-hidden="true" />
                    </a>
                  )}
                </div>
              )}
            </div>
          ) : (
            <p className="m-0 text-xs text-ink-secondary">
              No structured hiring contact metadata recorded for this Social Hiring Post.
            </p>
          )}
        </section>
      )}

      {/* Alternate Sources (folded cross-source duplicates) */}
      {alternates.length > 0 && (
        <section
          aria-label="Alternate sources"
          className="flex flex-col gap-2 rounded-md border border-border-subtle bg-surface-0/70 p-3.5"
        >
          <button
            type="button"
            aria-expanded={alternatesExpanded}
            onClick={() => setAlternatesExpanded((prev) => !prev)}
            className="flex w-full items-center justify-between gap-2 border-0 bg-transparent p-0 text-left text-xs font-semibold uppercase tracking-wider text-ink-muted hover:text-ink-primary"
          >
            <span className="inline-flex items-center gap-1.5">
              <Layers className="h-3.5 w-3.5 text-brand" aria-hidden="true" />
              <span>Alternate Sources ({alternates.length})</span>
            </span>
            {alternatesExpanded ? (
              <ChevronDown className="h-3.5 w-3.5" aria-hidden="true" />
            ) : (
              <ChevronRight className="h-3.5 w-3.5" aria-hidden="true" />
            )}
          </button>
          {alternatesExpanded && (
            <ul className="m-0 flex list-none flex-col gap-1.5 p-0">
              {alternates.map((alt, index) => {
                const altUrl = getSafeHttpUrl(alt.original_job_url ?? alt.url);
                const altLabel = formatSourceLabel(alt.source_site);
                return (
                  <li
                    key={alt.id || alt.job_id || `${altLabel}-${index}`}
                    className="flex items-center justify-between gap-2 rounded border border-border-subtle bg-surface-1 px-2.5 py-1.5 text-xs"
                  >
                    <div className="flex min-w-0 items-center gap-2">
                      <Badge variant="secondary">{altLabel}</Badge>
                      {alt.country_code && (
                        <Badge variant="outline" className="px-1.5 py-0 text-[10px]">
                          {alt.country_code.toUpperCase()}
                        </Badge>
                      )}
                      <span className="truncate text-ink-primary">
                        {alt.title || job.title}
                      </span>
                    </div>
                    {altUrl ? (
                      <a
                        href={altUrl}
                        target="_blank"
                        rel="noopener noreferrer"
                        className="inline-flex shrink-0 items-center gap-1 text-brand hover:text-brand-hover"
                      >
                        Open
                        <ExternalLink className="h-3 w-3" aria-hidden="true" />
                      </a>
                    ) : alt.id ? (
                      <button
                        type="button"
                        onClick={() => onSelectJobById(alt.id as string)}
                        className="min-h-6 shrink-0 border-0 bg-transparent px-1.5 py-0 text-xs text-brand hover:underline"
                      >
                        Preview
                      </button>
                    ) : null}
                  </li>
                );
              })}
            </ul>
          )}
        </section>
      )}

      {/* AI Insights & Clickable Skills */}
      {(job.ai_summary || skillChips.length > 0) && (
        <section aria-label="AI insights" className="flex flex-col gap-3">
          {job.ai_summary && (
            <div className="rounded-md border border-border-subtle bg-surface-0/60 p-3.5">
              <h3 className="text-xs font-semibold uppercase tracking-wider text-ink-muted">
                AI Summary
              </h3>
              <p className="mt-1.5 text-sm leading-relaxed text-ink-primary">
                {job.ai_summary}
              </p>
            </div>
          )}

          {skillChips.length > 0 && (
            <div className="flex flex-col gap-1.5">
              <h3 className="text-xs font-semibold uppercase tracking-wider text-ink-muted">
                Skills
              </h3>
              <div className="flex flex-wrap gap-1.5">
                {skillChips.map((chip) => {
                  const isActive = activeSkillIds.some(
                    (id) => id.toLowerCase() === chip.id.toLowerCase(),
                  );
                  return (
                    <button
                      key={chip.id}
                      type="button"
                      aria-pressed={isActive}
                      onClick={() => onToggleSkillFilter(chip.id)}
                      className={cn(
                        'inline-flex h-7 min-h-7 items-center rounded-full border px-2.5 py-0 text-xs font-medium transition-colors',
                        isActive
                          ? 'border-brand/60 bg-brand/20 text-brand'
                          : 'border-border-subtle bg-surface-2 text-ink-primary hover:border-brand/40 hover:bg-brand/10',
                      )}
                    >
                      {chip.label}
                    </button>
                  );
                })}
              </div>
            </div>
          )}
        </section>
      )}

      {/* Description */}
      <section aria-label="Job description" className="flex flex-col gap-2">
        <h3 className="text-xs font-semibold uppercase tracking-wider text-ink-muted">
          Description
        </h3>
        {sanitizedDescription ? (
          <div
            className="prose prose-invert max-w-none overflow-x-auto text-sm leading-relaxed text-ink-primary [&_a]:text-brand [&_li]:my-0.5 [&_p]:my-2 [&_ul]:list-disc [&_ul]:pl-5"
            dangerouslySetInnerHTML={{ __html: sanitizedDescription }}
          />
        ) : (
          <p className="m-0 text-sm text-ink-muted">
            No job description recorded.
          </p>
        )}
      </section>

      {/* Related Jobs */}
      {(recommendations.length > 0 || similarError) && (
        <section
          aria-label="Related jobs"
          className="flex flex-col gap-2 border-t border-border-subtle pt-4"
        >
          <h3 className="text-xs font-semibold uppercase tracking-wider text-ink-muted">
            Related Jobs
          </h3>
          {similarError ? (
            <div
              role="alert"
              className="flex flex-col gap-2 rounded-md border border-status-danger/40 bg-status-danger/10 p-3 text-xs"
            >
              <div className="flex flex-wrap items-center justify-between gap-2 text-ink-primary">
                <span className="min-w-0 flex-1 break-words">
                  {similarError.message}
                </span>
                <Button
                  type="button"
                  variant="secondary"
                  size="sm"
                  className="shrink-0"
                  disabled={similarQuery.isFetching}
                  onClick={() => void similarQuery.refetch()}
                >
                  {similarQuery.isFetching ? 'Retrying...' : 'Retry'}
                </Button>
              </div>
              {similarError.requestId && (
                <TechnicalDetails>
                  <span className="block break-all font-mono">
                    Diagnostic ID: {similarError.requestId}
                  </span>
                </TechnicalDetails>
              )}
            </div>
          ) : (
            <div className="grid gap-2 sm:grid-cols-2">
              {recommendations.map((rec) => (
                <button
                  key={rec.id}
                  type="button"
                  onClick={() => onSelectJobById(rec.id)}
                  className="flex flex-col gap-0.5 rounded-md border border-border-subtle bg-surface-0/70 p-2.5 text-left transition-colors hover:border-brand/40 hover:bg-surface-2/70"
                >
                  <span className="line-clamp-1 text-xs font-semibold text-ink-primary">
                    {rec.title}
                  </span>
                  <span className="truncate text-[11px] text-ink-secondary">
                    {rec.company_name || 'Unknown company'}
                    {rec.location ? ` · ${rec.location}` : ''}
                  </span>
                </button>
              ))}
            </div>
          )}
        </section>
      )}

      {/* Collapsed-by-default Technical Details */}
      <TechnicalDetails defaultOpen={false}>
        <dl className="m-0 grid grid-cols-[auto_1fr] gap-x-4 gap-y-1.5">
          <dt className="text-ink-muted">Job ID</dt>
          <dd className="m-0 font-mono text-ink-primary break-all">
            {job.job_id}
          </dd>

          <dt className="text-ink-muted">Record UUID</dt>
          <dd className="m-0 font-mono text-ink-primary break-all">{job.id}</dd>

          {diagnosticId && (
            <>
              <dt className="text-ink-muted">Diagnostic ID</dt>
              <dd className="m-0 font-mono text-ink-primary break-all">
                {diagnosticId}
              </dd>
            </>
          )}

          {job.job_intelligence_freshness && (
            <>
              <dt className="text-ink-muted">AI Freshness</dt>
              <dd className="m-0 font-mono text-ink-primary">
                {job.job_intelligence_freshness}
              </dd>
            </>
          )}

          {originalUrl && (
            <>
              <dt className="text-ink-muted">Source URL</dt>
              <dd className="m-0 break-all font-mono text-ink-primary">
                {originalUrl}
              </dd>
            </>
          )}

          {job.experience_evidence && job.experience_evidence.length > 0 && (
            <>
              <dt className="text-ink-muted">Experience Evidence</dt>
              <dd className="m-0 text-ink-primary">
                {job.experience_evidence.join(' | ')}
              </dd>
            </>
          )}
        </dl>
      </TechnicalDetails>
    </section>
  );
}
