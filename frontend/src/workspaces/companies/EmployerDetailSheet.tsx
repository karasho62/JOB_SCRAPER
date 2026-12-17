import * as React from 'react';
import {
  Briefcase,
  Building2,
  Check,
  ExternalLink,
  Globe,
  Loader2,
  MapPin,
  Sparkles,
  UserCheck,
} from 'lucide-react';
import {
  Badge,
  Button,
  NativeSelect,
  Sheet,
  SheetContent,
  SheetDescription,
  SheetHeader,
  SheetTitle,
  TechnicalDetails,
} from '@/components/ui';
import {
  formatIndustryDisplay,
  formatSourceSiteLabel,
  safeExternalUrl,
} from './industryCatalog';
import type {
  ApiErrorInfo,
  CanonicalEmployerView,
  CompanyClassificationPayload,
  CompanyIndustryGroup,
  EmployerKind,
} from './types';

export interface EmployerDetailSheetProps {
  employer: CanonicalEmployerView | null;
  open: boolean;
  onOpenChange: (open: boolean) => void;
  industryCatalog: readonly CompanyIndustryGroup[];
  onViewJobs: (employer: CanonicalEmployerView) => void;
  buildJobsHref: (employer: CanonicalEmployerView) => string;
  onEnrichDescription: (companyId: string, force: boolean) => Promise<void>;
  isEnrichingDescription: boolean;
  enrichError: ApiErrorInfo | null;
  onSaveClassification: (
    employer: CanonicalEmployerView,
    payload: CompanyClassificationPayload,
  ) => Promise<void>;
  isSavingClassification: boolean;
  saveError: ApiErrorInfo | null;
}

export function EmployerDetailSheet(props: EmployerDetailSheetProps) {
  const key = props.open ? props.employer?.key : null;
  return <EmployerDetailForm key={key} {...props} />;
}

function EmployerDetailForm({
  employer,
  open,
  onOpenChange,
  industryCatalog,
  onViewJobs,
  buildJobsHref,
  onEnrichDescription,
  isEnrichingDescription,
  enrichError,
  onSaveClassification,
  isSavingClassification,
  saveError,
}: EmployerDetailSheetProps) {
  const [kindDraft, setKindDraft] = React.useState<EmployerKind | null>(null);
  const [industryDraft, setIndustryDraft] = React.useState<{ l1: string; l2: string } | null>(null);
  const [savedConfirmed, setSavedConfirmed] = React.useState(false);
  const employerKind = kindDraft ?? employer?.employerKind ?? 'direct';
  const industryL1 = industryDraft?.l1 ?? employer?.industryL1Code ?? '';
  const industryL2 = industryDraft?.l2 ?? employer?.industryL2Code ?? '';

  const activeL1Group = React.useMemo(
    () => industryCatalog.find((group) => group.code === industryL1) ?? null,
    [industryCatalog, industryL1],
  );

  const handleL1Change = (nextL1: string) => {
    setSavedConfirmed(false);
    const nextGroup = industryCatalog.find((group) => group.code === nextL1);
    setIndustryDraft({
      l1: nextL1,
      l2: nextGroup?.subSectors.some((s) => s.code === industryL2) ? industryL2 : '',
    });
  };

  const handleL2Change = (nextL2: string) => {
    setIndustryDraft({ l1: industryL1, l2: nextL2 });
    setSavedConfirmed(false);
  };

  const handleKindChange = (nextKind: EmployerKind) => {
    setKindDraft(nextKind);
    setSavedConfirmed(false);
  };

  const initialEmployerKind = employer?.employerKind ?? 'direct';
  const initialPrimaryIndustryCode =
    employer?.industryL2Code ||
    employer?.industryL1Code ||
    employer?.primaryIndustryCode ||
    null;
  const nextPrimaryIndustryCode = industryDraft
    ? industryL2 || industryL1 || null
    : initialPrimaryIndustryCode;
  const hasClassificationChanges = Boolean(
    employer &&
      (employerKind !== initialEmployerKind ||
        nextPrimaryIndustryCode !== initialPrimaryIndustryCode),
  );

  const submitClassification = async (event?: React.FormEvent) => {
    event?.preventDefault();
    if (!employer) return;
    setSavedConfirmed(false);
    const payload: CompanyClassificationPayload = {};
    if (employerKind !== initialEmployerKind) {
      payload.employer_kind = employerKind;
    }
    if (nextPrimaryIndustryCode !== initialPrimaryIndustryCode) {
      payload.primary_industry_code = nextPrimaryIndustryCode;
    }
    if (Object.keys(payload).length === 0) {
      return;
    }
    try {
      await onSaveClassification(employer, payload);
      setKindDraft((current) => current === kindDraft ? null : current);
      setIndustryDraft((current) => current === industryDraft ? null : current);
      setSavedConfirmed(true);
    } catch {
      // Error surfaced via saveError inline alert
    }
  };

  const handleJobsLinkClick = (event: React.MouseEvent<HTMLAnchorElement>) => {
    if (
      !employer ||
      event.defaultPrevented ||
      event.button !== 0 ||
      event.metaKey ||
      event.ctrlKey ||
      event.shiftKey ||
      event.altKey
    ) {
      return;
    }
    event.preventDefault();
    onViewJobs(employer);
  };

  const websiteHref = employer ? safeExternalUrl(employer.website) : null;
  const industrySummary = employer ? formatIndustryDisplay(employer) : null;
  const jobsButtonLabel =
    employer?.jobCount != null
      ? `View ${employer.jobCount} ${employer.jobCount === 1 ? 'Job' : 'Jobs'}`
      : 'View Jobs';

  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent
        side="right"
        className="w-full max-w-xl overflow-y-auto"
        aria-label={employer ? `${employer.name} details` : 'Employer details'}
      >
        {employer ? (
          <div className="flex flex-col gap-5">
            <SheetHeader>
              <div className="flex flex-wrap items-center gap-2">
                <Badge
                  variant={
                    employer.employerKind === 'agency' ? 'warning' : 'default'
                  }
                >
                  {employer.employerKind === 'agency'
                    ? 'Recruitment Agency'
                    : 'Direct Employer'}
                </Badge>
                {(employer.industryOverrideByOperator ||
                  employer.employerKindOverrideByOperator) && (
                  <Badge variant="secondary">
                    <UserCheck className="h-3 w-3" aria-hidden="true" />
                    Operator override
                  </Badge>
                )}
                {employer.countries.map((country) => (
                  <Badge key={country} variant="outline">
                    {country}
                  </Badge>
                ))}
              </div>
              <SheetTitle className="mt-1 text-xl wrap-anywhere">{employer.name}</SheetTitle>
              <SheetDescription>
                {industrySummary ?? 'Unclassified industry'}
              </SheetDescription>
            </SheetHeader>

            {/* Quick actions & metadata bar */}
            <div className="flex flex-wrap items-center justify-between gap-3 rounded-lg border border-border-subtle bg-surface-0/70 p-3">
              <div className="flex flex-wrap items-center gap-2 text-xs text-ink-secondary">
                {employer.jobCount != null && (
                  <Badge variant="secondary">
                    <Briefcase className="h-3 w-3" aria-hidden="true" />
                    {employer.jobCount}{' '}
                    {employer.jobCount === 1 ? 'job' : 'jobs'}
                  </Badge>
                )}
                {employer.sourceSites.map((site) => (
                  <Badge key={site} variant="secondary">
                    {formatSourceSiteLabel(site)}
                  </Badge>
                ))}
                {websiteHref && (
                  <a
                    href={websiteHref}
                    target="_blank"
                    rel="noopener noreferrer"
                    className="inline-flex items-center gap-1 text-xs font-medium text-brand hover:underline"
                  >
                    <Globe className="h-3.5 w-3.5" aria-hidden="true" />
                    Website
                    <ExternalLink className="h-3 w-3" aria-hidden="true" />
                  </a>
                )}
              </div>

              <Button asChild variant="primary" size="sm">
                <a
                  href={buildJobsHref(employer)}
                  onClick={handleJobsLinkClick}
                >
                  <Briefcase className="h-3.5 w-3.5" aria-hidden="true" />
                  {jobsButtonLabel}
                </a>
              </Button>
            </div>

            {/* AI Description section */}
            <section
              aria-labelledby="employer-description-heading"
              className="flex flex-col gap-2.5 rounded-lg border border-border-subtle bg-surface-0/50 p-4"
            >
              <div className="flex items-center justify-between gap-2">
                <h3
                  id="employer-description-heading"
                  className="text-sm font-semibold text-ink-primary"
                >
                  Company Overview
                </h3>
                <Button
                  variant="secondary"
                  size="sm"
                  disabled={isEnrichingDescription}
                  onClick={() =>
                    void onEnrichDescription(
                      employer.primaryCompanyId,
                      Boolean(employer.aiDescription),
                    )
                  }
                >
                  {isEnrichingDescription ? (
                    <Loader2
                      className="h-3.5 w-3.5 animate-spin"
                      aria-hidden="true"
                    />
                  ) : (
                    <Sparkles className="h-3.5 w-3.5" aria-hidden="true" />
                  )}
                  {employer.aiDescription
                    ? 'Regenerate Description'
                    : 'Enrich Description'}
                </Button>
              </div>

              {employer.aiDescription ? (
                <p className="text-sm leading-relaxed text-ink-primary whitespace-pre-line">
                  {employer.aiDescription}
                </p>
              ) : (
                <p className="text-sm text-ink-muted">
                  No AI description yet. Generate one directly without leaving
                  this view.
                </p>
              )}

              {enrichError && (
                <div
                  role="alert"
                  className="mt-1 flex flex-col gap-2 rounded-md border border-status-danger/35 bg-status-danger/10 p-3 text-xs text-ink-primary"
                >
                  <div className="flex items-center justify-between gap-2">
                    <span>{enrichError.message}</span>
                    <Button
                      variant="danger"
                      size="sm"
                      disabled={isEnrichingDescription}
                      onClick={() =>
                        void onEnrichDescription(
                          employer.primaryCompanyId,
                          Boolean(employer.aiDescription),
                        )
                      }
                    >
                      Retry
                    </Button>
                  </div>
                  {(enrichError.requestId || enrichError.status) && (
                    <TechnicalDetails label="Technical Details">
                      <dl className="grid grid-cols-[auto_1fr] gap-x-3 gap-y-1">
                        {enrichError.requestId && (
                          <>
                            <dt className="text-ink-muted">Diagnostic ID</dt>
                            <dd className="font-mono text-ink-primary">
                              {enrichError.requestId}
                            </dd>
                          </>
                        )}
                        {enrichError.status && (
                          <>
                            <dt className="text-ink-muted">HTTP Status</dt>
                            <dd className="font-mono text-ink-primary">
                              {enrichError.status}
                            </dd>
                          </>
                        )}
                      </dl>
                    </TechnicalDetails>
                  )}
                </div>
              )}
            </section>

            {/* Immediate Operator Classification Overrides */}
            <section
              aria-labelledby="employer-classification-heading"
              className="flex flex-col gap-3 rounded-lg border border-border-subtle bg-surface-0/50 p-4"
            >
              <div className="flex items-center justify-between gap-2">
                <div>
                  <h3
                    id="employer-classification-heading"
                    className="text-sm font-semibold text-ink-primary"
                  >
                    Classification Overrides
                  </h3>
                  <p className="mt-0.5 text-xs text-ink-secondary">
                    Changes apply immediately to employer and job search facets.
                  </p>
                </div>
              </div>

              <form
                onSubmit={(event) => void submitClassification(event)}
                className="flex flex-col gap-3"
              >
                <div className="flex flex-col gap-1.5">
                  <label
                    htmlFor="employer-detail-kind"
                    className="text-xs font-medium text-ink-secondary"
                  >
                    Employer Kind
                  </label>
                  <NativeSelect
                    id="employer-detail-kind"
                    value={employerKind}
                    onChange={(event) =>
                      handleKindChange(event.target.value as EmployerKind)
                    }
                  >
                    <option value="direct">Direct Employer</option>
                    <option value="agency">Recruitment Agency</option>
                  </NativeSelect>
                  {employerKind === 'agency' && (
                    <p className="text-xs text-status-warning">
                      Agency postings are excluded when Direct Employers Only is
                      enabled and do not pollute client industry facets.
                    </p>
                  )}
                </div>

                <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                  <div className="flex flex-col gap-1.5">
                    <label
                      htmlFor="employer-detail-industry-l1"
                      className="text-xs font-medium text-ink-secondary"
                    >
                      Industry Sector
                    </label>
                    <NativeSelect
                      id="employer-detail-industry-l1"
                      value={industryL1}
                      onChange={(event) => handleL1Change(event.target.value)}
                    >
                      <option value="">Unclassified</option>
                      {industryCatalog.map((group) => (
                        <option key={group.code} value={group.code}>
                          {group.labelZh
                            ? `${group.label} · ${group.labelZh}`
                            : group.label}
                        </option>
                      ))}
                    </NativeSelect>
                  </div>

                  <div className="flex flex-col gap-1.5">
                    <label
                      htmlFor="employer-detail-industry-l2"
                      className="text-xs font-medium text-ink-secondary"
                    >
                      Sub-Industry
                    </label>
                    <NativeSelect
                      id="employer-detail-industry-l2"
                      value={industryL2}
                      disabled={!activeL1Group}
                      onChange={(event) => handleL2Change(event.target.value)}
                    >
                      <option value="">
                        {activeL1Group
                          ? `General ${activeL1Group.label}`
                          : 'Select sector first'}
                      </option>
                      {activeL1Group?.subSectors.map((sub) => (
                        <option key={sub.code} value={sub.code}>
                          {sub.labelZh
                            ? `${sub.label} · ${sub.labelZh}`
                            : sub.label}
                        </option>
                      ))}
                    </NativeSelect>
                  </div>
                </div>

                <div className="flex flex-wrap items-center justify-between gap-2 pt-1">
                  <div className="min-h-5">
                    {savedConfirmed && (
                      <span
                        role="status"
                        className="inline-flex items-center gap-1 text-xs font-medium text-status-success"
                      >
                        <Check className="h-3.5 w-3.5" aria-hidden="true" />
                        Classification saved
                      </span>
                    )}
                  </div>
                  <Button
                    type="submit"
                    variant="primary"
                    size="sm"
                    disabled={isSavingClassification || !hasClassificationChanges}
                  >
                    {isSavingClassification && (
                      <Loader2
                        className="h-3.5 w-3.5 animate-spin"
                        aria-hidden="true"
                      />
                    )}
                    Save Classification
                  </Button>
                </div>

                {saveError && (
                  <div
                    role="alert"
                    className="flex flex-col gap-2 rounded-md border border-status-danger/35 bg-status-danger/10 p-3 text-xs text-ink-primary"
                  >
                    <div className="flex items-center justify-between gap-2">
                      <span>{saveError.message}</span>
                      <Button
                        variant="danger"
                        size="sm"
                        disabled={isSavingClassification}
                        onClick={() => void submitClassification()}
                      >
                        Retry
                      </Button>
                    </div>
                    {(saveError.requestId || saveError.status) && (
                      <TechnicalDetails label="Technical Details">
                        <dl className="grid grid-cols-[auto_1fr] gap-x-3 gap-y-1">
                          {saveError.requestId && (
                            <>
                              <dt className="text-ink-muted">Diagnostic ID</dt>
                              <dd className="font-mono text-ink-primary">
                                {saveError.requestId}
                              </dd>
                            </>
                          )}
                          {saveError.status && (
                            <>
                              <dt className="text-ink-muted">HTTP Status</dt>
                              <dd className="font-mono text-ink-primary">
                                {saveError.status}
                              </dd>
                            </>
                          )}
                        </dl>
                      </TechnicalDetails>
                    )}
                  </div>
                )}
              </form>
            </section>

            {/* Linked Source Companies across HK / SG */}
            <section
              aria-labelledby="employer-sources-heading"
              className="flex flex-col gap-2.5"
            >
              <div className="flex items-center justify-between">
                <h3
                  id="employer-sources-heading"
                  className="text-sm font-semibold text-ink-primary"
                >
                  Linked Source Records ({employer.linkedCompanies.length})
                </h3>
              </div>
              <ul className="flex flex-col gap-2">
                {employer.linkedCompanies.map((sourceCompany) => (
                  <li
                    key={
                      sourceCompany.id ||
                      sourceCompany.company_id ||
                      `${sourceCompany.source_site ?? 'src'}-${sourceCompany.name}`
                    }
                    className="flex flex-wrap items-center justify-between gap-2 rounded-md border border-border-subtle bg-surface-0/60 px-3 py-2 text-xs"
                  >
                    <div className="flex min-w-0 flex-col gap-0.5">
                      <div className="flex flex-wrap items-center gap-1.5">
                        <Building2
                          className="h-3.5 w-3.5 shrink-0 text-ink-muted"
                          aria-hidden="true"
                        />
                        <span className="truncate font-medium text-ink-primary">
                          {sourceCompany.name}
                        </span>
                        {sourceCompany.source_site && (
                          <Badge variant="secondary">
                            {formatSourceSiteLabel(sourceCompany.source_site)}
                          </Badge>
                        )}
                        {sourceCompany.country_code && (
                          <Badge variant="outline">
                            {sourceCompany.country_code}
                          </Badge>
                        )}
                      </div>
                      {sourceCompany.location && (
                        <span className="inline-flex items-center gap-1 text-ink-muted">
                          <MapPin className="h-3 w-3" aria-hidden="true" />
                          {sourceCompany.location}
                        </span>
                      )}
                    </div>
                    {sourceCompany.job_count != null && (
                      <span className="text-ink-secondary">
                        {sourceCompany.job_count}{' '}
                        {sourceCompany.job_count === 1 ? 'job' : 'jobs'}
                      </span>
                    )}
                  </li>
                ))}
              </ul>
            </section>

            {/* Collapsed-by-default Technical Details */}
            <TechnicalDetails label="Technical Details">
              <dl className="grid grid-cols-[auto_1fr] gap-x-4 gap-y-1.5">
                <dt className="text-ink-muted">Company ID</dt>
                <dd className="break-all font-mono text-ink-primary">
                  {employer.primaryCompanyId}
                </dd>
                {employer.canonicalEmployerId && (
                  <>
                    <dt className="text-ink-muted">Canonical Employer ID</dt>
                    <dd className="break-all font-mono text-ink-primary">
                      {employer.canonicalEmployerId}
                    </dd>
                  </>
                )}
                {employer.primaryIndustryCode && (
                  <>
                    <dt className="text-ink-muted">Industry Code</dt>
                    <dd className="font-mono text-ink-primary">
                      {employer.primaryIndustryCode}
                    </dd>
                  </>
                )}
                <dt className="text-ink-muted">Source Keys</dt>
                <dd className="break-all font-mono text-ink-primary">
                  {employer.linkedCompanies
                    .map((item) => item.company_id || item.id)
                    .join(', ')}
                </dd>
                <dt className="text-ink-muted">Updated</dt>
                <dd className="font-mono text-ink-primary">
                  {employer.updatedAt}
                </dd>
              </dl>
              {employer.rawRecords.some(
                (record) => record.evidence || record.provenance,
              ) && (
                <pre className="mt-2.5 max-h-40 overflow-auto rounded bg-surface-1 p-2 font-mono text-[11px] text-ink-secondary">
                  {JSON.stringify(
                    employer.rawRecords.map((record) => ({
                      id: record.id,
                      evidence: record.evidence ?? null,
                      provenance: record.provenance ?? null,
                    })),
                    null,
                    2,
                  )}
                </pre>
              )}
            </TechnicalDetails>
          </div>
        ) : null}
      </SheetContent>
    </Sheet>
  );
}

export default EmployerDetailSheet;
