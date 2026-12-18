import * as React from 'react';
import { AlertCircle, Check } from 'lucide-react';
import {
  Badge,
  Button,
  Input,
  NativeSelect,
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
  TechnicalDetails,
} from '@/components/ui';
import { ManualJobExitContext } from './manualJobExitGuard';
import { cn } from '@/lib/utils';
import {
  extractRequestError,
  parseStrictOptionalNonNegativeInt,
} from './jobsModel';
import {
  useCompanyLookupQuery,
  useSaveManualJobMutation,
} from './useJobsSearch';
import type {
  EmploymentTypeCode,
  EmploymentTypeOption,
  JobDetailRecord,
  ManualJobCreatePayload,
} from './types';

const MANUAL_CURRENCIES = [
  'HKD',
  'SGD',
  'USD',
  'CNY',
  'GBP',
  'EUR',
  'AUD',
  'CAD',
  'JPY',
];

const FALLBACK_EMPLOYMENT_TYPES: EmploymentTypeOption[] = [
  { code: 'full_time', label: 'Full-time', order: 1 },
  { code: 'part_time', label: 'Part-time', order: 2 },
  { code: 'permanent', label: 'Permanent', order: 3 },
  { code: 'contract', label: 'Contract', order: 4 },
  { code: 'temporary', label: 'Temporary', order: 5 },
  { code: 'internship', label: 'Internship', order: 6 },
  { code: 'freelance', label: 'Freelance', order: 7 },
];


function createIdempotencyKey(): string {
  if (typeof globalThis.crypto?.randomUUID === 'function') {
    return globalThis.crypto.randomUUID();
  }
  return `manual-job-${Date.now()}-${Math.random().toString(16).slice(2)}`;
}

interface IntakeFormDraft {
  title: string;
  description: string;
  companyMode: 'existing' | 'new';
  existingCompanyId: string;
  existingCompanyName: string;
  newCompanyName: string;
  newCompanyWebsite: string;
  newCompanyLocation: string;
  newCompanyIndustry: string;
  salaryCurrency: string;
  salaryMin: string;
  salaryMax: string;
  location: string;
  postedDate: string;
  experienceMin: string;
  experienceMax: string;
  employmentTypeCodes: EmploymentTypeCode[];
}

function buildInitialDraft(job?: JobDetailRecord | null): IntakeFormDraft {
  if (!job) {
    return {
      title: '',
      description: '',
      companyMode: 'new',
      existingCompanyId: '',
      existingCompanyName: '',
      newCompanyName: '',
      newCompanyWebsite: '',
      newCompanyLocation: '',
      newCompanyIndustry: '',
      salaryCurrency: 'HKD',
      salaryMin: '',
      salaryMax: '',
      location: '',
      postedDate: '',
      experienceMin: '',
      experienceMax: '',
      employmentTypeCodes: [],
    };
  }

  return {
    title: job.title ?? '',
    description: job.description ?? '',
    companyMode: job.company_id ? 'existing' : 'new',
    existingCompanyId: job.company_id ?? '',
    existingCompanyName: job.company_name ?? '',
    newCompanyName: job.company_name ?? '',
    newCompanyWebsite: job.company_website ?? '',
    newCompanyLocation: '',
    newCompanyIndustry: '',
    salaryCurrency: (job.salary_currency || 'HKD').toUpperCase(),
    salaryMin: typeof job.salary_min === 'number' ? String(job.salary_min) : '',
    salaryMax: typeof job.salary_max === 'number' ? String(job.salary_max) : '',
    location: job.location ?? '',
    postedDate: job.posted_date ? job.posted_date.slice(0, 10) : '',
    experienceMin:
      typeof job.experience_min_years === 'number'
        ? String(job.experience_min_years)
        : '',
    experienceMax:
      typeof job.experience_max_years === 'number'
        ? String(job.experience_max_years)
        : '',
    employmentTypeCodes: (job.employment_types ?? []).map(
      (item) => item.code as EmploymentTypeCode,
    ),
  };
}

function extractDuplicateToken(error: unknown): string | null {
  if (!error || typeof error !== 'object') return null;
  const candidate = error as {
    status?: number;
    details?: Record<string, unknown>;
    detail?: Record<string, unknown>;
  };
  if (candidate.status !== 409) return null;
  const token =
    candidate.details?.confirmation ??
    candidate.detail?.confirmation ??
    candidate.details?.duplicate_confirmation ??
    candidate.detail?.duplicate_confirmation;
  return typeof token === 'string' && token.length === 64 ? token : null;
}

export interface JobIntakeSheetProps {
  open: boolean;
  mode: 'add' | 'edit';
  editingJob?: JobDetailRecord | null;
  employmentTypeOptions?: EmploymentTypeOption[];
  onOpenChange: (open: boolean) => void;
  onSaved: (job: JobDetailRecord) => void;
  onCloseAutoFocus?: (event: Event) => void;
}

export function JobIntakeSheet({
  open,
  mode,
  editingJob,
  employmentTypeOptions,
  onOpenChange,
  onSaved,
  onCloseAutoFocus,
}: JobIntakeSheetProps) {
  const [prevOpen, setPrevOpen] = React.useState(open);
  const [openCycle, setOpenCycle] = React.useState(open ? 1 : 0);
  if (open !== prevOpen) {
    setPrevOpen(open);
    if (open) {
      setOpenCycle((prev) => prev + 1);
    }
  }

  // Only advance the reset key on open transitions so closing keeps Sheet mounted for focus restoration.
  const formKey = `${mode}:${editingJob?.id ?? 'new'}:${openCycle}`;

  return (
    <JobIntakeSheetBody
      key={formKey}
      open={open}
      mode={mode}
      editingJob={editingJob}
      employmentTypeOptions={employmentTypeOptions}
      onOpenChange={onOpenChange}
      onSaved={onSaved}
      onCloseAutoFocus={onCloseAutoFocus}
    />
  );
}

function JobIntakeSheetBody({
  open,
  mode,
  editingJob,
  employmentTypeOptions,
  onOpenChange,
  onSaved,
  onCloseAutoFocus,
}: JobIntakeSheetProps) {
  const initialDraft = React.useMemo(
    () => buildInitialDraft(mode === 'edit' ? editingJob : null),
    [editingJob, mode],
  );
  const initialSnapshot = React.useMemo(
    () => JSON.stringify(initialDraft),
    [initialDraft],
  );

  const [draft, setDraft] = React.useState<IntakeFormDraft>(initialDraft);
  const [companyQuery, setCompanyQuery] = React.useState(
    initialDraft.existingCompanyName,
  );
  const [validationError, setValidationError] = React.useState<string | null>(
    null,
  );
  const [duplicateToken, setDuplicateToken] = React.useState<string | null>(
    null,
  );
  const idempotencyKeyRef = React.useRef<string>(createIdempotencyKey());
  const savedSuccessfullyRef = React.useRef(false);
  const submitLockRef = React.useRef(false);

  const saveMutation = useSaveManualJobMutation();
  const registerExitGuard = React.useContext(ManualJobExitContext);

  const companyLookup = useCompanyLookupQuery(
    companyQuery,
    open && draft.companyMode === 'existing',
  );

  const isDirty =
    open &&
    !savedSuccessfullyRef.current &&
    JSON.stringify(draft) !== initialSnapshot;

  React.useEffect(() => {
    if (!open || !registerExitGuard) return undefined;
    return registerExitGuard(() => {
      if (savedSuccessfullyRef.current) return true;
      if (saveMutation.isPending || submitLockRef.current) {
        return window.confirm('A save is still in progress. Leave anyway?');
      }
      if (!isDirty) return true;
      return window.confirm('Discard unsaved job changes?');
    });
  }, [isDirty, open, registerExitGuard, saveMutation.isPending]);

  React.useEffect(() => {
    if (
      !open ||
      savedSuccessfullyRef.current ||
      (!isDirty && !saveMutation.isPending) ||
      typeof window === 'undefined'
    ) {
      return undefined;
    }
    const handleBeforeUnload = (event: BeforeUnloadEvent) => {
      if (savedSuccessfullyRef.current) return;
      event.preventDefault();
      event.returnValue = '';
    };
    window.addEventListener('beforeunload', handleBeforeUnload);
    return () => window.removeEventListener('beforeunload', handleBeforeUnload);
  }, [isDirty, open, saveMutation.isPending]);

  const handleOpenChange = (nextOpen: boolean) => {
    if (
      !nextOpen &&
      !savedSuccessfullyRef.current &&
      (saveMutation.isPending || submitLockRef.current)
    ) {
      return;
    }
    if (!nextOpen && !savedSuccessfullyRef.current && isDirty) {
      const confirmed = window.confirm('Discard unsaved job changes?');
      if (!confirmed) return;
    }
    onOpenChange(nextOpen);
  };

  const updateDraft = (patch: Partial<IntakeFormDraft>) => {
    setValidationError(null);
    setDuplicateToken(null);
    if (saveMutation.error) {
      saveMutation.reset();
    }
    idempotencyKeyRef.current = createIdempotencyKey();
    setDraft((prev) => ({ ...prev, ...patch }));
  };

  const toggleEmploymentType = (code: EmploymentTypeCode) => {
    const exists = draft.employmentTypeCodes.includes(code);
    updateDraft({
      employmentTypeCodes: exists
        ? draft.employmentTypeCodes.filter((item) => item !== code)
        : [...draft.employmentTypeCodes, code],
    });
  };

  const submitPayload = async (confirmToken?: string | null) => {
    if (submitLockRef.current || saveMutation.isPending) return;
    setValidationError(null);

    const trimmedTitle = draft.title.trim();
    if (!trimmedTitle) {
      saveMutation.reset();
      setValidationError('Job title is required.');
      return;
    }

    if (draft.companyMode === 'existing' && !draft.existingCompanyId) {
      saveMutation.reset();
      setValidationError('Select an existing company or switch to New Company.');
      return;
    }

    if (draft.companyMode === 'new' && !draft.newCompanyName.trim()) {
      saveMutation.reset();
      setValidationError('Company name is required.');
      return;
    }

    const parsedSalaryMin = parseStrictOptionalNonNegativeInt(draft.salaryMin);
    const parsedSalaryMax = parseStrictOptionalNonNegativeInt(draft.salaryMax);
    if (!parsedSalaryMin.valid || !parsedSalaryMax.valid) {
      saveMutation.reset();
      setValidationError('Salary bounds must be non-negative whole numbers.');
      return;
    }
    const salaryMin = parsedSalaryMin.value;
    const salaryMax = parsedSalaryMax.value;
    if (salaryMin !== null && salaryMax !== null && salaryMin > salaryMax) {
      saveMutation.reset();
      setValidationError('Minimum salary cannot exceed maximum salary.');
      return;
    }

    const parsedExpMin = parseStrictOptionalNonNegativeInt(draft.experienceMin);
    const parsedExpMax = parseStrictOptionalNonNegativeInt(draft.experienceMax);
    if (!parsedExpMin.valid || !parsedExpMax.valid) {
      saveMutation.reset();
      setValidationError('Experience years must be non-negative whole numbers.');
      return;
    }
    const expMin = parsedExpMin.value;
    const expMax = parsedExpMax.value;
    if (expMin !== null && expMax !== null && expMin > expMax) {
      saveMutation.reset();
      setValidationError('Minimum experience cannot exceed maximum experience.');
      return;
    }

    const payload: ManualJobCreatePayload = {
      title: trimmedTitle,
      company:
        draft.companyMode === 'existing'
          ? {
              mode: 'existing',
              company_id: draft.existingCompanyId,
            }
          : {
              mode: 'new',
              name: draft.newCompanyName.trim(),
              website: draft.newCompanyWebsite.trim() || null,
              location: draft.newCompanyLocation.trim() || null,
              industry: draft.newCompanyIndustry.trim() || null,
            },
      description: draft.description.trim() || null,
      salary_currency: draft.salaryCurrency || 'HKD',
      salary_min: salaryMin,
      salary_max: salaryMax,
      location: draft.location.trim() || null,
      employment_type_codes: draft.employmentTypeCodes,
      posted_date: draft.postedDate ? `${draft.postedDate}T00:00:00Z` : null,
      experience_min_years: expMin,
      experience_max_years: expMax,
      duplicate_confirmation: confirmToken ?? null,
    };

    submitLockRef.current = true;
    try {
      const saved = await saveMutation.mutateAsync({
        mode,
        jobId: editingJob?.id,
        idempotencyKey: idempotencyKeyRef.current,
        payload,
      });
      savedSuccessfullyRef.current = true;
      onSaved(saved);
      onOpenChange(false);
    } catch (error) {
      const dupToken = extractDuplicateToken(error);
      if (dupToken) {
        setDuplicateToken(dupToken);
      }
    } finally {
      submitLockRef.current = false;
    }
  };

  const handleSubmit = (event: React.FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    void submitPayload(null);
  };

  const submitError = saveMutation.error
    ? extractRequestError(saveMutation.error, 'Could not save job.')
    : null;

  const employmentChoices =
    employmentTypeOptions && employmentTypeOptions.length > 0
      ? employmentTypeOptions
      : FALLBACK_EMPLOYMENT_TYPES;

  return (
    <Sheet open={open} onOpenChange={handleOpenChange}>
      <SheetContent
        side="right"
        className="flex flex-col overflow-hidden sm:max-w-xl"
        onCloseAutoFocus={onCloseAutoFocus}
      >
        <SheetHeader>
          <div className="flex items-center gap-2">
            <SheetTitle>
              {mode === 'edit' ? 'Edit Job' : 'Add Job'}
            </SheetTitle>
            {isDirty && <Badge variant="warning">Unsaved changes</Badge>}
          </div>
          <SheetDescription>
            {mode === 'edit'
              ? 'Update operator-authored fields for this manual job posting.'
              : 'Add a manual job posting to the workspace.'}
          </SheetDescription>
        </SheetHeader>

        <form
          id="jobs-intake-form"
          onSubmit={handleSubmit}
          className="flex flex-1 flex-col gap-4 overflow-y-auto pr-1"
        >
          {validationError && (
            <div
              role="alert"
              className="flex items-center gap-2 rounded-md border border-status-danger/40 bg-status-danger/10 px-3 py-2 text-xs text-status-danger"
            >
              <AlertCircle className="h-4 w-4 shrink-0" aria-hidden="true" />
              <span className="min-w-0 flex-1 break-words">{validationError}</span>
            </div>
          )}

          {submitError && (
            <div
              role="alert"
              className="flex flex-col gap-2 rounded-md border border-status-danger/40 bg-status-danger/10 p-3 text-xs"
            >
              <div className="flex items-start gap-2 text-ink-primary">
                <AlertCircle
                  className="mt-0.5 h-4 w-4 shrink-0 text-status-danger"
                  aria-hidden="true"
                />
                <span className="min-w-0 flex-1 break-words">{submitError.message}</span>
              </div>
              {duplicateToken ? (
                <div>
                  <Button
                    type="button"
                    variant="secondary"
                    size="sm"
                    disabled={saveMutation.isPending}
                    onClick={() => void submitPayload(duplicateToken)}
                  >
                    Save Anyway
                  </Button>
                </div>
              ) : (
                <div>
                  <Button
                    type="button"
                    variant="secondary"
                    size="sm"
                    disabled={saveMutation.isPending}
                    onClick={() => void submitPayload(null)}
                  >
                    Retry Save
                  </Button>
                </div>
              )}
              {submitError.requestId && (
                <TechnicalDetails>
                  <span className="block break-all font-mono">
                    Diagnostic ID: {submitError.requestId}
                  </span>
                </TechnicalDetails>
              )}
            </div>
          )}

          {/* Title */}
          <div className="flex flex-col gap-1.5">
            <label
              htmlFor="intake-job-title"
              className="text-xs font-semibold text-ink-secondary"
            >
              Job Title *
            </label>
            <Input
              id="intake-job-title"
              required
              placeholder="e.g. Senior Backend Engineer (Python)"
              value={draft.title}
              onChange={(event) => updateDraft({ title: event.target.value })}
            />
          </div>

          {/* Company mode switch */}
          <div className="flex flex-col gap-2 rounded-md border border-border-subtle bg-surface-0/60 p-3">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <span className="text-xs font-semibold text-ink-secondary">
                Company *
              </span>
              <div
                role="group"
                aria-label="Company entry mode"
                className="flex gap-1"
              >
                <button
                  type="button"
                  aria-pressed={draft.companyMode === 'existing'}
                  onClick={() => updateDraft({ companyMode: 'existing' })}
                  className={cn(
                    'h-7 min-h-7 rounded border px-2.5 py-0 text-xs font-medium',
                    draft.companyMode === 'existing'
                      ? 'border-brand/50 bg-brand/20 text-brand'
                      : 'border-border-subtle bg-surface-1 text-ink-secondary hover:text-ink-primary',
                  )}
                >
                  Existing Company
                </button>
                <button
                  type="button"
                  aria-pressed={draft.companyMode === 'new'}
                  onClick={() => updateDraft({ companyMode: 'new' })}
                  className={cn(
                    'h-7 min-h-7 rounded border px-2.5 py-0 text-xs font-medium',
                    draft.companyMode === 'new'
                      ? 'border-brand/50 bg-brand/20 text-brand'
                      : 'border-border-subtle bg-surface-1 text-ink-secondary hover:text-ink-primary',
                  )}
                >
                  New Company
                </button>
              </div>
            </div>

            {draft.companyMode === 'existing' ? (
              <div className="flex flex-col gap-2">
                <Input
                  id="intake-existing-company-search"
                  aria-label="Search existing company"
                  placeholder="Type company name..."
                  value={companyQuery}
                  onChange={(event) => setCompanyQuery(event.target.value)}
                />
                {draft.existingCompanyId && (
                  <div className="text-xs text-status-success">
                    Selected: {draft.existingCompanyName || draft.existingCompanyId}
                  </div>
                )}
                {companyLookup.isError && (
                  <div
                    role="alert"
                    className="flex flex-wrap items-center justify-between gap-2 rounded border border-status-danger/40 bg-status-danger/10 px-2.5 py-1.5 text-xs text-ink-primary"
                  >
                    <span className="min-w-0 flex-1 break-words">
                      {extractRequestError(
                        companyLookup.error,
                        'Could not search companies.',
                      ).message}
                    </span>
                    <Button
                      type="button"
                      size="sm"
                      variant="secondary"
                      className="shrink-0"
                      disabled={companyLookup.isFetching}
                      onClick={() => void companyLookup.refetch()}
                    >
                      Retry
                    </Button>
                  </div>
                )}
                {(companyLookup.data ?? []).length > 0 && (
                  <div className="max-h-36 overflow-y-auto rounded border border-border-subtle bg-surface-1 p-1">
                    {(companyLookup.data ?? []).map((company) => {
                      const active = draft.existingCompanyId === company.id;
                      return (
                        <button
                          key={company.id}
                          type="button"
                          onClick={() => {
                            setCompanyQuery(company.name);
                            updateDraft({
                              existingCompanyId: company.id,
                              existingCompanyName: company.name,
                            });
                          }}
                          className={cn(
                            'flex min-h-7 w-full items-center gap-2 rounded border-0 px-2 py-1 text-left text-xs',
                            active
                              ? 'bg-brand/15 text-brand'
                              : 'bg-transparent text-ink-primary hover:bg-surface-2',
                          )}
                        >
                          <Check
                            className={cn(
                              'h-3.5 w-3.5 shrink-0',
                              active ? 'opacity-100' : 'opacity-0',
                            )}
                            aria-hidden="true"
                          />
                          <span className="truncate">{company.name}</span>
                        </button>
                      );
                    })}
                  </div>
                )}
              </div>
            ) : (
              <div className="grid gap-2 sm:grid-cols-2">
                <div className="flex flex-col gap-1 sm:col-span-2">
                  <label
                    htmlFor="intake-company-name"
                    className="text-xs text-ink-secondary"
                  >
                    Company Name *
                  </label>
                  <Input
                    id="intake-company-name"
                    placeholder="e.g. Acme Robotics"
                    value={draft.newCompanyName}
                    onChange={(event) =>
                      updateDraft({ newCompanyName: event.target.value })
                    }
                  />
                </div>
                <div className="flex flex-col gap-1">
                  <label
                    htmlFor="intake-company-website"
                    className="text-xs text-ink-secondary"
                  >
                    Company Website
                  </label>
                  <Input
                    id="intake-company-website"
                    placeholder="https://example.com"
                    value={draft.newCompanyWebsite}
                    onChange={(event) =>
                      updateDraft({ newCompanyWebsite: event.target.value })
                    }
                  />
                </div>
                <div className="flex flex-col gap-1">
                  <label
                    htmlFor="intake-company-location"
                    className="text-xs text-ink-secondary"
                  >
                    Company Location
                  </label>
                  <Input
                    id="intake-company-location"
                    placeholder="Hong Kong / Singapore"
                    value={draft.newCompanyLocation}
                    onChange={(event) =>
                      updateDraft({ newCompanyLocation: event.target.value })
                    }
                  />
                </div>
              </div>
            )}
          </div>

          {/* Description */}
          <div className="flex flex-col gap-1.5">
            <label
              htmlFor="intake-job-description"
              className="text-xs font-semibold text-ink-secondary"
            >
              Description
            </label>
            <textarea
              id="intake-job-description"
              rows={5}
              placeholder="Role responsibilities, requirements, and tech stack..."
              value={draft.description}
              onChange={(event) =>
                updateDraft({ description: event.target.value })
              }
              className="w-full rounded-md border border-border-strong bg-surface-0 px-3 py-2 text-sm text-ink-primary placeholder:text-ink-muted focus-visible:border-brand focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-brand/40"
            />
          </div>

          {/* Salary & Location */}
          <div className="grid gap-3 sm:grid-cols-3">
            <div className="flex flex-col gap-1">
              <label
                htmlFor="intake-salary-currency"
                className="text-xs font-semibold text-ink-secondary"
              >
                Currency
              </label>
              <NativeSelect
                id="intake-salary-currency"
                value={draft.salaryCurrency}
                onChange={(event) =>
                  updateDraft({ salaryCurrency: event.target.value })
                }
              >
                {!MANUAL_CURRENCIES.includes(draft.salaryCurrency) && (
                  <option value={draft.salaryCurrency}>
                    {draft.salaryCurrency}
                  </option>
                )}
                {MANUAL_CURRENCIES.map((currency) => (
                  <option key={currency} value={currency}>
                    {currency}
                  </option>
                ))}
              </NativeSelect>
            </div>
            <div className="flex flex-col gap-1">
              <label
                htmlFor="intake-salary-min"
                className="text-xs font-semibold text-ink-secondary"
              >
                Min Salary
              </label>
              <Input
                id="intake-salary-min"
                type="number"
                min={0}
                placeholder="50000"
                value={draft.salaryMin}
                onChange={(event) =>
                  updateDraft({ salaryMin: event.target.value })
                }
              />
            </div>
            <div className="flex flex-col gap-1">
              <label
                htmlFor="intake-salary-max"
                className="text-xs font-semibold text-ink-secondary"
              >
                Max Salary
              </label>
              <Input
                id="intake-salary-max"
                type="number"
                min={0}
                placeholder="80000"
                value={draft.salaryMax}
                onChange={(event) =>
                  updateDraft({ salaryMax: event.target.value })
                }
              />
            </div>
          </div>

          <div className="grid gap-3 sm:grid-cols-2">
            <div className="flex flex-col gap-1">
              <label
                htmlFor="intake-location"
                className="text-xs font-semibold text-ink-secondary"
              >
                Location
              </label>
              <Input
                id="intake-location"
                placeholder="Central, Hong Kong"
                value={draft.location}
                onChange={(event) =>
                  updateDraft({ location: event.target.value })
                }
              />
            </div>
            <div className="flex flex-col gap-1">
              <label
                htmlFor="intake-posted-date"
                className="text-xs font-semibold text-ink-secondary"
              >
                Posted Date
              </label>
              <Input
                id="intake-posted-date"
                type="date"
                value={draft.postedDate}
                onChange={(event) =>
                  updateDraft({ postedDate: event.target.value })
                }
              />
            </div>
          </div>

          {/* Experience */}
          <div className="grid gap-3 sm:grid-cols-2">
            <div className="flex flex-col gap-1">
              <label
                htmlFor="intake-exp-min"
                className="text-xs font-semibold text-ink-secondary"
              >
                Experience Min (yrs)
              </label>
              <Input
                id="intake-exp-min"
                type="number"
                min={0}
                placeholder="3"
                value={draft.experienceMin}
                onChange={(event) =>
                  updateDraft({ experienceMin: event.target.value })
                }
              />
            </div>
            <div className="flex flex-col gap-1">
              <label
                htmlFor="intake-exp-max"
                className="text-xs font-semibold text-ink-secondary"
              >
                Experience Max (yrs)
              </label>
              <Input
                id="intake-exp-max"
                type="number"
                min={0}
                placeholder="7"
                value={draft.experienceMax}
                onChange={(event) =>
                  updateDraft({ experienceMax: event.target.value })
                }
              />
            </div>
          </div>

          {/* Employment Types */}
          <div className="flex flex-col gap-1.5">
            <span className="text-xs font-semibold text-ink-secondary">
              Employment Types
            </span>
            <div className="flex flex-wrap gap-1.5">
              {employmentChoices.map((option) => {
                const code = option.code as EmploymentTypeCode;
                const active = draft.employmentTypeCodes.includes(code);
                return (
                  <button
                    key={code}
                    type="button"
                    aria-pressed={active}
                    onClick={() => toggleEmploymentType(code)}
                    className={cn(
                      'inline-flex h-7 min-h-7 items-center rounded-full border px-2.5 py-0 text-xs font-medium',
                      active
                        ? 'border-brand/50 bg-brand/20 text-brand'
                        : 'border-border-subtle bg-surface-0 text-ink-secondary hover:text-ink-primary',
                    )}
                  >
                    {option.label}
                  </button>
                );
              })}
            </div>
          </div>
        </form>

        <SheetFooter>
          <Button
            type="button"
            variant="secondary"
            disabled={saveMutation.isPending}
            onClick={() => handleOpenChange(false)}
          >
            Cancel
          </Button>
          <Button
            type="submit"
            form="jobs-intake-form"
            variant="primary"
            disabled={saveMutation.isPending}
          >
            {saveMutation.isPending
              ? 'Saving...'
              : mode === 'edit'
                ? 'Save Changes'
                : 'Save Job'}
          </Button>
        </SheetFooter>
      </SheetContent>
    </Sheet>
  );
}
