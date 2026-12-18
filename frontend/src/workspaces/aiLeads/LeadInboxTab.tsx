import { getSafeHttpUrl } from '@/lib/externalUrl';
import * as React from 'react';
import {
  AlertCircle,
  Building2,
  Check,
  CheckCircle2,
  ChevronLeft,
  ChevronRight,
  ExternalLink,
  Link2,
  Loader2,
  MapPin,
  Plus,
  RefreshCw,
  Search,
  Sparkles,
  User,
  X,
  XCircle,
} from 'lucide-react';
import {
  Badge,
  Button,
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  Input,
  NativeSelect,
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
  Switch,
} from '@/components/ui';
import { cn } from '@/lib/utils';
import {
  useDismissLeadMutation,
  useIngestSocialPostsMutation,
  useLeadAutoPromoteQuery,
  useLeadDiscoveryProvidersQuery,
  useLeadsQuery,
  useMatchEmployerSearchQuery,
  usePromoteLeadMutation,
  useTriggerLeadTriageMutation,
  useUpdateLeadAutoPromoteMutation,
} from './useAiLeads';
import {
  extractApiError,
  formatSourceSiteLabel,
  type EmployerSearchMatch,
  type LeadDiscoveryProviderName,
  type LeadPromoteRequest,
  type LeadStatus,
  type LeadTriageTriggerResponse,
  type ManualSocialPostIngestResponse,
  type SocialHiringLead,
} from './types';
import { SocialCapturePanel } from './SocialCapturePanel';

function formatConfidencePercent(confidence: number): string {
  const clamped = Math.max(0, Math.min(1, Number(confidence) || 0));
  return `${Math.round(clamped * 100)}%`;
}

function formatLeadSalary(lead: SocialHiringLead): string | null {
  if (lead.salary_range && lead.salary_range.trim()) {
    return lead.salary_range.trim();
  }
  const currency = lead.salary_currency || '';
  if (lead.salary_min != null && lead.salary_max != null) {
    return `${currency} ${lead.salary_min.toLocaleString()} – ${lead.salary_max.toLocaleString()}`.trim();
  }
  if (lead.salary_min != null) {
    return `${currency} ${lead.salary_min.toLocaleString()}+`.trim();
  }
  if (lead.salary_max != null) {
    return `Up to ${currency} ${lead.salary_max.toLocaleString()}`.trim();
  }
  return null;
}

interface LeadReviewDraft {
  title: string;
  company_name: string;
  country_code: string;
  location: string;
  salary_range: string;
  application_cta: string;
  description: string;
  matched_company_id: string | null;
  matched_canonical_employer_id: string | null;
}

function createInitialDraft(lead: SocialHiringLead): LeadReviewDraft {
  return {
    title: lead.title ?? '',
    company_name: lead.company_name ?? '',
    country_code: lead.country_code ?? '',
    location: lead.location ?? '',
    salary_range: lead.salary_range ?? '',
    application_cta: lead.hiring_contact_evidence?.application_cta ?? '',
    description: lead.description ?? '',
    matched_company_id: lead.matched_company_id ?? null,
    matched_canonical_employer_id: lead.matched_canonical_employer_id ?? null,
  };
}

function computeModifiedLeadOverrides(
  initial: LeadReviewDraft,
  current: LeadReviewDraft,
): LeadPromoteRequest {
  const overrides: LeadPromoteRequest = {};

  const assignIfChanged = <K extends keyof LeadReviewDraft>(
    key: K,
    normalize?: (val: string) => string | null,
  ) => {
    const prevVal = initial[key];
    const nextVal = current[key];
    if (prevVal === nextVal) return;

    if (typeof nextVal === 'string') {
      const normalized = normalize ? normalize(nextVal) : nextVal.trim() || null;
      const prevNormalized =
        typeof prevVal === 'string'
          ? normalize
            ? normalize(prevVal)
            : prevVal.trim() || null
          : prevVal;
      if (normalized !== prevNormalized) {
        (overrides as Record<string, unknown>)[key] = normalized;
      }
    } else {
      (overrides as Record<string, unknown>)[key] = nextVal;
    }
  };

  assignIfChanged('title', (v) => v.trim());
  assignIfChanged('company_name');
  assignIfChanged('country_code', (v) => v.trim().toUpperCase() || null);
  assignIfChanged('location');
  assignIfChanged('salary_range');
  assignIfChanged('application_cta');
  assignIfChanged('description');
  assignIfChanged('matched_company_id');
  assignIfChanged('matched_canonical_employer_id');

  return overrides;
}

interface LeadReviewSheetProps {
  lead: SocialHiringLead | null;
  open: boolean;
  onOpenChange: (open: boolean) => void;
  isPromoting: boolean;
  errorMessage: string | null;
  onPromote: (leadId: string, overrides: LeadPromoteRequest) => void;
}

function LeadReviewSheet({
  lead,
  open,
  onOpenChange,
  isPromoting,
  errorMessage,
  onPromote,
}: LeadReviewSheetProps) {
  const initialDraft = React.useMemo(
    () => (lead ? createInitialDraft(lead) : null),
    [lead],
  );
  const [draft, setDraft] = React.useState<LeadReviewDraft | null>(
    initialDraft,
  );
  const [employerSearch, setEmployerSearch] = React.useState('');
  const [selectedEmployerName, setSelectedEmployerName] = React.useState<
    string | null
  >(null);

  React.useEffect(() => {
    if (lead) {
      setDraft(createInitialDraft(lead));
      setEmployerSearch('');
      setSelectedEmployerName(
        lead.matched_employer_name ?? lead.company_name ?? null,
      );
    }
  }, [lead]);

  const employerSearchQuery = useMatchEmployerSearchQuery(
    employerSearch,
    open && Boolean(lead),
  );

  if (!lead || !draft || !initialDraft) {
    return null;
  }

  const modifiedOverrides = computeModifiedLeadOverrides(initialDraft, draft);
  const modifiedCount = Object.keys(modifiedOverrides).length;

  const handleSelectEmployer = (match: EmployerSearchMatch) => {
    const canonicalId =
      'canonical_employer_id' in match
        ? (match.canonical_employer_id ?? null)
        : null;
    const canonicalName =
      'canonical_employer_name' in match
        ? match.canonical_employer_name
        : null;
    setDraft((prev) =>
      prev
        ? {
            ...prev,
            matched_company_id: match.id,
            matched_canonical_employer_id: canonicalId,
          }
        : prev,
    );
    setSelectedEmployerName(canonicalName || match.name);
  };

  const hasMatchedEmployer = Boolean(
    draft.matched_company_id || draft.matched_canonical_employer_id,
  );

  const handleClearEmployer = () => {
    setDraft((prev) =>
      prev
        ? {
            ...prev,
            matched_company_id: null,
            matched_canonical_employer_id: null,
          }
        : prev,
    );
    setSelectedEmployerName(null);
  };

  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent
        side="right"
        className="flex h-full flex-col overflow-y-auto"
      >
        <SheetHeader>
          <SheetTitle>Review &amp; Promote Lead</SheetTitle>
          <SheetDescription>
            Edit fields only when correcting extracted data. Untouched AI fields
            remain enrichable after promotion.
          </SheetDescription>
        </SheetHeader>

        <div className="flex flex-1 flex-col gap-4 overflow-y-auto pr-1">
          {/* Employer Matching */}
          <div className="flex flex-col gap-2 rounded-lg border border-border-subtle bg-surface-0/70 p-3.5">
            <div className="flex items-center justify-between gap-2">
              <label
                htmlFor="lead-match-employer-search"
                className="text-xs font-semibold uppercase tracking-wider text-ink-secondary"
              >
                Match Employer
              </label>
              {hasMatchedEmployer && (
                <button
                  type="button"
                  onClick={handleClearEmployer}
                  className="inline-flex items-center gap-1 text-xs text-ink-muted hover:text-ink-primary cursor-pointer"
                >
                  <X className="h-3 w-3" aria-hidden="true" />
                  Clear match
                </button>
              )}
            </div>

            {hasMatchedEmployer && (
              <div className="flex items-center gap-2 rounded-md border border-brand/30 bg-brand/10 px-2.5 py-1.5 text-xs text-ink-primary">
                <Building2 className="h-3.5 w-3.5 text-brand" aria-hidden="true" />
                <span className="font-medium">
                  Matched:{' '}
                  {selectedEmployerName ||
                    draft.matched_company_id ||
                    draft.matched_canonical_employer_id}
                </span>
              </div>
            )}

            <div className="relative">
              <Search
                className="pointer-events-none absolute top-2.5 left-2.5 h-4 w-4 text-ink-muted"
                aria-hidden="true"
              />
              <Input
                id="lead-match-employer-search"
                value={employerSearch}
                onChange={(event) => setEmployerSearch(event.target.value)}
                placeholder="Search companies to link employer..."
                className="pl-8"
              />
            </div>

            {employerSearch.trim().length > 0 && (
              <div className="max-h-36 overflow-y-auto rounded-md border border-border-subtle bg-surface-1">
                {employerSearchQuery.isLoading ? (
                  <div className="flex items-center gap-2 p-2.5 text-xs text-ink-secondary">
                    <Loader2
                      className="h-3.5 w-3.5 animate-spin"
                      aria-hidden="true"
                    />
                    <span>Searching companies...</span>
                  </div>
                ) : (employerSearchQuery.data ?? []).length === 0 ? (
                  <p className="p-2.5 text-xs text-ink-muted">
                    No matching companies found.
                  </p>
                ) : (
                  <ul className="divide-y divide-border-subtle">
                    {(employerSearchQuery.data ?? []).map((match) => {
                      const isSelected = draft.matched_company_id === match.id;
                      return (
                        <li key={match.id}>
                          <button
                            type="button"
                            onClick={() => handleSelectEmployer(match)}
                            className={cn(
                              'flex w-full items-center justify-between gap-2 px-3 py-2 text-left text-xs transition-colors hover:bg-surface-2 cursor-pointer',
                              isSelected && 'bg-brand/10 text-brand',
                            )}
                          >
                            <div>
                              <div className="font-medium text-ink-primary">
                                {('canonical_employer_name' in match
                                  ? match.canonical_employer_name
                                  : null) || match.name}
                              </div>
                              {match.location && (
                                <div className="text-[11px] text-ink-muted">
                                  {match.location}
                                </div>
                              )}
                            </div>
                            <div className="flex items-center gap-1.5">
                              {'employer_kind' in match &&
                                match.employer_kind && (
                                  <Badge
                                    variant={
                                      match.employer_kind === 'direct'
                                        ? 'success'
                                        : 'warning'
                                    }
                                  >
                                    {match.employer_kind === 'direct'
                                      ? 'Direct'
                                      : 'Agency'}
                                  </Badge>
                                )}
                              {isSelected && (
                                <Check
                                  className="h-3.5 w-3.5 text-brand"
                                  aria-hidden="true"
                                />
                              )}
                            </div>
                          </button>
                        </li>
                      );
                    })}
                  </ul>
                )}
              </div>
            )}
          </div>

          {/* Role Fields */}
          <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
            <div className="flex flex-col gap-1 sm:col-span-2">
              <label
                htmlFor="lead-edit-title"
                className="text-xs font-medium text-ink-secondary"
              >
                Role Title
              </label>
              <Input
                id="lead-edit-title"
                value={draft.title}
                onChange={(event) =>
                  setDraft({ ...draft, title: event.target.value })
                }
              />
            </div>

            <div className="flex flex-col gap-1">
              <label
                htmlFor="lead-edit-company"
                className="text-xs font-medium text-ink-secondary"
              >
                Company Name
              </label>
              <Input
                id="lead-edit-company"
                value={draft.company_name}
                onChange={(event) =>
                  setDraft({ ...draft, company_name: event.target.value })
                }
              />
            </div>

            <div className="flex flex-col gap-1">
              <label
                htmlFor="lead-edit-country"
                className="text-xs font-medium text-ink-secondary"
              >
                Country Code
              </label>
              <Input
                id="lead-edit-country"
                value={draft.country_code}
                placeholder="HK or SG"
                onChange={(event) =>
                  setDraft({ ...draft, country_code: event.target.value })
                }
              />
            </div>

            <div className="flex flex-col gap-1">
              <label
                htmlFor="lead-edit-location"
                className="text-xs font-medium text-ink-secondary"
              >
                Location
              </label>
              <Input
                id="lead-edit-location"
                value={draft.location}
                onChange={(event) =>
                  setDraft({ ...draft, location: event.target.value })
                }
              />
            </div>

            <div className="flex flex-col gap-1">
              <label
                htmlFor="lead-edit-salary"
                className="text-xs font-medium text-ink-secondary"
              >
                Salary Range
              </label>
              <Input
                id="lead-edit-salary"
                value={draft.salary_range}
                onChange={(event) =>
                  setDraft({ ...draft, salary_range: event.target.value })
                }
              />
            </div>

            <div className="flex flex-col gap-1 sm:col-span-2">
              <label
                htmlFor="lead-edit-cta"
                className="text-xs font-medium text-ink-secondary"
              >
                Application CTA
              </label>
              <Input
                id="lead-edit-cta"
                value={draft.application_cta}
                onChange={(event) =>
                  setDraft({ ...draft, application_cta: event.target.value })
                }
              />
            </div>

            <div className="flex flex-col gap-1 sm:col-span-2">
              <label
                htmlFor="lead-edit-description"
                className="text-xs font-medium text-ink-secondary"
              >
                Role Summary
              </label>
              <textarea
                id="lead-edit-description"
                rows={4}
                value={draft.description}
                onChange={(event) =>
                  setDraft({ ...draft, description: event.target.value })
                }
                className="w-full rounded-md border border-border-strong bg-surface-0 px-3 py-2 text-sm text-ink-primary placeholder:text-ink-muted focus-visible:border-brand focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-brand/40"
              />
            </div>
          </div>

          <p className="text-xs text-ink-muted">
            {modifiedCount === 0
              ? 'No fields modified — all AI-extracted values remain enrichable.'
              : `${modifiedCount} modified field${modifiedCount === 1 ? '' : 's'} will lock as operator-authored facts.`}
          </p>

          {errorMessage && (
            <div
              role="alert"
              className="flex items-center gap-2 rounded-md border border-status-danger/40 bg-status-danger/10 px-3 py-2 text-xs text-ink-primary"
            >
              <AlertCircle
                className="h-4 w-4 shrink-0 text-status-danger"
                aria-hidden="true"
              />
              <span>{errorMessage}</span>
            </div>
          )}
        </div>

        <SheetFooter>
          <Button
            variant="secondary"
            onClick={() => onOpenChange(false)}
            disabled={isPromoting}
          >
            Cancel
          </Button>
          <Button
            variant="primary"
            disabled={isPromoting}
            onClick={() => onPromote(lead.id, modifiedOverrides)}
          >
            {isPromoting ? (
              <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
            ) : (
              <CheckCircle2 className="h-4 w-4" aria-hidden="true" />
            )}
            Promote to Jobs
          </Button>
        </SheetFooter>
      </SheetContent>
    </Sheet>
  );
}

const STATUS_OPTIONS: ReadonlyArray<{ value: LeadStatus; label: string }> = [
  { value: 'pending_review', label: 'Pending Review' },
  { value: 'promoted', label: 'Promoted' },
  { value: 'dismissed', label: 'Dismissed' },
];

const LEADS_PAGE_SIZE = 20;

const PROVIDER_LABELS: Record<string, string> = {
  linkedin_cdp: 'Local LinkedIn CDP',
  serper: 'Serper',
  brave: 'Brave',
  apify: 'Apify',
};

interface ImportPostDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  onSuccess: (summary: ManualSocialPostIngestResponse) => void;
}

function ImportPostDialog({
  open,
  onOpenChange,
  onSuccess,
}: ImportPostDialogProps) {
  const ingestMutation = useIngestSocialPostsMutation();
  const [postUrl, setPostUrl] = React.useState('');
  const [rawText, setRawText] = React.useState('');
  const [authorName, setAuthorName] = React.useState('');
  const [authorHeadline, setAuthorHeadline] = React.useState('');
  const [validationError, setValidationError] = React.useState<string | null>(
    null,
  );
  const [skippedWarning, setSkippedWarning] = React.useState<string | null>(
    null,
  );

  React.useEffect(() => {
    if (open) {
      setValidationError(null);
      setSkippedWarning(null);
      ingestMutation.reset();
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [open]);

  const resetForm = () => {
    setPostUrl('');
    setRawText('');
    setAuthorName('');
    setAuthorHeadline('');
    setValidationError(null);
    setSkippedWarning(null);
  };

  const handleSubmit = (event: React.FormEvent) => {
    event.preventDefault();
    setValidationError(null);
    setSkippedWarning(null);

    const trimmedUrl = postUrl.trim();
    const trimmedText = rawText.trim();
    if (!trimmedUrl && !trimmedText) {
      setValidationError(
        'Provide a LinkedIn post URL or paste the hiring post text.',
      );
      return;
    }

    const effectiveUrl = trimmedUrl || 'manual://pasted-hiring-post';
    ingestMutation.mutate(
      {
        posts: [
          {
            post_url: effectiveUrl,
            raw_text: trimmedText || null,
            author_name: authorName.trim() || null,
            author_headline: authorHeadline.trim() || null,
          },
        ],
        run_triage: true,
      },
      {
        onSuccess: (response) => {
          if (
            response.ingested_count === 0 &&
            response.skipped &&
            response.skipped.length > 0
          ) {
            setSkippedWarning(
              response.skipped[0].message ||
                'Could not fetch post content automatically. Paste the post text directly below.',
            );
            return;
          }
          onSuccess(response);
          resetForm();
          onOpenChange(false);
        },
      },
    );
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-lg">
        <DialogHeader>
          <DialogTitle>Import LinkedIn Hiring Post</DialogTitle>
          <DialogDescription>
            Paste a public LinkedIn post URL or hiring post text to ingest and
            extract structured leads immediately.
          </DialogDescription>
        </DialogHeader>

        <form onSubmit={handleSubmit} className="flex flex-col gap-3">
          <div className="flex flex-col gap-1">
            <label
              htmlFor="import-post-url"
              className="text-xs font-medium text-ink-secondary"
            >
              LinkedIn Post URL
            </label>
            <Input
              id="import-post-url"
              value={postUrl}
              onChange={(event) => setPostUrl(event.target.value)}
              placeholder="https://www.linkedin.com/posts/..."
            />
          </div>

          <div className="flex flex-col gap-1">
            <label
              htmlFor="import-post-text"
              className="text-xs font-medium text-ink-secondary"
            >
              Hiring Post Text (optional if URL is public)
            </label>
            <textarea
              id="import-post-text"
              rows={5}
              value={rawText}
              onChange={(event) => setRawText(event.target.value)}
              placeholder="Paste hiring post details, role requirements, salary, and contact CTA..."
              className="w-full rounded-md border border-border-strong bg-surface-0 px-3 py-2 text-sm text-ink-primary placeholder:text-ink-muted focus-visible:border-brand focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-brand/40"
            />
          </div>

          <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
            <div className="flex flex-col gap-1">
              <label
                htmlFor="import-post-author"
                className="text-xs font-medium text-ink-secondary"
              >
                Author Name (optional)
              </label>
              <Input
                id="import-post-author"
                value={authorName}
                onChange={(event) => setAuthorName(event.target.value)}
                placeholder="e.g. Grace Wong"
              />
            </div>

            <div className="flex flex-col gap-1">
              <label
                htmlFor="import-post-headline"
                className="text-xs font-medium text-ink-secondary"
              >
                Author Headline (optional)
              </label>
              <Input
                id="import-post-headline"
                value={authorHeadline}
                onChange={(event) => setAuthorHeadline(event.target.value)}
                placeholder="e.g. Engineering Manager at Acme"
              />
            </div>
          </div>

          {(validationError || skippedWarning || ingestMutation.isError) && (
            <div
              role="alert"
              className="flex items-start gap-2 rounded-md border border-status-danger/40 bg-status-danger/10 px-3 py-2 text-xs text-ink-primary"
            >
              <AlertCircle
                className="mt-0.5 h-4 w-4 shrink-0 text-status-danger"
                aria-hidden="true"
              />
              <span>
                {validationError ||
                  skippedWarning ||
                  extractApiError(ingestMutation.error).message}
              </span>
            </div>
          )}

          <DialogFooter className="pt-1">
            <Button
              type="button"
              variant="secondary"
              disabled={ingestMutation.isPending}
              onClick={() => onOpenChange(false)}
            >
              Cancel
            </Button>
            <Button
              type="submit"
              variant="primary"
              disabled={ingestMutation.isPending}
            >
              {ingestMutation.isPending ? (
                <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
              ) : (
                <Sparkles className="h-4 w-4" aria-hidden="true" />
              )}
              Import &amp; Extract Leads
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}

function formatTriageFeedback(result: LeadTriageTriggerResponse): string {
  if (result.status === 'queued' && result.triggered) {
    return `Discovery & triage queued via Prefect (${result.provider || 'default'}).`;
  }
  if (result.status === 'not_dispatched') {
    const reason =
      'reason' in result && typeof result.reason === 'string'
        ? result.reason
        : null;
    return reason || 'Triage dispatch was skipped.';
  }
  const created = 'leads_created' in result ? (result.leads_created ?? 0) : 0;
  const promoted =
    'auto_promoted_count' in result ? (result.auto_promoted_count ?? 0) : 0;
  return `Triage completed (${result.provider || 'inline'}): ${created} lead${created === 1 ? '' : 's'} extracted${promoted > 0 ? `, ${promoted} auto-promoted` : ''}.`;
}

export function LeadInboxTab() {
  const [statusFilter, setStatusFilter] =
    React.useState<LeadStatus>('pending_review');
  const [page, setPage] = React.useState(1);
  const [reviewLead, setReviewLead] = React.useState<SocialHiringLead | null>(
    null,
  );
  const [sheetOpen, setSheetOpen] = React.useState(false);
  const [importOpen, setImportOpen] = React.useState(false);
  const [triageQuery, setTriageQuery] = React.useState('');
  const [triageProvider, setTriageProvider] = React.useState<
    'auto' | LeadDiscoveryProviderName
  >('auto');
  const [collectionNotice, setCollectionNotice] = React.useState<{
    message: string;
    prefectUrl?: string | null;
  } | null>(null);

  const leadsQuery = useLeadsQuery({
    status: statusFilter,
    page,
    pageSize: LEADS_PAGE_SIZE,
  });
  const providersQuery = useLeadDiscoveryProvidersQuery();
  const autoPromoteQuery = useLeadAutoPromoteQuery();
  const updateAutoPromoteMutation = useUpdateLeadAutoPromoteMutation();
  const promoteMutation = usePromoteLeadMutation();
  const dismissMutation = useDismissLeadMutation();
  const triggerTriageMutation = useTriggerLeadTriageMutation();

  const autoPromoteEnabled =
    autoPromoteQuery.data ??
    leadsQuery.data?.auto_promote_high_confidence_leads ??
    false;

  const counts = leadsQuery.data?.counts_by_status ?? {
    pending_review: 0,
    promoted: 0,
    dismissed: 0,
  };
  const leads = leadsQuery.data?.items ?? [];
  const totalLeads = leadsQuery.data?.total ?? 0;
  const pageSize = leadsQuery.data?.page_size ?? LEADS_PAGE_SIZE;
  const totalPages = Math.max(1, Math.ceil(totalLeads / pageSize));
  const showPagination = totalLeads > pageSize || page > 1;

  React.useEffect(() => {
    if (
      !leadsQuery.isFetching &&
      !leadsQuery.isPlaceholderData &&
      !leadsQuery.error &&
      leadsQuery.data &&
      page > totalPages &&
      leads.length === 0
    ) {
      setPage(totalPages);
    }
  }, [
    leads.length,
    leadsQuery.data,
    leadsQuery.error,
    leadsQuery.isFetching,
    leadsQuery.isPlaceholderData,
    page,
    totalPages,
  ]);

  const handleStatusFilterChange = (nextStatus: LeadStatus) => {
    setCollectionNotice(null);
    setStatusFilter(nextStatus);
    setPage(1);
  };

  const handleTriggerTriage = () => {
    setCollectionNotice(null);
    const trimmed = triageQuery.trim();
    triggerTriageMutation.mutate(
      {
        queries: trimmed ? [trimmed] : [],
        provider: triageProvider === 'auto' ? null : triageProvider,
        include_pending: true,
      },
      {
        onSuccess: (response) => {
          setCollectionNotice({
            message: formatTriageFeedback(response),
            prefectUrl: getSafeHttpUrl(
              'prefect_ui_url' in response &&
                typeof response.prefect_ui_url === 'string'
                ? response.prefect_ui_url
                : null,
            ),
          });
        },
      },
    );
  };

  const handleOpenReview = (lead: SocialHiringLead) => {
    promoteMutation.reset();
    setReviewLead(lead);
    setSheetOpen(true);
  };

  const handlePromoteFromSheet = (
    leadId: string,
    overrides: LeadPromoteRequest,
  ) => {
    promoteMutation.mutate(
      { leadId, overrides },
      {
        onSuccess: () => {
          setCollectionNotice(null);
          setSheetOpen(false);
          setReviewLead(null);
        },
      },
    );
  };

  const handleQuickPromote = (leadId: string) => {
    promoteMutation.mutate(
      { leadId },
      {
        onSuccess: () => {
          setCollectionNotice(null);
        },
      },
    );
  };

  const handleDismiss = (leadId: string) => {
    dismissMutation.mutate({ leadId });
  };

  const mutationError =
    updateAutoPromoteMutation.error ||
    dismissMutation.error ||
    triggerTriageMutation.error ||
    (!sheetOpen ? promoteMutation.error : null);

  const providersData = providersQuery.data;

  return (
    <div className="flex flex-col gap-4">
      {/* Controlled Local CDP Browser, Watchlist & Capture Telemetry */}
      <SocialCapturePanel />

      {/* Header Bar: Status Filter + Opt-In Auto-Promote + LinkedIn Post Collection */}
      <div className="flex flex-col gap-3 rounded-xl border border-border-subtle bg-surface-1 p-4">
        <div className="flex flex-col gap-3 lg:flex-row lg:items-center lg:justify-between">
          <div
            role="group"
            aria-label="Lead Status Filter"
            className="flex flex-wrap items-center gap-1.5"
          >
            {STATUS_OPTIONS.map((option) => {
              const count = counts[option.value] ?? 0;
              const active = statusFilter === option.value;
              return (
                <button
                  key={option.value}
                  type="button"
                  aria-pressed={active}
                  onClick={() => handleStatusFilterChange(option.value)}
                  className={cn(
                    'inline-flex items-center gap-2 rounded-lg border px-3 py-1.5 text-xs font-medium transition-colors cursor-pointer',
                    active
                      ? 'border-brand/40 bg-brand/15 text-brand'
                      : 'border-border-subtle bg-surface-0 text-ink-secondary hover:text-ink-primary',
                  )}
                >
                  <span>{option.label}</span>
                  <span className="rounded-full bg-surface-2 px-1.5 py-0.5 text-[11px] tabular-nums text-ink-primary">
                    {count}
                  </span>
                </button>
              );
            })}
          </div>

          {/* Opt-In Auto-Promote Switch (ADR-0013 default false) */}
          <div className="flex items-center justify-between gap-3 rounded-lg border border-border-subtle bg-surface-0 px-3.5 py-2">
            <div className="flex flex-col">
              <label
                htmlFor="leads-auto-promote-switch"
                className="text-xs font-medium text-ink-primary"
              >
                Auto-Promote (&ge; 0.90 &amp; Direct Employers Only)
              </label>
              <span className="text-[11px] text-ink-muted">
                Opt-in. Agencies and lower-confidence leads always wait for
                review.
              </span>
            </div>
            <Switch
              id="leads-auto-promote-switch"
              aria-label="Auto-Promote High-Confidence Leads"
              checked={autoPromoteEnabled}
              disabled={updateAutoPromoteMutation.isPending}
              onCheckedChange={(checked) =>
                updateAutoPromoteMutation.mutate(checked)
              }
            />
          </div>
        </div>

        {/* LinkedIn Hiring Posts Discovery & Direct Import Toolbar */}
        <div className="flex flex-col gap-2.5 border-t border-border-subtle pt-3">
          <div className="flex flex-wrap items-center gap-2">
            <Input
              id="leads-triage-query"
              aria-label="Discovery Query"
              value={triageQuery}
              onChange={(event) => setTriageQuery(event.target.value)}
              placeholder="Optional LinkedIn post discovery query (leave blank to triage pending posts)..."
              className="min-w-0 flex-[1_1_16rem]"
            />
            <div className="flex max-w-full flex-wrap items-center gap-2">
              <div className="w-44 shrink-0">
                <NativeSelect
                  id="leads-triage-provider"
                  aria-label="Discovery Provider"
                  value={triageProvider}
                  onChange={(event) =>
                    setTriageProvider(
                      event.target.value as 'auto' | LeadDiscoveryProviderName,
                    )
                  }
                >
                  <option value="auto">Auto Provider</option>
                  <option value="linkedin_cdp">Local LinkedIn CDP</option>
                  <option value="serper">Serper</option>
                  <option value="brave">Brave</option>
                  <option value="apify">Apify</option>
                </NativeSelect>
              </div>

              <Button
                type="button"
                size="sm"
                variant="secondary"
                disabled={triggerTriageMutation.isPending}
                onClick={handleTriggerTriage}
              >
                {triggerTriageMutation.isPending ? (
                  <Loader2
                    className="h-3.5 w-3.5 animate-spin"
                    aria-hidden="true"
                  />
                ) : (
                  <Sparkles className="h-3.5 w-3.5" aria-hidden="true" />
                )}
                Discover &amp; Triage Posts
              </Button>

              <Button
                type="button"
                size="sm"
                variant="outline"
                onClick={() => setImportOpen(true)}
              >
                <Plus className="h-3.5 w-3.5" aria-hidden="true" />
                Import Post
              </Button>
            </div>
          </div>

          {providersData && (
            <div className="flex flex-wrap items-center gap-1.5 text-[11px] text-ink-muted">
              <span>Discovery providers:</span>
              {Object.entries(providersData.providers).map(([key, info]) => (
                <Badge
                  key={key}
                  variant={info.configured ? 'success' : 'secondary'}
                >
                  {PROVIDER_LABELS[key] ?? key}:{' '}
                  {info.configured ? 'Configured' : 'Not configured'}
                </Badge>
              ))}
              {providersData.linkedin_live_browser?.available && (
                <Badge variant="outline">Live Browser Ready</Badge>
              )}
            </div>
          )}

          {collectionNotice && (
            <div
              role="status"
              aria-live="polite"
              className="flex flex-wrap items-center justify-between gap-2 rounded-md border border-status-success/40 bg-status-success/10 px-3 py-2 text-xs text-status-success"
            >
              <span className="inline-flex items-center gap-1.5">
                <CheckCircle2 className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
                {collectionNotice.message}
              </span>
              {collectionNotice.prefectUrl && (
                <a
                  href={collectionNotice.prefectUrl}
                  target="_blank"
                  rel="noopener noreferrer"
                  className="inline-flex items-center gap-1 font-medium underline"
                >
                  Open in Prefect
                  <ExternalLink className="h-3 w-3" aria-hidden="true" />
                </a>
              )}
            </div>
          )}
        </div>
      </div>

      {leadsQuery.isError && (
        <div
          role="alert"
          className="flex flex-wrap items-center justify-between gap-3 rounded-lg border border-status-danger/40 bg-status-danger/10 p-3.5 text-sm text-ink-primary"
        >
          <div className="flex min-w-0 flex-1 items-center gap-2">
            <AlertCircle
              className="h-4 w-4 shrink-0 text-status-danger"
              aria-hidden="true"
            />
            <span className="min-w-0 break-words">
              {extractApiError(leadsQuery.error).message}
            </span>
          </div>
          <Button
            size="sm"
            variant="secondary"
            className="shrink-0"
            disabled={leadsQuery.isFetching}
            onClick={() => void leadsQuery.refetch()}
          >
            <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
            {leadsQuery.isFetching ? 'Retrying...' : 'Retry'}
          </Button>
        </div>
      )}

      {Boolean(mutationError) && (
        <div
          role="alert"
          className="flex items-center gap-2 rounded-lg border border-status-danger/40 bg-status-danger/10 p-3 text-xs text-ink-primary"
        >
          <AlertCircle
            className="h-4 w-4 shrink-0 text-status-danger"
            aria-hidden="true"
          />
          <span className="min-w-0 break-words">
            {extractApiError(mutationError).message}
          </span>
        </div>
      )}

      {/* Leads List */}
      {leadsQuery.isLoading ? (
        <div className="flex items-center gap-2 rounded-xl border border-border-subtle bg-surface-1 p-6 text-sm text-ink-secondary">
          <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
          <span>Loading hiring leads...</span>
        </div>
      ) : leads.length === 0 ? (
        leadsQuery.isError ? null : (
          <div className="rounded-xl border border-border-subtle bg-surface-1 p-8 text-center text-sm text-ink-secondary">
            No leads in{' '}
            {STATUS_OPTIONS.find((s) => s.value === statusFilter)?.label}.
          </div>
        )
      ) : (
        <div className="flex flex-col gap-3">
          {leads.map((lead) => {
            const salary = formatLeadSalary(lead);
            const evidence = lead.hiring_contact_evidence;
            const authorUrl = getSafeHttpUrl(evidence?.author_profile_url);
            const sourceUrl = getSafeHttpUrl(evidence?.post_url);
            const confidencePct = formatConfidencePercent(lead.confidence);
            const isHighConfidence = lead.confidence >= 0.9;
            const isPending = lead.status === 'pending_review';

            return (
              <article
                key={lead.id}
                className="flex flex-col gap-3 rounded-xl border border-border-subtle bg-surface-1 p-4"
              >
                <div className="flex flex-col gap-2 sm:flex-row sm:items-start sm:justify-between">
                  <div className="flex flex-col gap-1.5">
                    <div className="flex flex-wrap items-center gap-2">
                      <h3 className="text-base font-semibold text-ink-primary">
                        {lead.title}
                      </h3>
                      <Badge
                        variant={isHighConfidence ? 'success' : 'secondary'}
                      >
                        {confidencePct}
                      </Badge>
                      {lead.country_code && (
                        <Badge variant="outline">{lead.country_code}</Badge>
                      )}
                      {lead.matched_employer_kind === 'direct' && (
                        <Badge variant="success">Direct</Badge>
                      )}
                      {lead.matched_employer_kind === 'agency' && (
                        <Badge variant="warning">Agency</Badge>
                      )}
                      {lead.auto_promoted && (
                        <Badge variant="default">
                          <Sparkles className="h-3 w-3" aria-hidden="true" />
                          Auto-Promoted
                        </Badge>
                      )}
                    </div>

                    <div className="flex flex-wrap items-center gap-x-4 gap-y-1 text-xs text-ink-secondary">
                      {(lead.matched_employer_name || lead.company_name) && (
                        <span className="inline-flex items-center gap-1 font-medium text-ink-primary">
                          <Building2
                            className="h-3.5 w-3.5 text-ink-muted"
                            aria-hidden="true"
                          />
                          {lead.matched_employer_name || lead.company_name}
                        </span>
                      )}
                      {lead.location && (
                        <span className="inline-flex items-center gap-1">
                          <MapPin
                            className="h-3.5 w-3.5 text-ink-muted"
                            aria-hidden="true"
                          />
                          {lead.location}
                        </span>
                      )}
                      {salary && (
                        <span className="font-medium text-accent-gold">
                          {salary}
                        </span>
                      )}
                    </div>
                  </div>

                  {isPending && (
                    <div className="flex flex-wrap items-center gap-2">
                      <Button
                        size="sm"
                        variant="secondary"
                        onClick={() => handleOpenReview(lead)}
                      >
                        Review &amp; Match
                      </Button>
                      <Button
                        size="sm"
                        variant="primary"
                        disabled={promoteMutation.isPending}
                        onClick={() => handleQuickPromote(lead.id)}
                      >
                        <CheckCircle2
                          className="h-3.5 w-3.5"
                          aria-hidden="true"
                        />
                        Promote
                      </Button>
                      <Button
                        size="sm"
                        variant="ghost"
                        disabled={dismissMutation.isPending}
                        onClick={() => handleDismiss(lead.id)}
                      >
                        <XCircle className="h-3.5 w-3.5" aria-hidden="true" />
                        Dismiss
                      </Button>
                    </div>
                  )}

                  {lead.status === 'promoted' && lead.promoted_job_id && (
                    <a
                      href={`#/jobs?job_id=${encodeURIComponent(lead.promoted_job_id)}`}
                      className="inline-flex shrink-0 items-center gap-1.5 rounded-md border border-brand/40 bg-brand/10 px-3 py-1.5 text-xs font-medium text-brand transition-colors hover:bg-brand/20"
                    >
                      <span>View Promoted Job</span>
                      <ExternalLink className="h-3.5 w-3.5" aria-hidden="true" />
                    </a>
                  )}
                </div>

                {lead.description && (
                  <p className="line-clamp-2 text-xs leading-relaxed text-ink-secondary">
                    {lead.description}
                  </p>
                )}

                {/* Structured Hiring Contact Evidence */}
                {evidence && (
                  <div className="flex flex-col gap-1.5 rounded-lg border border-border-subtle bg-surface-0/70 p-3 text-xs">
                    <div className="text-[11px] font-semibold uppercase tracking-wider text-ink-muted">
                      Hiring Contact Evidence
                    </div>
                    <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-ink-secondary">
                      {evidence.author_name && (
                        <span className="inline-flex items-center gap-1 font-medium text-ink-primary">
                          <User
                            className="h-3.5 w-3.5 text-ink-muted"
                            aria-hidden="true"
                          />
                          {authorUrl ? (
                            <a
                              href={authorUrl}
                              target="_blank"
                              rel="noopener noreferrer"
                              className="text-brand hover:underline"
                            >
                              {evidence.author_name}
                            </a>
                          ) : (
                            evidence.author_name
                          )}
                        </span>
                      )}
                      {evidence.author_headline && (
                        <span>{evidence.author_headline}</span>
                      )}
                      {sourceUrl && (
                        <a
                          href={sourceUrl}
                          target="_blank"
                          rel="noopener noreferrer"
                          className="inline-flex items-center gap-1 text-brand hover:underline"
                        >
                          Source Post
                          <ExternalLink
                            className="h-3 w-3"
                            aria-hidden="true"
                          />
                        </a>
                      )}
                    </div>
                    {evidence.application_cta && (
                      <p className="text-ink-primary">
                        <span className="text-ink-muted">How to apply: </span>
                        {evidence.application_cta}
                      </p>
                    )}
                  </div>
                )}

                {/* Outbound Official Job Board Cross-Reference */}
                {Array.isArray(lead.outbound_job_matches) &&
                  lead.outbound_job_matches.length > 0 && (
                    <div className="flex flex-wrap items-center gap-2 rounded-lg border border-border-subtle bg-surface-0/50 px-3 py-2 text-xs">
                      <span className="inline-flex items-center gap-1 text-[11px] font-semibold uppercase tracking-wider text-ink-muted">
                        <Link2 className="h-3.5 w-3.5" aria-hidden="true" />
                        Linked Official Posting:
                      </span>
                      {lead.outbound_job_matches.map((match) => {
                        const sourceLabel = formatSourceSiteLabel(
                          match.source_site,
                        );
                        const postingUrl = getSafeHttpUrl(match.url);
                        if (!match.existing_job_id && !postingUrl) {
                          return (
                            <span key={match.source_site + ':' + match.source_job_id}>
                              {sourceLabel} #{match.source_job_id}
                            </span>
                          );
                        }
                        return match.existing_job_id ? (
                          <a
                            key={`${match.source_site}:${match.source_job_id}`}
                            href={`#/jobs?job_id=${encodeURIComponent(match.existing_job_id)}`}
                            className="inline-flex items-center gap-1.5 rounded-md border border-status-warning/40 bg-status-warning/10 px-2 py-0.5 text-[11px] font-medium text-ink-primary hover:underline"
                          >
                            <span>
                              Already in Jobs · {sourceLabel} #
                              {match.source_job_id}
                            </span>
                            <ExternalLink
                              className="h-3 w-3"
                              aria-hidden="true"
                            />
                          </a>
                        ) : (
                          <a
                            key={`${match.source_site}:${match.source_job_id}`}
                            href={postingUrl ?? undefined}
                            target="_blank"
                            rel="noopener noreferrer"
                            className="inline-flex items-center gap-1 rounded-md border border-border-subtle bg-surface-1 px-2 py-0.5 text-[11px] font-medium text-brand hover:underline"
                          >
                            <span>
                              {sourceLabel} #{match.source_job_id}
                            </span>
                            <ExternalLink
                              className="h-3 w-3"
                              aria-hidden="true"
                            />
                          </a>
                        );
                      })}
                    </div>
                  )}
              </article>
            );
          })}

          {showPagination && (
            <div className="flex flex-wrap items-center justify-between gap-2 rounded-xl border border-border-subtle bg-surface-1 px-4 py-2.5 text-xs text-ink-secondary">
              <span>
                Page {page} of {totalPages} ({totalLeads} total)
              </span>
              <div className="flex items-center gap-2">
                <Button
                  type="button"
                  size="sm"
                  variant="secondary"
                  disabled={page <= 1 || leadsQuery.isFetching}
                  onClick={() => setPage((prev) => Math.max(1, prev - 1))}
                >
                  <ChevronLeft className="h-3.5 w-3.5" aria-hidden="true" />
                  Previous
                </Button>
                <Button
                  type="button"
                  size="sm"
                  variant="secondary"
                  disabled={page >= totalPages || leadsQuery.isFetching}
                  onClick={() =>
                    setPage((prev) => Math.min(totalPages, prev + 1))
                  }
                >
                  Next
                  <ChevronRight className="h-3.5 w-3.5" aria-hidden="true" />
                </Button>
              </div>
            </div>
          )}
        </div>
      )}

      <ImportPostDialog
        open={importOpen}
        onOpenChange={setImportOpen}
        onSuccess={(response) => {
          const dupNote =
            response.duplicate_count > 0
              ? ` (${response.duplicate_count} duplicate skipped)`
              : '';
          setCollectionNotice({
            message: `Imported ${response.ingested_count} post${response.ingested_count === 1 ? '' : 's'}${dupNote} · ${response.leads_created} lead${response.leads_created === 1 ? '' : 's'} extracted.`,
          });
        }}
      />

      <LeadReviewSheet
        lead={reviewLead}
        open={sheetOpen}
        onOpenChange={(nextOpen) => {
          setSheetOpen(nextOpen);
          if (!nextOpen) {
            setReviewLead(null);
          }
        }}
        isPromoting={promoteMutation.isPending}
        errorMessage={
          promoteMutation.error
            ? extractApiError(promoteMutation.error).message
            : null
        }
        onPromote={handlePromoteFromSheet}
      />
    </div>
  );
}
