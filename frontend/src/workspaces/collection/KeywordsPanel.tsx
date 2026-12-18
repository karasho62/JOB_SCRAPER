import * as React from 'react';
import { KeywordCsvReview } from './KeywordCsvReview';
import { KeywordPagination } from './KeywordPagination';
import {
  AlertCircle,
  Check,
  CheckCircle2,
  ChevronRight,
  Download,
  Edit3,
  FileSpreadsheet,
  Loader2,
  Plus,
  Search,
  Trash2,
  Upload,
  X,
} from 'lucide-react';
import {
  Badge,
  Button,
  Collapsible,
  CollapsibleContent,
  CollapsibleTrigger,
  Input,
  NativeSelect,
  Switch,
  TechnicalDetails,
} from '@/components/ui';
import {
  KEYWORD_ENABLED_LIMIT,
  extractErrorInfo,
  formatDateTime,
  type KeywordCsvConfirm,
  type KeywordCsvPreview,
  type KeywordEntry,
  type KeywordSourceSite,
} from './types';
import {
  downloadKeywordPackCsv,
  useConfirmKeywordCsvMutation,
  useCreateKeywordEntryMutation,
  useDeleteKeywordEntryMutation,
  useKeywordPacksQuery,
  usePreviewKeywordCsvMutation,
  useSourceClassificationsQuery,
  useUpdateKeywordEntryMutation,
} from './useCollectionQueries';

function readFileAsText(file: File): Promise<string> {
  if (typeof file.text === 'function') {
    return file.text();
  }
  return new Promise((resolve, reject) => {
    const reader = new FileReader();
    reader.onload = () => resolve(String(reader.result ?? ''));
    reader.onerror = () =>
      reject(reader.error ?? new Error('Failed to read file'));
    reader.readAsText(file);
  });
}

function formatDuplicateRate(rate: number | null | undefined): string {
  if (typeof rate !== 'number' || Number.isNaN(rate)) return '—';
  return `${Math.round(rate * 100)}%`;
}

const KEYWORDS_PER_PAGE = 30;

export function KeywordsPanel() {
  const [source, setSource] = React.useState<KeywordSourceSite>('offertoday');
  const selectedButton = React.useRef<HTMLButtonElement>(null);
  const previousSource = React.useRef(source);
  React.useLayoutEffect(() => {
    if (previousSource.current !== source) {
      previousSource.current = source;
      selectedButton.current?.focus({ preventScroll: true });
    }
  }, [source]);
  // A pending upload or mutation must only update the source it belongs to.
  return (
    <KeywordCatalog
      key={source}
      source={source}
      onSourceChange={setSource}
      selectedButton={selectedButton}
    />
  );
}

function KeywordCatalog({
  source,
  onSourceChange,
  selectedButton,
}: {
  source: KeywordSourceSite;
  onSourceChange: (source: KeywordSourceSite) => void;
  selectedButton: React.Ref<HTMLButtonElement>;
}) {
  const [page, setPage] = React.useState(1);
  const tableRef = React.useRef<HTMLDivElement>(null);
  const csvRevision = React.useRef(0);
  const [readingFile, setReadingFile] = React.useState(false);
  const [searchQuery, setSearchQuery] = React.useState('');
  const [classificationFilter, setClassificationFilter] =
    React.useState<string>('all');

  // Inline Add form state
  const [addFormOpen, setAddFormOpen] = React.useState(false);
  const [newClassificationId, setNewClassificationId] = React.useState('');
  const [newKeyword, setNewKeyword] = React.useState('');
  const [newNotes, setNewNotes] = React.useState('');
  const [newEnabled, setNewEnabled] = React.useState(true);

  // Inline Row Edit state
  const [editingEntryId, setEditingEntryId] = React.useState<string | null>(
    null,
  );
  const [editKeyword, setEditKeyword] = React.useState('');
  const [editNotes, setEditNotes] = React.useState('');

  // Bulk CSV secondary drawer state
  const [csvDrawerOpen, setCsvDrawerOpen] = React.useState(false);
  const [csvContent, setCsvContent] = React.useState('');
  const [csvFileName, setCsvFileName] = React.useState<string | null>(null);
  const [csvReview, setCsvReview] = React.useState<{
    preview: KeywordCsvPreview;
    fingerprint?: string;
    revision: number;
  } | null>(null);
  const csvPreview = csvReview?.preview;
  const [csvReceipt, setCsvReceipt] = React.useState<KeywordCsvConfirm | null>(
    null,
  );
  const [isDownloadingCsv, setIsDownloadingCsv] = React.useState(false);

  const [actionError, setActionError] = React.useState<ReturnType<
    typeof extractErrorInfo
  > | null>(null);
  const [actionSuccess, setActionSuccess] = React.useState<string | null>(null);
  const rowMutationLockRef = React.useRef(false);
  const csvPreviewLockRef = React.useRef(false);
  const csvConfirmLockRef = React.useRef(false);
  const csvDownloadLockRef = React.useRef(false);

  const packsQuery = useKeywordPacksQuery(source);
  const catalogChanged =
    csvReview?.fingerprint !== packsQuery.data?.catalog_fingerprint;
  const classificationsQuery = useSourceClassificationsQuery(source, true);
  const createMutation = useCreateKeywordEntryMutation(source);
  const updateMutation = useUpdateKeywordEntryMutation(source);
  const deleteMutation = useDeleteKeywordEntryMutation(source);
  const previewCsvMutation = usePreviewKeywordCsvMutation(source);
  const confirmCsvMutation = useConfirmKeywordCsvMutation(source);

  const entries = React.useMemo(
    () => packsQuery.data?.items ?? [],
    [packsQuery.data],
  );
  const enabledCounts = React.useMemo(
    () => packsQuery.data?.enabled_counts ?? {},
    [packsQuery.data],
  );

  // Merge classifications from API + entries so selector is always usable
  const classificationOptions = React.useMemo(() => {
    const map = new Map<string, string>();
    for (const cls of classificationsQuery.data?.classifications ?? []) {
      if (cls.active) {
        map.set(cls.id, cls.label);
      }
    }
    for (const entry of entries) {
      if (!map.has(entry.classification_id)) {
        map.set(entry.classification_id, entry.classification_label);
      }
    }
    return Array.from(map.entries())
      .map(([id, label]) => ({ id, label }))
      .sort((a, b) => a.label.localeCompare(b.label));
  }, [classificationsQuery.data, entries]);

  // Historical entries can remain searchable after their category is retired.
  const activeOptions = React.useMemo(() => {
    const available = classificationsQuery.data?.classifications;
    if (!available) return classificationOptions;
    const active = new Set(
      available.filter((row) => row.active).map((row) => row.id),
    );
    return classificationOptions.filter((row) => active.has(row.id));
  }, [classificationsQuery.data, classificationOptions]);
  const defaultCategory =
    activeOptions.find((row) => row.id === classificationFilter) ??
    activeOptions[0];
  const formCategory = newClassificationId || defaultCategory?.id || '';
  const categoryAvailable = activeOptions.some(
    (row) => row.id === formCategory,
  );

  const filteredEntries = React.useMemo(() => {
    const query = searchQuery.trim().toLowerCase();
    return entries.filter((entry) => {
      if (
        classificationFilter !== 'all' &&
        entry.classification_id !== classificationFilter
      ) {
        return false;
      }
      if (!query) return true;
      return (
        entry.keyword.toLowerCase().includes(query) ||
        entry.normalized_keyword.toLowerCase().includes(query) ||
        entry.classification_label.toLowerCase().includes(query) ||
        entry.notes.toLowerCase().includes(query)
      );
    });
  }, [entries, classificationFilter, searchQuery]);

  const visiblePage = Math.max(
    1,
    Math.min(page, Math.ceil(filteredEntries.length / KEYWORDS_PER_PAGE)),
  );
  const pageStart = (visiblePage - 1) * KEYWORDS_PER_PAGE;
  const visibleEntries = filteredEntries.slice(
    pageStart,
    pageStart + KEYWORDS_PER_PAGE,
  );

  const displayedEnabledCount = React.useMemo(() => {
    if (classificationFilter !== 'all') {
      if (typeof enabledCounts[classificationFilter] === 'number') {
        return enabledCounts[classificationFilter];
      }
      return entries.filter(
        (entry) =>
          entry.classification_id === classificationFilter && entry.enabled,
      ).length;
    }
    const countsFromMap = Object.values(enabledCounts);
    if (countsFromMap.length > 0) {
      return countsFromMap.reduce((sum, count) => sum + count, 0);
    }
    return entries.filter((entry) => entry.enabled).length;
  }, [classificationFilter, enabledCounts, entries]);

  const discardCsvReview = () => {
    csvRevision.current += 1;
    csvPreviewLockRef.current = false;
    setCsvReview(null);
    setCsvReceipt(null);
    setReadingFile(false);
    previewCsvMutation.reset();
  };

  const handleToggleEnabled = async (entry: KeywordEntry, checked: boolean) => {
    if (rowMutationLockRef.current) return;
    rowMutationLockRef.current = true;
    setActionError(null);
    setActionSuccess(null);
    try {
      await updateMutation.mutateAsync({
        entryId: entry.id,
        payload: { enabled: checked },
      });
      discardCsvReview();
    } catch (error) {
      setActionError(extractErrorInfo(error));
    } finally {
      rowMutationLockRef.current = false;
    }
  };

  const handleCreateEntry = async (event: React.FormEvent) => {
    event.preventDefault();
    if (rowMutationLockRef.current) return;
    setActionError(null);
    setActionSuccess(null);

    const trimmedKeyword = newKeyword.trim();
    if (!categoryAvailable) {
      setActionError({
        message: 'Select a category before adding a keyword.',
        code: null,
        status: null,
        requestId: null,
      });
      return;
    }
    if (!trimmedKeyword) {
      setActionError({
        message: 'Keyword text is required.',
        code: null,
        status: null,
        requestId: null,
      });
      return;
    }

    rowMutationLockRef.current = true;
    try {
      await createMutation.mutateAsync({
        classification_id: formCategory,
        keyword: trimmedKeyword,
        enabled: newEnabled,
        notes: newNotes.trim(),
      });
      discardCsvReview();
      setNewClassificationId('');
      setNewKeyword('');
      setNewNotes('');
      setNewEnabled(true);
      setAddFormOpen(false);
      setActionSuccess(`Added keyword "${trimmedKeyword}".`);
    } catch (error) {
      setActionError(extractErrorInfo(error));
    } finally {
      rowMutationLockRef.current = false;
    }
  };

  const handleStartEdit = (entry: KeywordEntry) => {
    setEditingEntryId(entry.id);
    setEditKeyword(entry.keyword);
    setEditNotes(entry.notes);
    setActionError(null);
    setActionSuccess(null);
  };

  const handleSaveEdit = async (entryId: string) => {
    if (rowMutationLockRef.current) return;
    const trimmedKeyword = editKeyword.trim();
    if (!trimmedKeyword) {
      setActionError({
        message: 'Keyword text cannot be empty.',
        code: null,
        status: null,
        requestId: null,
      });
      return;
    }
    rowMutationLockRef.current = true;
    setActionError(null);
    setActionSuccess(null);
    try {
      await updateMutation.mutateAsync({
        entryId,
        payload: {
          keyword: trimmedKeyword,
          notes: editNotes.trim(),
        },
      });
      discardCsvReview();
      setEditingEntryId(null);
      setActionSuccess(`Updated keyword "${trimmedKeyword}".`);
    } catch (error) {
      setActionError(extractErrorInfo(error));
    } finally {
      rowMutationLockRef.current = false;
    }
  };

  const handleDeleteEntry = async (entry: KeywordEntry) => {
    if (rowMutationLockRef.current) return;
    rowMutationLockRef.current = true;
    setActionError(null);
    setActionSuccess(null);
    try {
      await deleteMutation.mutateAsync(entry.id);
      discardCsvReview();
      if (visibleEntries.length === 1) setPage(Math.max(1, visiblePage - 1));
      if (editingEntryId === entry.id) {
        setEditingEntryId(null);
      }
      setActionSuccess(`Deleted keyword "${entry.keyword}".`);
    } catch (error) {
      setActionError(extractErrorInfo(error));
    } finally {
      rowMutationLockRef.current = false;
    }
  };

  const handleDownloadCsv = async () => {
    if (csvDownloadLockRef.current) return;
    csvDownloadLockRef.current = true;
    setActionError(null);
    setActionSuccess(null);
    setIsDownloadingCsv(true);
    try {
      const filename = await downloadKeywordPackCsv(source);
      setActionSuccess(`Exported ${filename}.`);
    } catch (error) {
      setActionError(extractErrorInfo(error));
    } finally {
      csvDownloadLockRef.current = false;
      setIsDownloadingCsv(false);
    }
  };

  const handleCsvFileSelected = async (
    event: React.ChangeEvent<HTMLInputElement>,
  ) => {
    const file = event.target.files?.[0];
    if (!file) return;
    event.target.value = '';
    discardCsvReview();
    const revision = csvRevision.current;
    setActionError(null);
    setActionSuccess(null);
    setReadingFile(true);
    try {
      const text = await readFileAsText(file);
      if (revision !== csvRevision.current) return;
      setCsvFileName(file.name);
      setCsvContent(text);
    } catch (error) {
      if (revision === csvRevision.current)
        setActionError(extractErrorInfo(error));
    } finally {
      if (revision === csvRevision.current) setReadingFile(false);
    }
  };

  const handlePreviewCsv = async () => {
    if (csvPreviewLockRef.current || previewCsvMutation.isPending) return;
    if (!csvContent.trim()) {
      setActionError({
        message: 'Upload or paste CSV content before previewing.',
        code: null,
        status: null,
        requestId: null,
      });
      return;
    }
    discardCsvReview();
    const revision = csvRevision.current;
    csvPreviewLockRef.current = true;
    setActionError(null);
    setActionSuccess(null);
    try {
      const preview = await previewCsvMutation.mutateAsync(csvContent);
      if (revision === csvRevision.current) {
        setCsvReview({
          preview,
          fingerprint: packsQuery.data?.catalog_fingerprint,
          revision,
        });
      }
    } catch (error) {
      if (revision === csvRevision.current)
        setActionError(extractErrorInfo(error));
    } finally {
      if (revision === csvRevision.current) {
        csvPreviewLockRef.current = false;
      }
    }
  };

  const handleConfirmCsv = async () => {
    if (
      csvConfirmLockRef.current ||
      rowMutationLockRef.current ||
      !csvPreview?.valid ||
      !csvPreview.confirmation_token ||
      catalogChanged ||
      isMutatingRow
    )
      return;
    csvConfirmLockRef.current = true;
    rowMutationLockRef.current = true;
    setActionError(null);
    try {
      const receipt = await confirmCsvMutation.mutateAsync({
        confirmationToken: csvPreview.confirmation_token,
        csvHash: csvPreview.csv_hash,
      });
      setCsvReceipt(receipt);
      setCsvReview(null);
      setCsvContent('');
      setCsvFileName(null);
      setActionSuccess(
        `CSV import applied: ${receipt.added} added, ${receipt.updated} updated, ${receipt.disabled} disabled.`,
      );
    } catch (error) {
      setActionError(extractErrorInfo(error));
    } finally {
      csvConfirmLockRef.current = false;
      rowMutationLockRef.current = false;
    }
  };

  const queryError = packsQuery.error
    ? extractErrorInfo(packsQuery.error)
    : null;
  const isMutatingRow =
    updateMutation.isPending ||
    deleteMutation.isPending ||
    createMutation.isPending ||
    confirmCsvMutation.isPending;

  return (
    <div className="flex flex-col gap-4">
      {/* Source Switcher & Toolbar */}
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div
          role="group"
          aria-label="Keyword Pack Source"
          className="inline-flex items-center gap-1 rounded-lg border border-border-subtle bg-surface-1 p-1"
        >
          <button
            type="button"
            aria-pressed={source === 'offertoday'}
            ref={source === 'offertoday' ? selectedButton : undefined}
            onClick={() => onSourceChange('offertoday')}
            className={`min-h-8 cursor-pointer rounded-md px-3 py-1 text-sm font-medium transition-colors ${
              source === 'offertoday'
                ? 'bg-surface-3 text-ink-primary'
                : 'text-ink-secondary hover:text-ink-primary'
            }`}
          >
            OfferToday
          </button>
          <button
            type="button"
            aria-pressed={source === 'linkedin'}
            ref={source === 'linkedin' ? selectedButton : undefined}
            onClick={() => onSourceChange('linkedin')}
            className={`min-h-8 cursor-pointer rounded-md px-3 py-1 text-sm font-medium transition-colors ${
              source === 'linkedin'
                ? 'bg-surface-3 text-ink-primary'
                : 'text-ink-secondary hover:text-ink-primary'
            }`}
          >
            LinkedIn
          </button>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <Badge
            variant={
              classificationFilter !== 'all' &&
              displayedEnabledCount >= KEYWORD_ENABLED_LIMIT
                ? 'warning'
                : 'default'
            }
            title="Maximum 150 enabled keywords per classification"
          >
            {classificationFilter === 'all'
              ? `${displayedEnabledCount} enabled (max ${KEYWORD_ENABLED_LIMIT} / category)`
              : `${displayedEnabledCount} / ${KEYWORD_ENABLED_LIMIT} enabled`}
          </Badge>
          <Button
            size="sm"
            variant="primary"
            onClick={() => {
              if (!addFormOpen && !newClassificationId)
                setNewClassificationId(formCategory);
              setAddFormOpen((prev) => !prev);
              setActionError(null);
            }}
          >
            <Plus className="h-3.5 w-3.5" aria-hidden="true" />
            Add Keyword
          </Button>
          <Button
            size="sm"
            variant="secondary"
            disabled={isDownloadingCsv}
            onClick={() => void handleDownloadCsv()}
          >
            <Download className="h-3.5 w-3.5" aria-hidden="true" />
            Download CSV
          </Button>
          <Button
            size="sm"
            variant="outline"
            onClick={() => setCsvDrawerOpen((prev) => !prev)}
            aria-expanded={csvDrawerOpen}
          >
            <FileSpreadsheet className="h-3.5 w-3.5" aria-hidden="true" />
            Bulk CSV
          </Button>
        </div>
      </div>

      {/* Search & Classification Filter Bar */}
      <div className="flex flex-wrap items-center gap-3">
        <div className="relative min-w-60 flex-1">
          <Search
            className="pointer-events-none absolute top-1/2 left-3 h-4 w-4 -translate-y-1/2 text-ink-muted"
            aria-hidden="true"
          />
          <Input
            aria-label="Search keywords"
            value={searchQuery}
            onChange={(e) => {
              setPage(1);
              setSearchQuery(e.target.value);
            }}
            placeholder="Search keywords, categories, notes…"
            className="pl-9"
          />
        </div>
        <div className="w-full sm:w-64">
          <NativeSelect
            aria-label="Filter keywords by classification"
            value={classificationFilter}
            onChange={(e) => {
              setPage(1);
              setClassificationFilter(e.target.value);
            }}
          >
            <option value="all">All Categories</option>
            {classificationOptions.map((option) => (
              <option key={option.id} value={option.id}>
                {option.label}
              </option>
            ))}
          </NativeSelect>
        </div>
      </div>

      {/* Alerts / Feedback */}
      {(queryError || actionError) && (
        <div
          role="alert"
          className="flex flex-col gap-2 rounded-lg border border-status-danger/40 bg-status-danger/10 p-3 text-sm text-status-danger"
        >
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div className="flex min-w-0 flex-1 items-center gap-2">
              <AlertCircle className="h-4 w-4 shrink-0" aria-hidden="true" />
              <span className="min-w-0 break-words">
                {(queryError ?? actionError)?.message}
              </span>
            </div>
            {queryError && (
              <Button
                size="sm"
                variant="outline"
                className="shrink-0"
                disabled={packsQuery.isFetching}
                onClick={() => void packsQuery.refetch()}
              >
                {packsQuery.isFetching ? 'Retrying...' : 'Retry'}
              </Button>
            )}
          </div>
          {(queryError ?? actionError)?.requestId && (
            <TechnicalDetails label="Technical Details">
              <span className="block break-all font-mono text-[11px]">
                Request ID: {(queryError ?? actionError)?.requestId}
              </span>
            </TechnicalDetails>
          )}
        </div>
      )}

      {actionSuccess && (
        <div
          role="status"
          aria-live="polite"
          className="flex items-center gap-2 rounded-md border border-status-success/35 bg-status-success/10 px-3 py-2 text-xs text-status-success"
        >
          <CheckCircle2 className="h-4 w-4 shrink-0" aria-hidden="true" />
          <span>{actionSuccess}</span>
        </div>
      )}

      {/* Inline Add Keyword Form */}
      {addFormOpen && (
        <form
          onSubmit={(e) => void handleCreateEntry(e)}
          aria-label="Add Keyword Form"
          className="grid gap-3 rounded-lg border border-brand/35 bg-surface-1 p-4"
        >
          <div className="flex items-center justify-between">
            <h3 className="text-sm font-semibold text-ink-primary">
              Add {source === 'linkedin' ? 'LinkedIn' : 'OfferToday'} Keyword
            </h3>
            <Button
              size="sm"
              variant="ghost"
              aria-label="Close add keyword form"
              onClick={() => {
                setAddFormOpen(false);
                setActionError(null);
              }}
            >
              <X className="h-4 w-4" aria-hidden="true" />
            </Button>
          </div>
          <div className="grid grid-cols-1 gap-3 md:grid-cols-3">
            <label className="grid gap-1 text-xs font-medium text-ink-secondary">
              <span>Category</span>
              <NativeSelect
                aria-label="New keyword category"
                disabled={createMutation.isPending}
                value={formCategory}
                onChange={(e) => setNewClassificationId(e.target.value)}
              >
                {formCategory && !categoryAvailable && (
                  <option value={formCategory} disabled>
                    Category unavailable
                  </option>
                )}
                {activeOptions.length === 0 && (
                  <option value="">No categories loaded</option>
                )}
                {activeOptions.map((option) => (
                  <option key={option.id} value={option.id}>
                    {option.label}
                  </option>
                ))}
              </NativeSelect>
            </label>
            <label className="grid gap-1 text-xs font-medium text-ink-secondary">
              <span>Keyword</span>
              <Input
                aria-label="New keyword text"
                disabled={createMutation.isPending}
                value={newKeyword}
                onChange={(e) => setNewKeyword(e.target.value)}
                placeholder="e.g. cloud architect"
              />
            </label>
            <label className="grid gap-1 text-xs font-medium text-ink-secondary">
              <span>Notes (optional)</span>
              <Input
                aria-label="New keyword notes"
                disabled={createMutation.isPending}
                value={newNotes}
                onChange={(e) => setNewNotes(e.target.value)}
                placeholder="Why this keyword is tracked"
              />
            </label>
          </div>
          <div className="flex flex-wrap items-center justify-between gap-3">
            <label className="flex cursor-pointer items-center gap-2 text-xs text-ink-secondary">
              <Switch
                aria-label="Enable new keyword immediately"
                disabled={createMutation.isPending}
                checked={newEnabled}
                onCheckedChange={setNewEnabled}
              />
              <span>Enabled immediately</span>
            </label>
            <div className="flex items-center gap-2">
              <Button
                size="sm"
                variant="secondary"
                onClick={() => {
                  setAddFormOpen(false);
                  setActionError(null);
                }}
              >
                Cancel
              </Button>
              <Button
                type="submit"
                size="sm"
                variant="primary"
                disabled={isMutatingRow || !categoryAvailable}
              >
                {createMutation.isPending ? 'Adding…' : 'Save Keyword'}
              </Button>
            </div>
          </div>
        </form>
      )}

      {/* Collapsible Bulk CSV Drawer */}
      <Collapsible
        open={csvDrawerOpen}
        onOpenChange={setCsvDrawerOpen}
        className="rounded-lg border border-border-subtle bg-surface-1"
      >
        <CollapsibleTrigger
          type="button"
          className="flex w-full cursor-pointer items-center justify-between px-4 py-2.5 text-left text-xs font-semibold text-ink-secondary hover:text-ink-primary"
        >
          <span className="flex items-center gap-2">
            <ChevronRight
              className={`h-3.5 w-3.5 transition-transform ${csvDrawerOpen ? 'rotate-90' : ''}`}
              aria-hidden="true"
            />
            <span>Bulk CSV Import &amp; Export</span>
          </span>
          <span className="hidden font-normal text-ink-muted sm:inline">
            Preview changes before import
          </span>
        </CollapsibleTrigger>
        <CollapsibleContent className="space-y-3 border-t border-border-subtle p-4">
          <div className="flex flex-wrap items-center gap-3">
            <label className="inline-flex cursor-pointer items-center gap-2 rounded-md border border-border-strong bg-surface-2 px-3 py-1.5 text-xs font-medium text-ink-primary transition-colors hover:bg-surface-3">
              <Upload className="h-3.5 w-3.5" aria-hidden="true" />
              <span>Upload CSV File</span>
              <input
                type="file"
                accept=".csv,text/csv"
                aria-label="Upload keyword pack CSV"
                disabled={confirmCsvMutation.isPending}
                onChange={(e) => void handleCsvFileSelected(e)}
                className="sr-only"
              />
            </label>
            {csvFileName && (
              <span className="text-xs text-ink-secondary">
                Loaded:{' '}
                <strong className="text-ink-primary">{csvFileName}</strong>
              </span>
            )}
            <Button
              size="sm"
              variant="secondary"
              disabled={isDownloadingCsv}
              onClick={() => void handleDownloadCsv()}
            >
              <Download className="h-3.5 w-3.5" aria-hidden="true" />
              Download Current CSV
            </Button>
          </div>

          <label className="grid gap-1 text-xs font-medium text-ink-secondary">
            <span>CSV Content</span>
            <textarea
              aria-label="CSV Content"
              rows={4}
              value={csvContent}
              disabled={confirmCsvMutation.isPending}
              onChange={(e) => {
                discardCsvReview();
                setActionError(null);
                setActionSuccess(null);
                setCsvFileName(null);
                setCsvContent(e.target.value);
              }}
              placeholder="classification_id,classification_label,keyword,enabled,notes,last_new_job_ids,last_duplicate_rate,last_run_at"
              className="w-full rounded-md border border-border-strong bg-surface-0 px-3 py-2 font-mono text-xs text-ink-primary placeholder:text-ink-muted focus-visible:border-brand focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-brand/40"
            />
          </label>

          <div className="flex flex-wrap items-center gap-2">
            <Button
              size="sm"
              variant="outline"
              disabled={
                !csvContent.trim() ||
                previewCsvMutation.isPending ||
                readingFile ||
                isMutatingRow
              }
              onClick={() => void handlePreviewCsv()}
            >
              {previewCsvMutation.isPending ? (
                <>
                  <Loader2 className="h-3.5 w-3.5 animate-spin" />
                  Previewing…
                </>
              ) : (
                'Preview CSV'
              )}
            </Button>
          </div>

          {csvReview && (
            <KeywordCsvReview
              key={csvReview.revision}
              preview={csvReview.preview}
              stale={catalogChanged}
              busy={isMutatingRow}
              submitting={confirmCsvMutation.isPending}
              onConfirm={() => void handleConfirmCsv()}
            />
          )}

          {csvReceipt && (
            <div className="rounded-md border border-status-success/35 bg-status-success/10 p-3 text-xs text-status-success">
              Import confirmed — Added {csvReceipt.added}, Updated{' '}
              {csvReceipt.updated}, Disabled {csvReceipt.disabled}.
            </div>
          )}
        </CollapsibleContent>
      </Collapsible>

      {/* Keyword Entries Table */}
      {packsQuery.isLoading && entries.length === 0 ? (
        <div className="flex items-center gap-2 rounded-lg border border-border-subtle bg-surface-1 p-6 text-sm text-ink-secondary">
          <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
          <span>Loading keyword packs…</span>
        </div>
      ) : packsQuery.isError && entries.length === 0 ? null : filteredEntries.length === 0 ? (
        <div className="rounded-lg border border-border-subtle bg-surface-1 p-6 text-sm text-ink-secondary">
          No keywords match the current filter.
        </div>
      ) : (
        <div
          ref={tableRef}
          className="rounded-lg border border-border-subtle bg-surface-1"
        >
          <KeywordPagination
            label="Keywords"
            size={KEYWORDS_PER_PAGE}
            total={filteredEntries.length}
            page={visiblePage}
            onChange={(next) => {
              setPage(next);
              if ((tableRef.current?.getBoundingClientRect().top ?? 0) < 0) {
                tableRef.current?.scrollIntoView?.({ block: 'start' });
              }
            }}
          />
          <table
            aria-label="Keyword entries"
            className="block w-full border-collapse text-left text-sm xl:table xl:table-fixed"
          >
            <thead className="sr-only xl:not-sr-only">
              <tr className="border-b border-border-subtle text-xs font-medium text-ink-muted">
                <th scope="col" className="w-22 px-4 py-2.5">Enabled</th>
                <th scope="col" className="px-4 py-2.5">Keyword</th>
                <th scope="col" className="px-4 py-2.5">Category</th>
                <th scope="col" className="px-4 py-2.5">Notes</th>
                <th scope="col" className="px-4 py-2.5">Last Yield</th>
                <th scope="col" className="w-46 px-4 py-2.5 text-right">Actions</th>
              </tr>
            </thead>
            <tbody className="grid gap-px bg-border-subtle md:grid-cols-2 xl:table-row-group xl:divide-y xl:divide-border-subtle xl:bg-transparent">
              {visibleEntries.map((entry) => {
                const isEditing = editingEntryId === entry.id;
                return (
                  <tr
                    key={entry.id}
                    className="grid grid-cols-[minmax(0,1fr)_auto] grid-rows-[auto_auto_1fr_auto_auto] items-start gap-x-3 gap-y-1.5 bg-surface-1 p-3 [overflow-wrap:anywhere] transition-colors hover:bg-surface-2 xl:table-row xl:p-0"
                  >
                    <td className="col-start-2 row-start-1 justify-self-end align-middle xl:px-4 xl:py-3">
                      <Switch
                        aria-label={`Toggle ${entry.keyword}`}
                        checked={entry.enabled}
                        disabled={isMutatingRow}
                        onCheckedChange={(checked) =>
                          void handleToggleEnabled(entry, checked)
                        }
                      />
                    </td>
                    <td className="col-start-1 row-start-1 min-w-0 align-middle xl:px-4 xl:py-3">
                      {isEditing ? (
                        <Input
                          aria-label={`Edit keyword ${entry.keyword}`}
                          disabled={updateMutation.isPending}
                          value={editKeyword}
                          onChange={(e) => setEditKeyword(e.target.value)}
                          className="h-8 text-xs"
                        />
                      ) : (
                        <span
                          className={
                            entry.enabled
                              ? 'font-medium text-ink-primary'
                              : 'text-ink-muted line-through'
                          }
                        >
                          {entry.keyword}
                        </span>
                      )}
                    </td>
                    <td className="col-span-2 min-w-0 align-middle xl:px-4 xl:py-3">
                      <Badge
                        variant="secondary"
                        className="max-w-full rounded-md whitespace-normal"
                      >
                        {entry.classification_label}
                      </Badge>
                    </td>
                    <td className="col-span-2 min-w-0 align-middle text-xs text-ink-secondary xl:px-4 xl:py-3">
                      {isEditing ? (
                        <Input
                          aria-label={`Edit notes for ${entry.keyword}`}
                          disabled={updateMutation.isPending}
                          value={editNotes}
                          onChange={(e) => setEditNotes(e.target.value)}
                          className="h-8 text-xs"
                        />
                      ) : (
                        <span className={entry.notes ? '' : 'hidden xl:inline'}>
                          {entry.notes || '—'}
                        </span>
                      )}
                    </td>
                    <td className="col-span-2 align-middle text-xs text-ink-muted xl:px-4 xl:py-3">
                      {entry.last_run_at ? (
                        <div>
                          <span className="text-ink-primary">
                            {entry.last_new_job_ids ?? 0} new
                          </span>{' '}
                          · dup {formatDuplicateRate(entry.last_duplicate_rate)}
                          <div className="text-[11px]">
                            {formatDateTime(entry.last_run_at)}
                          </div>
                        </div>
                      ) : (
                        '—'
                      )}
                    </td>
                    <td className="col-span-2 align-middle xl:px-4 xl:py-3">
                      <div className="flex justify-end gap-1.5">
                        {isEditing ? (
                          <>
                            <Button
                              size="sm"
                              variant="primary"
                              aria-label={`Save ${entry.keyword}`}
                              disabled={isMutatingRow}
                              onClick={() => void handleSaveEdit(entry.id)}
                            >
                              <Check
                                className="h-3.5 w-3.5"
                                aria-hidden="true"
                              />
                              Save
                            </Button>
                            <Button
                              size="sm"
                              variant="ghost"
                              onClick={() => {
                                setEditingEntryId(null);
                                setActionError(null);
                              }}
                            >
                              Cancel
                            </Button>
                          </>
                        ) : (
                          <>
                            <Button
                              size="sm"
                              variant="ghost"
                              aria-label={`Edit ${entry.keyword}`}
                              disabled={isMutatingRow}
                              onClick={() => handleStartEdit(entry)}
                            >
                              <Edit3
                                className="h-3.5 w-3.5"
                                aria-hidden="true"
                              />
                              Edit
                            </Button>
                            <Button
                              size="sm"
                              variant="ghost"
                              aria-label={`Delete ${entry.keyword}`}
                              disabled={isMutatingRow}
                              onClick={() => void handleDeleteEntry(entry)}
                            >
                              <Trash2
                                className="h-3.5 w-3.5 text-status-danger"
                                aria-hidden="true"
                              />
                              Delete
                            </Button>
                          </>
                        )}
                      </div>
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}

      {packsQuery.data?.catalog_fingerprint && (
        <TechnicalDetails label="Technical Details">
          <div className="space-y-1 font-mono text-[11px] break-all">
            <div>
              Catalog Fingerprint: {packsQuery.data.catalog_fingerprint}
            </div>
            <div>
              Catalog Updated:{' '}
              {formatDateTime(packsQuery.data.catalog_updated_at)}
            </div>
          </div>
        </TechnicalDetails>
      )}
    </div>
  );
}
