import * as React from 'react';
import { previewDeadline, useDeadline } from './useDeadline';
import { Badge, Button } from '@/components/ui';
import { KeywordPagination } from './KeywordPagination';
import type { KeywordCsvPreview } from './types';

const REVIEW_PAGE_SIZE = 12;

type Props = {
  preview: KeywordCsvPreview;
  stale: boolean;
  busy: boolean;
  submitting: boolean;
  onConfirm: () => void;
};

type ReviewRow = {
  kind: 'error' | 'warning' | 'change';
  data: Record<string, unknown>;
};

function ReviewItem({ kind, data }: ReviewRow) {
  const number =
    typeof data.row === 'number' && data.row > 0 ? `Row ${data.row}` : '';
  if (kind !== 'change') {
    return (
      <li
        className={
          kind === 'error'
            ? 'py-2 text-status-danger'
            : 'py-2 text-status-warning'
        }
      >
        {number && <strong>{number} · </strong>}
        {typeof data.message === 'string' ? data.message : JSON.stringify(data)}
      </li>
    );
  }
  const action = typeof data.action === 'string' ? data.action : 'change';
  return (
    <li className="flex flex-wrap items-start gap-x-3 gap-y-1 py-2">
      <Badge
        variant={action === 'disable' ? 'warning' : 'secondary'}
        className="capitalize"
      >
        {action}
      </Badge>
      <div className="min-w-0 flex-1 space-y-0.5">
        <strong className="font-medium text-ink-primary">
          {String(data.keyword ?? '')}
        </strong>
        <div className="text-ink-secondary">
          {[
            number,
            typeof data.classification_id === 'string'
              ? data.classification_id
              : '',
            typeof data.enabled === 'boolean'
              ? data.enabled
                ? 'Enabled'
                : 'Disabled'
              : '',
          ]
            .filter(Boolean)
            .join(' · ')}
        </div>
        {typeof data.notes === 'string' && data.notes && (
          <p className="whitespace-pre-wrap text-ink-secondary">{data.notes}</p>
        )}
      </div>
    </li>
  );
}

export function KeywordCsvReview({
  preview,
  stale,
  busy,
  submitting,
  onConfirm,
}: Props) {
  const [page, setPage] = React.useState(1);
  const { expired, hasExpired } = useDeadline(
    previewDeadline(preview.expires_at),
  );

  const rows = React.useMemo<ReviewRow[]>(
    () => [
      ...preview.errors.map((data) => ({ kind: 'error' as const, data })),
      ...preview.warnings.map((data) => ({ kind: 'warning' as const, data })),
      ...preview.diff
        .filter((change) => change.action !== 'unchanged')
        .map((data) => ({ kind: 'change' as const, data })),
    ],
    [preview],
  );
  const changes = rows.length - preview.errors.length - preview.warnings.length;
  const start = (page - 1) * REVIEW_PAGE_SIZE;
  const invalid = stale || expired;
  return (
    <div className="space-y-2 rounded-md border border-border-subtle bg-surface-0/70 p-3 text-xs [overflow-wrap:anywhere]">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <span className="font-semibold text-ink-primary">
          CSV Preview Result
        </span>
        <Badge
          variant={invalid ? 'warning' : preview.valid ? 'success' : 'danger'}
        >
          {invalid
            ? 'Review required'
            : preview.valid
              ? 'Valid'
              : 'Validation Errors'}
        </Badge>
      </div>
      <p className="text-ink-secondary">
        Changes detected: {changes} · Warnings: {preview.warnings.length} ·
        Errors: {preview.errors.length}
        {preview.diff.length > changes && (
          <> · Unchanged: {preview.diff.length - changes}</>
        )}
      </p>
      {invalid && !submitting && (
        <p role="alert" className="text-status-warning">
          {stale ? 'The keyword pack changed.' : 'This preview expired.'}{' '}
          Preview the CSV again before importing.
        </p>
      )}
      <KeywordPagination
        label="CSV review"
        page={page}
        size={REVIEW_PAGE_SIZE}
        total={rows.length}
        onChange={setPage}
      />
      <ul
        key={page}
        aria-label="CSV review details"
        className="max-h-80 divide-y divide-border-subtle overflow-auto"
      >
        {rows.slice(start, start + REVIEW_PAGE_SIZE).map((row, index) => (
          <ReviewItem key={start + index} {...row} />
        ))}
      </ul>
      <Button
        size="sm"
        variant="primary"
        disabled={
          !preview.valid || !preview.confirmation_token || invalid || busy
        }
        onClick={() => {
          if (!hasExpired()) onConfirm();
        }}
      >
        {submitting ? 'Confirming…' : 'Confirm CSV Import'}
      </Button>
    </div>
  );
}
