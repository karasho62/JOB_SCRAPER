import { ChevronLeft, ChevronRight } from 'lucide-react';
import { Button, NativeSelect } from '@/components/ui';

type KeywordPaginationProps = {
  page: number;
  total: number;
  size: number;
  label: string;
  onChange: (page: number) => void;
};

export function KeywordPagination({
  page,
  total,
  size,
  label,
  onChange,
}: KeywordPaginationProps) {
  if (total <= size) return null;
  const pages = Math.ceil(total / size);
  const first = (page - 1) * size + 1;
  return (
    <nav
      aria-label={label}
      className="sticky top-0 z-10 flex flex-wrap items-center justify-between gap-1 rounded-t-lg border-b border-border-subtle bg-surface-1 px-2 py-2 sm:px-3"
    >
      <span
        className="text-xs text-ink-secondary tabular-nums"
        aria-live="polite"
      >
        {first}–{Math.min(first + size - 1, total)} of {total}
      </span>
      <div className="flex items-center gap-1.5">
        <Button
          aria-label={`Previous ${label} page`}
          size="sm"
          variant="outline"
          className="size-8 p-0"
          disabled={page === 1}
          onClick={() => onChange(page - 1)}
        >
          <ChevronLeft aria-hidden="true" className="size-4" />
        </Button>
        <div className="w-28">
          <NativeSelect
            aria-label={`${label} page`}
            value={page}
            onChange={(event) => onChange(Number(event.target.value))}
            className="h-8 pl-2 text-xs tabular-nums"
          >
            {Array.from({ length: pages }, (_, index) => (
              <option value={index + 1} key={index}>
                Page {index + 1} / {pages}
              </option>
            ))}
          </NativeSelect>
        </div>
        <Button
          aria-label={`Next ${label} page`}
          size="sm"
          variant="outline"
          className="size-8 p-0"
          disabled={page === pages}
          onClick={() => onChange(page + 1)}
        >
          <ChevronRight aria-hidden="true" className="size-4" />
        </Button>
      </div>
    </nav>
  );
}
