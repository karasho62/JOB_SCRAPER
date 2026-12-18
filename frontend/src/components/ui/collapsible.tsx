import * as React from 'react';
import * as CollapsiblePrimitive from '@radix-ui/react-collapsible';
import { ChevronRight } from 'lucide-react';
import { cn } from '@/lib/utils';

export const Collapsible = CollapsiblePrimitive.Root;
export const CollapsibleTrigger = CollapsiblePrimitive.CollapsibleTrigger;
export const CollapsibleContent = CollapsiblePrimitive.CollapsibleContent;

export interface TechnicalDetailsProps {
  label?: string;
  defaultOpen?: boolean;
  className?: string;
  children: React.ReactNode;
}

export function TechnicalDetails({
  label = 'Technical Details',
  defaultOpen = false,
  className,
  children,
}: TechnicalDetailsProps) {
  const [open, setOpen] = React.useState(defaultOpen);

  return (
    <Collapsible
      open={open}
      onOpenChange={setOpen}
      className={cn(
        'rounded-md border border-border-subtle bg-surface-0/70',
        className,
      )}
    >
      <CollapsibleTrigger
        type="button"
        className="flex min-h-8 w-full items-center gap-1.5 border-0 bg-transparent px-3 py-2 text-left text-xs font-medium text-ink-secondary transition-colors hover:bg-surface-2/60 hover:text-ink-primary focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-brand cursor-pointer"
      >
        <ChevronRight
          className={cn(
            'h-3.5 w-3.5 shrink-0 transition-transform',
            open && 'rotate-90',
          )}
          aria-hidden="true"
        />
        <span>{label}</span>
      </CollapsibleTrigger>
      <CollapsibleContent className="border-t border-border-subtle px-3 py-2.5 text-xs text-ink-secondary">
        {children}
      </CollapsibleContent>
    </Collapsible>
  );
}
