import * as React from 'react';
import {
  AlertCircle,
  CheckCircle2,
  Loader2,
  RefreshCw,
  ShieldCheck,
} from 'lucide-react';
import { Badge, Button, Switch } from '@/components/ui';
import {
  useAiSettingsQuery,
  useUpdateAiSettingsMutation,
} from './useSettings';
import { extractSettingsError } from './types';

export function LeadPolicySection() {
  const settingsQuery = useAiSettingsQuery();
  const updateMutation = useUpdateAiSettingsMutation();
  const [savedNotice, setSavedNotice] = React.useState<string | null>(null);
  const toggleLockRef = React.useRef(false);

  if (settingsQuery.isLoading) {
    return (
      <div className="flex items-center gap-2 rounded-xl border border-border-subtle bg-surface-1 p-6 text-sm text-ink-secondary">
        <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
        <span>Loading Lead Inbox policy...</span>
      </div>
    );
  }

  if (settingsQuery.isError) {
    return (
      <div
        role="alert"
        className="flex flex-wrap items-center justify-between gap-3 rounded-lg border border-status-danger/40 bg-status-danger/10 p-4 text-sm text-ink-primary"
      >
        <div className="flex items-center gap-2">
          <AlertCircle
            className="h-4 w-4 shrink-0 text-status-danger"
            aria-hidden="true"
          />
          <span>{extractSettingsError(settingsQuery.error)}</span>
        </div>
        <Button
          size="sm"
          variant="secondary"
          disabled={settingsQuery.isFetching}
          onClick={() => void settingsQuery.refetch()}
        >
          <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
          {settingsQuery.isFetching ? 'Retrying...' : 'Retry'}
        </Button>
      </div>
    );
  }

  const autoPromoteEnabled = Boolean(
    settingsQuery.data?.effective_config?.auto_promote_high_confidence_leads ??
      settingsQuery.data?.persisted_config
        ?.auto_promote_high_confidence_leads ??
      false,
  );

  const handleToggle = (checked: boolean) => {
    if (toggleLockRef.current || updateMutation.isPending) return;
    toggleLockRef.current = true;
    setSavedNotice(null);
    updateMutation.mutate(
      { auto_promote_high_confidence_leads: checked },
      {
        onSuccess: () => {
          setSavedNotice(
            checked
              ? 'Auto-promote enabled for high-confidence direct employer leads.'
              : 'Auto-promote disabled. All LinkedIn hiring leads will wait for manual review.',
          );
        },
        onSettled: () => {
          toggleLockRef.current = false;
        },
      },
    );
  };

  return (
    <article className="flex max-w-3xl flex-col gap-4 rounded-xl border border-border-subtle bg-surface-1 p-5">
      <div className="flex flex-wrap items-start justify-between gap-3 border-b border-border-subtle pb-3">
        <div className="flex items-start gap-2.5">
          <ShieldCheck
            className="mt-0.5 h-5 w-5 shrink-0 text-brand"
            aria-hidden="true"
          />
          <div>
            <h2 className="text-base font-semibold text-ink-primary">
              LinkedIn Lead Inbox Policy
            </h2>
            <p className="mt-0.5 text-xs text-ink-secondary">
              Control whether high-confidence LinkedIn hiring posts are promoted
              automatically into the Jobs catalog.
            </p>
          </div>
        </div>
        <Badge variant={autoPromoteEnabled ? 'success' : 'secondary'}>
          {autoPromoteEnabled ? 'Auto-Promote On' : 'Manual Review Default'}
        </Badge>
      </div>

      <div className="flex items-center justify-between gap-4 rounded-lg border border-border-subtle bg-surface-0 p-4">
        <div className="flex flex-col gap-1">
          <label
            htmlFor="settings-auto-promote-leads-switch"
            className="text-sm font-medium text-ink-primary"
          >
            Auto-Promote High-Confidence Leads
          </label>
          <p className="text-xs leading-relaxed text-ink-secondary">
            When enabled, extracted LinkedIn leads with{' '}
            <strong className="text-ink-primary">confidence &ge; 0.90</strong>{' '}
            and a matched{' '}
            <strong className="text-ink-primary">
              Direct Employer (employer_kind === &quot;direct&quot;)
            </strong>{' '}
            are promoted directly to Jobs with Hiring Contact Evidence attached.
          </p>
        </div>

        <Switch
          id="settings-auto-promote-leads-switch"
          aria-label="Auto-Promote High-Confidence Leads"
          checked={autoPromoteEnabled}
          disabled={updateMutation.isPending}
          onCheckedChange={handleToggle}
        />
      </div>

      <ul className="flex flex-col gap-1.5 text-xs text-ink-secondary">
        <li>
          &bull; Off by default so every social hiring post is verified before
          entering Jobs.
        </li>
        <li>
          &bull; Recruitment agency posts (<code>employer_kind === &quot;agency&quot;</code>
          ) and unmatched employers are never auto-promoted.
        </li>
      </ul>

      {savedNotice && (
        <div
          role="status"
          aria-live="polite"
          className="flex items-center gap-2 rounded-md border border-status-success/40 bg-status-success/10 px-3 py-2 text-xs text-status-success"
        >
          <CheckCircle2 className="h-4 w-4 shrink-0" aria-hidden="true" />
          <span>{savedNotice}</span>
        </div>
      )}

      {updateMutation.isError && (
        <div
          role="alert"
          className="flex items-center gap-2 rounded-md border border-status-danger/40 bg-status-danger/10 px-3 py-2 text-xs text-ink-primary"
        >
          <AlertCircle
            className="h-4 w-4 shrink-0 text-status-danger"
            aria-hidden="true"
          />
          <span>{extractSettingsError(updateMutation.error)}</span>
        </div>
      )}
    </article>
  );
}
