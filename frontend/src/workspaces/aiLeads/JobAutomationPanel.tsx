import { useState } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Clock3, Pause, Play, SlidersHorizontal } from 'lucide-react';
import { apiFetchTyped, type OpenApiRequestBody, type OpenApiResponse } from '@/api/openapiClient';
import { Badge, Button, Input } from '@/components/ui';
import { extractApiError, formatSourceSiteLabel } from './types';

type Status = OpenApiResponse<'/api/ai/automation'>;
type Settings = OpenApiRequestBody<'/api/ai/automation', 'put'>;
type Change = Settings | 'pause' | 'resume';
const key = ['ai', 'job-automation'] as const;
const outcomes: Record<string, string> = {
  dispatched: 'Batch dispatched',
  delivery_pending: 'Waiting for dispatch confirmation',
  no_candidates: 'No eligible jobs',
  manual_window: 'Open for manual runs',
  daily_limit: 'Daily limit reached',
  waiting_promoted: 'Existing queue has priority',
  authentication: 'Test the Jobs profile successfully again, then resume.',
  profile_changed: 'Check the current Jobs profile and save settings to confirm.',
  provider_unavailable: 'Provider unavailable',
  provider_wait: 'Long provider wait requested. Review before resuming.',
  provider_cooldown: 'Waiting for provider recovery',
};
const hkTime = (stamp: string) =>
  new Date(stamp).toLocaleString('en-GB', { timeZone: 'Asia/Hong_Kong', dateStyle: 'medium', timeStyle: 'short' });

function SettingsForm({ current, saving, onSave, onClose }: {
  current: Status;
  saving: boolean;
  onSave: (change: Settings) => void;
  onClose: () => void;
}) {
  const [enabled, setEnabled] = useState(current.enabled);
  const [all, setAll] = useState(current.source_sites.length === 0);
  const [sites, setSites] = useState(current.source_sites);
  return (
    <form className="mt-4 space-y-4 border-t border-border-subtle pt-4"
      onSubmit={(event) => {
        event.preventDefault();
        const values = new FormData(event.currentTarget);
        onSave({
          enabled, source_sites: all ? [] : sites, daily_limit: Number(values.get('daily_limit')),
          batch_size: Number(values.get('batch_size')), concurrency: Number(values.get('concurrency')),
        });
      }}
    >
      <label className="flex items-center gap-2 text-sm font-medium">
        <input type="checkbox" checked={enabled} onChange={(e) => setEnabled(e.target.checked)} />
        Enable automatic job enrichment
      </label>
      <p className="text-xs text-ink-secondary">
        Uses the tested Jobs profile. The limit counts jobs reserved for automatic batches, including failures and reuse.
        It does not cap fees, tokens or manual runs. Changes apply to future batches.
      </p>
      <div className="grid gap-3 sm:grid-cols-3">
        {([
          ['daily_limit', 'Daily job limit', enabled ? 1 : 0, 2147483647],
          ['batch_size', 'Jobs per batch', 1, 100],
          ['concurrency', 'Concurrent jobs', 1, 50],
        ] as const).map(([name, title, min, max]) => (
          <label key={name} className="space-y-1.5 text-sm">
            <span>{title}</span>
            <Input type="number" min={min} max={max} name={name} defaultValue={current[name]} required />
          </label>
        ))}
      </div>
      <p className="text-xs text-ink-secondary">
        The Jobs profile can reduce concurrency. Batches aim for 70% added in the last 24 hours and 30% oldest backlog.
      </p>
      <fieldset className="space-y-2 text-sm">
        <legend className="font-medium">Collection sources</legend>
        <label className="flex items-center gap-2">
          <input type="checkbox" checked={all} onChange={e => setAll(e.target.checked)} />
          All collection sources
        </label>
        {!all && (
          <div className="grid gap-2 rounded-lg border border-border-subtle p-3 sm:grid-cols-2 lg:grid-cols-3">
            {current.source_options.map(site => (
              <label className="flex items-center gap-2" key={site}>
                <input type="checkbox" checked={sites.includes(site)}
                  onChange={e => setSites(e.target.checked ? [...sites, site] : sites.filter(x => x !== site))} />
                {formatSourceSiteLabel(site)}
              </label>
            ))}
          </div>
        )}
        {!all && !sites.length && <p className="text-status-warning">Select at least one source.</p>}
      </fieldset>
      <div className="flex flex-wrap gap-2">
        <Button type="submit" size="sm" disabled={saving || (!all && !sites.length)}>
          {enabled && !current.enabled ? 'Enable and save' : 'Save schedule'}
        </Button>
        <Button size="sm" type="button" variant="secondary" disabled={saving} onClick={onClose}>Cancel</Button>
      </div>
    </form>
  );
}

export function JobAutomationPanel() {
  const cache = useQueryClient();
  const [editing, setEditing] = useState(false);
  const current = useQuery({
    queryKey: key, queryFn: ({ signal }) => apiFetchTyped('/api/ai/automation', { signal }),
    refetchInterval: 60_000, retry: false,
  });
  const save = useMutation<Status, unknown, Change>({
    mutationFn: (change) => typeof change === 'string'
      ? apiFetchTyped('/api/ai/automation/{action}', { method: 'post', pathParams: { action: change } })
      : apiFetchTyped('/api/ai/automation', { method: 'put', body: change }),
    onMutate: () => cache.cancelQueries({ queryKey: key }),
    onSuccess: value => {
      cache.setQueryData(key, value);
      setEditing(false);
    },
  });
  const s = current.data;
  if (!s?.source_options) {
    return current.isError ? (
      <div className="flex items-center justify-between gap-2 text-sm text-ink-secondary">
        Automatic schedule unavailable
        <Button size="sm" variant="secondary" onClick={() => void current.refetch()}>Reload schedule</Button>
      </div>
    ) : null;
  }
  const label = !s.enabled ? 'Off' : s.blocked_reason ? 'Blocked' : s.paused ? 'Paused' : 'On';
  const resume = s.paused || !!s.blocked_reason;
  return (
    <section aria-label="Automatic job enrichment" className="rounded-xl border border-border-subtle bg-surface-1 p-5 text-ink-primary">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div className="flex items-center gap-2">
          <Clock3 className="h-4 w-4" aria-hidden />
          <h2 className="text-base font-semibold">Automatic job enrichment</h2>
          <Badge variant={label === 'On' ? 'success' : label === 'Off' ? 'secondary' : 'warning'}>{label}</Badge>
        </div>
        <div className="flex flex-wrap gap-2">
          {s.enabled && (
            <Button size="sm" variant="secondary" disabled={save.isPending || editing}
              onClick={() => save.mutate(resume ? 'resume' : 'pause')}>
              {resume ? <Play className="h-3.5 w-3.5" aria-hidden /> : <Pause className="h-3.5 w-3.5" aria-hidden />}
              {resume ? 'Resume schedule' : 'Pause schedule'}
            </Button>
          )}
          {!editing && <Button variant="secondary" size="sm" onClick={() => { save.reset(); setEditing(true); }}>
            <SlidersHorizontal className="h-3.5 w-3.5" aria-hidden /> Schedule settings
          </Button>}
        </div>
      </div>
      <p className="mt-2 text-sm tabular-nums">
        {s.reserved.toLocaleString()} of {s.daily_limit.toLocaleString()} reserved · {s.remaining.toLocaleString()} left
        <span className="text-ink-secondary"> · {s.quota_date} HKT</span>
      </p>
      <p className="mt-1 text-xs text-ink-secondary">
        {s.recent_reserved} recent · {s.reserved - s.recent_reserved} older · {s.batch_size} per batch · up to {s.concurrency} concurrent ·{' '}
        {s.source_sites.length ? s.source_sites.map(site => formatSourceSiteLabel(site)).join(', ') : 'All collection sources'}
      </p>
      {s.enabled && <p className="mt-2 text-xs text-ink-secondary">
        {s.last_tick_at ? 'Last check ' + hkTime(s.last_tick_at) + ' HKT' : 'Waiting for first check'}
        {s.last_outcome && ' · ' + (outcomes[s.last_outcome] ?? s.last_outcome.replaceAll('_', ' '))}
        {' · Pausing allows running jobs to finish.'}
      </p>}
      {s.enabled && !s.blocked_reason && s.next_check_at && (
        <p className="mt-2 text-xs text-ink-secondary">
          Provider recovery can start after {hkTime(s.next_check_at)} HKT. Each recovery batch reserves
          up to {Math.min(3, s.batch_size)} {s.batch_size === 1 ? 'job' : 'jobs'} until a new model result is published.
          Reused results count toward the daily limit.
        </p>
      )}
      {s.enabled && s.blocked_reason && <p role="status" className="mt-2 text-sm text-status-warning">
        {outcomes[s.blocked_reason] ?? 'Check the Jobs profile before resuming.'}
      </p>}
      {editing && <SettingsForm current={s} saving={save.isPending} onSave={save.mutate} onClose={() => { save.reset(); setEditing(false); }} />}
      {save.isError && <p className="mt-2 text-sm text-status-danger" role="alert">{extractApiError(save.error).message}</p>}
    </section>
  );
}
