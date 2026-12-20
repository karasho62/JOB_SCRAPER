export function disabledJobAutomation() {
  return {
    enabled: false,
    paused: false,
    source_options: ['jobsdb', 'ctgoodjobs'],
    source_sites: [],
    quota_date: '2026-12-20',
    daily_limit: 0,
    batch_size: 20,
    concurrency: 1,
    reserved: 0,
    remaining: 0,
    recent_reserved: 0,
    last_tick_at: null,
    last_outcome: null,
    next_check_at: null,
    blocked_reason: null,
  };
}
