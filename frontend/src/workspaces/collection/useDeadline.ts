import * as React from 'react';

export function previewDeadline(value?: string | null): number {
  // Older responses may omit the deadline. A supplied but invalid deadline
  // cannot safely authorize a launch.
  if (value == null) return Infinity;
  const deadline = Date.parse(value);
  return Number.isFinite(deadline) ? deadline : -Infinity;
}

/** Timer-driven display plus a fresh check for clicks after a background tab wakes. */
export function useDeadline(deadline: number) {
  const hasExpired = React.useCallback(
    () => Date.now() >= deadline,
    [deadline],
  );
  const subscribe = React.useCallback(
    (changed: () => void) => {
      if (!Number.isFinite(deadline) || hasExpired()) return () => {};
      let timer: number;
      const schedule = () => {
        const delay = deadline - Date.now();
        if (delay <= 0) changed();
        else
          timer = window.setTimeout(schedule, Math.min(delay, 2_147_483_647));
      };
      schedule();
      window.addEventListener('focus', changed);
      return () => {
        window.clearTimeout(timer);
        window.removeEventListener('focus', changed);
      };
    },
    [deadline, hasExpired],
  );
  const expired = React.useSyncExternalStore(subscribe, hasExpired, hasExpired);
  return { expired, hasExpired };
}
