import { act, render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { AppSidebar, type WorkspacePath } from './AppSidebar';

describe('AppSidebar', () => {
  it('renders the Job Intelligence brand and Dual-Zone 5-Workspace navigation with Settings footer', () => {
    render(<AppSidebar activePath="/overview" />);

    expect(screen.getByText('Job Intelligence')).toBeInTheDocument();
    expect(screen.getByText('HK & SG Workstation')).toBeInTheDocument();
    expect(screen.queryByText(/JobsDB Ops/i)).not.toBeInTheDocument();
    expect(screen.queryByText(/Console Ready/i)).not.toBeInTheDocument();

    const nav = screen.getByRole('navigation', { name: 'Main navigation' });
    expect(
      within(nav).getByRole('heading', { name: 'Research' }),
    ).toBeInTheDocument();
    expect(
      within(nav).getByRole('heading', { name: 'System Ops' }),
    ).toBeInTheDocument();

    const links = within(nav).getAllByRole('link');
    expect(links.map((link) => link.textContent)).toEqual([
      'Overview',
      'Jobs',
      'Companies',
      'Collection',
      'AI & Leads',
      'Settings',
    ]);
    expect(links.map((link) => link.getAttribute('href'))).toEqual([
      '#/overview',
      '#/jobs',
      '#/companies',
      '#/collection',
      '#/ai-leads',
      '#/settings',
    ]);
  });

  it.each<[WorkspacePath, string]>([
    ['/overview', 'Overview'],
    ['/jobs', 'Jobs'],
    ['/companies', 'Companies'],
    ['/collection', 'Collection'],
    ['/ai-leads', 'AI & Leads'],
    ['/settings', 'Settings'],
  ])(
    'marks %s (%s) as aria-current="page" and keeps all other links inactive',
    (activePath, expectedLabel) => {
      render(<AppSidebar activePath={activePath} />);

      const nav = screen.getByRole('navigation', { name: 'Main navigation' });
      const activeLink = within(nav).getByRole('link', {
        name: expectedLabel,
      });
      expect(activeLink).toHaveAttribute('aria-current', 'page');
      expect(nav.querySelectorAll('[aria-current="page"]')).toHaveLength(1);
    },
  );

  it('calls onNavigate on unmodified left-click without calling it on modifier clicks', async () => {
    const user = userEvent.setup();
    const onNavigate = vi.fn();
    render(<AppSidebar activePath="/overview" onNavigate={onNavigate} />);

    const jobsLink = screen.getByRole('link', { name: 'Jobs' });
    await user.click(jobsLink);
    expect(onNavigate).toHaveBeenCalledTimes(1);
    expect(onNavigate).toHaveBeenCalledWith('/jobs');

    const settingsLink = screen.getByRole('link', { name: 'Settings' });
    await user.keyboard('{Control>}');
    await user.click(settingsLink);
    await user.keyboard('{/Control}');
    expect(onNavigate).toHaveBeenCalledTimes(1);
  });

  it('toggles mobile navigation drawer with dialog semantics, focus transfer, and Escape/Close focus restoration', async () => {
    const user = userEvent.setup();
    const onNavigate = vi.fn();
    render(<AppSidebar activePath="/jobs" onNavigate={onNavigate} />);

    const toggleBtn = screen.getByRole('button', {
      name: 'Open navigation menu',
    });
    expect(toggleBtn).toHaveAttribute('aria-expanded', 'false');
    expect(toggleBtn).toHaveTextContent('Jobs');
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();

    await user.click(toggleBtn);
    const dialog = screen.getByRole('dialog', { name: 'Navigation menu' });
    expect(dialog).toHaveAttribute('aria-modal', 'true');
    const closeDrawerBtn = within(dialog).getByRole('button', {
      name: 'Close navigation drawer',
    });
    expect(closeDrawerBtn).toHaveFocus();
    expect(
      screen.getByRole('button', { name: 'Close navigation menu' }),
    ).toHaveAttribute('aria-expanded', 'true');

    await user.keyboard('{Escape}');
    const reopenedToggleBtn = screen.getByRole('button', {
      name: 'Open navigation menu',
    });
    expect(reopenedToggleBtn).toHaveAttribute('aria-expanded', 'false');
    expect(reopenedToggleBtn).toHaveFocus();

    await user.click(reopenedToggleBtn);
    await user.click(
      screen.getByRole('button', { name: 'Close navigation drawer' }),
    );
    expect(
      screen.getByRole('button', { name: 'Open navigation menu' }),
    ).toHaveFocus();

    await user.click(
      screen.getByRole('button', { name: 'Open navigation menu' }),
    );
    await user.click(screen.getByRole('link', { name: 'Companies' }));
    expect(onNavigate).toHaveBeenCalledWith('/companies');
    expect(
      screen.getByRole('button', { name: 'Open navigation menu' }),
    ).toHaveAttribute('aria-expanded', 'false');
  });

  it('traps Tab/Shift+Tab inside the open mobile drawer, uses h-dvh, and marks background siblings inert and aria-hidden', async () => {
    const user = userEvent.setup();
    render(
      <div>
        <a href="#main-content">Skip to main content</a>
        <AppSidebar activePath="/jobs" />
        <main id="main-content">
          <button type="button">Outside action</button>
        </main>
      </div>,
    );

    const aside = document.getElementById('app-sidebar-nav');
    expect(aside?.className).toContain('h-dvh');
    expect(aside?.className).not.toContain('h-screen');

    const skipLink = screen.getByRole('link', { name: 'Skip to main content' });
    const main = document.getElementById('main-content');
    expect(main).not.toHaveAttribute('inert');
    expect(main).not.toHaveAttribute('aria-hidden');

    await user.click(
      screen.getByRole('button', { name: 'Open navigation menu' }),
    );

    const dialog = screen.getByRole('dialog', { name: 'Navigation menu' });
    const closeBtn = within(dialog).getByRole('button', {
      name: 'Close navigation drawer',
    });
    const settingsLink = within(dialog).getByRole('link', { name: 'Settings' });

    expect(closeBtn).toHaveFocus();
    expect(main).toHaveAttribute('inert');
    expect(main).toHaveAttribute('aria-hidden', 'true');
    expect(skipLink).toHaveAttribute('inert');
    expect(skipLink).toHaveAttribute('aria-hidden', 'true');

    // Shift+Tab from first focusable wraps to last link inside drawer
    await user.keyboard('{Shift>}{Tab}{/Shift}');
    expect(settingsLink).toHaveFocus();

    // Tab from last link inside drawer wraps back to first focusable
    await user.keyboard('{Tab}');
    expect(closeBtn).toHaveFocus();

    // Closing restores background siblings cleanly
    await user.keyboard('{Escape}');
    expect(main).not.toHaveAttribute('inert');
    expect(main).not.toHaveAttribute('aria-hidden');
    expect(skipLink).not.toHaveAttribute('inert');
    expect(skipLink).not.toHaveAttribute('aria-hidden');
  });

  it('closes the mobile drawer and clears inert/aria-hidden when resizing to desktop width', async () => {
    const user = userEvent.setup();
    const listeners = new Set<(event: MediaQueryListEvent) => void>();
    const originalMatchMedia = window.matchMedia;
    let desktopMatches = false;

    window.matchMedia = vi.fn((query: string): MediaQueryList => ({
      matches: query === '(min-width: 768px)' ? desktopMatches : false,
      media: query,
      onchange: null,
      addEventListener: (
        _type: string,
        listener: EventListenerOrEventListenerObject | null,
      ) => {
        if (typeof listener === 'function') {
          listeners.add(listener as (event: MediaQueryListEvent) => void);
        }
      },
      removeEventListener: (
        _type: string,
        listener: EventListenerOrEventListenerObject | null,
      ) => {
        if (typeof listener === 'function') {
          listeners.delete(listener as (event: MediaQueryListEvent) => void);
        }
      },
      addListener: (cb) => {
        if (cb) listeners.add(cb);
      },
      removeListener: (cb) => {
        if (cb) listeners.delete(cb);
      },
      dispatchEvent: () => true,
    }));

    try {
      render(
        <div>
          <AppSidebar activePath="/jobs" />
          <main id="main-content">Content</main>
        </div>,
      );

      await user.click(
        screen.getByRole('button', { name: 'Open navigation menu' }),
      );
      expect(screen.getByRole('dialog', { name: 'Navigation menu' })).toBeInTheDocument();
      const main = document.getElementById('main-content');
      expect(main).toHaveAttribute('inert');
      expect(main).toHaveAttribute('aria-hidden', 'true');

      act(() => {
        desktopMatches = true;
        const resizeEvent = {
          matches: true,
          media: '(min-width: 768px)',
        } as MediaQueryListEvent;
        for (const listener of listeners) {
          listener(resizeEvent);
        }
      });

      await vi.waitFor(() => {
        expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
        expect(main).not.toHaveAttribute('inert');
        expect(main).not.toHaveAttribute('aria-hidden');
      });
    } finally {
      window.matchMedia = originalMatchMedia;
    }
  });
});
