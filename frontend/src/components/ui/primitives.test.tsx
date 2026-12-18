import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import {
  Badge,
  Button,
  CommandDialog,
  CommandEmpty,
  CommandGroup,
  CommandInput,
  CommandItem,
  CommandList,
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
  DialogTrigger,
  Input,
  NativeSelect,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Sheet,
  SheetContent,
  SheetDescription,
  SheetTitle,
  SheetTrigger,
  Switch,
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
  TechnicalDetails,
} from './index';

describe('shadcn/ui primitives', () => {
  it('renders Button variants, Input, Badge variants, and NativeSelect cleanly', async () => {
    const user = userEvent.setup();
    const onClick = vi.fn();
    const onSelectChange = vi.fn();

    render(
      <div>
        <Button variant="primary" size="md" onClick={onClick}>
          Save
        </Button>
        <Button variant="danger" size="sm">
          Delete
        </Button>
        <Input aria-label="Search query" placeholder="Search jobs..." />
        <Badge variant="success">Active</Badge>
        <Badge variant="warning">Paused</Badge>
        <NativeSelect
          aria-label="Country"
          defaultValue="HK"
          onChange={(event) => onSelectChange(event.target.value)}
        >
          <option value="HK">Hong Kong</option>
          <option value="SG">Singapore</option>
        </NativeSelect>
      </div>,
    );

    await user.click(screen.getByRole('button', { name: 'Save' }));
    expect(onClick).toHaveBeenCalledTimes(1);

    const input = screen.getByLabelText('Search query');
    await user.type(input, 'Python');
    expect(input).toHaveValue('Python');

    expect(screen.getByText('Active')).toBeInTheDocument();
    expect(screen.getByText('Paused')).toBeInTheDocument();

    await user.selectOptions(screen.getByLabelText('Country'), 'SG');
    expect(onSelectChange).toHaveBeenCalledWith('SG');
  });

  it('supports Switch, Tabs, Sheet, Dialog, and TechnicalDetails progressive disclosure', async () => {
    const user = userEvent.setup();
    const onCheckedChange = vi.fn();

    render(
      <div>
        <Switch
          aria-label="Direct Employers Only"
          onCheckedChange={onCheckedChange}
        />

        <Tabs defaultValue="a">
          <TabsList>
            <TabsTrigger value="a">Tab A</TabsTrigger>
            <TabsTrigger value="b">Tab B</TabsTrigger>
          </TabsList>
          <TabsContent value="a">Panel A</TabsContent>
          <TabsContent value="b">Panel B</TabsContent>
        </Tabs>

        <Sheet>
          <SheetTrigger asChild>
            <Button variant="secondary">Open Drawer</Button>
          </SheetTrigger>
          <SheetContent>
            <SheetTitle>Add Job Drawer</SheetTitle>
            <SheetDescription>Drawer details</SheetDescription>
          </SheetContent>
        </Sheet>

        <Dialog>
          <DialogTrigger asChild>
            <Button variant="outline">Open Modal</Button>
          </DialogTrigger>
          <DialogContent>
            <DialogTitle>Confirm Action</DialogTitle>
            <DialogDescription>Modal details</DialogDescription>
          </DialogContent>
        </Dialog>

        <TechnicalDetails>
          <code>req-12345</code>
        </TechnicalDetails>
      </div>,
    );

    await user.click(
      screen.getByRole('switch', { name: 'Direct Employers Only' }),
    );
    expect(onCheckedChange).toHaveBeenCalledWith(true);

    expect(screen.getByText('Panel A')).toBeInTheDocument();
    await user.click(screen.getByRole('tab', { name: 'Tab B' }));
    expect(screen.getByText('Panel B')).toBeInTheDocument();

    expect(screen.queryByText('req-12345')).not.toBeInTheDocument();
    const techTrigger = screen.getByRole('button', { name: 'Technical Details' });
    expect(techTrigger).toHaveClass('focus-visible:ring-2');
    await user.click(techTrigger);
    expect(screen.getByText('req-12345')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Open Drawer' }));
    expect(screen.getByText('Add Job Drawer')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Close' }));
    expect(screen.queryByText('Add Job Drawer')).not.toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Open Modal' }));
    const dialog = screen.getByRole('dialog');
    expect(dialog).toHaveClass('max-h-[90vh]', 'overflow-y-auto', 'focus-visible:ring-2');
    expect(screen.getByText('Confirm Action')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Close' }));
    expect(screen.queryByText('Confirm Action')).not.toBeInTheDocument();
  });

  it('provides right-clearance in DialogHeader/CommandDialog and viewport bounds on SelectContent', () => {
    if (typeof globalThis.ResizeObserver === 'undefined') {
      globalThis.ResizeObserver = class {
        observe() {}
        unobserve() {}
        disconnect() {}
      };
    }
    if (typeof HTMLElement.prototype.scrollIntoView !== 'function') {
      HTMLElement.prototype.scrollIntoView = vi.fn();
    }

    render(
      <div>
        <Dialog open>
          <DialogContent>
            <DialogHeader data-testid="dialog-header">
              <DialogTitle>Very Long Dialog Title</DialogTitle>
              <DialogDescription>Dialog subtitle</DialogDescription>
            </DialogHeader>
          </DialogContent>
        </Dialog>

        <CommandDialog open description="Filter workspace commands">
          <CommandInput placeholder="Type a command..." />
          <CommandList>
            <CommandEmpty>No results.</CommandEmpty>
            <CommandGroup heading="Actions">
              <CommandItem>Run Crawl</CommandItem>
            </CommandGroup>
          </CommandList>
        </CommandDialog>

        <Select open defaultValue="hk">
          <SelectTrigger aria-label="Market">
            <SelectValue />
          </SelectTrigger>
          <SelectContent data-testid="select-content">
            <SelectItem value="hk">Hong Kong</SelectItem>
          </SelectContent>
        </Select>
      </div>,
    );

    expect(screen.getByTestId('dialog-header').className).toContain('pr-8');

    const commandInput = screen.getByPlaceholderText('Type a command...');
    const commandRoot = commandInput.closest('[cmdk-root]');
    expect(commandRoot?.className).toContain('[&_[cmdk-input-wrapper]]:pr-12');
    const commandDialog = commandInput.closest('[role="dialog"]');
    const describedBy = commandDialog?.getAttribute('aria-describedby');
    expect(describedBy).toBeTruthy();
    expect(document.getElementById(describedBy!)).toHaveTextContent(
      'Filter workspace commands',
    );

    expect(screen.getByTestId('select-content').className).toContain(
      'max-w-[calc(100vw-1.5rem)]',
    );
  });

  it('supports Button asChild/disabled, Badge danger/outline, defaultOpen TechnicalDetails, left Sheet, and disabled NativeSelect', async () => {
    const user = userEvent.setup();
    const onDisabledClick = vi.fn();

    render(
      <div>
        <Button asChild variant="ghost" size="lg">
          <a href="#/jobs">Browse Jobs</a>
        </Button>
        <Button variant="outline" size="icon" disabled onClick={onDisabledClick}>
          X
        </Button>
        <Badge variant="danger">Failed</Badge>
        <Badge variant="outline">Draft</Badge>
        <NativeSelect aria-label="Disabled Scope" disabled defaultValue="hk">
          <option value="hk">Hong Kong</option>
        </NativeSelect>
        <TechnicalDetails defaultOpen label="Diagnostics">
          <code>req-open-default</code>
        </TechnicalDetails>
      </div>,
    );

    const link = screen.getByRole('link', { name: 'Browse Jobs' });
    expect(link).toHaveAttribute('href', '#/jobs');
    expect(link).not.toHaveAttribute('type', 'button');

    const disabledBtn = screen.getByRole('button', { name: 'X' });
    expect(disabledBtn).toBeDisabled();
    await user.click(disabledBtn);
    expect(onDisabledClick).not.toHaveBeenCalled();

    expect(screen.getByText('Failed')).toHaveClass('text-status-danger');
    expect(screen.getByText('Draft')).toHaveClass('border-border-strong');
    expect(screen.getByLabelText('Disabled Scope')).toBeDisabled();

    expect(screen.getByText('req-open-default')).toBeInTheDocument();
    const diagBtn = screen.getByRole('button', { name: 'Diagnostics' });
    expect(diagBtn.querySelector('svg')).toHaveClass('rotate-90');

    render(
      <Sheet open>
        <SheetContent side="left" data-testid="left-sheet">
          <SheetTitle>Navigation Drawer</SheetTitle>
          <SheetDescription>Left side drawer</SheetDescription>
        </SheetContent>
      </Sheet>,
    );
    expect(screen.getByTestId('left-sheet').className).toContain('left-0');
    expect(screen.getByTestId('left-sheet').className).toContain('border-r');
  });
});
