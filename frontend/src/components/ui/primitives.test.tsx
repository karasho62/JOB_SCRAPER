import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import {
  Badge,
  Button,
  Dialog,
  DialogContent,
  DialogDescription,
  DialogTitle,
  DialogTrigger,
  Input,
  NativeSelect,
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
});
