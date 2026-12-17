"""Await owned work before cancellation can release its resource owner."""

import asyncio

from starlette.concurrency import run_in_threadpool


async def await_owned(task):
    """Propagate cancellation only after a referenced task/future finishes."""
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                continue
            except Exception:
                break
        if not task.cancelled():
            task.exception()
        raise


async def gather_workers(*workers):
    """Cancel peers once, and wait for their cleanup even on repeated cancellation."""
    tasks = [asyncio.create_task(worker) for worker in workers]
    group = asyncio.gather(*tasks)
    try:
        return await asyncio.shield(group)
    except BaseException:
        for task in tasks:
            if not task.done():
                task.cancel()
        try:
            await await_owned(asyncio.gather(*tasks, return_exceptions=True))
        finally:
            # The original gather may also have finished with a worker error.
            if group.done() and not group.cancelled():
                group.exception()
        raise


async def run_sync_step(operation, *args, **kwargs):
    """Dispatch one complete sync phase and drain it before owner teardown."""
    worker = asyncio.create_task(run_in_threadpool(operation, *args, **kwargs))
    return await await_owned(worker)
