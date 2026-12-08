"""Join owned disk work before delivering cancellation to its caller."""
import asyncio
from typing import TypeVar

Result = TypeVar('Result')


async def complete(task: asyncio.Task[Result]) -> Result:
    """Shield work, including repeated cancellation, without abandoning its outcome."""
    cancelled = False
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            cancelled = True
    result = task.result()  # Observe disk failures even when the waiter was cancelled.
    if cancelled:
        raise asyncio.CancelledError()
    return result
