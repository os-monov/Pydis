"""Optional FIFO follow-up messages for session loops."""
from .queue import SessionQueue
from .service import MessageQueue

__all__ = ['MessageQueue', 'SessionQueue']
