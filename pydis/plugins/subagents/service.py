"""Register the subagent list, identity and timing projections."""
from typing import cast

from pydis.core import Context, Service
from pydis.plugins.projections import Projection
from .list import ListView
from .identity import IdentityView
from .timing import TimingView


class Subagents(Service):
    """Install durable discovery projections; does not launch or resume children."""
    provide = 'subagents'
    requirements = ('sessions', 'projection')

    def __init__(self, ctx: Context) -> None:
        super().__init__(ctx)
        projection = cast(Projection, ctx.get('projection'))
        projection.register('subagents.list', ListView, snapshot=lambda view: view.entries)
        projection.register('subagents.identity', lambda id: IdentityView(), snapshot=lambda view: view.identity)
        projection.register('subagents.timing', lambda id: TimingView(), snapshot=lambda view: view.snapshot())
