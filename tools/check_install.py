"""Exercise the installed wheel, never the checkout's Python package."""
import argparse
import asyncio
from importlib.metadata import version
import os
import sys
from pathlib import Path
import unittest

import pydis
from pydis.codec import Record
from pydis.harness import Harness
from pydis.plugins import LlmRuntime, Loops, Projection, Sessions, SystemPrompt, ToolCalls, Tools
from pydis.plugins.llm import LlmResponse, MockProvider
from pydis.plugins.sessions import Message


async def smoke() -> None:
    assert version("pydis-harness") == pydis.__version__
    assert not Path(pydis.__file__).resolve().is_relative_to(Path.cwd().resolve())
    assert Record.decode(Record.encode({"hello": "world"})) == {"hello": "world"}
    harness = await (Harness().plugin(Sessions).plugin(Projection).plugin(SystemPrompt)
                     .plugin(Tools).plugin(ToolCalls).plugin(LlmRuntime).plugin(Loops).build())
    try:
        harness.ctx.llm.register("mock", MockProvider([LlmResponse((Message("assistant", "hello"),))]))
        session = harness.sessions.create("smoke", provider="mock", model="mock")
        result = await session.run("Say hello")
        assert result.output[0].content == "hello"
    finally:
        await harness.aclose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    asyncio.run(smoke())
    if not args.smoke:
        # Persistence uses POSIX directory syncing; Windows covers codec + in-memory execution.
        # pydis is already loaded from site-packages; expose shared test fixtures.
        sys.path.insert(0, str(Path.cwd()))
        loader = unittest.defaultTestLoader
        if os.name == "nt":
            suite = unittest.TestSuite(loader.discover("tests", pattern=name) for name in (
                "test_event_codec.py", "test_event_fast_paths.py", "test_event_payloads.py",
            ))
        else:
            suite = loader.discover("tests")
        result = unittest.TextTestRunner(verbosity=2).run(suite)
        raise SystemExit(not result.wasSuccessful())
