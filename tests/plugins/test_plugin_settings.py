"""Existing Config validation integrated with class plugin registration."""
from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
import unittest
import json
from pathlib import Path

from pydis.core import Context, Settings, ValidationError


@dataclass(frozen=True)
class StorageSettings(Settings):
    path: str = './data'

    @classmethod
    def from_mapping(cls, values: Mapping[str, object]) -> 'StorageSettings':
        path = values.get('path', './data')
        if not isinstance(path, str) or not path:
            raise ValidationError('path must be a nonempty string')
        if values.keys() - {'path'}:
            raise ValidationError('unknown setting')
        return cls(path)


class StoragePlugin:
    Settings = StorageSettings

    def __init__(self, ctx: Context, settings: StorageSettings):
        ctx.provide('storage', settings)


class PluginSettingsTests(unittest.IsolatedAsyncioTestCase):
    async def test_typed_settings_and_defaults(self):
        ctx = Context()
        first = ctx.plugin(StoragePlugin, {'path': '/tmp/storage'})
        self.assertEqual(ctx.storage, StorageSettings('/tmp/storage'))
        self.assertIs(first.runtime.settings, StorageSettings)
        await first.aclose()
        ctx.plugin(StoragePlugin)
        self.assertEqual(ctx.storage, StorageSettings())
        await ctx.fiber.aclose()

    async def test_invalid_settings_never_construct_or_register(self):
        ctx = Context()
        class Plugin:
            Settings = StorageSettings
            def __init__(self, owner, settings):
                self.fail('constructor ran')
        for values in [{'path': ''}, {'path': 42}, {'unexpected': 1}]:
            with self.subTest(values=values):
                with self.assertRaises(ValidationError):
                    ctx.plugin(Plugin, values)
                self.assertEqual(ctx.registry.size, 0)
                self.assertEqual(ctx.fiber.get_effects(), [])
        await ctx.fiber.aclose()

    async def test_validation_failure_preserves_existing_registration(self):
        ctx = Context()
        fiber = ctx.plugin(StoragePlugin)
        with self.assertRaises(ValidationError):
            ctx.isolate('storage').plugin(StoragePlugin, {'path': None})
        self.assertEqual(list(fiber.runtime.fibers), [fiber])
        self.assertEqual(ctx.storage, StorageSettings())
        await ctx.fiber.aclose()

    async def test_each_registration_validates_independently_and_preserves_raw_mapping(self):
        ctx = Context()
        raw = {'path': 'first'}
        first = ctx.plugin(StoragePlugin, MappingProxyType(raw))
        raw['path'] = 'second'
        second = ctx.isolate('storage').registry.plugin(StoragePlugin, raw)
        self.assertIs(first.runtime, second.runtime)
        self.assertEqual(first.ctx.storage.path, 'first')
        self.assertEqual(second.ctx.storage.path, 'second')
        self.assertEqual(raw, {'path': 'second'})
        await ctx.fiber.aclose()

    async def test_unconfigured_plugins_keep_single_argument_and_reject_values(self):
        ctx = Context()
        seen = []
        class Plain:
            def __init__(self, owner):
                seen.append(owner)
        ctx.plugin(Plain)
        with self.assertRaisesRegex(TypeError, 'does not declare Settings'):
            ctx.plugin(Plain, {})
        self.assertEqual(len(seen), 1)
        await ctx.fiber.aclose()

    async def test_bad_declaration_and_nonmapping_input(self):
        ctx = Context()
        for schema in [object(), str, {'path': str}]:
            class Plugin:
                Settings = schema
            with self.assertRaisesRegex(TypeError, 'from_mapping'):
                ctx.plugin(Plugin)
        for values in [[], 'path', 12]:
            with self.assertRaisesRegex(TypeError, 'mapping'):
                ctx.plugin(StoragePlugin, values)
        self.assertEqual(ctx.registry.size, 0)
        self.assertEqual(ctx.fiber.get_effects(), [])
        await ctx.fiber.aclose()

    async def test_validator_exceptions_are_not_wrapped(self):
        ctx = Context()
        for error in [ValidationError('invalid'), RuntimeError('bug')]:
            class BrokenSettings:
                @classmethod
                def from_mapping(cls, values):
                    raise error
            class Plugin:
                Settings = BrokenSettings
            with self.assertRaises(type(error)) as caught:
                ctx.plugin(Plugin)
            self.assertIs(caught.exception, error)
        self.assertEqual(ctx.registry.size, 0)
        await ctx.fiber.aclose()

    async def test_inactive_owner_rejected_before_validation(self):
        ctx = Context()
        class NeverSettings:
            @classmethod
            def from_mapping(cls, values):
                raise AssertionError('validator ran')
        class Plugin:
            Settings = NeverSettings
        await ctx.fiber.aclose()
        with self.assertRaises(RuntimeError):
            ctx.plugin(Plugin)

    async def test_validator_closing_parent_prevents_registration(self):
        ctx = Context()
        class ClosingSettings:
            @classmethod
            def from_mapping(cls, values):
                ctx.fiber.close()
                return cls()
        class Plugin:
            Settings = ClosingSettings
            def __init__(self, owner, settings):
                raise AssertionError('constructor ran')
        with self.assertRaises(RuntimeError):
            ctx.plugin(Plugin)
        self.assertEqual(ctx.registry.size, 0)
        self.assertEqual(ctx.fiber.get_effects(), [])

    async def test_configured_constructor_failure_rolls_back(self):
        ctx = Context()
        class Broken:
            Settings = StorageSettings
            def __init__(self, owner, settings):
                owner.provide('partial', settings.path)
                raise ValueError('construction')
        with self.assertRaisesRegex(ValueError, 'construction'):
            ctx.plugin(Broken, {'path': 'valid'})
        self.assertIsNone(ctx.get('partial'))
        self.assertEqual(ctx.registry.size, 0)
        self.assertEqual(ctx.fiber.get_effects(), [])

    async def test_inherited_settings_and_runtime_capture(self):
        ctx = Context()
        class Inherited(StoragePlugin):
            pass
        first = ctx.plugin(Inherited)
        Inherited.Settings = str
        second = ctx.isolate('storage').plugin(Inherited, {'path': 'other'})
        self.assertIs(second.runtime.settings, StorageSettings)
        await first.aclose()
        await second.aclose()
        with self.assertRaises(TypeError):
            ctx.plugin(Inherited)

    async def test_async_validator_rejected_without_registration(self):
        ctx = Context()
        class AsyncSettings:
            @classmethod
            async def from_mapping(cls, values):
                return cls()
        class Plugin:
            Settings = AsyncSettings
        with self.assertRaisesRegex(TypeError, 'synchronous'):
            ctx.plugin(Plugin)
        self.assertEqual(ctx.registry.size, 0)
        self.assertEqual(ctx.fiber.get_effects(), [])

    async def test_recorded_source_trace(self):
        fixture = json.loads((Path(__file__).parents[1] / 'fixtures/fiber.json').read_text())
        expected = next(c['expected'] for c in fixture['cases'] if c['name'] == 'registry-settings')
        ctx = Context()
        out = []
        class TracedSettings(StorageSettings):
            @classmethod
            def from_mapping(cls, values):
                out.append('validate')
                return super().from_mapping(values)
        class Plugin:
            Settings = TracedSettings
            def __init__(self, owner, settings):
                out.append('construct:' + settings.path)
                owner.effect(lambda: lambda: out.append('close:' + settings.path))
        first = ctx.plugin(Plugin, {'path': 'custom'})
        second = ctx.plugin(Plugin)
        out.append(first.runtime is second.runtime)
        await second.aclose()
        await first.aclose()
        self.assertEqual(out, expected)
        await ctx.fiber.aclose()
