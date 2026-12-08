"""Saved defaults, secret handling, and CLI dispatch."""
import importlib.util
import io
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

AVAILABLE = all(importlib.util.find_spec(name) is not None for name in ('httpx', 'tomli_w', 'textual'))
if AVAILABLE:
    from pydis.interfaces.config import Preferences
    from pydis.interfaces.cli import main


@unittest.skipUnless(AVAILABLE, 'requires terminal extra')
class PreferencesTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name) / '.pydis'
        self.preferences = Preferences(self.directory)
        self.environment = patch.dict(os.environ, {}, clear=True)
        self.environment.start()
        self.addCleanup(self.environment.stop)

    def test_defaults_overrides_and_permissions(self):
        self.preferences.provider('openrouter', api_key='secret-key')
        self.preferences.model('upstage/solar-mini-4-5')
        settings = self.preferences.resolve()
        self.assertEqual(settings.api_key, 'secret-key')
        self.assertEqual(settings.model, 'upstage/solar-mini-4-5')
        self.assertNotIn('secret-key', (self.directory / 'config.toml').read_text())
        self.assertEqual((self.directory / 'secrets.toml').stat().st_mode & 0o777, 0o600)
        self.assertEqual(self.directory.stat().st_mode & 0o777, 0o700)
        with patch.dict(os.environ, {'OPENROUTER_API_KEY': 'environment-key'}):
            overridden = self.preferences.resolve(model='other/model')
        self.assertEqual(overridden.api_key, 'environment-key')
        self.assertEqual(overridden.model, 'other/model')
        self.assertEqual(self.preferences.resolve().model, settings.model)
        self.preferences.provider('openrouter')
        self.assertEqual(self.preferences.resolve().api_key, 'secret-key')

    def test_missing_and_invalid_settings(self):
        with self.assertRaisesRegex(ValueError, 'set a model'):
            self.preferences.resolve()
        self.preferences.model('model')
        with self.assertRaisesRegex(ValueError, 'API_KEY'):
            self.preferences.resolve()
        for provider in ['unknown', '../escape']:
            with self.assertRaises(ValueError):
                self.preferences.provider(provider)
        with self.assertRaises(ValueError):
            self.preferences.model('has spaces')

    def test_cli_sets_and_launches_without_overwriting_defaults(self):
        with patch('pydis.interfaces.config.Preferences', return_value=self.preferences), \
             patch('sys.stdin.isatty', return_value=True), \
             patch('getpass.getpass', return_value='secret-key'), patch('sys.stdout', new_callable=io.StringIO):
            self.assertEqual(main(['provider', 'set', 'openrouter']), 0)
            self.assertEqual(main(['model', 'set', 'saved/model']), 0)
            with patch('pydis.interfaces.terminal.Playground') as app:
                self.assertEqual(main(['start', '--harness', 'default', '--model', 'override/model']), 0)
                self.assertEqual(app.call_args.kwargs['model'], 'override/model')
                app.return_value.run.assert_called_once()
        self.assertEqual(self.preferences.resolve().model, 'saved/model')

    def test_noninteractive_key_entry_does_not_echo_or_read_secret(self):
        with patch('pydis.interfaces.config.Preferences', return_value=self.preferences), \
             patch('sys.stdin.isatty', return_value=False), patch('getpass.getpass') as prompt, \
             patch('sys.stderr', new_callable=io.StringIO):
            self.assertEqual(main(['provider', 'set', 'openrouter']), 2)
            prompt.assert_not_called()
        self.assertFalse(self.directory.exists())

    def test_malformed_configuration_is_reported_without_secret_content(self):
        self.directory.mkdir()
        for contents in ['providers = "secret-key"', 'provider = ["secret-key"]', 'providers = {openrouter = "secret-key"}', 'secret-key invalid toml']:
            (self.directory / 'config.toml').write_text(contents)
            with patch('pydis.interfaces.config.Preferences', return_value=self.preferences), \
                 patch('sys.stderr', new_callable=io.StringIO) as stderr:
                self.assertEqual(main(['start']), 2)
                self.assertNotIn('secret-key', stderr.getvalue())


    def test_new_configuration_defaults_to_ramp_router(self):
        self.preferences.model('gpt-6-luna')
        with patch.dict(os.environ, {'RAMP_ROUTER_API_KEY': 'ramp-key', 'OPENROUTER_API_KEY': 'other-key'}):
            settings = self.preferences.resolve()
        self.assertEqual(settings.provider, 'ramp-router')
        self.assertEqual(settings.api_key, 'ramp-key')
        self.assertEqual(settings.model, 'gpt-6-luna')
        self.assertNotIn('ramp-key', repr(settings))

    def test_provider_credentials_and_models_are_isolated(self):
        self.preferences.provider('ramp-router', api_key='ramp-key')
        self.preferences.model('ramp-model')
        self.preferences.provider('openrouter', api_key='open-key')
        self.preferences.model('open-model')
        ramp = self.preferences.resolve(provider='ramp-router')
        opened = self.preferences.resolve()
        self.assertEqual((ramp.provider, ramp.api_key, ramp.model), ('ramp-router', 'ramp-key', 'ramp-model'))
        self.assertEqual((opened.provider, opened.api_key, opened.model), ('openrouter', 'open-key', 'open-model'))
        with patch.dict(os.environ, {'OPENROUTER_API_KEY': 'open-override'}):
            self.assertEqual(self.preferences.resolve(provider='ramp-router').api_key, 'ramp-key')

    def test_cli_passes_selected_provider_to_playground(self):
        self.preferences.provider('ramp-router', api_key='ramp-key')
        self.preferences.model('ramp-model')
        self.preferences.provider('openrouter', api_key='open-key')
        self.preferences.model('open-model')
        with patch('pydis.interfaces.config.Preferences', return_value=self.preferences), \
             patch('pydis.interfaces.terminal.Playground') as app:
            self.assertEqual(main(['start', '--provider', 'ramp-router']), 0)
            self.assertEqual(app.call_args.kwargs['provider'], 'ramp-router')
            self.assertEqual(app.call_args.kwargs['model'], 'ramp-model')
        self.assertEqual(self.preferences.resolve().provider, 'openrouter')
