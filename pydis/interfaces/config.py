"""Local CLI defaults and credentials, independent of provider implementations."""
import os
from pathlib import Path
import tempfile
import tomllib

import tomli_w

from pydis.plugins.openrouter.settings import OpenRouterSettings
from pydis.plugins.ramp_router.settings import RampRouterSettings
from pydis.plugins.llm.responses.settings import ResponsesSettings


PROVIDERS = {"ramp-router": RampRouterSettings, "openrouter": OpenRouterSettings}


class Preferences:
    """Single-user configuration; writes are atomic, concurrent writers are unsupported."""

    def __init__(self, directory: Path | None = None) -> None:
        self.directory = directory if directory is not None else Path.home() / '.pydis'

    def read(self, name: str) -> dict:
        try:
            with (self.directory / name).open('rb') as source:
                values = tomllib.load(source)
            self.validate(values, secrets=name == 'secrets.toml')
            return values
        except FileNotFoundError:
            return {}

    @staticmethod
    def validate(values: dict, *, secrets: bool) -> None:
        """Reject malformed tables without including potentially secret values in errors."""
        allowed = {'providers'} if secrets else {'provider', 'harness', 'providers'}
        if values.keys() - allowed:
            raise ValueError('unknown configuration field')
        if any(not isinstance(values[key], str) for key in ('provider', 'harness') if key in values):
            raise ValueError('default provider and harness must be strings')
        providers = values.get('providers', {})
        if not isinstance(providers, dict):
            raise ValueError('providers must be a TOML table')
        field = 'api_key' if secrets else 'model'
        for settings in providers.values():
            if not isinstance(settings, dict) or settings.keys() - {field}:
                raise ValueError('invalid provider settings table')
            if field in settings and not isinstance(settings[field], str):
                raise ValueError('provider settings must be strings')

    def write(self, name: str, values: dict) -> None:
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        descriptor, temporary = tempfile.mkstemp(dir=self.directory, prefix=f'.{name}.')
        try:
            with os.fdopen(descriptor, 'wb') as target:
                tomli_w.dump(values, target)
                target.flush()
                os.fsync(target.fileno())
            os.replace(temporary, self.directory / name)
        finally:
            Path(temporary).unlink(missing_ok=True)

    def provider(self, name: str, *, api_key: str | None = None) -> None:
        if name not in PROVIDERS:
            raise ValueError('unsupported provider')
        if api_key is not None:
            PROVIDERS[name](api_key, 'validation')
            secrets = self.read('secrets.toml')
            secrets.setdefault('providers', {}).setdefault(name, {})['api_key'] = api_key
            self.write('secrets.toml', secrets)
        config = self.read('config.toml')
        config['provider'] = name
        self.write('config.toml', config)

    def model(self, model: str, *, provider: str | None = None) -> None:
        config = self.read('config.toml')
        provider = provider or config.get('provider', 'ramp-router')
        if provider not in PROVIDERS:
            raise ValueError('unsupported provider')
        PROVIDERS[provider]('validation', model)
        config.setdefault('providers', {}).setdefault(provider, {})['model'] = model
        self.write('config.toml', config)

    def resolve(self, *, provider: str | None = None, model: str | None = None) -> ResponsesSettings:
        config = self.read('config.toml')
        provider = provider or config.get('provider', 'ramp-router')
        if provider not in PROVIDERS:
            raise ValueError('unsupported provider')
        model = model or config.get('providers', {}).get(provider, {}).get('model')
        if not model:
            raise ValueError('set a model with pydis model set MODEL or pass --model')
        variable = provider.upper().replace('-', '_') + '_API_KEY'
        key = os.environ.get(variable) or self.read('secrets.toml').get('providers', {}).get(provider, {}).get('api_key')
        if not key:
            raise ValueError(f'run pydis provider set {provider} or set {variable}')
        return PROVIDERS[provider](key, model)
