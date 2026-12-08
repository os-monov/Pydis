"""Tests for the Python settings contract, not JavaScript coercion rules."""
from collections.abc import Mapping
from dataclasses import dataclass
import unittest

from pydis.core import Config, Settings, ValidationError


@dataclass(frozen=True)
class ToolSettings:
    timeout: int = 30

    @classmethod
    def from_mapping(cls, values: Mapping[str, object]) -> "ToolSettings":
        unknown = values.keys() - {"timeout"}
        if unknown:
            raise ValidationError(f"Unknown settings: {sorted(unknown)}")
        timeout = values.get("timeout", 30)
        if type(timeout) is not int or timeout <= 0:
            raise ValidationError("timeout must be a positive integer")
        return cls(timeout=timeout)


class ConfigTests(unittest.TestCase):
    def test_validated_settings_and_defaults(self):
        config = Config(settings=ToolSettings, values={"timeout": 60})
        self.assertEqual(config.validate(), ToolSettings(timeout=60))
        self.assertEqual(Config(settings=ToolSettings, values={}).validate(), ToolSettings())

    def test_invalid_input_raises_validation_error(self):
        for values in [{"timeout": 0}, {"timeout": True}, {"timeout": None},
                       {"timeout": "30"}, {"unknown": 1}]:
            with self.subTest(values=values):
                with self.assertRaises(ValidationError):
                    Config(settings=ToolSettings, values=values).validate()

    def test_lazy_validation_and_revalidation_without_replacing_raw_values(self):
        raw = {"timeout": 0}
        config = Config(settings=ToolSettings, values=raw)
        self.assertIs(config.values, raw)
        self.assertIs(config.settings, ToolSettings)
        raw["timeout"] = 10
        first = config.validate()
        raw["timeout"] = 20
        second = config.validate()
        self.assertEqual(first.timeout, 10)
        self.assertEqual(second.timeout, 20)
        self.assertEqual(raw, {"timeout": 20})

    def test_exception_identity_is_preserved(self):
        for error in [ValidationError("invalid timeout"), RuntimeError("validator bug")]:
            class BrokenSettings:
                @classmethod
                def from_mapping(cls, values):
                    raise error

            with self.subTest(error=error):
                with self.assertRaises(type(error)) as caught:
                    Config(settings=BrokenSettings, values={}).validate()
                self.assertIs(caught.exception, error)

    def test_explicit_protocol_inheritance_is_optional(self):
        class EmptySettings(Settings):
            @classmethod
            def from_mapping(cls, values):
                return cls()

        self.assertIsInstance(Config(settings=EmptySettings, values={}).validate(), EmptySettings)
        self.assertIsInstance(Config(settings=ToolSettings, values={}).validate(), ToolSettings)


if __name__ == "__main__":
    unittest.main()
