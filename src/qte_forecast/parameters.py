"""What a model lets an operator set, and how a typed value is read.

A model declares its parameters as tables; ``[models.<name>.params]`` and the
``/forecast`` command both set them. The same declaration is what the bot shows
as usage, so a new model needs no change on the bot's side.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

DECLARATION_KEYS = frozenset(
    {"name", "type", "default", "choices", "minimum", "maximum", "description"}
)
VALUE_TYPES = ("float", "int", "str", "bool")

_TRUE_WORDS = frozenset({"true", "yes", "on", "1"})
_FALSE_WORDS = frozenset({"false", "no", "off", "0"})


@dataclass(frozen=True, slots=True)
class ForecastParameter:
    """One declared parameter. ``default=None`` means a value is required."""

    parameter_name: str
    value_type: str = "float"
    default: Any = None
    choices: tuple[Any, ...] = ()
    minimum: float | None = None
    maximum: float | None = None
    description: str = ""

    @classmethod
    def parse(cls, declared: Mapping[str, Any]) -> ForecastParameter:
        unknown = sorted(set(declared) - DECLARATION_KEYS)
        if unknown:
            raise ValueError(f"unknown parameter key(s): {', '.join(unknown)}")
        parameter_name = str(declared.get("name", "")).strip()
        if not parameter_name.isidentifier():
            raise ValueError(f"a parameter needs an identifier as its name, got {parameter_name!r}")
        value_type = declared.get("type", "float")
        if value_type not in VALUE_TYPES:
            raise ValueError(f"{parameter_name}: type must be one of {', '.join(VALUE_TYPES)}")
        limits = {bound: declared.get(bound) for bound in ("minimum", "maximum")}
        for bound, limit in limits.items():
            if limit is None:
                continue
            if value_type not in ("float", "int"):
                raise ValueError(f"{parameter_name}: {bound} only applies to a number")
            if isinstance(limit, bool) or not isinstance(limit, int | float):
                raise ValueError(f"{parameter_name}: {bound} must be a number, got {limit!r}")
        parameter = cls(
            parameter_name=parameter_name,
            value_type=value_type,
            choices=tuple(_convert(choice, value_type) for choice in declared.get("choices", ())),
            **limits,
            description=str(declared.get("description", "")),
        )
        if declared.get("default") is None:
            return parameter
        # The default goes through the same reading as a typed value, so a
        # model cannot ship one its own limits refuse.
        default = parameter.read(declared["default"])
        return cls(
            parameter_name=parameter.parameter_name,
            value_type=parameter.value_type,
            default=default,
            choices=parameter.choices,
            minimum=parameter.minimum,
            maximum=parameter.maximum,
            description=parameter.description,
        )

    def read(self, supplied: Any) -> Any:
        """*supplied* — a TOML value or a typed word — as this parameter's type."""
        try:
            converted = _convert(supplied, self.value_type)
        except (TypeError, ValueError):
            raise ValueError(
                f"{self.parameter_name} must be {self.value_type}, got {supplied!r}"
            ) from None
        if self.choices and converted not in self.choices:
            allowed = ", ".join(str(choice) for choice in self.choices)
            raise ValueError(f"{self.parameter_name} must be one of {allowed}, got {supplied!r}")
        if self.minimum is not None and converted < self.minimum:
            raise ValueError(f"{self.parameter_name} must be at least {self.minimum}")
        if self.maximum is not None and converted > self.maximum:
            raise ValueError(f"{self.parameter_name} must be at most {self.maximum}")
        return converted

    def describe(self) -> dict[str, Any]:
        """The declaration as the control plane sends it."""
        return {
            "name": self.parameter_name,
            "type": self.value_type,
            "default": self.default,
            "choices": list(self.choices),
            "minimum": self.minimum,
            "maximum": self.maximum,
            "description": self.description,
        }


def parse_parameters(declared: Iterable[Mapping[str, Any]]) -> tuple[ForecastParameter, ...]:
    parsed = tuple(ForecastParameter.parse(table) for table in declared)
    names = [parameter.parameter_name for parameter in parsed]
    repeated = sorted({label for label in names if names.count(label) > 1})
    if repeated:
        raise ValueError(f"parameter(s) declared twice: {', '.join(repeated)}")
    return parsed


def resolve_parameters(
    declared: Sequence[ForecastParameter], *layers: Mapping[str, Any]
) -> dict[str, Any]:
    """Every declared parameter's value: its default, then each layer on top.

    A name nobody declared is refused rather than passed through: a misspelled
    key would otherwise leave the default running and say nothing.
    """
    by_name = {parameter.parameter_name: parameter for parameter in declared}
    resolved = {label: parameter.default for label, parameter in by_name.items()}
    for layer in layers:
        unknown = sorted(set(layer) - set(by_name))
        if unknown:
            available = ", ".join(by_name) or "none"
            raise ValueError(f"unknown parameter(s): {', '.join(unknown)} (available: {available})")
        for label, supplied in layer.items():
            resolved[label] = by_name[label].read(supplied)
    missing = sorted(label for label, chosen in resolved.items() if chosen is None)
    if missing:
        raise ValueError(f"missing required parameter(s): {', '.join(missing)}")
    return resolved


def _convert(supplied: Any, value_type: str) -> Any:
    if value_type == "str":
        return str(supplied)
    if value_type == "bool":
        if isinstance(supplied, bool):
            return supplied
        word = str(supplied).strip().lower()
        if word in _TRUE_WORDS:
            return True
        if word in _FALSE_WORDS:
            return False
        raise ValueError(word)
    if isinstance(supplied, bool):
        raise TypeError("a boolean is not a number")
    if value_type == "int":
        converted = float(supplied)
        if not converted.is_integer():
            raise ValueError(supplied)
        return int(converted)
    converted = float(supplied)
    if not math.isfinite(converted):
        raise ValueError(supplied)
    return converted


__all__ = ["ForecastParameter", "parse_parameters", "resolve_parameters"]
