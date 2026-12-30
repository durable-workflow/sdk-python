"""What a workflow declares for its signals, queries and updates, and whether arguments fit."""

from __future__ import annotations

import inspect
import json
import types
import uuid
from collections.abc import Callable, Iterable, Mapping
from datetime import datetime
from typing import Annotated, Any, Literal, Union, get_args, get_origin, get_type_hints


def _string_annotation_type(annotation: str) -> tuple[str | None, bool]:
    value = annotation.strip().replace("typing.", "")
    if (
        (value.startswith("Optional[") or value.startswith("Union["))
        and value.endswith("]")
    ):
        inner = value[value.index("[") + 1 : -1]
        separator = "," if value.startswith("Union[") else None
        members = inner.split(separator) if separator is not None else [inner, "None"]
        return _union_annotation_type(members)
    if "|" in value:
        return _union_annotation_type(value.split("|"))

    base = value.split("[", 1)[0].strip().lower()
    protocol_type = {
        "any": "mixed",
        "bool": "bool",
        "callable": "callable",
        "dict": "array",
        "float": "float",
        "frozenset": "array",
        "int": "int",
        "iterable": "array",
        "list": "array",
        "mapping": "array",
        "none": "null",
        "nonetype": "null",
        "object": "mixed",
        "sequence": "array",
        "set": "array",
        "str": "string",
        "tuple": "array",
    }.get(base)
    if protocol_type is None:
        return None, True
    return protocol_type, protocol_type in {"mixed", "null"}


def _union_annotation_type(annotations: Iterable[Any]) -> tuple[str, bool]:
    types_seen: list[str] = []
    allows_null = False
    for annotation in annotations:
        protocol_type, member_allows_null = _command_parameter_type(annotation)
        if protocol_type is None or protocol_type == "mixed":
            return "mixed", True
        if protocol_type == "null":
            allows_null = True
        if protocol_type not in types_seen:
            types_seen.append(protocol_type)
        allows_null = allows_null or member_allows_null

    if not types_seen:
        return "mixed", True
    return "|".join(types_seen), allows_null


def _command_parameter_type(annotation: Any) -> tuple[str | None, bool]:
    if annotation is inspect.Parameter.empty:
        return None, True
    if isinstance(annotation, str):
        return _string_annotation_type(annotation)
    if annotation is Any or annotation is object:
        return "mixed", True
    if annotation is None or annotation is type(None):
        return "null", True

    origin = get_origin(annotation)
    if origin is Annotated:
        arguments = get_args(annotation)
        return _command_parameter_type(arguments[0]) if arguments else ("mixed", True)
    if origin in {Union, types.UnionType}:
        return _union_annotation_type(get_args(annotation))
    if origin is Literal:
        return _union_annotation_type(type(value) if value is not None else None for value in get_args(annotation))

    scalar_type = {
        bool: "bool",
        float: "float",
        int: "int",
        str: "string",
    }.get(annotation)
    if scalar_type is not None:
        return scalar_type, False
    if annotation in {datetime, uuid.UUID}:
        return "string", False

    candidate = origin or annotation
    if candidate is Callable:
        return "callable", False
    if isinstance(candidate, type):
        try:
            if issubclass(candidate, Mapping) or (
                issubclass(candidate, Iterable) and not issubclass(candidate, str | bytes)
            ):
                return "array", False
        except TypeError:
            pass

    # Custom Python objects do not have a language-neutral admission type.
    # Keep their arguments permissive and let the SDK serializer/handler
    # perform the language-specific conversion and validation.
    return None, True


def command_handler_contract(
    workflow_cls: type,
    command_name: str,
    attribute_name: str,
) -> dict[str, Any]:
    descriptor = inspect.getattr_static(workflow_cls, attribute_name)
    # Bind the handler as an instance does. So `self` is gone, but not the
    # `*args` that a decorator's wrapper takes it with.
    handler = descriptor.__get__(object(), workflow_cls) if hasattr(descriptor, "__get__") else descriptor
    try:
        signature_parameters = list(inspect.signature(handler).parameters.values())
    except (TypeError, ValueError):
        # Without a signature to read, the handler takes any arguments.
        signature_parameters = [inspect.Parameter("args", inspect.Parameter.VAR_POSITIONAL)]
    try:
        type_hints = get_type_hints(handler)
    except (NameError, TypeError):
        type_hints = {}

    parameters: list[dict[str, Any]] = []
    for position, parameter in enumerate(signature_parameters):
        if parameter.kind in {
            inspect.Parameter.KEYWORD_ONLY,
            inspect.Parameter.VAR_KEYWORD,
        }:
            raise TypeError(
                f"Workflow command handler {workflow_cls.__name__}.{attribute_name} "
                f"uses unsupported parameter {parameter.name!r}; handlers must accept positional arguments."
            )

        default_available = parameter.default is not inspect.Parameter.empty
        default: Any = None
        if default_available:
            default = parameter.default
            try:
                json.dumps(default, allow_nan=False)
            except (TypeError, ValueError) as exc:
                raise TypeError(
                    f"Workflow command handler {workflow_cls.__name__}.{attribute_name} "
                    f"has a non-serializable default for parameter {parameter.name!r}."
                ) from exc

        parameter_type, allows_null = _command_parameter_type(
            type_hints.get(parameter.name, parameter.annotation)
        )
        variadic = parameter.kind is inspect.Parameter.VAR_POSITIONAL
        parameters.append(
            {
                "name": parameter.name,
                "position": position,
                "required": not default_available and not variadic,
                "variadic": variadic,
                "default_available": default_available,
                "default": default,
                "type": parameter_type,
                "allows_null": allows_null,
            }
        )

    return {
        "name": command_name,
        "parameters": parameters,
    }


def workflow_command_contract(cls: type) -> dict[str, Any]:
    contract: dict[str, Any] = {}
    for plural, singular, registry_name in (
        ("queries", "query", "__workflow_queries__"),
        ("signals", "signal", "__workflow_signals__"),
        ("updates", "update", "__workflow_updates__"),
    ):
        registry = getattr(cls, registry_name, {}) or {}
        names = sorted(registry)
        contract[plural] = names
        contract[f"{singular}_contracts"] = [command_handler_contract(cls, name, registry[name]) for name in names]
    validators = getattr(cls, "__workflow_update_validators__", {}) or {}
    contract["update_validators"] = sorted(validators)
    return contract


class CommandArgumentsError(ValueError):
    """Arguments that don't fit the declaration. The text never contains a value."""


def _command_array(value: Any) -> bool:
    if isinstance(value, list):
        return True
    if not isinstance(value, dict) or not value:
        return False

    def integer_key(key: str) -> bool:
        if not key or len(key) > 20:
            return False
        try:
            number = int(key)
        except ValueError:
            return False
        return str(number) == key and -(2**63) <= number < 2**63

    return not any(integer_key(key) for key in value)


def _matches(parameter: dict[str, Any], value: Any) -> bool:
    if value is None:
        return parameter["allows_null"] is True
    types = (parameter["type"] or "mixed").split("|")
    return any(kind == "mixed" or (
        kind == "bool" and type(value) is bool
        or kind == "int" and type(value) is int
        or kind == "float" and type(value) in {int, float}
        or kind == "string" and isinstance(value, str)
        or kind == "array" and _command_array(value)
    ) for kind in types)


def command_arguments(
    values: Any, recorded: Any, local: dict[str, Any] | None,
) -> list[Any]:
    # Requests carry positional arguments. They have to match the declaration
    # before any code of the workflow runs.
    if not isinstance(values, list) or (recorded is not None and recorded != local):
        raise CommandArgumentsError("the declaration changed")
    if recorded is None:
        return values
    normalized = []
    consumed = 0
    for parameter in recorded["parameters"]:
        if parameter["variadic"]:
            arguments = values[consumed:]
            consumed = len(values)
        elif consumed < len(values):
            arguments = values[consumed:consumed + 1]
            consumed += 1
        elif parameter["default_available"]:
            normalized.append(parameter["default"])
            continue
        else:
            raise CommandArgumentsError("an argument is missing")
        if not all(_matches(parameter, value) for value in arguments):
            raise CommandArgumentsError(f"the argument for {parameter['name']!r} isn't of type {parameter['type']}")
        normalized.extend(arguments)
    if consumed < len(values):
        raise CommandArgumentsError("too many arguments")
    return normalized
