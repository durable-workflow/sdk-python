"""Bound diagnostic text using the same JSON encoder as the HTTP transport.

Only failure diagnostics may be reduced. Claim identity, classification and
retry policy remain exact, even when that makes the complete report unfit.
"""
from __future__ import annotations

import inspect
import json
import traceback
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import httpx

from ._avro_json import has_surrogate
from ._typed_values import diagnostics_protected
from .errors import (
    ActivityCancelled,
    ActivityFailure,
    FailureCause,
    FailureReportTooLarge,
    InvalidArgument,
    NonRetryableError,
    PayloadTypeMismatch,
    TypedValueError,
)

MESSAGE_BYTES = 62 * 1024
STACK_BYTES = 128 * 1024
DETAIL_BYTES = 64 * 1024
QUERY_FAILURE_BYTES = 32 * 1024
REQUEST_BYTES = 1024 * 1024
#: A completion holds the results of other steps, too. Only its texts are bounded as a failure report.
COMPLETION_BYTES = 32 * 1024 * 1024
UNENCODABLE_DETAILS = object()
_STACK_MARKER = "\n[truncated]"
_OPTIONAL = ("details", "diagnostics", "runtime_diagnostics", "validation_errors")
_EXCEPTION_IDENTITY = frozenset({
    "type", "class", "code", "reason", "non_retryable", "retryable", "retry_after_seconds",
    "next_retry_delay", "activity_type", "activity_attempt_id", "activity_execution_id",
    "failed_step_sequence", "failed_activity_execution_id",
})


_DIAGNOSTIC_CHAIN_LIMIT = 64


def decoder_diagnostic(error: BaseException) -> TypedValueError | None:
    """The TypedValueError behind a decode or binding failure, if any."""
    seen: set[int] = set()
    current: BaseException | None = error
    while current is not None and id(current) not in seen and len(seen) < _DIAGNOSTIC_CHAIN_LIMIT:
        seen.add(id(current))
        if isinstance(current, TypedValueError):
            return current
        current = current.__cause__ or (None if current.__suppress_context__ else current.__context__)
    return None


def protected_decoder_text(error: BaseException) -> str | None:
    """Value-free text for a decode failure while payload protection is active.

    Only structure is kept: sequences, the field path (map entries are named by
    position) and the declared type. Decoder detail, constructor messages and
    tracebacks can quote decrypted plaintext, so they are never included.
    Returns ``None`` when protection is off or the error is not a decode failure.
    """
    if not diagnostics_protected():
        return None
    typed = decoder_diagnostic(error)
    if typed is None:
        if not isinstance(error, PayloadTypeMismatch):
            return None
        # An envelope that does not decode: name the failing decoder only.
        cause = error.__cause__
        text = f"{type(cause).__name__ if cause is not None else 'decode failure'}; the protected value is not shown"
    else:
        text = f"{typed.path}: expected {typed.expected}; the protected value is not shown"
    if isinstance(error, PayloadTypeMismatch):
        # A received signal has no workflow sequence of its own.
        positions = (
            [] if error.recorded == "signal_arguments" else [f"workflow sequence {int(error.workflow_sequence)}"]
        )
        if error.history_sequence is not None:
            positions.append(f"history sequence {int(error.history_sequence)}")
        sequences = ", ".join(positions) or "received signal"
        text = f"PayloadTypeMismatch ({sequences}): {text}"
    return text


def exception_message(error: BaseException, *, fallback: str | None = None) -> str:
    """What the Server is told about *error*.

    The text of an application's error can quote a value. Under payload protection it stays in the
    worker, and only an error of the SDK, whose text names no value, is sent as it is.
    UTF-8 can't hold half an emoji, which cutting a text can leave. A question mark takes its place.
    """
    name = error.failure_type if isinstance(error, ActivityFailure) else type(error).__name__
    if diagnostics_protected() and not getattr(error, "_names_no_value", False):
        return protected_decoder_text(error) or (
            f"{name} was raised. Payload protection is on, so its message is only in the worker's log."
        )
    message = str(error)
    if message.strip():
        return _utf8(message).decode()
    return fallback or f"{name} was raised without a message."


def failure_stack_trace(error: BaseException) -> str | None:
    """The chained traceback. Under payload protection only what the SDK itself can say about the error."""
    if diagnostics_protected():
        return str(error) if getattr(error, "_names_no_value", False) else protected_decoder_text(error)
    return _utf8("".join(traceback.format_exception(type(error), error, error.__traceback__))).decode()


_CLASSIFIED_CAUSE_DEPTH = 64


@dataclass(frozen=True)
class ActivityFailureClassification:
    """The portable application failure an activity reports.

    ``source`` is the exception that supplies the message: the innermost
    classified layer, or the raised exception when no layer is classified.
    """

    failure_type: str
    non_retryable: bool
    source: BaseException
    details: Any = None
    classified: bool = False


def _classified_layer(error: BaseException) -> tuple[str, bool, Any] | None:
    if isinstance(error, ActivityFailure):
        return error.failure_type, error.non_retryable, error.details
    if isinstance(error, NonRetryableError):
        return type(error).__name__, True, None
    return None


def require_matching_arguments(activity_type: str, fn: Callable[..., Any], arguments: Sequence[Any]) -> None:
    """Refuse a call that this function can never take. A retry would fail the same way."""
    try:
        signature = inspect.signature(fn, follow_wrapped=False)
    except (TypeError, ValueError):  # a callable that doesn't say what it takes
        return
    try:
        signature.bind(*arguments)
    except TypeError as error:
        count = f"{len(arguments)} argument{'' if len(arguments) == 1 else 's'}"
        raise NonRetryableError(f"activity {activity_type!r} was called with {count}: {error}") from None


def classify_activity_failure(error: BaseException) -> ActivityFailureClassification:
    """Classify an activity failure through its explicit cause chain.

    Only ``raise ... from cause`` links count, like an explicit wrapper in the
    other SDKs; implicit exception context does not. The innermost classified
    layer supplies the type, message and details. Any classified layer can set
    ``non_retryable``, and no layer can clear it. Cancellation is not unwrapped.
    """
    layers: list[tuple[BaseException, tuple[str, bool, Any]]] = []
    if not isinstance(error, ActivityCancelled):
        seen: set[int] = set()
        current: BaseException | None = error
        while current is not None and id(current) not in seen and len(seen) < _CLASSIFIED_CAUSE_DEPTH:
            seen.add(id(current))
            layer = _classified_layer(current)
            if layer is not None:
                layers.append((current, layer))
            current = current.__cause__
    if not layers:
        return ActivityFailureClassification(type(error).__name__, False, error)
    source, (failure_type, _, details) = layers[-1]
    return ActivityFailureClassification(
        failure_type, any(layer[1] for _, layer in layers), source, details, classified=True,
    )


# Server #1477: the portable v1 cause list on a remote activity failure report.
CAUSE_CHAIN_CAPABILITY = "activity_failure_cause_chain"
CAUSE_READER_CAPABILITY = "activity_failure_cause_chain_reader"
_V1_CAUSE_BOUNDS = {"max_causes": 8, "max_encoded_bytes": 16_384, "max_type_bytes": 128, "max_message_bytes": 2_048}
# Walk at most this many links collecting candidates; the bounds cut further.
_CAUSE_WALK_LIMIT = 64
# The whitespace set Server applies to the top-level message (Laravel trim).
_BLANK_CHARACTERS = "".join([
    "\0", "\t\n\v\f\r", " ", "\u0085", "\u00a0", "\u00ad", "\u034f", "\u061c", "\u115f", "\u1160",
    "\u1680", "\u17b4", "\u17b5", "\u180e", *map(chr, range(0x2000, 0x2010)), "\u2028", "\u2029",
    "\u202f", "\u205f", *map(chr, range(0x2060, 0x2066)), *map(chr, range(0x206A, 0x2070)), "\u2800",
    "\u3000", "\u3164", "\ufeff", "\uffa0", "\U0001d159", *map(chr, range(0x1D173, 0x1D17B)), "\U000e0020",
])


@dataclass(frozen=True)
class CauseChainBounds:
    """The negotiated v1 bounds for ``failure.causes``."""

    max_causes: int
    max_encoded_bytes: int
    max_type_bytes: int
    max_message_bytes: int


def cause_chain_bounds(server_capabilities: Any) -> CauseChainBounds | None:
    """The v1 bounds a Server advertises, or ``None`` when it does not admit causes.

    An absent member, another version or a malformed descriptor means the
    producer sends no list. Advertised bounds above the v1 maxima are capped.
    """
    if not isinstance(server_capabilities, Mapping):
        return None
    descriptor = server_capabilities.get(CAUSE_CHAIN_CAPABILITY)
    if not isinstance(descriptor, Mapping) or type(descriptor.get("version")) is not int \
            or descriptor["version"] != 1:
        return None
    bounds: dict[str, int] = {}
    for field, maximum in _V1_CAUSE_BOUNDS.items():
        value = descriptor.get(field)
        if type(value) is not int or value <= 0:
            return None
        bounds[field] = min(value, maximum)
    return CauseChainBounds(**bounds)


def failure_cause_candidates(source: BaseException) -> tuple[tuple[str, str], ...]:
    """The portable causes below the reported failure, immediate cause first.

    Follows the explicit ``__cause__`` chain, as classification does, and ends
    at the first link that is not a :class:`FailureCause` or at a cycle. The
    result is unbounded; :func:`bounded_failure_causes` applies the limits.
    Under payload protection the causes stay in the worker, as the message does.
    """
    if diagnostics_protected():
        return ()
    candidates: list[tuple[str, str]] = []
    seen = {id(source)}
    current = source.__cause__
    while (isinstance(current, FailureCause) and id(current) not in seen
           and len(candidates) < _CAUSE_WALK_LIMIT):
        seen.add(id(current))
        failure_type, message = current.failure_type, current.message
        if not isinstance(failure_type, str) or not isinstance(message, str):
            break
        candidates.append((failure_type, message))
        current = current.__cause__
    return tuple(candidates)


def _cause_text_fits(text: str, limit: int) -> bool:
    if "\0" in text or not text.strip(_BLANK_CHARACTERS):
        return False
    try:
        return len(text.encode("utf-8")) <= limit
    except UnicodeEncodeError:
        return False


def encoded_causes_bytes(causes: Sequence[Mapping[str, str]]) -> int:
    """Compact JSON size with literal non-ASCII and solidus, as Server measures it."""
    return len(json.dumps(list(causes), ensure_ascii=False, separators=(",", ":")).encode("utf-8"))


def bounded_failure_causes(
    candidates: Sequence[tuple[str, str]], bounds: CauseChainBounds | None,
) -> list[dict[str, str]] | None:
    """The longest prefix of ``candidates`` that fits ``bounds``, or ``None``.

    Stops at the first cause whose type or message is blank, contains U+0000,
    is not valid UTF-8 or is longer than its byte limit, after ``max_causes``
    entries, and before the first cause that would make the encoded list
    exceed ``max_encoded_bytes``. Strings are never trimmed or truncated. An
    empty result is ``None``: an empty list is never sent.
    """
    if bounds is None:
        return None
    causes: list[dict[str, str]] = []
    for failure_type, message in candidates:
        if len(causes) >= bounds.max_causes:
            break
        if not (_cause_text_fits(failure_type, bounds.max_type_bytes)
                and _cause_text_fits(message, bounds.max_message_bytes)):
            break
        record = {"type": failure_type, "message": message}
        if encoded_causes_bytes([*causes, record]) > bounds.max_encoded_bytes:
            break
        causes.append(record)
    return causes or None


def encoded_json(value: Any) -> bytes:
    """Use HTTPX's actual JSON settings, including escaping and NaN refusal."""
    return httpx.Request("POST", "https://failure.invalid", json=value).content


class UnwritableRequest(InvalidArgument):
    """A request has a text that UTF-8 can't hold, such as half an emoji. It names the field and not the text."""

    def __init__(self, body: Any) -> None:
        field = next((field for field, text in _texts(body) if has_surrogate(text)), "unknown")
        super().__init__(f"The {ascii(field)[1:-1]} field must be valid Unicode.")


def _texts(value: Any, field: str = "") -> Iterator[tuple[str, str]]:
    """Each text of this JSON, and each name in it, with the place where it stands."""
    if isinstance(value, str):
        yield field, value
    elif isinstance(value, Mapping | list | tuple):
        for name, member in value.items() if isinstance(value, Mapping) else enumerate(value):
            inner = f"{field}.{name}" if field else str(name)
            yield from _texts(name, inner)
            yield from _texts(member, inner)


def _size(value: Any) -> int | None:
    try:
        return len(encoded_json(value))
    except (TypeError, ValueError, RecursionError):
        return None


def _utf8(value: str) -> bytes:
    return value.encode("utf-8", errors="replace")


def _prefix(value: str, size: int) -> str:
    return _utf8(value)[:max(0, size)].decode("utf-8", errors="ignore")


def _marker(omitted: dict[str, int | None]) -> str:
    return "\n[truncated " + encoded_json({"omitted_fields": omitted}).decode("utf-8") + "]"


class _ObservedLocalFailure(str):
    """A local message already delivered to workflow code.

    JSON serializes this as ordinary text. Keep the in-memory distinction until
    encoding so final batch fitting cannot change first-run/replay behavior.
    """


@dataclass
class _Report:
    original: dict[str, Any]
    terminal: bool = False
    structured: bool = False

    def _copy(self) -> dict[str, Any]:
        result = dict(self.original)
        if self.terminal and isinstance(result.get("exception"), dict):
            result["exception"] = dict(result["exception"])
        return result

    def prepare(self) -> dict[str, Any]:
        result = self._copy()
        omitted: dict[str, int | None] = {}
        self._bound_metadata(result, omitted, DETAIL_BYTES)
        if omitted:
            self._attach_diagnostics(result, omitted)
        return result

    def render(self, budget: int) -> dict[str, Any]:
        result = self._copy()
        if isinstance(result.get("message"), _ObservedLocalFailure):
            return result
        previous: dict[str, int | None] = {}
        if self.structured:
            self._previous_sizes(previous)
        omitted = dict(previous)
        message = result.get("message", "")
        message_limit = min(MESSAGE_BYTES, budget)
        if len(_utf8(message)) > message_limit or _prefix(message, len(_utf8(message))) != message:
            omitted.setdefault("message", len(_utf8(message)))
        self._bound_stack(result, omitted, min(STACK_BYTES, budget))
        self._bound_metadata(result, omitted, min(DETAIL_BYTES, budget))
        if not omitted:
            return result
        if self._unchanged(previous, omitted, budget):
            return result
        # Inserting the marker can itself shorten an otherwise small message,
        # and inserting diagnostics can require omitting another optional field.
        # Recompute until the finite set of omitted fields is stable.
        while True:
            before = dict(omitted)
            self._attach_diagnostics(result, omitted)
            marker = _marker(omitted)
            if len(_utf8(message)) + len(_utf8(marker)) > message_limit:
                omitted.setdefault("message", len(_utf8(message)))
            if omitted == before:
                break
        retained = max(0, message_limit - len(_utf8(marker)))
        result["message"] = _prefix(message, retained) + marker
        return result

    @staticmethod
    def _bound_stack(result: dict[str, Any], omitted: dict[str, int | None], stack_limit: int) -> None:
        stack = result.get("stack_trace")
        if isinstance(stack, str) and len(_utf8(stack)) > stack_limit:
            omitted.setdefault("stack_trace", len(_utf8(stack)))
            if stack_limit >= len(_STACK_MARKER):
                result["stack_trace"] = _prefix(stack, stack_limit - len(_STACK_MARKER)) + _STACK_MARKER
            else:
                result.pop("stack_trace", None)

    def _unchanged(
        self, previous: dict[str, int | None], omitted: dict[str, int | None], budget: int,
    ) -> bool:
        message = self.original.get("message", "")
        stack = self.original.get("stack_trace")
        return bool(
            previous and previous == omitted and message.endswith(_marker(previous))
            and len(_utf8(message)) <= min(MESSAGE_BYTES, budget)
            and (not isinstance(stack, str) or len(_utf8(stack)) <= min(STACK_BYTES, budget))
        )

    def _bound_metadata(self, result: dict[str, Any], omitted: dict[str, int | None], budget: int) -> None:
        fields = ("exception",) if self.terminal else _OPTIONAL
        values = {key: result[key] for key in fields if key in result}
        size = _size(values)
        if size is not None and size <= budget:
            return
        for key, value in values.items():
            omitted.setdefault(key, _size(value))
            if key == "exception" and isinstance(value, dict):
                result[key] = {k: v for k, v in value.items() if k in _EXCEPTION_IDENTITY}
            else:
                result.pop(key, None)

    def _previous_sizes(self, omitted: dict[str, int | None]) -> None:
        original = self.original.get("exception", {}) if self.terminal else self.original
        diagnostics = original.get("diagnostics") if isinstance(original, dict) else None
        previous = diagnostics.get("failure_report") if isinstance(diagnostics, dict) else None
        sizes = previous.get("omitted_fields") if isinstance(previous, dict) else None
        if not isinstance(sizes, dict):
            return
        for key, size in sizes.items():
            if (key in {*_OPTIONAL, "exception", "message", "stack_trace"}
                    and (size is None or type(size) is int and size >= 0)):
                omitted[key] = size

    def _attach_diagnostics(self, result: dict[str, Any], omitted: dict[str, int | None]) -> None:
        if not self.structured:
            return
        container = result.setdefault("exception", {}) if self.terminal else result
        self._previous_sizes(omitted)
        original = self.original.get("exception", {}) if self.terminal else self.original
        existing = original.get("diagnostics") if isinstance(original, dict) else None
        diagnostics = dict(existing) if isinstance(existing, dict) and "diagnostics" not in omitted else {}
        diagnostics["failure_report"] = {"omitted_fields": omitted}
        container["diagnostics"] = diagnostics
        optional = {key: container[key] for key in _OPTIONAL if key in container}
        size = _size(container if self.terminal else optional)
        if size is not None and size <= DETAIL_BYTES:
            return
        self._omit_optional_metadata(container, omitted, existing)

    def _omit_optional_metadata(
        self, container: dict[str, Any], omitted: dict[str, int | None], existing: Any,
    ) -> None:
        # Count inserted diagnostics too. Omit optional fields whole so an
        # Avro envelope is either valid and intact or explicitly absent.
        if existing is not None:
            omitted.setdefault("diagnostics", _size(existing))
        # Snapshot the keys because the loop removes entries from this dictionary.
        for key in list(container):
            removable = key not in _EXCEPTION_IDENTITY if self.terminal else key in _OPTIONAL
            if removable and key != "diagnostics":
                omitted.setdefault(key if key in _OPTIONAL else "exception", _size(container.pop(key)))
        container["diagnostics"] = {"failure_report": {"omitted_fields": omitted}}


def _command_reports(command: dict[str, Any]) -> list[tuple[tuple[str | int, ...], _Report]]:
    kind = command.get("type")
    terminal = kind == "fail_workflow"
    result: list[tuple[tuple[str | int, ...], _Report]] = []
    if kind in {"fail_workflow", "fail_update"} or kind == "record_local_activity" and "message" in command:
        result.append(((), _Report(command, terminal=terminal, structured=terminal)))
    if kind == "record_local_activity":
        for index, attempt in enumerate(command.get("attempts", [])):
            if isinstance(attempt, dict) and "message" in attempt:
                result.append((("attempts", index), _Report(attempt)))
    return result


def _reports(path: str, body: dict[str, Any]) -> list[tuple[tuple[str | int, ...], _Report]]:
    failure = body.get("failure")
    if isinstance(failure, dict) and (path.endswith(("/fail", "/reject"))):
        return [(("failure",), _Report(failure, structured="/activity-tasks/" in path))]
    if "/local-activities/" in path and path.endswith("/outcome"):
        report = body.get("report")
        if isinstance(report, dict) and "message" in report:
            return [(("report",), _Report(report))]
    commands = body.get("commands")
    if not isinstance(commands, list) or not path.endswith("/complete"):
        return []
    return [
        (("commands", index, *location), report)
        for index, command in enumerate(commands) if isinstance(command, dict)
        for location, report in _command_reports(command)
    ]


def _replace_report(body: Any, location: tuple[str | int, ...], report: dict[str, Any]) -> Any:
    if not location:
        return report
    result: Any = dict(body) if isinstance(body, dict) else list(body)
    key = location[0]
    result[key] = _replace_report(body[key], location[1:], report)
    return result


def prepare_failure_request(path: str, body: Any) -> Any:
    """Omit oversized diagnostic envelopes before optional payload uploads.

    Keep original message/stack text until the final fit so its original sizes
    survive normal externalization of unrelated business payloads in a batch.
    """
    if not path.startswith("/worker/") or not isinstance(body, dict):
        return body
    result = body
    for location, report in _reports(path, body):
        if report.structured:
            result = _replace_report(result, location, report.prepare())
    return result


def _render_reports(
    body: dict[str, Any], reports: list[tuple[tuple[str | int, ...], _Report]], budget: int, limit: int,
) -> dict[str, Any]:
    result = body
    for location, report in reports:
        rendered = report.render(budget)
        metadata = rendered.get("exception", {}) if report.terminal else {
            key: rendered[key] for key in _OPTIONAL if key in rendered
        }
        metadata_size = _size(metadata)
        if metadata_size is None or metadata_size > DETAIL_BYTES:
            raise FailureReportTooLarge(limit)
        result = _replace_report(result, location, rendered)
    return result


def bound_failure_request(path: str, body: Any, limit: int = REQUEST_BYTES) -> Any:
    if not path.startswith("/worker/") or not isinstance(body, dict):
        return body
    reports = _reports(path, body)
    if not reports:
        return body
    query_failure = "/query-tasks/" in path and path.endswith("/fail")
    budget = min(STACK_BYTES, QUERY_FAILURE_BYTES) if query_failure else STACK_BYTES
    while True:
        result = _render_reports(body, reports, budget, limit)
        size = _size(result)
        failure_size = _size(result.get("failure")) if query_failure else 0
        if (
            size is not None and size <= limit
            and (not query_failure or (failure_size is not None and failure_size <= QUERY_FAILURE_BYTES))
        ):
            return result
        if budget == 0:
            raise FailureReportTooLarge(limit)
        budget //= 2


def matches_recorded_failure_message(recorded: Any, message: str) -> bool:
    """Whether ``recorded`` equals ``message`` or a bounded rendering of it."""
    if recorded == message:
        return True
    if not isinstance(recorded, str):
        return False
    bounded = _Report({"type": "fail_workflow", "message": message}, terminal=True, structured=True).render(
        STACK_BYTES,
    ).get("message")
    if recorded == bounded:
        return True
    cut = recorded.rfind("\n[truncated {")
    return cut >= 0 and recorded.endswith("]") and message.startswith(recorded[:cut])


def normalize_local_failure(
    command: dict[str, Any], *, lease_owner: str, workflow_task_attempt: int, limit: int = COMPLETION_BYTES,
) -> dict[str, Any]:
    """Fit local diagnostics before the workflow sees its durable failure.

    Business arguments can still be externalized by Client. Include all claim,
    retry and attempt data here; the final complete request is measured again.
    An already observed message is then immutable, including on a lower limit
    discovered later or when another command makes the batch unfit.
    """
    frame = {key: value for key, value in command.items() if key != "arguments"}
    body = {"lease_owner": lease_owner, "workflow_task_attempt": workflow_task_attempt, "commands": [frame]}
    normalized = bound_failure_request("/worker/workflow-tasks/local/complete", body, limit)["commands"][0]
    normalized = {**command, **normalized}
    if isinstance(normalized.get("message"), str):
        normalized["message"] = _ObservedLocalFailure(normalized["message"])
    for attempt in normalized.get("attempts", []):
        if isinstance(attempt, dict) and isinstance(attempt.get("message"), str):
            attempt["message"] = _ObservedLocalFailure(attempt["message"])
    return normalized
