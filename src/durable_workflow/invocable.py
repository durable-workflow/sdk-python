from __future__ import annotations

import asyncio
import base64
import inspect
import json
import logging
import time
import traceback
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, cast

from . import serializer
from ._failure_reporting import (
    DETAIL_BYTES,
    ActivityFailureClassification,
    classify_activity_failure,
    encoded_json,
    exception_message,
)
from ._typed_values import to_payload_value
from .errors import ActivityCancelled
from .external_storage import ExternalPayloadCache, ExternalStorageDriver
from .external_task_input import ExternalTaskInput, parse_external_task_input
from .external_task_result import (
    EXTERNAL_TASK_RESULT_MEDIA_TYPE,
    EXTERNAL_TASK_RESULT_SCHEMA,
    EXTERNAL_TASK_RESULT_VERSION,
)

InvocableActivityCallable = Callable[..., Any | Awaitable[Any]]

log = logging.getLogger(__name__)


class InvocableActivityHandler:
    """Reference adapter for activity-grade invocable carriers.

    The handler consumes the stable external-task input envelope and returns
    the stable external-task result envelope. It deliberately rejects workflow
    tasks so lightweight HTTP/serverless carriers cannot become hidden workflow
    runtimes.
    """

    def __init__(
        self,
        handlers: Mapping[str, InvocableActivityCallable],
        *,
        carrier: str = "python-invocable",
        result_codec: str = serializer.AVRO_CODEC,
        external_storage: ExternalStorageDriver | None = None,
        external_storage_cache: ExternalPayloadCache | None = None,
    ) -> None:
        if result_codec not in serializer.SUPPORTED_CODECS:
            raise ValueError(f"unsupported invocable result codec {result_codec!r}")
        self.handlers = dict(handlers)
        self.carrier = carrier
        self.result_codec = result_codec
        self.external_storage = external_storage
        self.external_storage_cache = external_storage_cache

    async def handle(self, envelope: Mapping[str, Any]) -> dict[str, Any]:
        started = time.monotonic()
        task_input = parse_external_task_input(envelope)

        if not task_input.is_activity_task:
            return self._failure(
                task_input,
                started,
                kind="application",
                classification="application_error",
                message="invocable activity handlers only accept activity_task inputs",
                failure_type="UnsupportedExternalTaskKind",
                retryable=False,
            )

        deadline_failure = self._expired_deadline_failure(task_input, started)
        if deadline_failure is not None:
            return deadline_failure

        handler_name = task_input.task.handler
        handler = self.handlers.get(handler_name or "")
        if handler is None:
            return self._failure(
                task_input,
                started,
                kind="application",
                classification="application_error",
                message=f"no invocable activity handler registered for {handler_name!r}",
                failure_type="UnknownActivityHandler",
                retryable=False,
            )

        try:
            args = self._decode_arguments(task_input)
            timeout_seconds = self._remaining_timeout_seconds(task_input)
            result = handler(*args)
            if inspect.isawaitable(result):
                result = await asyncio.wait_for(result, timeout=timeout_seconds)
        except ActivityCancelled:
            return self._failure(
                task_input,
                started,
                kind="cancellation",
                classification="cancelled",
                message="Activity was cancelled before the handler completed.",
                failure_type="ActivityCancelled",
                retryable=False,
                cancelled=True,
            )
        except Exception as exc:
            classification = classify_activity_failure(exc)
            if not classification.classified:
                return self._unclassified_failure(task_input, started, exc)
            # A classified failure keeps its classification through explicit
            # wrappers, including timeout and TypeError/ValueError wrappers.
            return self._failure(
                task_input,
                started,
                kind="application",
                classification="application_error",
                message=exception_message(classification.source),
                failure_type=classification.failure_type,
                stack_trace=traceback.format_exc(),
                retryable=not classification.non_retryable,
                details=self._failure_details(classification),
            )

        deadline_failure = self._expired_deadline_failure(task_input, started, completed=True)
        if deadline_failure is not None:
            return deadline_failure

        return self._success(task_input, started, result)

    def _unclassified_failure(self, task_input: ExternalTaskInput, started: float, exc: Exception) -> dict[str, Any]:
        stack_trace = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
        if isinstance(exc, (asyncio.TimeoutError, TimeoutError)):
            return self._failure(
                task_input,
                started,
                kind="timeout",
                classification="deadline_exceeded",
                message=exception_message(exc, fallback="Invocable activity handler exceeded its deadline."),
                failure_type=type(exc).__name__,
                stack_trace=stack_trace,
                timeout_type="deadline_exceeded",
                retryable=True,
            )
        if isinstance(exc, (TypeError, ValueError)):
            return self._failure(
                task_input,
                started,
                kind="decode_failure",
                classification="decode_failure",
                message=f"Carrier could not decode or encode the activity payload: {exc}",
                failure_type=type(exc).__name__,
                stack_trace=stack_trace,
                retryable=False,
                details={"codec": self._input_codec(task_input)},
            )
        return self._failure(
            task_input,
            started,
            kind="application",
            classification="application_error",
            message=exception_message(exc),
            failure_type=type(exc).__name__,
            stack_trace=stack_trace,
            retryable=True,
        )

    def _failure_details(self, classification: ActivityFailureClassification) -> dict[str, str] | None:
        """Encode the innermost classified details, or omit them without losing the failure.

        The external-task result has no field for recording an omission, so
        details that cannot convert, cannot encode, or exceed the optional
        details budget are reported as ``null`` with a warning.
        """
        if classification.details is None:
            return None
        try:
            details = serializer.envelope(
                to_payload_value(classification.details), codec=self.result_codec, size_warning=None,
            )
            if len(encoded_json(details)) > DETAIL_BYTES:
                raise ValueError("activity failure details exceed the optional details budget")
        except Exception:
            log.warning("invocable activity failure details omitted: they could not be encoded within the budget")
            return None
        return details

    def _decode_arguments(self, task_input: ExternalTaskInput) -> list[Any]:
        raw_args = task_input.payloads["arguments"]
        if raw_args is None:
            return []

        decoded = serializer.decode_envelope(
            raw_args,
            codec=self._input_codec(task_input),
            external_storage=self.external_storage,
            external_storage_cache=self.external_storage_cache,
        )
        if decoded is None:
            return []
        if isinstance(decoded, list):
            return decoded
        return [decoded]

    @staticmethod
    def _input_codec(task_input: ExternalTaskInput) -> str:
        raw_args = task_input.payloads.get("arguments")
        if isinstance(raw_args, Mapping):
            codec = raw_args.get("codec")
            if isinstance(codec, str):
                return codec
        return serializer.AVRO_CODEC

    def _expired_deadline_failure(
        self,
        task_input: ExternalTaskInput,
        started: float,
        *,
        completed: bool = False,
    ) -> dict[str, Any] | None:
        now = datetime.now(timezone.utc)
        for name, expires_at in self._deadline_candidates(task_input).items():
            try:
                expires_at_utc = self._parse_deadline(expires_at)
            except ValueError as exc:
                return self._failure(
                    task_input,
                    started,
                    kind="decode_failure",
                    classification="decode_failure",
                    message=f"Carrier could not parse activity deadline {name}: {exc}",
                    failure_type=type(exc).__name__,
                    stack_trace=traceback.format_exc(),
                    retryable=False,
                    details={"deadline": name, "expires_at": expires_at},
                )
            if expires_at_utc <= now:
                suffix = "completed after" if completed else "received after"
                return self._failure(
                    task_input,
                    started,
                    kind="timeout",
                    classification="deadline_exceeded",
                    message=f"Invocable activity task {suffix} {name}.",
                    failure_type="ExternalTaskDeadlineExceeded",
                    timeout_type="deadline_exceeded",
                    retryable=True,
                    details={"deadline": name, "expires_at": expires_at},
                )
        return None

    def _remaining_timeout_seconds(self, task_input: ExternalTaskInput) -> float | None:
        now = datetime.now(timezone.utc)
        remaining = [
            max(0.0, (self._parse_deadline(expires_at) - now).total_seconds())
            for expires_at in self._deadline_candidates(task_input).values()
        ]
        if not remaining:
            return None
        return min(remaining)

    @staticmethod
    def _deadline_candidates(task_input: ExternalTaskInput) -> dict[str, str]:
        candidates = {"lease.expires_at": task_input.lease.expires_at}
        for key, value in (task_input.deadlines or {}).items():
            if isinstance(value, str):
                candidates[f"deadlines.{key}"] = value
        return candidates

    @staticmethod
    def _parse_deadline(value: str) -> datetime:
        normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
        parsed = datetime.fromisoformat(normalized)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)

    def _success(self, task_input: ExternalTaskInput, started: float, result: Any) -> dict[str, Any]:
        return {
            "schema": EXTERNAL_TASK_RESULT_SCHEMA,
            "version": EXTERNAL_TASK_RESULT_VERSION,
            "outcome": {
                "status": "succeeded",
                "recorded": True,
            },
            "task": self._task_identity(task_input),
            "result": {
                "payload": serializer.envelope(result, codec=self.result_codec),
                "metadata": {
                    "content_type": "application/vnd.durable-workflow.result+json",
                },
            },
            "metadata": self._metadata(task_input, started),
        }

    def _failure(
        self,
        task_input: ExternalTaskInput,
        started: float,
        *,
        kind: str,
        classification: str,
        message: str,
        failure_type: str,
        retryable: bool,
        stack_trace: str | None = None,
        timeout_type: str | None = None,
        cancelled: bool = False,
        details: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        return {
            "schema": EXTERNAL_TASK_RESULT_SCHEMA,
            "version": EXTERNAL_TASK_RESULT_VERSION,
            "outcome": {
                "status": "failed",
                "retryable": retryable,
                "recorded": True,
            },
            "task": self._task_identity(task_input),
            "failure": {
                "kind": kind,
                "classification": classification,
                "message": message,
                "type": failure_type,
                "stack_trace": stack_trace,
                "timeout_type": timeout_type,
                "cancelled": cancelled,
                "details": details,
            },
            "metadata": self._metadata(task_input, started),
        }

    @staticmethod
    def _task_identity(task_input: ExternalTaskInput) -> dict[str, Any]:
        return {
            "id": task_input.task.id,
            "kind": task_input.task.kind,
            "attempt": task_input.task.attempt,
            "idempotency_key": task_input.task.idempotency_key,
        }

    def _metadata(self, task_input: ExternalTaskInput, started: float) -> dict[str, Any]:
        return {
            "handler": task_input.task.handler,
            "carrier": self.carrier,
            "duration_ms": max(0, int((time.monotonic() - started) * 1000)),
        }


async def handle_invocable_activity(
    envelope: Mapping[str, Any],
    handlers: Mapping[str, InvocableActivityCallable],
    **options: Any,
) -> dict[str, Any]:
    """Handle one invocable activity task with a temporary adapter instance."""

    return await InvocableActivityHandler(handlers, **options).handle(envelope)


@dataclass(frozen=True)
class InvocableHttpResponse:
    """Structured HTTP response from an invocable activity carrier endpoint."""

    status_code: int
    headers: Mapping[str, str]
    body: str

    def json(self) -> dict[str, Any]:
        decoded = json.loads(self.body)
        if not isinstance(decoded, dict):
            raise ValueError("invocable HTTP response body is not a JSON object")
        return cast(dict[str, Any], decoded)


async def handle_invocable_http_request(
    body: bytes | str | Mapping[str, Any],
    handlers: Mapping[str, InvocableActivityCallable],
    **options: Any,
) -> InvocableHttpResponse:
    """Handle one HTTP-addressed invocable activity request.

    The server expects a structured external-task result envelope on HTTP 200.
    Bad request bodies return HTTP 400 because no durable task identity can be
    recovered for a valid failure envelope.
    """

    try:
        envelope = _coerce_json_object(body)
    except (TypeError, ValueError) as exc:
        return InvocableHttpResponse(
            status_code=400,
            headers={"Content-Type": "application/json"},
            body=_json_dump({"error": "invalid_invocable_request", "message": str(exc)}),
        )

    try:
        result = await handle_invocable_activity(envelope, handlers, **options)
    except Exception as exc:
        return InvocableHttpResponse(
            status_code=400,
            headers={"Content-Type": "application/json"},
            body=_json_dump({"error": "invalid_invocable_request", "message": str(exc)}),
        )

    return InvocableHttpResponse(
        status_code=200,
        headers={"Content-Type": EXTERNAL_TASK_RESULT_MEDIA_TYPE},
        body=_json_dump(result),
    )


async def handle_invocable_lambda_event(
    event: Mapping[str, Any],
    handlers: Mapping[str, InvocableActivityCallable],
    **options: Any,
) -> dict[str, Any]:
    """Handle an AWS Lambda / API Gateway style invocable activity event."""

    try:
        body = _lambda_event_body(event)
    except (TypeError, ValueError) as exc:
        response = InvocableHttpResponse(
            status_code=400,
            headers={"Content-Type": "application/json"},
            body=_json_dump({"error": "invalid_invocable_request", "message": str(exc)}),
        )
    else:
        response = await handle_invocable_http_request(body, handlers, **options)

    return {
        "statusCode": response.status_code,
        "headers": dict(response.headers),
        "body": response.body,
        "isBase64Encoded": False,
    }


def lambda_invocable_activity_handler(
    handlers: Mapping[str, InvocableActivityCallable],
    **options: Any,
) -> Callable[[Mapping[str, Any], Any], dict[str, Any]]:
    """Build a synchronous AWS Lambda handler for invocable activities."""

    def _handler(event: Mapping[str, Any], context: Any) -> dict[str, Any]:
        return asyncio.run(handle_invocable_lambda_event(event, handlers, **options))

    return _handler


def _coerce_json_object(body: bytes | str | Mapping[str, Any]) -> dict[str, Any]:
    if isinstance(body, Mapping):
        return dict(body)

    if isinstance(body, bytes):
        body = body.decode("utf-8")

    if not isinstance(body, str):
        raise TypeError("request body must be bytes, str, or a JSON object")

    decoded = json.loads(body)
    if not isinstance(decoded, dict):
        raise ValueError("request body must decode to a JSON object")

    return cast(dict[str, Any], decoded)


def _lambda_event_body(event: Mapping[str, Any]) -> bytes | str | Mapping[str, Any]:
    body = event.get("body")
    if isinstance(body, str) and event.get("isBase64Encoded") is True:
        return base64.b64decode(body)
    if isinstance(body, bytes | str | Mapping):
        return cast(bytes | str | Mapping[str, Any], body)
    raise ValueError("Lambda event body must contain the invocable request JSON")


def _json_dump(value: Mapping[str, Any]) -> str:
    return json.dumps(value, separators=(",", ":"), sort_keys=True)
