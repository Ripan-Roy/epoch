"""Transport abstraction and standard-library HTTP implementation."""

from __future__ import annotations

import json
import math
import ssl
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, HTTPSHandler, Request, build_opener, urlopen

from .errors import EpochAPIError, EpochProtocolError

_USER_AGENT = "epoch-python/0.2.0b12"


@dataclass(frozen=True)
class TLSConfig:
    """Explicit CA trust and optional client identity for an HTTPS endpoint."""

    root_ca: str | Path
    certificate: str | Path | None = None
    private_key: str | Path | None = None


class Transport(Protocol):
    """Minimal transport consumed by EpochClient and replaceable in tests."""

    def request(
        self,
        method: str,
        path: str,
        *,
        body: Any = None,
        query: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> object:
        """Send one request and return its decoded response."""


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


class UrllibTransport:
    """Synchronous HTTP transport using only the Python standard library."""

    def __init__(
        self,
        base_url: str,
        *,
        timeout: float = 10.0,
        tls: TLSConfig | None = None,
    ) -> None:
        normalized = base_url.rstrip("/")
        if not normalized.startswith(("http://", "https://")):
            raise ValueError("base_url must use http or https")
        if timeout <= 0:
            raise ValueError("timeout must be greater than zero")
        if tls is not None and not normalized.startswith("https://"):
            raise ValueError("a TLS-configured transport requires an https base_url")
        self._base_url = normalized
        self._timeout = timeout
        self._ssl_context = _tls_context(tls) if tls is not None else None

    def request(
        self,
        method: str,
        path: str,
        *,
        body: Any = None,
        query: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> object:
        request = self._request(method, path, body, query, headers)
        with self._open(request) as response:
            payload = response.read()
            return _decode_json(payload) if payload else None

    def follow(
        self,
        path: str,
        offset: int,
        frames: int,
        headers: dict[str, str],
        receive: Callable[[object], None],
    ) -> None:
        """Read bounded NDJSON lines incrementally, closing on cancellation."""
        request = self._request("GET", path, None, {"offset": offset, "frames": frames}, headers)
        with self._open(request) as response:
            if (
                response.status != 200
                or response.headers.get_content_type() != "application/x-ndjson"
            ):
                raise EpochProtocolError("expected NDJSON follow response")
            for _ in range(frames):
                line = response.readline((16 << 20) + 1)
                if len(line) > 16 << 20 or not line.endswith(b"\n"):
                    raise EpochProtocolError("incomplete or oversized follow frame")
                receive(_decode_json(line))
            if response.read(1):
                raise EpochProtocolError("unexpected data after follow frames")

    def _request(
        self,
        method: str,
        path: str,
        body: Any,
        query: dict[str, Any] | None,
        headers: dict[str, str] | None,
    ) -> Request:
        url = f"{self._base_url}/{path.lstrip('/')}"
        if query:
            filtered = {key: value for key, value in query.items() if value is not None}
            if filtered:
                url = f"{url}?{urlencode(filtered)}"
        data = None if body is None else json.dumps(body, separators=(",", ":")).encode()
        request_headers = {"accept": "application/json", "user-agent": _USER_AGENT}
        if data is not None:
            request_headers["content-type"] = "application/json"
        for name, value in (headers or {}).items():
            if name.lower() in {"host", "content-length"}:
                raise ValueError(f"request header {name} is managed by the HTTP transport")
            if "\r" in name or "\n" in name or "\r" in value or "\n" in value:
                raise ValueError("request headers must fit one HTTP header line")
            request_headers[name] = value
        return Request(url, data=data, headers=request_headers, method=method.upper())

    def _open(self, request: Request) -> Any:
        try:
            if request.has_header("Authorization"):
                # Never forward regional credentials to a redirect target.
                opener = build_opener(_NoRedirect(), HTTPSHandler(context=self._ssl_context))
                return opener.open(request, timeout=self._timeout)
            return urlopen(request, timeout=self._timeout, context=self._ssl_context)
        except HTTPError as error:
            with error:
                raw = error.read(16 << 20)
            decoded = _decode_error_body(raw)
            code, detail = _error_fields(decoded, error.reason)
            raise EpochAPIError(error.code, code, detail, decoded) from error
        except URLError as error:
            raise EpochAPIError(0, "transport_error", str(error.reason)) from error


def _decode_json(payload: bytes) -> object:
    try:
        return json.loads(
            payload.decode("utf-8"),
            object_pairs_hook=_unique_response_keys,
            parse_constant=_reject_response_constant,
            parse_float=_finite_response_float,
        )
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise EpochProtocolError("Epoch response is not valid JSON") from None


def _unique_response_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise EpochProtocolError("Epoch response contains duplicate object keys")
        result[key] = value
    return result


def _reject_response_constant(_value: str) -> object:
    raise EpochProtocolError("Epoch response contains a non-finite number")


def _finite_response_float(value: str) -> float:
    result = float(value)
    if not math.isfinite(result):
        raise EpochProtocolError("Epoch response contains a non-finite number")
    return result


def _tls_context(config: TLSConfig) -> ssl.SSLContext:
    certificate_set = config.certificate is not None
    key_set = config.private_key is not None
    if certificate_set != key_set:
        raise ValueError("TLS certificate and private key must be configured together")
    context = ssl.create_default_context(cafile=str(config.root_ca))
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    if certificate_set:
        context.load_cert_chain(
            str(config.certificate), str(config.private_key), password=_reject_key_password
        )
    return context


def _reject_key_password() -> str:
    # With no explicit callback OpenSSL may interactively prompt on stdin.
    # TLSConfig/gRPC accept provisioned unencrypted PEM keys, not passwords.
    raise ValueError("encrypted client private keys are not supported")


def _decode_error_body(raw: bytes) -> Any:
    if not raw:
        return None
    try:
        return json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return raw.decode(errors="replace")


def _error_fields(body: Any, fallback: Any) -> tuple[str, str]:
    error = body.get("error", body) if isinstance(body, dict) else None
    if isinstance(error, dict):
        code = str(error.get("code", "http_error"))
        detail = str(error.get("detail", error.get("message", fallback)))
        return code, detail
    return "http_error", str(fallback)
