"""Bounded native v2 queries through the configured OpenBB HTTP helper."""

import json
import re
from typing import Any
from urllib.parse import quote

from openbb_core.app.model.abstract.error import OpenBBError
from openbb_core.provider.utils.helpers import make_request
from requests import PreparedRequest, RequestException, Response

from openbb_dq_quant_data.chains import (
    ChainEvidencePage,
    ChainPage,
    validate_chain_page,
)
from openbb_dq_quant_data.client import DQAPIClient, _base_url, _credential


class NativeQueryError(OpenBBError):
    """A native request failure with a public status and optional retry delay."""

    def __init__(self, status: int | None, retry_after: str | None = None) -> None:
        message = (
            f"DQ native API request failed (HTTP {status})."
            if status is not None
            else "DQ native API is unavailable."
        )
        super().__init__(message)
        self.upstream_status = status
        self.status_code = (
            status if status is not None and 400 <= status <= 599 else 502
        )
        self.retry_after = (
            retry_after
            if status == 429
            and retry_after
            and re.fullmatch(r"[0-9]{1,10}", retry_after)
            else None
        )


class ArchiveVersionOrderUnresolved(NativeQueryError):
    """The interpreted chain page has original variants with unresolved ordering."""

    detail = {"code": "archive_version_order_unresolved", "evidence_available": True}

    def __init__(self) -> None:
        super().__init__(422)
        OpenBBError.__init__(
            self,
            "DQ native API request failed (HTTP 422): archive_version_order_unresolved.",
        )


def bearer_token(credentials: dict | None) -> str | None:
    """Read the optional v2 opaque token, without exposing malformed input."""
    token = _credential(credentials, "dq_quant_data_api_token", "api_token")
    if token and not re.fullmatch(r"[A-Za-z0-9._~+/-]+=*", token):
        raise OpenBBError("Invalid DQ API Bearer token format.")
    return token


def _bounded_content(response: Response, maximum: int) -> bytearray | None:
    content = bytearray()
    for chunk in response.iter_content(min(65536, maximum)):
        if len(content) + len(chunk) > maximum:
            return None
        content.extend(chunk)
    return content


def _native_error(response: Response, path: str) -> NativeQueryError:
    if path == "/v2/chains/pages" and response.status_code == 422:
        content = _bounded_content(response, 4096)
        try:
            detail = json.loads(content or b"{}").get("detail")
        except (ValueError, AttributeError):
            detail = None
        if detail == ArchiveVersionOrderUnresolved.detail:
            return ArchiveVersionOrderUnresolved()
    return NativeQueryError(response.status_code, response.headers.get("Retry-After"))


class NativeAPIClient(DQAPIClient):
    """Read native v2 data through the configured OpenBB HTTP helper."""

    def __init__(self, credentials: dict | None) -> None:
        super().__init__(credentials)
        self.v2_url = _base_url(
            _credential(credentials, "dq_quant_data_v2_url", "v2_url") or self.base_url
        )
        token = bearer_token(credentials)
        self.v2_headers = (
            {"Authorization": f"Bearer {token}"} if token else self.headers
        )

    def _authenticate(self, request: PreparedRequest) -> PreparedRequest:
        # OpenBB merges global headers and Basic auth into the requests session.
        # The v2 service accepts exactly one credential on the prepared request.
        request.headers.pop("Authorization", None)
        request.headers.pop("X-API-Key", None)
        request.headers.update(self.v2_headers)
        return request

    def _read(
        self, path: str, *, body: dict | None = None, params: dict | None = None
    ) -> dict:
        options: dict[str, Any] = self.request_options.copy()
        if self.v2_headers:
            options["auth"] = self._authenticate
        if body is not None:
            try:
                size = len(json.dumps(body, allow_nan=False).encode())
            except (TypeError, ValueError):
                raise OpenBBError("DQ native query must contain JSON values.") from None
            if size > 64 * 1024:
                raise OpenBBError(
                    "DQ native request exceeds 64 KiB; narrow the request."
                )
            options["json"] = body
        if params is not None:
            options["params"] = params
        try:
            with make_request(
                self.v2_url + path,
                method="GET" if body is None else "POST",
                timeout=10,
                allow_redirects=False,
                stream=True,
                **options,
            ) as response:
                if response.status_code != 200:
                    raise _native_error(response, path)
                content = _bounded_content(response, 16 * 1024**2)
                if content is None:
                    raise OpenBBError(
                        "DQ native response exceeds 16 MiB; narrow the query."
                    )
        except (RequestException, OSError):
            raise NativeQueryError(None) from None
        try:
            payload = json.loads(content)
        except ValueError:
            raise OpenBBError("DQ native API returned invalid JSON.") from None
        if not isinstance(payload, dict):
            raise OpenBBError("DQ native API returned an invalid data envelope.")
        return payload

    def datasets(self) -> dict:
        """List up to 100 datasets visible to the current query grant."""
        payload = self._read("/v2/datasets")
        rows = payload.get("data")
        if (
            not isinstance(rows, list)
            or len(rows) > 100
            or any(
                not isinstance(row, dict) or not isinstance(row.get("dataset_id"), str)
                for row in rows
            )
        ):
            raise OpenBBError("Invalid native dataset listing.")
        return payload

    def capabilities(self, dataset_id: str) -> dict:
        """Read the dataset's declared capabilities and quality policy."""
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:|\-]{0,159}", dataset_id):
            raise OpenBBError(
                "Expected a native dataset ID representable in one URL segment."
            )
        payload = self._read(f"/v2/datasets/{quote(dataset_id, safe='')}/capabilities")
        if payload.get("dataset_id") != dataset_id or not isinstance(
            payload.get("capabilities"), dict
        ):
            raise OpenBBError("Invalid native dataset capabilities.")
        return payload

    def status(self, dataset_id: str) -> dict:
        """Read native batch state, observed clocks and authority for one dataset."""
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:/|\-]{0,159}", dataset_id):
            raise OpenBBError("Invalid native dataset ID.")
        payload = self._read("/v2/status/data", params={"dataset_id": dataset_id})
        if payload.get("dataset_id") != dataset_id or not isinstance(
            payload.get("data"), list
        ):
            raise OpenBBError("Invalid native dataset status.")
        return payload

    def native_query(self, request: dict[str, Any]) -> dict:
        """Run one bounded v2 query without paging, retries or numeric projection."""
        if not isinstance(request, dict):
            raise OpenBBError("DQ native query must be a JSON object.")
        limit = request.get("limit", 1000)
        if (
            isinstance(limit, bool)
            or not isinstance(limit, int)
            or not 1 <= limit <= 10000
        ):
            raise OpenBBError(
                "DQ native query limit must be an integer from 1 to 10,000."
            )
        payload = self._read("/v2/query", body=request)
        rows, meta = payload.get("data"), payload.get("meta")
        if (
            not isinstance(rows, list)
            or any(not isinstance(row, dict) for row in rows)
            or not isinstance(meta, dict)
        ):
            raise OpenBBError("DQ native API returned an invalid data envelope.")
        reported = meta.get("rows")
        if (
            isinstance(reported, bool)
            or not isinstance(reported, int)
            or reported != len(rows)
            or len(rows) > limit
        ):
            raise OpenBBError(
                "DQ native API returned an invalid row count or exceeded the bound."
            )
        return payload

    def chain_page(self, request: ChainPage, *, stored_source: bool = False) -> dict:
        """Read a single capture page under the selected archive-clock policy."""
        path = "/v2/chains/source-pages" if stored_source else "/v2/chains/pages"
        payload = self._read(path, body=request.model_dump(exclude_none=True))
        validate_chain_page(payload, request, stored_source=stored_source)
        return payload

    def evidence_page(self, request: ChainEvidencePage) -> dict:
        """Read a single page of source variants with their aligned proofs."""
        payload = self._read(
            "/v2/chains/evidence-pages", body=request.model_dump(exclude_none=True)
        )
        validate_chain_page(payload, request)
        return payload
