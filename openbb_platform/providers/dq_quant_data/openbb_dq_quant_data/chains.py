"""Wire contracts for the fixed-registry chain reader."""

import re
from typing import Annotated

from openbb_core.app.model.abstract.error import OpenBBError
from pydantic import BaseModel, ConfigDict, Field, field_validator

SHA = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]


class ChainProjection(BaseModel):
    """Exact source fields in one explicitly selected registry."""

    model_config = ConfigDict(strict=True, extra="forbid")
    registry_id: SHA
    fields: list[str] = Field(min_length=1, max_length=100)

    @field_validator("fields")
    @classmethod
    def unique_fields(cls, fields: list[str]) -> list[str]:
        """Reject ambiguous projections before sending a request."""
        if len(set(fields)) != len(fields):
            raise ValueError("Duplicate chain fields.")
        return fields


class ChainPage(ChainProjection):
    """One page of selected or original rows for a fixed capture."""

    capture_id: SHA
    limit: int = Field(default=256, ge=1, le=512)
    after_uid: SHA | None = None


class ChainEvidencePage(ChainProjection):
    """One page of original archive variants for a single observation."""

    observation_uid: SHA
    limit: int = Field(default=8, ge=1, le=16)
    after_sha: SHA | None = None


def validate_chain_page(
    payload: dict,
    request: ChainPage | ChainEvidencePage,
    *,
    stored_source: bool = False
) -> None:
    """Check scope, projection, continuation and evidence before exposing a page."""
    rows = payload.get("data")
    fields = set(request.fields)
    if (
        payload.get("registry_id") != request.registry_id
        or not isinstance(rows, list)
        or len(rows) > request.limit
        or any(not isinstance(row, dict) or set(row) != fields for row in rows)
    ):
        raise OpenBBError(
            "DQ chain response scope, size or fields differ from the request."
        )

    if isinstance(request, ChainEvidencePage):
        proofs = payload.get("proofs")
        if (
            payload.get("observation_uid") != request.observation_uid
            or not isinstance(proofs, list)
            or len(proofs) != len(rows)
            or any(not isinstance(proof, dict) for proof in proofs)
            or any(
                row.get("observation_uid", request.observation_uid)
                != request.observation_uid
                for row in rows
            )
        ):
            raise OpenBBError(
                "DQ chain evidence response has conflicting observation or proofs."
            )
        ids = [proof.get("source_row_sha256") for proof in proofs]
        cursor, previous = "after_sha", request.after_sha
    else:
        policy = (
            "stored_source_row"
            if stored_source
            else "proven_latest_archive_version_else_isolate"
        )
        if (
            payload.get("capture_id") != request.capture_id
            or payload.get("audit_clock_policy") != policy
            or any(
                row.get("capture_id", request.capture_id) != request.capture_id
                for row in rows
            )
        ):
            raise OpenBBError(
                "DQ chain response has conflicting capture or clock policy."
            )
        if stored_source:
            versions = payload.get("source_version_evidence")
            if not isinstance(versions, list) or len(versions) != len(rows):
                raise OpenBBError("DQ stored source page is missing version evidence.")
        ids = (
            [row["observation_uid"] for row in rows]
            if "observation_uid" in fields
            else []
        )
        cursor, previous = "after_uid", request.after_uid

    for uid in ids:
        if (
            not isinstance(uid, str)
            or not re.fullmatch(r"[0-9a-f]{64}", uid)
            or (previous is not None and uid <= previous)
        ):
            raise OpenBBError(
                "DQ chain response contains invalid or unordered identities."
            )
        previous = uid
    if cursor not in payload:
        raise OpenBBError("DQ chain response is missing its continuation.")
    after = payload[cursor]
    if after is None:
        return
    if (
        len(rows) != request.limit
        or not isinstance(after, str)
        or not re.fullmatch(r"[0-9a-f]{64}", after)
    ):
        raise OpenBBError("DQ chain response has an invalid continuation.")
    if (ids and after != ids[-1]) or (not ids and after <= (previous or "")):
        raise OpenBBError("DQ chain response continuation conflicts with the page.")
