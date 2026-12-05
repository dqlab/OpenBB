"""Native discovery and fixed-registry reads through the installed OpenBB commands."""

import json
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient
from openbb_core.app.model.abstract.error import OpenBBError
from pydantic import SecretStr, ValidationError
from requests import Request, Response

from openbb_dq_quant_data import dq_quant_data_provider, native
from openbb_dq_quant_data.chains import ChainEvidencePage, ChainPage, validate_chain_page
from openbb_dq_quant_data.client import DQAPIClient

REGISTRY, CAPTURE, UID, SOURCE = (c * 64 for c in "1234")
ROW = {"observation_uid": UID, "bid": "0.000000000000000001", "ask": None}
CAPTURE_REQUEST = {"registry_id": REGISTRY, "capture_id": CAPTURE, "fields": list(ROW), "limit": 1}
EVIDENCE_REQUEST = {"registry_id": REGISTRY, "observation_uid": UID, "fields": list(ROW)}
PROOF = {"source_row_sha256": SOURCE, "file_sha256": "5" * 64, "row_offset": 0}
EVIDENCE_RESULT = {
    "registry_id": REGISTRY,
    "observation_uid": UID,
    "after_sha": None,
    "proofs": [PROOF],
    "data": [ROW],
    "as_of_supported": False,
    "variant_semantics": "source_archive_evidence_not_new_provider_revisions",
}


def capture(stored=False):
    result = {
        "registry_id": REGISTRY,
        "capture_id": CAPTURE,
        "after_uid": UID,
        "data": [ROW],
        "audit_clock_policy": "stored_source_row"
        if stored
        else "proven_latest_archive_version_else_isolate",
        "as_of_supported": False,
        "coverage": "observed_source_revisions_only",
        "tier": "lab",
        "production_eligible": False,
        "clock_selection_proofs": [],
        "first_verified_at_basis": "old_catalog_value_unknown",
        "schema_version": "market-v2",
    }
    if stored:
        result["source_version_evidence"] = [
            {"observation_uid": UID, "variants": 2, "selection": {"state": "unresolved"}}
        ]
    return result


def response(value, status=200):
    reply = Response()
    reply.status_code = status
    reply._content = json.dumps(value).encode()  # pylint: disable=protected-access
    reply._content_consumed = True  # pylint: disable=protected-access
    return reply


@pytest.mark.parametrize(
    ("command", "path", "body", "expected"),
    [
        ("pages", "/v2/chains/pages", CAPTURE_REQUEST, capture()),
        ("source_pages", "/v2/chains/source-pages", CAPTURE_REQUEST, capture(stored=True)),
        ("evidence_pages", "/v2/chains/evidence-pages", EVIDENCE_REQUEST, EVIDENCE_RESULT),
    ],
)
def test_generated_chain_command_keeps_native_evidence(monkeypatch, command, path, body, expected):
    from openbb import obb

    http = Mock(return_value=response(expected))
    monkeypatch.setattr(native, "make_request", http)
    result = getattr(obb.dq_data.chains, command)(request=body)
    assert result.results == expected
    http.assert_called_once()
    assert http.call_args.args[0].endswith(path)
    sent = http.call_args.kwargs
    assert sent["method"] == "POST" and sent["allow_redirects"] is False
    assert sent["json"] == {"limit": 8, **body}


@pytest.mark.parametrize(
    ("update", "stored"),
    [
        ({"registry_id": SOURCE}, False),
        ({"capture_id": SOURCE}, False),
        ({"data": [ROW, ROW]}, False),
        ({"data": [{"bid": 0}]}, False),
        ({"data": [], "after_uid": UID}, False),
        ({"after_uid": SOURCE}, False),
        ({"after_uid": "bogus"}, False),
        ({"audit_clock_policy": "stored_source_row"}, False),
        ({"source_version_evidence": []}, True),
    ],
)
def test_conflicting_capture_page_is_rejected(update, stored):
    with pytest.raises(OpenBBError):
        validate_chain_page(
            {**capture(stored), **update}, ChainPage(**CAPTURE_REQUEST), stored_source=stored
        )


def test_cursor_cannot_repeat_or_go_back_even_when_uid_is_unprojected():
    req = ChainPage(**{**CAPTURE_REQUEST, "fields": ["bid"], "after_uid": UID})
    with pytest.raises(OpenBBError, match="continuation"):
        validate_chain_page({**capture(), "data": [{"bid": ROW["bid"]}]}, req)


@pytest.mark.parametrize("update", [{"observation_uid": SOURCE}, {"proofs": []}, {"proofs": [{}]}])
def test_evidence_proofs_must_match_scope_and_rows(update):
    with pytest.raises(OpenBBError):
        validate_chain_page({**EVIDENCE_RESULT, **update}, ChainEvidencePage(**EVIDENCE_REQUEST))


@pytest.mark.parametrize(
    "change",
    [
        {"registry_id": "short"},
        {"limit": True},
        {"limit": 513},
        {"as_of": "2026-01-01"},
        {"fields": []},
        {"fields": ["bid", "bid"]},
        {"after_uid": "invalid"},
    ],
)
def test_unsupported_chain_request(change):
    with pytest.raises(ValidationError):
        ChainPage(**{**CAPTURE_REQUEST, **change})


def test_evidence_bound_is_separate():
    with pytest.raises(ValidationError):
        ChainEvidencePage(**EVIDENCE_REQUEST, limit=17)


def test_rest_preserves_structured_version_failure_without_fallback(monkeypatch):
    from openbb_core.api.rest_api import app

    public = {"detail": {"code": "archive_version_order_unresolved", "evidence_available": True}}
    http = Mock(return_value=response(public, 422))
    monkeypatch.setattr(native, "make_request", http)
    with TestClient(app) as api:
        result = api.post("/api/v1/dq_data/chains/pages", json=CAPTURE_REQUEST)
    assert result.status_code == 422 and result.json() == public
    http.assert_called_once()


def test_discovery_with_bearer_and_separate_v2_origin(monkeypatch):
    credentials = {
        "dq_quant_data_api_token": SecretStr("reader.token"),
        "dq_quant_data_api_key": SecretStr("old-key"),
        "dq_quant_data_api_url": SecretStr("https://v1.example"),
        "dq_quant_data_v2_url": SecretStr("https://v2.example/base/"),
        "dq_quant_data_api_ca_file": SecretStr("/test/ca"),
    }
    listing = {"data": [{"dataset_id": "cash.index", "kind": "bar", "tier": "lab"}]}
    policy = {"dataset_id": "cash.index", "capabilities": {}, "quality_policy": {"exact": True}}
    status = {
        "dataset_id": "cash.index",
        "data": [],
        "authority": "isolated_candidate_legacy_cutover_not_performed",
    }
    http = Mock(side_effect=[response(x) for x in (listing, policy, status, {"data": []})])
    monkeypatch.setattr(native, "make_request", http)
    client = native.NativeAPIClient(credentials)
    assert client.datasets() == listing
    assert client.capabilities("cash.index") == policy
    assert client.status("cash.index") == status
    assert client.datasets() == {"data": []}
    assert [call.args[0] for call in http.call_args_list] == [
        "https://v2.example/base/v2/" + path
        for path in ["datasets", "datasets/cash.index/capabilities", "status/data", "datasets"]
    ]
    for call in http.call_args_list:
        prepared = Request("GET", call.args[0], headers={"X-API-Key": "global"}).prepare()
        call.kwargs["auth"](prepared)
        assert prepared.headers["Authorization"] == "Bearer reader.token"
        assert "X-API-Key" not in prepared.headers
        assert call.kwargs["method"] == "GET" and call.kwargs["verify"] == "/test/ca"
        assert call.kwargs["allow_redirects"] is False
    assert http.call_args_list[2].kwargs["params"] == {"dataset_id": "cash.index"}
    legacy = DQAPIClient(credentials)
    assert legacy.base_url == "https://v1.example" and legacy.headers == {"X-API-Key": "old-key"}
    assert all(not f.require_credentials for f in dq_quant_data_provider.fetcher_dict.values())


@pytest.mark.parametrize(
    ("method", "args", "reply"),
    [
        ("datasets", [], {"data": [{}] * 101}),
        ("datasets", [], {"data": None}),
        ("capabilities", ["cash"], {"dataset_id": "other", "capabilities": {}}),
        ("status", ["cash"], {"dataset_id": "other", "data": []}),
    ],
)
def test_discovery_rejects_malformed_or_wrong_dataset(monkeypatch, method, args, reply):
    monkeypatch.setattr(native, "make_request", Mock(return_value=response(reply)))
    with pytest.raises(OpenBBError):
        getattr(native.NativeAPIClient(None), method)(*args)


def test_public_sdk_discovery_returns_empty_grant_and_authority(monkeypatch):
    from openbb import obb

    caps = {"dataset_id": "cash", "capabilities": {}, "tier": "lab"}
    state = {"dataset_id": "cash", "data": [], "clock_meaning": "observations"}
    http = Mock(side_effect=[response(value) for value in ({"data": []}, caps, state)])
    monkeypatch.setattr(native, "make_request", http)
    assert obb.dq_data.datasets().results == []
    assert obb.dq_data.capabilities(dataset_id="cash").results == caps
    assert obb.dq_data.status(dataset_id="cash").results == state


def test_invalid_token_is_redacted():
    with pytest.raises(OpenBBError) as err:
        native.NativeAPIClient({"api_token": "private\r\nvalue"})
    assert "private" not in str(err.value)


def test_capabilities_rejects_invalid_path_component(monkeypatch):
    http = Mock()
    monkeypatch.setattr(native, "make_request", http)
    with pytest.raises(OpenBBError):
        native.NativeAPIClient(None).capabilities("../query")
    http.assert_not_called()
