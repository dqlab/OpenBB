# DQ data for OpenBB

`openbb-dq-quant-data` is a combined provider and router extension. Its maintained
OpenBB source is in `dqlab/OpenBB/openbb_platform/providers/dq_quant_data`.
The database implementation remains in `dqlab/dq-quant-invest-data`.

## Architecture review

A provider and an extension are not mutually exclusive: a provider is one OpenBB
extension type. Standard financial datasets belong behind QueryParams/Data/Fetcher
classes; database governance operations need dedicated commands.

| Interface | Purpose | Backend |
| --- | --- | --- |
| `obb.equity.price.historical`, `obb.etf.historical`, `obb.index.price.historical` | Retained stock, ETF and index daily bars | Daily-bars REST API |
| `provider="dq_quant_data"` | Equity search/info, dividends, splits, filings and FRED series | Canonical REST API |
| `obb.derivatives.options.chains(provider="dq_quant_data", ...)` | Standard options-chain result with provenance | Market-store REST API |
| `obb.derivatives.futures.curve(provider="dq_quant_data", ...)` | Server-built futures prices and contract/quality metadata | Futures-curve REST API |
| `obb.dq_market.*` | Captures, publication/as-of queries, bounded histories, baskets, instruments and status | Market-store REST API |
| `obb.dq_data.fundamental_facts`, `quality`, `lineage` | Fundamental facts, quality and lineage | Canonical REST API |
| `obb.dq_data.datasets`, `capabilities`, `status` | Query-visible datasets, policy and batch status | Native v2 API |
| `obb.dq_data.chains.*` | Fixed capture rows and archive version evidence | Native v2 chain API |
| `obb.dq_data.history.*` | Discrete frozen releases | Fixed-history service |
| `obb.dq_data.native_query(request=...)` | Bounded native records with exact decimal/nanosecond strings and source quality | Native `/v2/query` API |

A provider-only conversion would obscure the governance operations; a router-only
conversion would lose standard endpoint interoperability. One distribution registers
all three entry points, avoiding a second provider name or a breaking notebook change.
No database engine or collector code is copied into OpenBB.

The migration fixes the old README's incorrect `provider="dq_quant"` example,
replaces the non-OpenBB FastAPI router registration, uses OpenBB HTTP settings,
closes silent pagination gaps, preserves missing ETF volume and zero-valued fields,
retains currency/adjustment/source provenance, supports company-name search, and fixes the FRED series fallback and result limit.

## Install from this checkout

Use the Python environment where you run OpenBB:

```bash
python -m pip install ./openbb_platform/providers/dq_quant_data
openbb-build
```

API-only use requires no local database package. For explicit local diagnostics, install
`dq-quant-invest-data>=0.1.5,<0.2` from your data-platform checkout/wheel (or use the
`local` extra when that distribution is available on your package index). The
optional import is delayed until a local command is called.

Do not install the older copy from `dq-quant-invest-data/integrations` over this
package. The distribution name and Python import paths remain compatible.

## Native v2 discovery and queries

Version 0.1.11 adds a separate native service URL and Bearer-token support.
Set the URL to the reachable v2 listener or gateway supplied by your platform
operator. OpenBB appends the route, including `/v2`. A loopback address refers
to the machine running OpenBB.

```python
import os
from openbb import obb

obb.user.credentials.dq_quant_data_v2_url = os.environ["DQ_V2_URL"]
obb.user.credentials.dq_quant_data_api_token = os.environ["DQ_API_TOKEN"]

catalog = obb.dq_data.datasets().results
if catalog:
    dataset_id = catalog[0]["dataset_id"]
    policy = obb.dq_data.capabilities(dataset_id=dataset_id).results
    status = obb.dq_data.status(dataset_id=dataset_id).results
```

`datasets()` returns up to 100 query-visible datasets. A valid history-only
grant can return an empty list. Capabilities reports the dataset's tier and
quality policy. Status includes batch states and the server's interpretation
of its observation clocks and authority. Use discovery to check which migrated
datasets your grant can query. Archival reconciliation alone establishes no
query coverage.

With `dq_quant_data_api_token` set, native requests send
`Authorization: Bearer <token>`. Otherwise they use the configured
`dq_quant_data_api_key` as `X-API-Key`. If the v2 URL is omitted, native
queries use the existing `dq_quant_data_api_url`. Configure a private CA
through `dq_quant_data_api_ca_file` when needed. Standard OpenBB bars, curves
and chains use the v1 service URL and API key. Frozen-history commands use the
separate connection and release pins described below.

A native query takes an instrument ID and an explicit time window, for example

```python
result = obb.dq_data.native_query(
    request={
        "dataset_id": "example.bars",
        "instruments": ["example-instrument"],
        "start_ns": "1791936000000000000",
        "end_ns": "1792022399999999999",
        "limit": 256,
    }
)
records = result.results
metadata = result.extra
```

The OpenBB REST command is `POST /api/v1/dq_data/native_query`, with this JSON
object as its request body. It uses the configured DQ credentials. Results retain
the native `data` in `results` and the native `meta` in `extra`, including quality,
provider, units and availability; there is no float projection or inferred source
clock. Dataset/field authorization and time/clock validation remain on the server.
An unknown source-published clock remains a rejection; an explicit
`unknown_availability_policy="exclude_unknown"` is forwarded unchanged.

Requests are limited to 64 KiB and an integer row limit from 1 to 10,000 (default
1,000); responses are limited to 16 MiB and must match the reported row count.
Each call makes one POST, without automatic paging, redirect following or retries.
The helper timeout is 10 seconds, subject to the user's OpenBB HTTP settings.
This is a bounded query, not proof that a full dataset was migrated. Native API
HTTP error responses preserve their status through OpenBB REST, including 422 and 429;
an integer `Retry-After` is retained for 429. The generated Python interface
raises `OpenBBError` containing the native HTTP error status. Direct
`NativeAPIClient` callers receive `NativeQueryError`, with `status_code`,
`retry_after` and `upstream_status` attributes; these classes live in
`openbb_dq_quant_data.native`. Transport failures use a gateway status of 502
with `upstream_status=None`.
Upstream error bodies, private paths and credentials are not returned.

## Fixed SPX option-chain pages

`obb.dq_data.chains` reads one page per call using the native service URL.
Each request needs a registry-specific reader grant for the requested fields.
Supply the fixed registry, capture and observation IDs from the platform.
IDs and continuation values are lowercase 64-character hex strings.

| OpenBB command | Platform route | Selection |
| --- | --- | --- |
| `chains.pages` | `POST /v2/chains/pages` | Verified registry, using proven archive-version order |
| `chains.source_pages` | `POST /v2/chains/source-pages` | Stored original rows and their version evidence |
| `chains.evidence_pages` | `POST /v2/chains/evidence-pages` | Original variants and aligned file and row proofs for one observation |

```python
request = {
    "registry_id": registry_id,
    "capture_id": capture_id,
    "fields": ["observation_uid", "bid", "ask", "central_verified_at"],
    "limit": 128,
}
page = obb.dq_data.chains.source_pages(request=request).results
if page["after_uid"] is not None:
    next_page = obb.dq_data.chains.source_pages(
        request={**request, "after_uid": page["after_uid"]}
    ).results

if page["data"]:
    evidence = obb.dq_data.chains.evidence_pages(request={
        "registry_id": registry_id,
        "observation_uid": page["data"][0]["observation_uid"],
        "fields": request["fields"],
    }).results
```

The complete native envelope is in `.results`, including exact decimal strings,
nulls, original clocks and evidence. Capture pages allow 1–512 rows (default
256) and evidence pages allow 1–16 variants (default 8). Keep the same command,
scope and fields for subsequent pages. A null `after_uid` or `after_sha` ends
the selection. Each page is independently authorized.

A fully copied SPX registry can serve source and evidence pages when explicitly
enabled by the operator. Interpreted pages require a verified registry. When
archive version order is unresolved, an interpreted read can return HTTP 422
with `archive_version_order_unresolved`. Request evidence explicitly to inspect
the variants. The service reports observed revisions and supports no as-of
selection on these routes. For a standard complete v1 chain use the command below.

## REST options chain

```python
from openbb import obb

obb.user.credentials.dq_quant_data_api_url = "https://data-host:8016"
obb.user.credentials.dq_quant_data_api_key = "your-read-key"
# For a private CA; omit when the service uses a publicly trusted certificate.
obb.user.credentials.dq_quant_data_api_ca_file = "/path/to/server-ca.crt"

snapshot = obb.derivatives.options.chains(symbol="SPX", provider="dq_quant_data")
df = snapshot.to_df()
metadata = snapshot.extra["results_metadata"]

# Governance operations use the same REST service and credentials.
chain = obb.dq_market.chain(symbol="SPX")
print(chain.extra)
```

Both calls use the platform REST API and its governed reader, eligible Gold default, complete-capture requirement,
source units, and numeric projection. Missing values remain null. Prices become
standard OpenBB floats; the underlying store retains its decimal precision.
The source is a saved capture, potentially delayed, not a live quote request.
Pass the same `capture_id` and `publication_id` to reproduce both interfaces;
an unpinned latest query may advance between calls as ingestion continues.

Both interfaces accept `expiration`, `option_type`, `as_of`, `availability`,
`layer`, `max_rows` and `allow_incomplete`. Central availability means actual
publication time; collector availability is retrospective. Silver may contain
quality-blocked rows. Bounds fail explicitly instead of truncating a chain.

`obb.dq_market` also exposes `status`, `instruments`, `captures`, `history`, and
`basket`. These commands retain their existing names and parameters.

## Client/server boundary

OpenBB runs on the client (for example WSL). `dq-quant-invest-data` serves the
versioned REST API and owns DuckDB, Parquet, capture selection and publication.
`dq_quant_data` is the OpenBB provider identifier for this platform.

All default market reads use `/api/v1/market-store/{method}` over HTTP(S), including
`status`, `instruments`, `captures`, `chain`, `history` and `basket`. Standard stock/ETF/index daily bars use `/api/v1/market/daily-bars`, and the
standard futures curve uses `/api/v1/market/futures/curve`. Reference data and
fundamentals use the existing canonical `/api/v1` endpoints.
Clients need no database package, NAS filesystem mount or SSH command execution.
`DQ_MARKET_REMOTE_CONFIG` is no longer used. HTTP errors never fall back to files.

The chain client requests the columns needed by the OpenBB model while retaining
every contract and the original capture/publication metadata. The API serializes
stored decimals as strings before OpenBB's documented float projection. Missing
values, date offsets, completeness and explicit diagnostic flags are preserved.
The client rejects truncated or incomplete default chains. History returns its
publication-pinned cursor; it does not silently combine separate pages/captures.

An explicit `config_path=` still permits local server-side diagnostics; only that
mode imports the optional `dq-quant-invest-data` Python package. API URL/key/CA
settings never get sent as query parameters. TLS certificate validation remains
enabled, and redirects are rejected.

## Futures term structure

```python
from openbb import obb

curve = obb.derivatives.futures.curve(
    symbol="SOFR3",
    provider="dq_quant_data",
    layer="silver",  # current SOFR exports have unresolved volume units
    price_type="midpoint",
    # config_path="/path/to/market-store.yaml",
)
df = curve.to_df()
metadata = curve.extra["results_metadata"]
```

The platform REST service reads the configured `sofr_futures_quotes` central dataset, resolves qualified
IBKR identities, and sorts contracts by their source expiration/last-trade date.
`contract_month` remains a separate field: an SR3 reference month is not replaced
with its later last-trade month. Only unexpired contracts for the dataset's source
provider are included. No live gateway request or collector-file scan is made.

The default layer is **Gold**, consistent with options chains. Select **Silver**
explicitly to inspect stored rows with quality blockers. A complete Silver result
can still have `metadata["eligible"] == False`, including when collector observation
times are too far apart. It does not constitute a simultaneous exchange snapshot.

`price_type` is `midpoint` (default), `bid`, `ask`, or `last`. Midpoint requires two
finite, nonnegative, non-crossed quotes; no last-price or settlement fallback is
used. Output includes source bid/ask/last, quantity units, feed type, contract
multiplier, reference version, observation identity, and source quality flags.
`price` remains a futures price in its source quote units, not a derived yield.

Latest queries default to a 900-second observation window and a 300-second maximum
observation spread for eligibility. These use collector clocks, which do not
measure exchange-feed delay. `max_age_seconds` is bounded to 86,400, references to
1,000 contracts and candidate reads to 100,000 rows. Overflow fails explicitly.
Missing or invalid selected prices fail by default; `allow_incomplete=True` keeps
those contracts with `price=None` and reports them in metadata. No zeros are filled.

For one historical UTC observation date:

```python
historical = obb.derivatives.futures.curve(
    symbol="SOFR3", provider="dq_quant_data", layer="silver",
    date="2026-09-09",  # exact UTC observation day, not settlement marks
    as_of="2026-09-10T14:00:00Z",  # separate publication/knowledge cutoff
)
```

Dated queries default to the entire requested UTC day (or the elapsed part of that
day at `as_of`). An explicit `max_age_seconds` narrows the window ending at that
day's end or the earlier cutoff. Only one date is accepted per call. Historical
quote ages are relative to the observation-window end, not today's clock.
Contract discovery uses the current identity catalog with terms known by `as_of`;
it does not reconstruct historical trading-universe membership.

For repeatable queries, retain `as_of`, `publication_id`, root, date, layer and
price/window settings from metadata. `curve_snapshot_id`, selected observation
IDs and `reference_versions` record the result's identity and provenance.

## Daily stock, ETF and index bars

```python
stocks = obb.equity.price.historical("AAPL", start_date="2026-09-08", provider="dq_quant_data")
etfs = obb.etf.historical("SPY,QQQ,DIA", start_date="2026-09-08", provider="dq_quant_data")
indices = obb.index.price.historical("SPX,NDX,DJIA", start_date="2026-09-08", provider="dq_quant_data")
a_shares = obb.equity.price.historical("SH.600000", start_date="2026-09-01", provider="dq_quant_data")
```

These commands read retained daily snapshots through `/api/v1/market/daily-bars`.
Only `interval="1d"` is supported. Dates are inclusive, up to 20 symbols and 100,000
rows; overflow fails. `as_of` selects revisions known at the supplied UTC-offset
timestamp. Omitted dates request one year. Result metadata reports actual date
ranges, missing symbols and source snapshot IDs without inventing missing history.

The default `adjustment="source"` returns U.S. split-adjusted prices, cash-index
levels, or unadjusted A-share prices. U.S. `splits_and_dividends` and BaoStock
`forward`/`backward` conventions are explicit and distinct. Unsupported adjustments
fail. Volumes, nulls, units, quality and observation times remain visible. Use
`.extra["results_metadata"]` for provenance. Source history collected later is not
claimed to have been available before collection. ETF/index coverage starts at
the configured collection date, not at instrument inception.

## Canonical API

```python
from openbb import obb

obb.user.credentials.dq_quant_data_api_url = "http://127.0.0.1:8000"
obb.user.credentials.dq_quant_data_api_key = "your-key"
obb.equity.price.historical("AAPL", provider="dq_quant_data")
obb.dq_data.quality()
obb.dq_data.lineage(dataset="market.bars")
obb.dq_data.fundamental_facts(symbol="AAPL")
```

These API commands use OpenBB user credentials, including the routers; API keys
are not command parameters. The previous FastAPI-specific header route signatures
are replaced by supported OpenBB commands. API calls use shared HTTP helpers with
OpenBB proxy/TLS/timeout settings and reject redirects. Paged reads are bounded to
100 pages / 100,000 rows, reject repeated cursors and changing snapshots, and fail
on overflow. Narrow oversized queries. `dq_data` returns page metadata in `extra`.
The existing canonical standard-model fetchers return their typed records; use
`dq_data` for API lineage/quality. Explicit local diagnostics do not need API credentials.

The configured API URL applies to both canonical and market-store REST reads.
Use explicit `config_path=` only when intentionally opening a local store.

## Validation

```bash
python -m pytest -c openbb_platform/providers/dq_quant_data/pyproject.toml openbb_platform/providers/dq_quant_data/tests
python -m ruff check openbb_platform/providers/dq_quant_data
```

Offline fixtures cover provider mappings, router registration, HTTP settings,
pagination, source values and provenance. Credentialed API checks are separate.

### Frozen native history (explicit opt-in)

`openbb-dq-quant-data>=0.1.10` adds `obb.dq_data.history.describe`,
`scopes`, `coverage` and `pages`. Install this package and its matching OpenBB
core in an isolated environment, set `OPENBB_AUTO_BUILD=false`, then explicitly
run `python -m openbb_core.build`. Verify the generated callables before use.
Installing source alone does not upgrade a running consumer's generated SDK.

Set `OPENBB_DQ_HISTORY_CONFIG` to an absolute operator-owned JSON file:

```json
{
  "transport": "ssh-command",
  "ssh_host": "nas.example",
  "ssh_user": "existing_user",
  "identity_file": "/absolute/path/to/existing_ssh_identity",
  "docker_path": "/absolute/path/to/docker",
  "container_id": "<verified full 64-character running history container ID>",
  "releases": {"cash_index_1m": "<verified frozen 64-character release SHA>"}
}
```

There is no default history connection or arbitrary target URL. Use only the
already authorized SSH command channel and history container. The bridge has no
forwarding, proxy, redirect, retry, shell-command configuration or write endpoint.
It runs fixed HTTP bridge code inside the pinned container. It calls the shared
OpenBB HTTP helper with a restricted session adapter; the remote loopback HTTP
request cannot inherit proxy settings. The bridge reads the v2 Bearer token or legacy API key from OpenBB credentials
and passes it to the pinned container via stdin. Configuration must be trusted local operator input. Pin and
verify the running container/image, read-only mounts and release registry before
installing that configuration. Changing/replacing a container requires an explicit
configuration update; failure does not select another container or old service.

```python
from openbb import obb

release = "<configured frozen release SHA>"
descriptor = obb.dq_data.history.describe(release_id=release).results
# Check descriptor['dates'] membership, not min/max date or a maximum watermark.
request = {
    "day": "2026-09-10",  # exact UTC day, not a local trading session
    "instrument": "ibkr:symbol:unknown:USD:NDX",
    "fields": ["event_epoch_ns", "open", "close", "source_published_ns"],
    "limit": 256,
}
coverage = obb.dq_data.history.coverage(release_id=release, request=request).results
page = obb.dq_data.history.pages(release_id=release, request=request).results
# Retain the complete page['meta'] alongside page['data'].
# For each non-null meta.next_cursor call pages again with the same
# release/instrument/day/ordered fields and request['cursor'] set to that token.
# Stop only when next_cursor is null; impose a caller-side total page/row budget.
```

All four commands return the complete native JSON envelope under `results`.
Decimal and nanosecond values remain strings, unknown publication times remain
null, and source/quality/exclusion metadata are retained. Each page is a separate
remote authorization and fixed-membership check. No conversion to a standard
float OHLC model or daily-bar/chain contract is performed. `scopes` supports
`day`, `instrument_prefix`, `after_instrument`, and `limit` up to 32. Follow its
`next_after_instrument` until an empty discovery page; narrow prefixes when the
service requests it. `pages` has a maximum of 2048 rows per request.

Only observed revisions in discrete release/instrument/UTC-day membership are
available. This is not a complete session, continuous history, full option chain,
real-time service, latest view, or point-in-time/as-of guarantee. The four current
NAS releases retain **lab** tier and **production_eligible=false**. The owner has
confirmed the original IBKR data are for their own / the same authorized account's
internal use; this does not grant wider distribution or additional entitlements.
Existing grants expire on the service clock and are checked on every page.

Missing dates/instruments and all 17 excluded SOFR contract-days return **422**;
the scope reason is preserved when allowlisted. A missing scope is never reported
as an empty initial page. Call the old interface independently where it is needed.
**Automatic fallback is not implemented.** Authentication, rate-limit, source,
admission and transport failures never trigger fallback. Existing real-time,
daily, chain, unlisted domains, endpoints, user defaults and DQ URL/key/CA settings
continue independently. This release does not provide a universal production
transport or meet a throughput/latency SLO: one SSH/docker/Python invocation is
required per page. For sustained shared production use, an operator-provisioned
history-only HTTPS gateway with equivalent live authentication and pinned registry
is the next transport option; do not bypass refused SSH forwarding to obtain it.

Disable this SDK path by unsetting `OPENBB_DQ_HISTORY_CONFIG` or removing the
isolated environment from that consumer's launch command. No old route or service
needs changing, and an entire database backup or daily incremental catch-up is
not a prerequisite for these frozen historical reads.
