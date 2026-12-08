import asyncio
import logging
import csv
import json
import os
import re
from collections import Counter
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path
from typing import Any, NotRequired, Optional, TypedDict
from urllib.parse import quote
from xml.etree import ElementTree as ET

import defusedxml.ElementTree as _safe_ET
import httpx
from cachetools import TTLCache
from dotenv import load_dotenv

from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.middleware import Middleware

from sdmx_utils import element_text as _element_text, tag_name as _tag_name

# IMPORTANT for STDIO servers: do not print() to stdout.
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

REPO_ROOT = Path(__file__).resolve().parent


load_dotenv(REPO_ROOT / ".env", override=False)

BASE = os.getenv("SDMX_BASE_URL", "").strip().rstrip("/")
MCP_NAME = os.getenv("SDMX_MCP_NAME", "sdmx-mcp").strip() or "sdmx-mcp"
HTTP_USER_AGENT = os.getenv("SDMX_USER_AGENT", "sdmx-mcp/0.1").strip() or "sdmx-mcp/0.1"
STRUCTURE_REFERENCES = os.getenv("SDMX_STRUCTURE_REFERENCES", "descendants").strip() or "descendants"
def _read_pyproject_version() -> str:
    """Read project.version from pyproject.toml — fallback for local dev.

    The deploy pipeline overrides this via SDMX_APP_VERSION (see below); we keep
    pyproject.toml as the in-source canonical so local runs and tests don't show
    "unknown".
    """
    import tomllib

    try:
        with (REPO_ROOT / "pyproject.toml").open("rb") as f:
            return str(tomllib.load(f)["project"]["version"])
    except (OSError, KeyError, tomllib.TOMLDecodeError):
        return "unknown"


def _resolve_server_version() -> str:
    """Env-injected version wins; pyproject.toml is the local-dev fallback.

    SDMX_APP_VERSION is set by the deploy pipeline (Dockerfile ARG APP_VERSION,
    computed in .github/workflows/fly-deploy.yml as
    "<pyproject major.minor>.<git rev-list count>") so every push moves the
    patch component without manual edits. SDMX_BUILD_ID likewise comes from
    the pipeline (github.sha) and falls back to "local".
    """
    override = (os.getenv("SDMX_APP_VERSION") or "").strip()
    return override or _read_pyproject_version()


SERVER_VERSION = _resolve_server_version()


def _short_commit(raw: str) -> str:
    raw = raw.strip()
    if not raw:
        return "local"
    if len(raw) == 40 and all(c in "0123456789abcdef" for c in raw.lower()):
        return raw[:7]
    return raw


BUILD_COMMIT = _short_commit(os.getenv("SDMX_BUILD_ID", ""))


def _env_csv(name: str) -> list[str]:
    raw = os.getenv(name, "")
    return [item.strip() for item in raw.split(",") if item.strip()]


def _env_regex(name: str) -> re.Pattern[str] | None:
    raw = os.getenv(name, "").strip()
    if not raw:
        return None
    return re.compile(raw, re.IGNORECASE)


FLOW_ID_ALLOW_RE = _env_regex("SDMX_DATAFLOW_ID_ALLOW_REGEX")
FLOW_ID_DENY_RE = _env_regex("SDMX_DATAFLOW_ID_DENY_REGEX")
FLOW_ID_ALLOW_PREFIXES = tuple(_env_csv("SDMX_DATAFLOW_ID_ALLOW_PREFIXES"))
FLOW_ID_DENY_PREFIXES = tuple(_env_csv("SDMX_DATAFLOW_ID_DENY_PREFIXES"))
AGENCY_ALLOWLIST = set(_env_csv("SDMX_AGENCY_ALLOWLIST"))
EXCLUDE_DRAFT = os.getenv("SDMX_EXCLUDE_DRAFT", "").strip().lower() in {"1", "true", "yes", "on"}
SCOPE_ACTIVE = any(
    [
        FLOW_ID_ALLOW_RE,
        FLOW_ID_DENY_RE,
        FLOW_ID_ALLOW_PREFIXES,
        FLOW_ID_DENY_PREFIXES,
        AGENCY_ALLOWLIST,
        EXCLUDE_DRAFT,
    ]
)
ENFORCE_SCOPE = os.getenv("SDMX_ENFORCE_SCOPE", "").strip().lower() in {"1", "true", "yes", "on"} if os.getenv("SDMX_ENFORCE_SCOPE") else SCOPE_ACTIVE


def _positive_int_env(name: str, default: int) -> int:
    raw = (os.getenv(name) or "").strip()
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError:
        return default
    return value if value > 0 else default


# Server-side hard ceiling for observations returned from any data query.
# Caller-supplied maxObs is clamped down to this value to prevent unbounded
# payloads (memory, egress, latency).
MAX_OBS_HARD_CAP = _positive_int_env("SDMX_MAX_OBS_CAP", 100_000)

# Ceiling on the characters one tool result may carry. A single structure call
# on a large flow returned 1.3 million characters: one client refused it, and
# our eval harness trimmed it out of sight. Tools with a natural way to shrink
# (paging, a summary) do so below this; anything else is refused by the guard.
RESPONSE_CHAR_CAP = _positive_int_env("SDMX_MAX_RESPONSE_CHARS", 50_000)

# Flows checked per question when a caller narrows search to one area. Each is
# one registry request, and the registry throttles hard.
AREA_PROBE_FLOW_LIMIT = _positive_int_env("SDMX_AREA_PROBE_FLOW_LIMIT", 3)

# Flows listed per indicator candidate in find_indicator_candidates. 0 disables
# trimming. These flows share one INDICATOR codelist, so the untrimmed list is
# the same for every candidate and dominates the payload.
INDICATOR_FLOW_LIMIT = _positive_int_env("SDMX_INDICATOR_FLOW_LIMIT", 3)

# Areas used to probe for an indicator's unit of measure. UNIT_MEASURE is an
# observation-level attribute, not a dimension, so the only way to learn it is
# to read an observation -- and an unrestricted probe pulls every area. Naming
# a few well-populated areas cut one measured probe from 1.48MB/5152 rows to
# 27KB/90 rows with identical unit coverage. Left empty the probe is
# unrestricted, which is correct everywhere but heavier, so this stays a
# deployment choice rather than a hardcoded country list.
UNIT_PROBE_AREAS: tuple[str, ...] = tuple(
    part.strip() for part in os.getenv("SDMX_UNIT_PROBE_AREAS", "").split(",") if part.strip()
)
# How many discovery candidates to annotate. Units come from one bulk query
# regardless of count, but a very long key is worth avoiding.
UNIT_ANNOTATE_LIMIT = _positive_int_env("SDMX_UNIT_ANNOTATE_LIMIT", 25)

# Deployment-wide off switch for the unit probe. Annotation costs one extra
# data request per flow per cache period, which an operator on a rate-limited
# registry may not want to spend, and it is the control arm for measuring
# whether units actually change an agent's indicator choice.
DISCOVERY_UNITS = (
    os.getenv("SDMX_DISCOVERY_UNITS", "").strip().lower() not in {"0", "false", "no", "off"}
)

_http_client: httpx.AsyncClient | None = None


@asynccontextmanager
async def _lifespan(app: FastMCP):  # type: ignore[type-arg]
    global _http_client
    async with httpx.AsyncClient(
        timeout=30.0,
        headers={"User-Agent": HTTP_USER_AGENT},
    ) as client:
        _http_client = client
        yield
    _http_client = None


mcp = FastMCP(MCP_NAME, lifespan=_lifespan)


class ResponseSizeGuard(Middleware):
    """Refuse any tool result still over the cap once its tool has had its say.

    An error rather than a clipped result: a cut-off JSON document or list reads
    as complete, and a client that keeps it answers from part of the data.
    """

    async def on_call_tool(self, context, call_next):
        result = await call_next(context)
        chars = sum(len(getattr(block, "text", "") or "") for block in result.content)
        if chars > RESPONSE_CHAR_CAP:
            raise ToolError(
                f"The result of {context.message.name} is {chars:,} characters, over the "
                f"{RESPONSE_CHAR_CAP:,}-character response limit. Narrow it with filters, limit or offset."
            )
        return result


mcp.add_middleware(ResponseSizeGuard())

DEFAULT_DISCOVERY_STOPWORDS = [
    "about",
    "chart",
    "current",
    "dashboard",
    "data",
    "give",
    "latest",
    "level",
    "levels",
    "make",
    "most",
    "recent",
    "show",
    "table",
    "tell",
    "the",
    "widget",
    "with",
]

DEFAULT_FLOW_TOPIC_HINTS = []

# Optional mapping from flow id prefixes to human-friendly labels.
FALLBACK_THEME_PREFIX_MAP: dict[str, str] = {}
THEME_PREFIX_CSV = Path(__file__).resolve().parent / "theme_prefixes_domain.csv"

# Small caches to keep things fast and reduce load.
_dataflow_cache = TTLCache(maxsize=256, ttl=60 * 60 * 6)  # 6h
_structure_cache = TTLCache(maxsize=256, ttl=60 * 60 * 24)  # 24h
_dimension_cache = TTLCache(maxsize=256, ttl=60 * 60 * 24)  # 24h
_codelist_cache = TTLCache(maxsize=256, ttl=60 * 60 * 24)  # 24h
_hierarchical_codelist_cache = TTLCache(maxsize=32, ttl=60 * 60 * 24)  # 24h
_hierarchical_codelist_detail_cache = TTLCache(maxsize=32, ttl=60 * 60 * 24)  # 24h
_hierarchical_catalog_cache = TTLCache(maxsize=64, ttl=60 * 60 * 24)  # 24h
# An indicator's unit of measure is effectively immutable, so this can be held
# a long time. Misses are cached too, or an indicator with no data anywhere
# would be re-probed on every single discovery call.
_indicator_unit_cache: TTLCache = TTLCache(maxsize=8192, ttl=60 * 60 * 24)  # 24h
_area_indicator_cache: TTLCache = TTLCache(maxsize=2048, ttl=60 * 60)  # 1h

# Limit concurrent structure fetches to avoid overwhelming SDMX servers.
_STRUCTURE_FETCH_SEMAPHORE = asyncio.Semaphore(5)

# SDMX dimension ID constants.
DIM_INDICATOR = "INDICATOR"
DIM_REF_AREA = "REF_AREA"
DIM_TIME_PERIOD = "TIME_PERIOD"

# Query dimension role constants.
ROLE_SUBJECT = "subject"
ROLE_GEOGRAPHY = "geography"
ROLE_TIME = "time"


def _sdmx_base() -> str:
    if not BASE:
        raise ValueError("SDMX_BASE_URL must be set to the base URL of an SDMX REST API.")
    return BASE


def _theme_prefix_csv_path() -> Path:
    raw_path = os.getenv("SDMX_THEME_PREFIX_CSV", "").strip()
    if not raw_path:
        return REPO_ROOT / ".disabled-theme-prefixes.csv"
    path = Path(raw_path)
    if path.is_absolute():
        return path
    return REPO_ROOT / path


@dataclass(slots=True)
class QueryDimensionSource:
    type: str
    id: str


@dataclass(slots=True)
class QueryDimensionPolicyEntry:
    name: str
    role: str
    required_for_retrieval: bool
    priority: int
    preferred_sources: list[QueryDimensionSource] = field(default_factory=list)
    allow_hierarchy_resolution: bool = False
    allow_member_expansion: bool = False
    discovery_enabled: bool = True
    discovery_label: str | None = None
    discovery_description: str | None = None
    example_prompts: list[str] = field(default_factory=list)


@dataclass(slots=True)
class QueryDimensionPolicyConfig:
    default_query_dimensions: list[QueryDimensionPolicyEntry]
    auto_apply_total: "AutoApplyTotalPolicy" = field(default_factory=lambda: AutoApplyTotalPolicy())


@dataclass(slots=True)
class AutoApplyTotalPolicy:
    enabled: bool = False
    dimensions: list[str] = field(default_factory=list)
    never_apply: list[str] = field(default_factory=list)


@dataclass(slots=True)
class FlowTopicHint:
    terms: set[str]
    preferred_flow_markers: tuple[str, ...]


@dataclass(slots=True)
class DiscoveryPolicyConfig:
    query_stopwords: set[str]
    flow_topic_hints: tuple[FlowTopicHint, ...]


# ---------------------------------------------------------------------------
# Response shape TypedDicts — used as return type hints for key internal fns
# ---------------------------------------------------------------------------


class ProvenanceDict(TypedDict):
    agencyID: str
    flowID: str
    version: str
    requestedFlowRef: str
    resolvedFlowRef: str
    key: str
    dimensionOrder: list[str]
    queryURL: str
    # Present when the reply came through content negotiation: queryURL alone
    # does not reproduce it without these headers.
    requestHeaders: NotRequired[dict[str, str]]
    format: str
    labels: str | None
    startPeriod: str | None
    endPeriod: str | None
    lastNObservations: int | None
    filters: dict[str, Any]
    appliedDefaults: dict[str, Any]
    retrievedAt: str
    serverVersion: str


class QueryContextDict(TypedDict):
    sourceScope: dict[str, Any]
    provenance: ProvenanceDict


class ResolvedResponseDict(QueryContextDict):
    status: str
    assistant_guidance: str
    notes: dict[str, Any]


class UnresolvedResponseDict(QueryContextDict):
    status: str
    assistant_guidance: str
    error: dict[str, Any]
    notes: dict[str, Any]


class DimensionResolutionDict(TypedDict):
    name: str
    role: str
    dimension_id: str
    values: list[str]
    flowRef: str


class TimeResolutionDict(TypedDict):
    name: str
    role: str
    dimension_id: str
    value: str
    startPeriod: str | None
    endPeriod: str | None
    timeMode: str
    useLatestObservation: bool
    useAllObservations: bool
    source: dict[str, str]
    flowRef: str


def _env_flag(name: str, default: bool, legacy_names: list[str] | None = None) -> bool:
    candidates = [name] + list(legacy_names or [])
    raw_value: str | None = None
    for candidate in candidates:
        value = os.getenv(candidate)
        if value is None:
            continue
        normalized = value.strip()
        if not normalized:
            continue
        raw_value = normalized
        break
    if raw_value is None:
        return default
    return raw_value.lower() in {"1", "true", "yes", "on"}


# Standard SDMX 2.1 REST content negotiation headers.
# Fusion Registry requires 3-part version=1.0.0; .Stat Suite NSI WS requires 2-part version=1.0.
STRUCTURE_JSON_ACCEPT = (
    "application/vnd.sdmx.structure+json;version=1.0.0, "
    "application/vnd.sdmx.structure+json;version=1.0;q=0.9"
)


def _data_csv_accept(labels: str | None = None) -> str:
    """Build an SDMX-CSV Accept header compatible with Fusion Registry and .Stat Suite."""
    normalized = (labels or "").strip().lower()
    if normalized in {"id", "name", "both"}:
        return f"application/vnd.sdmx.data+csv;labels={normalized}, text/csv;q=0.9"
    return "application/vnd.sdmx.data+csv, text/csv;q=0.9"


# How a registry wants CSV data asked for, learned per base URL.
#
# Fusion Registry takes ?format=csv&labels=... and keys its response cache on the
# URL. With the same request moved into the Accept header it serves labels=id and
# labels=name from one cached body per URL, so the columns a caller gets back
# depend on which of the two was asked first (measured on sdmx.data.unicef.org,
# 2 December 2026). .Stat Suite refuses those query parameters outright and needs
# the Accept header. So the URL form is tried first and the Accept form is used
# only once a registry has refused or ignored the parameters.
_FORM_QUERY = "query"
_FORM_ACCEPT = "accept"
_data_request_form: dict[str, str] = {}
_CSV_LABELS = {"id", "name", "both"}
# The refused parameter must be format or labels itself, as registries word it:
# "Unknown query parameter 'labels'" (.Stat Suite), "acceptable query values for
# parameter 'format '" (.Stat Suite), "Unsupported value 'code' for parameter labels"
# (Fusion). "Invalid date format for parameter startPeriod" is not one.
_PARAMETER_REFUSED = re.compile(r"\bparameter\s*['\"]?\s*(?:format|labels)\b", re.IGNORECASE)
# Columns that SDMX-CSV (DATAFLOW in 1.0, STRUCTURE in 2.0) and Fusion's
# ?format=csv data output carry; a label may follow as "ID: Label".
_SDMX_CSV_COLUMNS = frozenset({"DATAFLOW", "STRUCTURE", "TIME_PERIOD", "OBS_VALUE"})
_HTML_ROOT = re.compile(r"<!doctype\s+html|<html[\s>]", re.IGNORECASE)


def _is_html_page(text: str) -> bool:
    """Whether a body is an HTML document: its doctype or <html> root comes first,
    after an optional XML prolog and comments. Text that merely mentions a tag
    (inside JSON, say) is not one. A linear scan, not a regex over the comments,
    so a long run of comments cannot make it slow.
    """
    size = len(text)

    def skip_space(i: int) -> int:
        while i < size and (text[i].isspace() or text[i] == "﻿"):
            i += 1
        return i

    i = skip_space(0)
    if text.startswith("<?xml", i):
        end = text.find("?>", i)
        if end < 0:
            return False
        i = skip_space(end + 2)
    while text.startswith("<!--", i):
        end = text.find("-->", i + 4)
        if end < 0:
            return False
        i = skip_space(end + 3)
    return bool(_HTML_ROOT.match(text, i))


def _body_start(text: str) -> str:
    return text.lstrip("﻿ \t\r\n")[:1]


def _is_sdmx_csv(status: int, text: str) -> bool:
    """Whether a reply is a 2xx that reads as CSV rather than XML, JSON or an HTML page.

    A 3xx is not: a redirect this server does not follow is returned as it came.
    Nor is a plain-text message: the header must name a standard SDMX-CSV column.
    This only decides whether a registry's request form is remembered, so a CSV
    it does not recognise costs one more URL-form request later, nothing more.
    """
    if not 200 <= status < 300 or _body_start(text) in {"", "<", "{", "["}:
        return False
    header = text.lstrip("﻿ \t\r\n").split("\n", 1)[0]
    columns = {cell.strip().strip('"').split(":", 1)[0].strip() for cell in header.split(",")}
    return bool(columns & _SDMX_CSV_COLUMNS)


def _data_csv_request(bare_url: str, labels: str | None, form: str | None) -> tuple[str, dict[str, str]]:
    """The (url, headers) that ask for `bare_url` as CSV in the given form."""
    if form == _FORM_ACCEPT:
        return bare_url, {"Accept": _data_csv_accept(labels)}
    params = "format=csv" + (f"&labels={quote(labels)}" if labels else "")
    return f"{bare_url}{'&' if '?' in bare_url else '?'}{params}", {}


def _csv_parameters_refused(status: int, text: str) -> bool:
    """Whether a reply means the registry does not take ?format=csv&labels=...

    A client error that names `format` or `labels` as a parameter is a refusal;
    the status itself varies by registry (403 on ABS, 422 on UAEStat, 406 for
    `format`). A throttle, a not-found, a plain 403 or an error about some other
    parameter is not one. An older NSI web service ignores the parameters instead
    and answers 200 with its default XML or JSON, which is no more usable; an
    HTML page (a firewall or sign-in page) is not that and is left alone.
    """
    if 400 <= status < 500 and status not in (404, 429):
        return bool(_PARAMETER_REFUSED.search(text)) and not _is_html_page(text)
    if 200 <= status < 300:
        return _body_start(text) in {"<", "{", "["} and not _is_html_page(text)
    return False


async def _fetch_data_csv(bare_url: str, labels: str | None) -> tuple[int, str, str, dict[str, str]]:
    """GET a data URL as CSV. Returns (status, text, url requested, headers sent).

    `bare_url` carries no format or labels. The url returned is the one that
    produced the reply, so provenance can cite something that reproduces it.
    """
    base = _sdmx_base()
    # A labels value the Accept builder would drop (anything but id, name or both)
    # goes in the URL as given, once, whatever form the registry is known for:
    # through Accept it would silently become another label mode. The
    # registry's own reply stands, and nothing is learned from it.
    if (labels or "").strip().lower() not in _CSV_LABELS | {""}:
        url, headers = _data_csv_request(bare_url, labels, _FORM_QUERY)
        status, text = await _get_text_with_status(url, headers=None)
        return status, text, url, headers
    known = _data_request_form.get(base)
    url, headers = _data_csv_request(bare_url, labels, known)
    status, text = await _get_text_with_status(url, headers=headers or None)
    if known is not None:
        return status, text, url, headers
    if not _csv_parameters_refused(status, text):
        if _is_sdmx_csv(status, text):
            _data_request_form[base] = _FORM_QUERY
        return status, text, url, headers

    url, headers = _data_csv_request(bare_url, labels, _FORM_ACCEPT)
    status, text = await _get_text_with_status(url, headers=headers)
    # A retry that did not come back as CSV proves nothing either.
    if _is_sdmx_csv(status, text):
        logger.info("Registry %s refuses format/labels query parameters; using the Accept header.", base)
        _data_request_form[base] = _FORM_ACCEPT
    return status, text, url, headers


def _client() -> httpx.AsyncClient:
    if _http_client is not None:
        return _http_client
    # Fallback for use outside of lifespan (e.g. tests). Caller is responsible for closing.
    return httpx.AsyncClient(
        timeout=30.0,
        headers={"User-Agent": HTTP_USER_AGENT},
    )


_MAX_REDIRECTS = 5


def _origin(url: httpx.URL) -> tuple[str, str, int | None]:
    return url.scheme, url.host, url.port


async def _get_same_origin(url: str, *, headers: dict[str, str] | None = None) -> httpx.Response:
    """GET `url`, following redirects only while they stay on the same scheme, host and port.

    A registry that moved a path on its own host (UNSD answers 302 to /legacy/...)
    still works. A redirect to any other origin is returned unfollowed, as all
    redirects were before, so a registry cannot send this server to another host,
    including an internal address.
    """
    client = _client()
    # Outside the server lifespan _client() makes a new client; close the one made here.
    owned = client is not _http_client
    try:
        response = await client.get(url, headers=headers)
        start = _origin(response.request.url)
        for _ in range(_MAX_REDIRECTS):
            target = response.next_request
            if not response.is_redirect or target is None:
                break
            if _origin(target.url) != start:
                logger.warning(
                    "Not following a redirect from %s to another origin: %s", response.request.url, target.url
                )
                break
            response = await client.send(target)
        return response
    finally:
        if owned:
            await client.aclose()


async def _get_json(url: str, *, headers: dict[str, str] | None = None) -> dict[str, Any]:
    logger.debug("GET JSON %s", url)
    request_headers = {"Accept": STRUCTURE_JSON_ACCEPT}
    if headers:
        request_headers.update(headers)
    r = await _get_same_origin(url, headers=request_headers)
    r.raise_for_status()
    return r.json()


# Transport failures that mean "the request never completed", mapped onto the
# HTTP status the rest of the server already classifies. httpx raises these
# with an EMPTY str(), so letting one propagate produced a tool error reading
# "Error calling tool 'get_single_observation': " with nothing after the
# colon -- undiagnosable for the agent and for us. Measured at 172 occurrences
# across 1,500 cases once the client ran 14 queries concurrently; a timeout is
# an upstream failure and is retryable, which this server already has a shape
# for.
_TRANSPORT_STATUS: tuple[tuple[type[Exception], int], ...] = (
    (httpx.ConnectTimeout, 504),
    (httpx.ReadTimeout, 504),
    (httpx.WriteTimeout, 504),
    (httpx.PoolTimeout, 504),
    (httpx.ConnectError, 503),
    (httpx.ReadError, 502),
    (httpx.WriteError, 502),
    (httpx.RemoteProtocolError, 502),
)


def _transport_failure_status(exc: Exception) -> int | None:
    """The HTTP status a transport error stands in for, or None if unknown."""
    for kind, status in _TRANSPORT_STATUS:
        if isinstance(exc, kind):
            return status
    return None


async def _get_text_with_status(
    url: str,
    *,
    headers: dict[str, str] | None = None,
) -> tuple[int, str]:
    logger.debug("GET text %s", url)
    try:
        r = await _get_same_origin(url, headers=headers)
    except httpx.HTTPError as exc:
        status = _transport_failure_status(exc)
        if status is None:
            raise
        # Never surface an empty message: name the failure so the agent can
        # tell a dead connection from absent data.
        detail = str(exc).strip() or type(exc).__name__
        logger.warning("Upstream transport failure for %s: %s", url, detail)
        return status, f"Upstream transport failure ({detail})."
    return r.status_code, r.text


def _default_query_dimension_policy() -> QueryDimensionPolicyConfig:
    return QueryDimensionPolicyConfig(
        auto_apply_total=AutoApplyTotalPolicy(),
        default_query_dimensions=[
            QueryDimensionPolicyEntry(
                name="subject",
                role="subject",
                required_for_retrieval=True,
                priority=1,
                discovery_label="Discover by Subject",
                discovery_description="Start with the phenomenon, metric, or topic you care about and let the system find the best indicator and flow.",
                example_prompts=["Tell me about a health indicator in a region.", "Show me education coverage for a country group."],
            ),
            QueryDimensionPolicyEntry(
                name="time",
                role="time",
                required_for_retrieval=True,
                priority=2,
                discovery_label="Discover by Time",
                discovery_description="Start with the period or trend you want and let the system resolve the right subject, flow, and location slice.",
                example_prompts=["What changed over time for an indicator in a region?", "Show the latest values for this topic."],
            ),
            QueryDimensionPolicyEntry(
                name="location",
                role="geography",
                required_for_retrieval=True,
                priority=3,
                allow_hierarchy_resolution=True,
                allow_member_expansion=True,
                discovery_label="Discover by Location",
                discovery_description="Start with a country, region, or grouping and let the system resolve the right flow and indicator.",
                example_prompts=["Tell me about an indicator in a region.", "Compare an indicator across a country group."],
            ),
        ]
    )


def _auto_apply_total_policy_from_dict(payload: dict[str, Any]) -> AutoApplyTotalPolicy:
    raw_policy = payload.get("auto_apply_total") or {}
    if not isinstance(raw_policy, dict):
        raise ValueError("auto_apply_total must be an object when provided.")
    raw_dimensions = raw_policy.get("dimensions") or []
    raw_never_apply = raw_policy.get("never_apply") or []
    if not isinstance(raw_dimensions, list):
        raise ValueError("auto_apply_total.dimensions must be a list.")
    if not isinstance(raw_never_apply, list):
        raise ValueError("auto_apply_total.never_apply must be a list.")
    dimensions = {
        str(item).strip().upper()
        for item in raw_dimensions
        if str(item).strip()
    }
    never_apply = {
        str(item).strip().upper()
        for item in raw_never_apply
        if str(item).strip()
    }
    never_apply.add(DIM_TIME_PERIOD)
    return AutoApplyTotalPolicy(
        enabled=bool(raw_policy.get("enabled", False)),
        dimensions=sorted(dimensions),
        never_apply=sorted(never_apply),
    )


def _policy_config_from_dict(payload: dict[str, Any]) -> QueryDimensionPolicyConfig:
    raw_dimensions = payload.get("default_query_dimensions")
    if not isinstance(raw_dimensions, list) or not raw_dimensions:
        raise ValueError("query dimension policy must define a non-empty default_query_dimensions list.")

    dimensions: list[QueryDimensionPolicyEntry] = []
    for item in raw_dimensions:
        if not isinstance(item, dict):
            raise ValueError("query dimension policy entries must be objects.")
        raw_sources = item.get("preferred_sources") or []
        if not isinstance(raw_sources, list):
            raise ValueError("preferred_sources must be a list.")
        sources = [
            QueryDimensionSource(type=str(source.get("type") or ""), id=str(source.get("id") or ""))
            for source in raw_sources
            if isinstance(source, dict) and str(source.get("type") or "").strip() and str(source.get("id") or "").strip()
        ]
        dimensions.append(
            QueryDimensionPolicyEntry(
                name=str(item.get("name") or "").strip(),
                role=str(item.get("role") or "").strip(),
                required_for_retrieval=bool(item.get("required_for_retrieval")),
                priority=int(item.get("priority") or 0),
                preferred_sources=sources,
                allow_hierarchy_resolution=bool(item.get("allow_hierarchy_resolution")),
                allow_member_expansion=bool(item.get("allow_member_expansion")),
                discovery_enabled=bool(item.get("discovery_enabled", True)),
                discovery_label=str(item.get("discovery_label") or "").strip() or None,
                discovery_description=str(item.get("discovery_description") or "").strip() or None,
                example_prompts=[
                    str(prompt).strip()
                    for prompt in (item.get("example_prompts") or [])
                    if str(prompt).strip()
                ],
            )
        )

    if not all(entry.name for entry in dimensions):
        raise ValueError("each query dimension policy entry must have a name.")
    if len({entry.name for entry in dimensions}) != len(dimensions):
        raise ValueError("query dimension policy entry names must be unique.")
    if len({entry.priority for entry in dimensions}) != len(dimensions):
        raise ValueError("query dimension policy entry priorities must be unique.")
    return QueryDimensionPolicyConfig(
        default_query_dimensions=dimensions,
        auto_apply_total=_auto_apply_total_policy_from_dict(payload),
    )


def _discovery_policy_from_dict(payload: dict[str, Any]) -> DiscoveryPolicyConfig:
    raw_stopwords = payload.get("query_stopwords", DEFAULT_DISCOVERY_STOPWORDS)
    if not isinstance(raw_stopwords, list):
        raise ValueError("discovery policy query_stopwords must be a list.")
    query_stopwords = {str(item).strip().lower() for item in raw_stopwords if str(item).strip()}

    raw_hints = payload.get("flow_topic_hints", DEFAULT_FLOW_TOPIC_HINTS)
    if not isinstance(raw_hints, list):
        raise ValueError("discovery policy flow_topic_hints must be a list.")
    flow_topic_hints: list[FlowTopicHint] = []
    for item in raw_hints:
        if not isinstance(item, dict):
            raise ValueError("discovery policy flow_topic_hints entries must be objects.")
        raw_terms = item.get("terms") or []
        raw_markers = item.get("preferred_flow_markers") or []
        if not isinstance(raw_terms, list) or not isinstance(raw_markers, list):
            raise ValueError("flow_topic_hints entries must define list fields terms and preferred_flow_markers.")
        terms = {str(term).strip().lower() for term in raw_terms if str(term).strip()}
        markers = tuple(str(marker).strip().upper() for marker in raw_markers if str(marker).strip())
        if terms and markers:
            flow_topic_hints.append(FlowTopicHint(terms=terms, preferred_flow_markers=markers))

    return DiscoveryPolicyConfig(query_stopwords=query_stopwords, flow_topic_hints=tuple(flow_topic_hints))


def _default_discovery_policy() -> DiscoveryPolicyConfig:
    return _discovery_policy_from_dict(
        {
            "query_stopwords": DEFAULT_DISCOVERY_STOPWORDS,
            "flow_topic_hints": DEFAULT_FLOW_TOPIC_HINTS,
        }
    )


@lru_cache(maxsize=1)
def _discovery_policy_config() -> DiscoveryPolicyConfig:
    raw_json = os.getenv("SDMX_DISCOVERY_POLICY_JSON", "").strip()
    raw_path = os.getenv("SDMX_DISCOVERY_POLICY_FILE", "").strip()
    default_path = REPO_ROOT / "discovery_policy.json"

    if raw_path:
        loaded = json.loads(Path(raw_path).read_text(encoding="utf-8"))
        return _discovery_policy_from_dict(loaded)
    if raw_json:
        loaded = json.loads(raw_json)
        return _discovery_policy_from_dict(loaded)
    if default_path.exists():
        loaded = json.loads(default_path.read_text(encoding="utf-8"))
        return _discovery_policy_from_dict(loaded)
    return _default_discovery_policy()


@lru_cache(maxsize=1)
def _query_dimension_policy_config() -> QueryDimensionPolicyConfig:
    raw_json = os.getenv("SDMX_QUERY_DIMENSION_POLICY_JSON", "").strip()
    raw_path = os.getenv("SDMX_QUERY_DIMENSION_POLICY_FILE", "").strip()
    default_path = REPO_ROOT / "query_dimension_policy.json"

    if raw_path:
        loaded = json.loads(Path(raw_path).read_text(encoding="utf-8"))
        return _policy_config_from_dict(loaded)
    if raw_json:
        loaded = json.loads(raw_json)
        return _policy_config_from_dict(loaded)
    if default_path.exists():
        loaded = json.loads(default_path.read_text(encoding="utf-8"))
        return _policy_config_from_dict(loaded)
    return _default_query_dimension_policy()


def _query_dimension_policy_payload() -> dict[str, Any]:
    policy = _query_dimension_policy_config()
    return asdict(policy)


def _ordered_query_dimensions() -> list[QueryDimensionPolicyEntry]:
    policy = _query_dimension_policy_config()
    return sorted(policy.default_query_dimensions, key=lambda item: item.priority)


def _sorted_query_dimension_policies() -> list[QueryDimensionPolicyEntry]:
    return _ordered_query_dimensions()


def _normalized_discovery_role(mode: str) -> str:
    normalized = (mode or "").strip().lower()
    if normalized in {"location", "geo", "geography", "ref_area"}:
        return ROLE_GEOGRAPHY
    if normalized in {"subject", "indicator"}:
        return ROLE_SUBJECT
    if normalized in {"time", "period"}:
        return ROLE_TIME
    raise ValueError("discoveryMode must be one of: subject, location, or time.")


def _discovery_slug_for_role(role: str) -> str:
    normalized = _normalized_discovery_role(role)
    if normalized == ROLE_GEOGRAPHY:
        return "location"
    return normalized


def _default_discovery_label(role: str) -> str:
    normalized = _normalized_discovery_role(role)
    return {
        ROLE_SUBJECT: "Discover by Subject",
        ROLE_GEOGRAPHY: "Discover by Location",
        ROLE_TIME: "Discover by Time",
    }[normalized]


def _default_discovery_description(role: str) -> str:
    normalized = _normalized_discovery_role(role)
    return {
        ROLE_SUBJECT: "Start with the phenomenon, metric, or topic and let the system find the best indicator and flow.",
        ROLE_GEOGRAPHY: "Start with a country, region, or grouping and let the system resolve the right flow and indicator.",
        ROLE_TIME: "Start with the period or trend you want and let the system resolve the right subject, flow, and location slice.",
    }[normalized]


def _policy_for_role(role: str) -> QueryDimensionPolicyEntry | None:
    normalized = _normalized_discovery_role(role)
    for item in _ordered_query_dimensions():
        if _normalized_discovery_role(item.role) == normalized:
            return item
    return None


def _policy_source_payload(policy: QueryDimensionPolicyEntry) -> list[dict[str, Any]]:
    return [asdict(source) for source in policy.preferred_sources]


def _discovery_resource_payload(role: str) -> dict[str, Any]:
    policy = _policy_for_role(role)
    if not policy:
        raise ValueError(f"No query-dimension policy exists for discovery role '{role}'.")
    return {
        "mode": _discovery_slug_for_role(role),
        "label": policy.discovery_label or _default_discovery_label(role),
        "description": policy.discovery_description or _default_discovery_description(role),
        "backendResolutionPriority": [
            {
                "name": item.name,
                "role": item.role,
                "priority": item.priority,
                "requiredForRetrieval": item.required_for_retrieval,
            }
            for item in _ordered_query_dimensions()
        ],
        "entryDimension": {
            "name": policy.name,
            "role": policy.role,
            "priority": policy.priority,
            "preferredSources": _policy_source_payload(policy),
            "allowHierarchyResolution": policy.allow_hierarchy_resolution,
            "allowMemberExpansion": policy.allow_member_expansion,
        },
        "examplePrompts": policy.example_prompts,
        "recommendedTool": "guided_discover",
        "recommendedArguments": {
            "discoveryMode": _discovery_slug_for_role(role),
            "question": "<user question>",
        },
        "avoidRedundantTools": [
            "search_dataflows",
            "expand_ref_area_group",
            "list_codes",
            "resolve_and_query_data",
        ],
        "assistant_guidance": (
            "After attaching this resource, call guided_discover(question, discoveryMode) directly. "
            "Do not do extra discovery with search_dataflows, expand_ref_area_group, list_codes, or resolve_and_query_data unless guided_discover returns unresolved or clearly insufficient output. "
            "The chosen discovery mode is the user-facing entry path; backend query construction still honors the configured priority order."
        ),
    }


def _discovery_resource_markdown(role: str) -> str:
    payload = _discovery_resource_payload(role)
    lines = [
        f"# {payload['label']}",
        "",
        payload["description"],
        "",
        "Cost guidance:",
        "- Attach this resource, then call `guided_discover(...)` immediately.",
        "- Avoid extra discovery calls unless `guided_discover` returns unresolved or incomplete output.",
        "",
        "Recommended tool:",
        f"- `{payload['recommendedTool']}(question, discoveryMode=\"{payload['recommendedArguments']['discoveryMode']}\")`",
        "",
        "Avoid redundant tools:",
    ]
    for tool_name in payload["avoidRedundantTools"]:
        lines.append(f"- `{tool_name}`")
    lines.extend(
        [
            "",
        "Backend resolution priority:",
        ]
    )
    for item in payload["backendResolutionPriority"]:
        lines.append(
            f"- `{item['priority']}`. `{item['name']}` ({item['role']})"
            + (" required" if item.get("requiredForRetrieval") else "")
        )
    entry = payload["entryDimension"]
    lines.extend(
        [
            "",
            "Entry dimension:",
            f"- `{entry['name']}` ({entry['role']})",
            f"- Priority: `{entry['priority']}`",
        ]
    )
    if entry.get("preferredSources"):
        lines.append("- Preferred sources:")
        for source in entry["preferredSources"]:
            lines.append(f"  - `{source['type']}`: `{source['id']}`")
    if payload.get("examplePrompts"):
        lines.extend(["", "Example prompts:"])
        for prompt in payload["examplePrompts"]:
            lines.append(f"- {prompt}")
    lines.extend(["", payload["assistant_guidance"]])
    return "\n".join(lines)


def _default_last_n_observations_enabled() -> bool:
    return _env_flag(
        "SDMX_DEFAULT_LAST_N_OBSERVATIONS",
        True,
        legacy_names=["defaultLastNobservations"],
    )


def _source_scope() -> dict[str, Any]:
    agencies = sorted(AGENCY_ALLOWLIST) if AGENCY_ALLOWLIST else []
    return {
        "allowedAgencies": agencies,
        "flowIdAllowPrefixes": list(FLOW_ID_ALLOW_PREFIXES),
        "flowIdDenyPrefixes": list(FLOW_ID_DENY_PREFIXES),
        "flowIdAllowRegex": FLOW_ID_ALLOW_RE.pattern if FLOW_ID_ALLOW_RE else None,
        "flowIdDenyRegex": FLOW_ID_DENY_RE.pattern if FLOW_ID_DENY_RE else None,
        "excludeDraft": EXCLUDE_DRAFT,
        "policy": "Use only observations returned from these official SDMX flows. If unresolved, do not supplement with external facts.",
    }


def _dataflow_url() -> str:
    # Negotiate SDMX-JSON via the Accept header in _get_json for cross-registry compatibility.
    return f"{_sdmx_base()}/dataflow/all/all/latest?detail=full&references=none"


def _structure_url(flow_ref: str) -> str:
    # Fetch the flow and descendant structures (DSD, codelists, concepts) in one request when supported.
    return (
        f"{_sdmx_base()}/dataflow/{_flow_path_for(flow_ref)}"
        f"?detail=full&references={quote(STRUCTURE_REFERENCES)}"
    )


def _codelist_url(codelist_ref: str) -> str:
    return f"{_sdmx_base()}/codelist/{_flow_path_for(codelist_ref)}?detail=full"


def _hierarchical_codelist_url(agency: str, hierarchical_codelist_id: str, version: str = "latest") -> str:
    return f"{_sdmx_base()}/hierarchicalcodelist/{quote(agency)}/{quote(hierarchical_codelist_id)}/{quote(version)}"


def _encode_flow_path(flow_ref: str) -> str:
    parts = [segment for segment in flow_ref.strip("/").split("/") if segment]
    if not parts:
        raise ValueError("flowRef must not be empty.")
    return "/".join(quote(part) for part in parts)


def _coerce_text(value: Any) -> str:
    if isinstance(value, str):
        return value
    if isinstance(value, dict):
        for maybe_text in value.values():
            text = _coerce_text(maybe_text)
            if text:
                return text
        return ""
    if isinstance(value, list):
        for item in value:
            text = _coerce_text(item)
            if text:
                return text
        return ""
    return ""


# Bidirectional BrE/AmE equivalents applied at tokenization so every scorer
# (subject matcher, search_dataflows, find_indicator_candidates, …) treats the
# two spellings as the same term. UNICEF data uses BrE; most users won't know.
_SPELLING_EQUIVALENTS: dict[str, str] = {
    "analyse": "analyze", "analyze": "analyse",
    "analysed": "analyzed", "analyzed": "analysed",
    "behaviour": "behavior", "behavior": "behaviour",
    "centre": "center", "center": "centre",
    "colour": "color", "color": "colour",
    "defence": "defense", "defense": "defence",
    "favour": "favor", "favor": "favour",
    "fertilisation": "fertilization", "fertilization": "fertilisation",
    "harbour": "harbor", "harbor": "harbour",
    "honour": "honor", "honor": "honour",
    "immunisation": "immunization", "immunization": "immunisation",
    "immunised": "immunized", "immunized": "immunised",
    "labour": "labor", "labor": "labour",
    "licence": "license", "license": "licence",
    "modelled": "modeled", "modeled": "modelled",
    "modelling": "modeling", "modeling": "modelling",
    "neighbour": "neighbor", "neighbor": "neighbour",
    "offence": "offense", "offense": "offence",
    "organisation": "organization", "organization": "organisation",
    "organisations": "organizations", "organizations": "organisations",
    "organise": "organize", "organize": "organise",
    "organised": "organized", "organized": "organised",
    "practise": "practice", "practice": "practise",
    "practising": "practicing", "practicing": "practising",
    "recognise": "recognize", "recognize": "recognise",
    "specialised": "specialized", "specialized": "specialised",
    "utilisation": "utilization", "utilization": "utilisation",
    "vapour": "vapor", "vapor": "vapour",
}


class AmbiguousDimensionError(Exception):
    """Raised when a fuzzy subject/geography input has candidates but no exact match.

    Carries the top scored candidates so the compact tools can return a
    structured response the model (or user) can disambiguate from.
    """

    def __init__(
        self,
        *,
        policy_name: str,
        role: str,
        dimension_id: str,
        token: str,
        candidates: list[dict[str, Any]],
    ) -> None:
        self.policy_name = policy_name
        self.role = role
        self.dimension_id = dimension_id
        self.token = token
        self.candidates = candidates
        super().__init__(
            f"Ambiguous {policy_name} value '{token}'; {len(candidates)} candidates"
        )


def _expand_token_spellings(tokens: list[str]) -> list[str]:
    """Append the AmE/BrE counterpart for any token in _SPELLING_EQUIVALENTS.

    Returns a list (preserves order, may contain duplicates of unchanged tokens
    when no equivalent exists). Callers expecting a set can wrap with set().
    """
    out: list[str] = []
    for token in tokens:
        out.append(token)
        alt = _SPELLING_EQUIVALENTS.get(token)
        if alt and alt != token:
            out.append(alt)
    return out


def _query_tokens(query: str) -> list[str]:
    tokens = re.findall(r"[a-z0-9]+", (query or "").lower())
    stopwords = _discovery_policy_config().query_stopwords
    filtered = [token for token in tokens if len(token) >= 3 and token not in stopwords]
    return _expand_token_spellings(filtered)


def _match_score(text: str, query: str) -> int:
    q = (query or "").strip().lower()
    if not q:
        return 0
    tokens = _query_tokens(q)
    if not tokens:
        return 0
    raw_text_tokens = re.findall(r"[a-z0-9]+", (text or "").lower())
    text_tokens = set(_expand_token_spellings(raw_text_tokens))
    score = sum(1 for token in tokens if token in text_tokens)
    normalized_query = " ".join(tokens)
    normalized_text = " ".join(raw_text_tokens)
    # Try the query as-typed, plus each pairwise spelling substitution, so a
    # phrase like "practicing open defecation" still matches a corpus phrase
    # "practising open defecation".
    query_variants = {normalized_query}
    for token in set(tokens):
        alt = _SPELLING_EQUIVALENTS.get(token)
        if alt and alt != token:
            query_variants.add(normalized_query.replace(token, alt))
    if any(variant and variant in normalized_text for variant in query_variants):
        score += len(tokens)
    return score


def _ranked_code_matches(codes: list[dict[str, Any]], query: str, limit: int = 10) -> list[dict[str, Any]]:
    ranked = _scored_code_matches(codes, query)
    trimmed = ranked[:limit]
    for item in trimmed:
        item.pop("_score", None)
    return trimmed


def _scored_code_matches(codes: list[dict[str, Any]], query: str) -> list[dict[str, Any]]:
    q = (query or "").strip()
    if not q:
        return []
    ranked: list[dict[str, Any]] = []
    for code in codes:
        if not isinstance(code, dict):
            continue
        code_id = code.get("id") or code.get("ID")
        if not isinstance(code_id, str):
            continue
        name = _coerce_text(code.get("name")) or _coerce_text(code.get("names"))
        desc = _coerce_text(code.get("description")) or _coerce_text(code.get("descriptions"))
        text = f"{code_id} {name} {desc}".lower()
        score = _match_score(text, q)
        if score == 0:
            continue
        ranked.append(
            {
                "id": code_id,
                "name": name,
                "description": desc,
                "_score": score,
            }
        )
    ranked.sort(key=lambda item: item.get("_score", 0), reverse=True)
    return ranked


def _indicator_codes_from_payload(payload: dict[str, Any]) -> list[dict[str, Any]]:
    dims = _dimension_metadata(payload)
    target = next((d for d in dims if d.get("id") == DIM_INDICATOR), None)
    if not target:
        return []
    codelist_id = target.get("codelist")
    if not isinstance(codelist_id, str) or not codelist_id.strip():
        return []
    codelists = _codelist_map(payload)
    codelist = codelists.get(codelist_id) or codelists.get(_codelist_key(codelist_id))
    if not codelist:
        return []
    return _codelist_codes(codelist)


def _is_cross_sectional_flow(df_id: str, name: str = "", description: str = "") -> bool:
    text = f"{df_id} {name} {description}".lower()
    return any(marker in text for marker in ("cross-sectional", "cross sectional", "cross_sectional"))


def _is_draft_flow(df_id: str, name: str = "", description: str = "") -> bool:
    text = f"{df_id} {name} {description}".upper()
    return "DRAFT" in text


def _assert_flow_in_scope(flowRef: str) -> None:
    """Raise ``ValueError`` when ``SDMX_ENFORCE_SCOPE`` is on and ``flowRef`` is out of scope.

    Use this at every entry point that touches a specific flow (data queries
    and metadata fetches) so callers cannot bypass scope by skipping discovery.
    """
    if not ENFORCE_SCOPE:
        return
    requested_agency, requested_flow_id, _ = _flow_identifiers(flowRef)
    if _flow_in_scope(requested_flow_id, agency=requested_agency):
        return
    raise ValueError(
        f"Flow '{flowRef}' is outside the configured SDMX scope. "
        "Set SDMX_ENFORCE_SCOPE=false or adjust SDMX_AGENCY_ALLOWLIST / "
        "SDMX_DATAFLOW_ID_ALLOW_PREFIXES / SDMX_DATAFLOW_ID_ALLOW_REGEX to permit this flow."
    )


def _flow_in_scope(df_id: str, agency: str = "", name: str = "", description: str = "") -> bool:
    flow_id = (df_id or "").strip()
    agency_id = (agency or "").strip()
    if not flow_id:
        return False
    upper_flow = flow_id.upper()
    if AGENCY_ALLOWLIST and agency_id not in AGENCY_ALLOWLIST:
        return False
    if EXCLUDE_DRAFT and _is_draft_flow(flow_id, name, description):
        return False
    if FLOW_ID_ALLOW_PREFIXES and not any(upper_flow.startswith(prefix.upper()) for prefix in FLOW_ID_ALLOW_PREFIXES):
        return False
    if FLOW_ID_DENY_PREFIXES and any(upper_flow.startswith(prefix.upper()) for prefix in FLOW_ID_DENY_PREFIXES):
        return False
    if FLOW_ID_ALLOW_RE and not FLOW_ID_ALLOW_RE.search(flow_id):
        return False
    if FLOW_ID_DENY_RE and FLOW_ID_DENY_RE.search(flow_id):
        return False
    return True


def _flow_topic_score(item: dict[str, Any], query: str, indicator_text: str = "") -> int:
    flow_name = str(item.get("flowName") or "")
    flow_desc = str(item.get("flowDescription") or "")
    flow_id = str(item.get("flowID") or "")
    flow_ref = str(item.get("flowRef") or "")
    flow_text = f"{flow_id} {flow_ref} {flow_name} {flow_desc}".lower()
    score = _match_score(flow_text, query) + _match_score(flow_text, indicator_text)
    topic_tokens = set(_query_tokens(f"{query} {indicator_text}"))
    flow_id_upper = flow_id.upper()
    flow_ref_upper = flow_ref.upper()
    for hint in _discovery_policy_config().flow_topic_hints:
        if not topic_tokens.intersection(hint.terms):
            continue
        if any(marker in flow_id_upper or marker in flow_ref_upper for marker in hint.preferred_flow_markers):
            score += 50
    return score


def _pick_recommended_flow(candidates: list[dict[str, Any]], query: str, indicator_text: str = "") -> dict[str, Any] | None:
    if not candidates:
        return None

    def _rank(item: dict[str, Any]) -> tuple[int, int, int, str]:
        flow_id = str(item.get("flowID") or "")
        flow_score = _flow_topic_score(item, query, indicator_text)
        cross_penalty = 1 if item.get("isCrossSectional") else 0
        return (flow_score, -cross_penalty, 0, flow_id)

    return max(candidates, key=_rank)


def _extract_dataflows(payload: dict[str, Any]) -> list[dict[str, Any]]:
    flows: list[dict[str, Any]] = []
    data_section = payload.get("data")
    if isinstance(data_section, dict):
        candidates = data_section.get("dataflows")
        if isinstance(candidates, list):
            flows.extend([df for df in candidates if isinstance(df, dict)])
    structure_section = payload.get("structure")
    if isinstance(structure_section, dict):
        dataflows = structure_section.get("dataflows")
        if isinstance(dataflows, dict):
            df_map = dataflows.get("dataflow")
            if isinstance(df_map, dict):
                for df in df_map.values():
                    if isinstance(df, dict):
                        flows.append(df)
        elif isinstance(dataflows, list):
            flows.extend([df for df in dataflows if isinstance(df, dict)])
    return flows


def _extract_scoped_dataflows(payload: dict[str, Any]) -> list[dict[str, Any]]:
    flows = _extract_dataflows(payload)
    scoped: list[dict[str, Any]] = []
    for df in flows:
        df_id = df.get("id") or df.get("ID")
        if not isinstance(df_id, str):
            continue
        agency = df.get("agencyID") or df.get("agencyId")
        name = _coerce_text(df.get("name")) or _coerce_text(df.get("names"))
        desc = _coerce_text(df.get("description")) or _coerce_text(df.get("descriptions"))
        if _flow_in_scope(df_id, agency=str(agency or ""), name=name, description=desc):
            scoped.append(df)
    return scoped


def _extract_agencies(payload: dict[str, Any]) -> list[dict[str, Any]]:
    agencies: list[dict[str, Any]] = []
    structure_section = payload.get("structure")
    if isinstance(structure_section, dict):
        agency_section = structure_section.get("agencies")
        if isinstance(agency_section, dict):
            agency_schemes = agency_section.get("agencyScheme")
            if isinstance(agency_schemes, list):
                schemes = agency_schemes
            elif isinstance(agency_schemes, dict):
                schemes = list(agency_schemes.values())
            else:
                schemes = []
            for scheme in schemes:
                if not isinstance(scheme, dict):
                    continue
                items = scheme.get("agencies") or scheme.get("agency")
                if isinstance(items, list):
                    for item in items:
                        if isinstance(item, dict):
                            agencies.append(item)
                elif isinstance(items, dict):
                    agencies.extend([item for item in items.values() if isinstance(item, dict)])
    return agencies


def _flow_ref_for(df_id: str, version: str | None = None, agency: str | None = None) -> str:
    version = version or "latest"
    agency = agency or "all"
    return f"{agency}/{df_id}/{version}"


def _infer_theme_hint(df_id: str, name: str, prefix_map: dict[str, str] | None = None) -> dict[str, str]:
    prefix_map = prefix_map or {}
    raw_id = (df_id or "").strip()
    raw_name = (name or "").strip()
    if "_" in raw_id:
        theme_code = raw_id.split("_", 1)[0]
        source = "id-prefix"
    else:
        theme_code = raw_id
        source = "id"
    label = prefix_map.get(theme_code, theme_code)
    if not label and raw_name:
        label = raw_name
        source = "name"
    return {"code": theme_code or raw_id, "label": label or raw_id, "source": source}


def _load_theme_prefix_map_from_csv(path: Path) -> dict[str, str]:
    if not path.exists():
        return {}
    grouped: dict[str, Counter[str]] = {}
    with path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            prefix = (row.get("prefix") or "").strip()
            domain = (row.get("domain") or "").strip()
            if not prefix or not domain:
                continue
            grouped.setdefault(prefix, Counter())[domain] += 1

    result: dict[str, str] = {}
    for prefix, counts in grouped.items():
        domain = counts.most_common(1)[0][0]
        result[prefix] = domain
    return result


def _theme_prefix_conflicts_from_csv(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    grouped: dict[str, dict[str, Any]] = {}
    with path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            prefix = (row.get("prefix") or "").strip()
            domain = (row.get("domain") or "").strip()
            example_id = (row.get("example_id") or "").strip()
            example_name = (row.get("example_name") or "").strip()
            if not prefix or not domain:
                continue
            bucket = grouped.setdefault(prefix, {"counts": Counter(), "examples": {}})
            counts: Counter[str] = bucket["counts"]
            counts[domain] += 1
            examples: dict[str, dict[str, str]] = bucket["examples"]
            if domain not in examples and (example_id or example_name):
                examples[domain] = {"id": example_id, "name": example_name}

    conflicts: list[dict[str, Any]] = []
    for prefix, payload in grouped.items():
        counts: Counter[str] = payload["counts"]
        if len(counts) <= 1:
            continue
        domains: list[dict[str, Any]] = []
        examples: dict[str, dict[str, str]] = payload["examples"]
        for domain, count in counts.most_common():
            domains.append(
                {
                    "domain": domain,
                    "count": count,
                    "example": examples.get(domain, {"id": "", "name": ""}),
                }
            )
        conflicts.append({"prefix": prefix, "domains": domains})
    conflicts.sort(key=lambda item: len(item["domains"]), reverse=True)
    return conflicts


def _default_theme_prefix_map() -> dict[str, str]:
    from_csv = _load_theme_prefix_map_from_csv(_theme_prefix_csv_path())
    if not from_csv:
        return dict(FALLBACK_THEME_PREFIX_MAP)
    merged = dict(FALLBACK_THEME_PREFIX_MAP)
    merged.update(from_csv)
    return merged


DEFAULT_THEME_PREFIX_MAP = _default_theme_prefix_map()


def _theme_code_from_id(df_id: str) -> str:
    raw_id = (df_id or "").strip()
    if "_" in raw_id:
        return raw_id.split("_", 1)[0]
    return raw_id


def _flow_identifiers(flow_ref: str) -> tuple[str, str, str]:
    text = (flow_ref or "").strip()
    if not text:
        raise ValueError("flowRef must not be empty.")

    agency = ""
    df_id = ""
    version = ""

    def _parts_from_delimiter(value: str, delimiter: str) -> tuple[str, str, str]:
        bits = [segment.strip() for segment in value.split(delimiter) if segment.strip()]
        parsed_agency = bits[0] if bits else ""
        parsed_id = bits[1] if len(bits) > 1 else ""
        parsed_version = bits[2] if len(bits) > 2 else ""
        return parsed_agency, parsed_id, parsed_version

    if "," in text:
        agency, df_id, version = _parts_from_delimiter(text, ",")
    elif "/" in text:
        agency, df_id, version = _parts_from_delimiter(text, "/")
    elif ":" in text:
        agency, remainder = text.split(":", 1)
        remainder = remainder.strip()
        if "(" in remainder and remainder.endswith(")"):
            df_id = remainder[: remainder.index("(")].strip()
            version = remainder[remainder.index("(") + 1 : -1].strip()
        else:
            df_id = remainder
    else:
        df_id = text

    if not df_id:
        raise ValueError("flowRef must include a dataflow id.")

    agency = agency or "all"
    version = version or "latest"
    return agency, df_id, version


def _flow_path_for(flow_ref: str) -> str:
    """
    Normalize flow references for SDMX REST paths.
    - Accepts bare flow ids (e.g. "BRAZIL_CO") and expands to all/{id}/latest.
    - Leaves explicit paths (with '/') untouched.
    """
    agency, df_id, version = _flow_identifiers(flow_ref)
    path = "/".join(part for part in (agency, df_id, version) if part)
    return _encode_flow_path(path)


def _data_path_for(flow_ref: str) -> str:
    agency, df_id, version = _flow_identifiers(flow_ref)
    ident = ",".join(part for part in (agency, df_id, version) if part)
    return quote(ident, safe=",")


async def _data_path_for_query(flow_ref: str) -> str:
    """
    Build a data query flow path.
    If version is 'latest', resolve it to a concrete version from dataflow metadata
    because some SDMX /data endpoints reject 'latest' in flowRef.
    """
    agency, df_id, version = _flow_identifiers(flow_ref)
    chosen_agency = agency
    chosen_version = version

    if version.lower() == "latest":
        payload = await _cached_dataflows()
        flows = _extract_scoped_dataflows(payload)
        matches: list[tuple[str, str]] = []
        for df in flows:
            match_id = df.get("id") or df.get("ID")
            if not isinstance(match_id, str) or match_id != df_id:
                continue
            match_agency = df.get("agencyID") or df.get("agencyId") or "all"
            match_version = df.get("version")
            if match_version is None:
                continue
            match_version_text = str(match_version).strip()
            if not match_version_text:
                continue
            matches.append((str(match_agency), match_version_text))

        selected: tuple[str, str] | None = None
        if agency and agency != "all":
            selected = next((item for item in matches if item[0] == agency), None)
        elif len(matches) == 1:
            selected = matches[0]
        elif matches:
            selected = matches[0]

        if selected:
            selected_agency, selected_version = selected
            chosen_agency = agency if agency and agency != "all" else selected_agency
            chosen_version = selected_version

    ident = ",".join(part for part in (chosen_agency, df_id, chosen_version) if part)
    return quote(ident, safe=",")


def _extract_data_structures(payload: dict[str, Any]) -> list[dict[str, Any]]:
    structures: list[dict[str, Any]] = []
    for root_key in ("structure", "data"):
        root = payload.get(root_key)
        if not isinstance(root, dict):
            continue
        ds_container = root.get("dataStructures")
        if isinstance(ds_container, list):
            structures.extend([item for item in ds_container if isinstance(item, dict)])
            continue
        if isinstance(ds_container, dict):
            data_structure = ds_container.get("dataStructure")
            if isinstance(data_structure, dict):
                structures.extend([item for item in data_structure.values() if isinstance(item, dict)])
            elif isinstance(data_structure, list):
                structures.extend([item for item in data_structure if isinstance(item, dict)])
            else:
                structures.extend([item for item in ds_container.values() if isinstance(item, dict)])
    return structures


def _extract_codelists(payload: dict[str, Any]) -> list[dict[str, Any]]:
    codelists: list[dict[str, Any]] = []
    for root_key in ("structure", "data"):
        root = payload.get(root_key)
        if not isinstance(root, dict):
            continue
        code_container = root.get("codelists")
        if not code_container:
            continue
        if isinstance(code_container, list):
            codelists.extend([item for item in code_container if isinstance(item, dict)])
            continue
        if isinstance(code_container, dict):
            codelist = code_container.get("codelist")
            if isinstance(codelist, dict):
                codelists.extend([item for item in codelist.values() if isinstance(item, dict)])
            elif isinstance(codelist, list):
                codelists.extend([item for item in codelist if isinstance(item, dict)])
            else:
                codelists.extend([item for item in code_container.values() if isinstance(item, dict)])
    return codelists


def _extract_codelists_from_structures(payload: dict[str, Any]) -> list[dict[str, Any]]:
    codelists: list[dict[str, Any]] = []
    for ds in _extract_data_structures(payload):
        related = ds.get("codelists")
        if isinstance(related, list):
            codelists.extend([item for item in related if isinstance(item, dict)])
        elif isinstance(related, dict):
            codelist = related.get("codelist")
            if isinstance(codelist, dict):
                codelists.extend([item for item in codelist.values() if isinstance(item, dict)])
            elif isinstance(codelist, list):
                codelists.extend([item for item in codelist if isinstance(item, dict)])
            else:
                codelists.extend([item for item in related.values() if isinstance(item, dict)])
    return codelists


def _codelist_key(raw_id: str) -> str:
    text = raw_id.strip()
    if text.startswith("urn:") and "Codelist=" in text:
        text = text.split("Codelist=", 1)[1]
    if "/" in text:
        parts = [part.strip() for part in text.split("/") if part.strip()]
        if len(parts) >= 2:
            text = parts[1]
    if ":" in text:
        text = text.split(":", 1)[1]
    if "(" in text:
        text = text.split("(", 1)[0]
    return text


def _parse_sdmx_error(text: str) -> str | None:
    if not text:
        return None
    if "<mes:Error" not in text and "<ErrorMessage" not in text:
        return None
    try:
        root = _safe_ET.fromstring(text)
    except ET.ParseError:
        return None
    for elem in root.iter():
        tag = elem.tag.split("}")[-1]
        if tag == "Text" and elem.text:
            return elem.text.strip()
    return None



def _hierarchical_ref_id(node: ET.Element) -> str | None:
    for elem in node.iter():
        tag = _tag_name(elem)
        if tag in {"Ref", "CodeRef"}:
            ref_id = elem.attrib.get("id") or elem.attrib.get("ID")
            if ref_id:
                return ref_id.strip()
        if tag == "CodeID" and elem.text and elem.text.strip():
            return elem.text.strip()
    direct = node.attrib.get("id") or node.attrib.get("ID")
    if isinstance(direct, str) and direct.strip():
        return direct.strip()
    return None


def _walk_hierarchical_codes(node: ET.Element, edges: dict[str, set[str]], parent_ref: str | None = None) -> None:
    tag = _tag_name(node)
    next_parent = parent_ref
    if tag == "HierarchicalCode":
        current_ref = _hierarchical_ref_id(node)
        if parent_ref and current_ref and current_ref != parent_ref:
            edges.setdefault(parent_ref, set()).add(current_ref)
        next_parent = current_ref or parent_ref

    for child in list(node):
        _walk_hierarchical_codes(child, edges, parent_ref=next_parent)


def _hierarchical_edges_from_xml(text: str) -> dict[str, set[str]]:
    if not text.strip():
        return {}
    try:
        root = _safe_ET.fromstring(text)
    except ET.ParseError:
        return {}

    edges: dict[str, set[str]] = {}
    for elem in root.iter():
        if _tag_name(elem) == "Hierarchy":
            _walk_hierarchical_codes(elem, edges)
    return edges


def _hierarchical_catalog_from_xml(text: str) -> list[dict[str, Any]]:
    if not text.strip():
        return []
    try:
        root = _safe_ET.fromstring(text)
    except ET.ParseError:
        return []

    results: list[dict[str, Any]] = []
    for elem in root.iter():
        if _tag_name(elem) != "HierarchicalCodelist":
            continue
        agency = elem.attrib.get("agencyID") or elem.attrib.get("agencyId") or elem.attrib.get("agency")
        hierarchy_id = elem.attrib.get("id") or elem.attrib.get("ID")
        version = elem.attrib.get("version") or "latest"
        if not isinstance(hierarchy_id, str) or not hierarchy_id.strip():
            continue
        results.append(
            {
                "agencyID": (agency or "").strip(),
                "id": hierarchy_id.strip(),
                "version": str(version).strip() or "latest",
                "name": _element_text(elem, "Name"),
                "description": _element_text(elem, "Description"),
                "urn": elem.attrib.get("urn") or "",
            }
        )
    return results



async def _resolved_flow_details(flowRef: str) -> dict[str, str]:
    requested_agency, flow_id, requested_version = _flow_identifiers(flowRef)
    flow_path = await _data_path_for_query(flowRef)
    decoded = flow_path.replace("%2C", ",")
    agency, _, version = (decoded.split(",") + ["", "", ""])[:3]
    return {
        "requestedFlowRef": flowRef,
        "agencyID": agency or requested_agency,
        "flowID": flow_id,
        "version": version or requested_version,
        "resolvedFlowRef": f"{agency or requested_agency}/{flow_id}/{version or requested_version}",
    }


def _retrieval_stamp() -> dict[str, str]:
    """When this answer was read from the registry, by what, and on what terms.

    Data responses are never cached, so the time is the time of the read. The
    licence belongs to the deployment rather than the code, and is left out
    when none is configured: an invented default would be worse than silence.
    """
    stamp = {
        "retrievedAt": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "serverVersion": SERVER_VERSION,
    }
    licence = os.getenv("SDMX_DATA_LICENCE", "").strip()
    if licence:
        stamp["licence"] = licence
    return stamp


def _query_context(
    *,
    flow_details: dict[str, str],
    key: str,
    query_url: str,
    dimension_order: list[str] | None,
    format: str,
    labels: str | None,
    startPeriod: str | None,
    endPeriod: str | None,
    lastNObservations: int | None,
    filters: dict[str, Any] | None,
    appliedDefaults: dict[str, Any] | None = None,
) -> QueryContextDict:
    return {
        "sourceScope": _source_scope(),
        "provenance": {
            **flow_details,
            "key": key,
            "dimensionOrder": dimension_order or [],
            "queryURL": query_url,
            "format": format,
            "labels": labels,
            "startPeriod": startPeriod,
            "endPeriod": endPeriod,
            "lastNObservations": lastNObservations,
            "filters": filters or {},
            "appliedDefaults": appliedDefaults or {},
            **_retrieval_stamp(),
        },
    }


def _resolved_response(
    *,
    flow_details: dict[str, str],
    key: str,
    query_url: str,
    dimension_order: list[str] | None,
    format: str,
    labels: str | None,
    startPeriod: str | None,
    endPeriod: str | None,
    lastNObservations: int | None,
    filters: dict[str, Any] | None,
    appliedDefaults: dict[str, Any] | None = None,
    maxObs: int,
    raw_csv: str | None = None,
) -> ResolvedResponseDict:
    payload = _query_context(
        flow_details=flow_details,
        key=key,
        query_url=query_url,
        dimension_order=dimension_order,
        format=format,
        labels=labels,
        startPeriod=startPeriod,
        endPeriod=endPeriod,
        lastNObservations=lastNObservations,
        filters=filters,
        appliedDefaults=appliedDefaults,
    )
    payload.update(
        {
            "status": "resolved",
            "assistant_guidance": "Use only the observations returned here. Cite the agency, flow, key, and query URL when summarizing.",
            "notes": {"maxObs": maxObs, "format": format, "labels": labels, "dataTransportFormat": "csv"},
        }
    )
    if raw_csv is not None:
        payload["raw_csv"] = raw_csv
    return payload


def _unresolved_response(
    *,
    flow_details: dict[str, str],
    key: str,
    query_url: str,
    dimension_order: list[str] | None,
    format: str,
    labels: str | None,
    startPeriod: str | None,
    endPeriod: str | None,
    lastNObservations: int | None,
    filters: dict[str, Any] | None,
    appliedDefaults: dict[str, Any] | None = None,
    maxObs: int,
    status_code: int | None,
    raw_text: str,
    message: str | None = None,
) -> UnresolvedResponseDict:
    payload = _query_context(
        flow_details=flow_details,
        key=key,
        query_url=query_url,
        dimension_order=dimension_order,
        format=format,
        labels=labels,
        startPeriod=startPeriod,
        endPeriod=endPeriod,
        lastNObservations=lastNObservations,
        filters=filters,
        appliedDefaults=appliedDefaults,
    )
    status_name, retryable, default_message = _upstream_failure_kind(status_code)
    payload.update(
        {
            "status": status_name,
            "retryable": retryable,
            "assistant_guidance": (
                "The registry is rate limiting or unavailable; this is a transport failure, "
                "not an absence of data. Say the query could not be completed and that it "
                "should be retried, and do not state that no data exists."
                if retryable
                else "Do not supplement this with non-MCP facts. State that the configured SDMX flow query did not resolve and report the attempted flow, key, and query URL."
            ),
            "error": {
                "status": status_code,
                "message": message or _parse_sdmx_error(raw_text) or default_message,
                "raw": raw_text,
            },
            "notes": {"maxObs": maxObs, "format": format, "labels": labels},
        }
    )
    return payload


def _csv_rows(text: str) -> list[dict[str, Any]]:
    if not text.strip():
        return []
    reader = csv.DictReader(text.splitlines())
    rows: list[dict[str, Any]] = []
    for row in reader:
        if not isinstance(row, dict):
            continue
        rows.append({str(key): value for key, value in row.items() if key is not None})
    return rows


def _find_column(columns: list[str], candidates: list[str]) -> str | None:
    for candidate in candidates:
        for column in columns:
            if column == candidate:
                return column
    upper_columns = {column.upper(): column for column in columns}
    for candidate in candidates:
        for upper, original in upper_columns.items():
            if candidate.upper() in upper:
                return original
    return None


def _time_column(rows: list[dict[str, Any]]) -> str | None:
    if not rows:
        return None
    return _find_column(list(rows[0].keys()), [DIM_TIME_PERIOD, "TIME"])


def _value_column(rows: list[dict[str, Any]]) -> str | None:
    if not rows:
        return None
    return _find_column(list(rows[0].keys()), ["OBS_VALUE", "VALUE"])


def _dimension_column(rows: list[dict[str, Any]], dimension_id: str) -> str | None:
    if not rows:
        return None
    return _find_column(list(rows[0].keys()), [dimension_id])


def _inject_constant_dim_from_filters(
    rows: list[dict[str, Any]],
    dim_id: str,
    filters: dict[str, Any] | None,
) -> list[dict[str, Any]]:
    """Re-inject a single-valued dimension SDMX dropped from the CSV as a constant column.

    When only one value is queried for a dimension, some SDMX endpoints omit that column
    from the response because it carries no information. The shaper then can't find the
    pivot column and aborts. This function detects that case and backfills the column.
    """
    if not rows or not filters:
        return rows
    if _dimension_column(rows, dim_id):
        return rows
    raw = filters.get(dim_id) or filters.get(dim_id.upper())
    if not raw:
        return rows
    tokens = [t.strip() for t in str(raw).replace("+", ",").split(",") if t.strip()]
    if len(tokens) != 1:
        return rows
    const_value = tokens[0]
    return [{**row, dim_id: const_value} for row in rows]


def _row_time_value(row: dict[str, Any], time_column: str | None) -> str:
    if not time_column:
        return ""
    value = row.get(time_column)
    return str(value).strip() if value is not None else ""


def _series_signature(
    row: dict[str, Any],
    *,
    time_column: str | None,
    value_column: str | None,
    columns: set[str] | None = None,
) -> tuple[tuple[str, str], ...]:
    if columns is not None:
        return tuple(
            (key, "" if row.get(key) is None else str(row.get(key)).strip())
            for key in sorted(columns)
            if key in row
        )

    ignored_columns = {
        str(time_column or "").lower(),
        str(value_column or "").lower(),
        "obs_value",
        "value",
        "lower_bound",
        "upper_bound",
        "ref_period",
        "observation status",
        "obs_status",
    }
    signature: list[tuple[str, str]] = []
    for key in sorted(row):
        if key.lower() in ignored_columns:
            continue
        value = row.get(key)
        signature.append((key, "" if value is None else str(value).strip()))
    return tuple(signature)


def _dimension_column_aliases(dimension_id: str) -> list[str]:
    normalized = dimension_id.strip().upper()
    aliases = [normalized]
    aliases.extend(
        {
            DIM_REF_AREA: ["Geographic area", "Reference area", "Ref area"],
            DIM_INDICATOR: ["Indicator"],
            "SEX": ["Sex"],
            "WEALTH_QUINTILE": ["Wealth Quintile", "Wealth quintile"],
            "AGE": ["Age"],
        }.get(normalized, [])
    )
    readable = normalized.replace("_", " ").title()
    if readable not in aliases:
        aliases.append(readable)
    return aliases


def _unfiltered_dimension_columns(row: dict[str, Any], provenance: dict[str, Any]) -> set[str] | None:
    dimension_order = [
        str(item).upper()
        for item in (provenance.get("dimensionOrder") or [])
        if str(item).strip()
    ]
    if not dimension_order:
        return None

    filters = provenance.get("filters") if isinstance(provenance.get("filters"), dict) else {}
    filtered_dimensions = {str(key).upper() for key, value in filters.items() if value not in (None, "", [])}
    unfiltered_dimensions = [dimension for dimension in dimension_order if dimension not in filtered_dimensions]
    if not unfiltered_dimensions:
        return set()

    row_columns = list(row.keys())
    columns: set[str] = set()
    for dimension in unfiltered_dimensions:
        column = _find_column(row_columns, _dimension_column_aliases(dimension))
        if column:
            columns.add(column)
    return columns if columns else None


def _latest_rows(rows: list[dict[str, Any]], time_column: str | None) -> tuple[str | None, list[dict[str, Any]]]:
    if not rows:
        return None, []
    if not time_column:
        return None, rows
    latest_period = max(_row_time_value(row, time_column) for row in rows)
    return latest_period, [row for row in rows if _row_time_value(row, time_column) == latest_period]


def _query_preview(rows: list[dict[str, Any]], limit: int = 20) -> list[dict[str, Any]]:
    return rows[:limit]


def _topline_summary(rows: list[dict[str, Any]]) -> dict[str, Any]:
    columns = list(rows[0].keys()) if rows else []
    time_column = _time_column(rows)
    value_column = _value_column(rows)
    distinct_counts = {}
    for column in columns:
        distinct_counts[column] = len({str(row.get(column) or "").strip() for row in rows})
    latest_period, latest_rows = _latest_rows(rows, time_column)
    return {
        "rowCount": len(rows),
        "columns": columns,
        "timeColumn": time_column,
        "valueColumn": value_column,
        "latestPeriod": latest_period,
        "latestRowCount": len(latest_rows),
        "distinctCounts": distinct_counts,
        "preview": _query_preview(rows),
    }


def _shape_compact_series(rows: list[dict[str, Any]]) -> dict[str, Any]:
    time_column = _time_column(rows)
    value_column = _value_column(rows)
    return {
        "status": "resolved",
        "shape": "compact_series",
        "series": rows,
        "summary": _topline_summary(rows),
        "timeColumn": time_column,
        "valueColumn": value_column,
    }


def _shape_latest_by_ref_area(rows: list[dict[str, Any]]) -> dict[str, Any]:
    ref_area_column = _dimension_column(rows, DIM_REF_AREA)
    time_column = _time_column(rows)
    value_column = _value_column(rows)
    if not ref_area_column:
        if rows:
            # Observations present but REF_AREA column absent even after injection.
            # Return long-form rows so callers can still extract the data.
            return {
                "status": "shape_degraded",
                "shape": "latest_by_ref_area",
                "reason": "REF_AREA column was not present in the returned dataset; observations returned in long form.",
                "rows": rows,
                "summary": _topline_summary(rows),
            }
        return {
            "status": "no_observations",
            "shape": "latest_by_ref_area",
            "reason": "The query returned no observations.",
            "summary": _topline_summary(rows),
        }
    grouped: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        grouped.setdefault(str(row.get(ref_area_column) or "").strip(), []).append(row)
    result_rows: list[dict[str, Any]] = []
    for ref_area, members in sorted(grouped.items()):
        latest_period, latest_rows = _latest_rows(members, time_column)
        result_rows.append(
            {
                "refArea": ref_area,
                "latestPeriod": latest_period,
                "rowCountAtLatestPeriod": len(latest_rows),
                "value": latest_rows[0].get(value_column) if value_column and len(latest_rows) == 1 else None,
                "rows": latest_rows,
            }
        )
    return {
        "status": "resolved",
        "shape": "latest_by_ref_area",
        "refAreaColumn": ref_area_column,
        "timeColumn": time_column,
        "valueColumn": value_column,
        "results": result_rows,
        "summary": _topline_summary(rows),
    }


def _shape_latest_single_value(rows: list[dict[str, Any]]) -> dict[str, Any]:
    if not rows:
        return {
            "status": "no_observations",
            "shape": "latest_single_value",
            "message": "The official query resolved but returned no observation rows.",
        }
    time_column = _time_column(rows)
    value_column = _value_column(rows)
    if not value_column:
        return {
            "status": "no_value_column",
            "shape": "latest_single_value",
            "message": "The returned dataset did not expose an observation value column.",
            "summary": _topline_summary(rows),
        }
    latest_period, latest_rows = _latest_rows(rows, time_column)
    signatures = {_series_signature(row, time_column=time_column, value_column=value_column) for row in latest_rows}
    if len(signatures) > 1:
        return {
            "status": "not_a_single_value",
            "shape": "latest_single_value",
            "message": "The latest period still contains multiple distinct series rows. Narrow more dimensions before answering with one value.",
            "latestPeriod": latest_period,
            "latestRowCount": len(latest_rows),
            "summary": _topline_summary(rows),
            "preview": _query_preview(latest_rows),
        }
    if len(latest_rows) != 1:
        return {
            "status": "not_a_single_value",
            "shape": "latest_single_value",
            "message": "The latest period does not resolve to exactly one observation row.",
            "latestPeriod": latest_period,
            "latestRowCount": len(latest_rows),
            "summary": _topline_summary(rows),
            "preview": _query_preview(latest_rows),
        }
    row = latest_rows[0]
    return {
        "status": "resolved_single_value",
        "shape": "latest_single_value",
        "latestPeriod": latest_period,
        "timeColumn": time_column,
        "valueColumn": value_column,
        "value": row.get(value_column),
        "observation": row,
        "summary": _topline_summary(rows),
    }


def _shape_topline_summary(rows: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "status": "resolved",
        "shape": "topline_summary",
        "summary": _topline_summary(rows),
    }


def _shape_rows(rows: list[dict[str, Any]], shape: str) -> dict[str, Any]:
    normalized = (shape or "").strip().lower()
    if normalized == "compact_series":
        return _shape_compact_series(rows)
    if normalized == "latest_single_value":
        return _shape_latest_single_value(rows)
    if normalized == "latest_by_ref_area":
        return _shape_latest_by_ref_area(rows)
    if normalized == "topline_summary":
        return _shape_topline_summary(rows)
    raise ValueError(
        "Unsupported resultShape. Use one of: compact_series, latest_single_value, latest_by_ref_area, topline_summary."
    )


def _codelist_map(payload: dict[str, Any]) -> dict[str, dict[str, Any]]:
    mapping: dict[str, dict[str, Any]] = {}
    for codelist in _extract_codelists(payload) + _extract_codelists_from_structures(payload):
        list_id = codelist.get("id") or codelist.get("ID")
        if isinstance(list_id, str):
            mapping[list_id] = codelist
            mapping[_codelist_key(list_id)] = codelist
    return mapping


def _dimension_metadata(payload: dict[str, Any]) -> list[dict[str, Any]]:
    for ds in _extract_data_structures(payload):
        components = ds.get("dataStructureComponents")
        if not isinstance(components, dict):
            continue
        dim_list = components.get("dimensionList")
        if not isinstance(dim_list, dict):
            continue
        dims = dim_list.get("dimensions") or dim_list.get("dimension")
        dim_items: list[dict[str, Any]] = []
        if isinstance(dims, list):
            dim_items = [item for item in dims if isinstance(item, dict)]
        elif isinstance(dims, dict):
            dim_items = [item for item in dims.values() if isinstance(item, dict)]
        if not dim_items:
            continue
        dim_items.sort(key=lambda d: d.get("position") or 0)
        results: list[dict[str, Any]] = []
        for dim in dim_items:
            dim_id = dim.get("id") or dim.get("ID")
            if not isinstance(dim_id, str):
                continue
            concept = dim.get("conceptIdentity") or {}
            if isinstance(concept, dict):
                concept_id = concept.get("id") or concept.get("ID")
            elif isinstance(concept, str):
                concept_id = concept
            else:
                concept_id = None
            local_rep = dim.get("localRepresentation") or {}
            if isinstance(local_rep, dict):
                enumeration = local_rep.get("enumeration") or {}
                if isinstance(enumeration, dict):
                    codelist_ref = enumeration.get("id") or enumeration.get("ID")
                elif isinstance(enumeration, str):
                    codelist_ref = enumeration
                else:
                    codelist_ref = None
            elif isinstance(local_rep, str):
                codelist_ref = local_rep
            else:
                codelist_ref = None
            results.append(
                {
                    "id": dim_id.upper(),
                    "conceptID": concept_id,
                    "name": _coerce_text(dim.get("name")) or _coerce_text(dim.get("names")),
                    "position": dim.get("position"),
                    "codelist": codelist_ref,
                }
            )
        if results:
            return results
    return []


def _dimension_order_from_structure(payload: dict[str, Any]) -> list[str]:
    for ds in _extract_data_structures(payload):
        components = ds.get("dataStructureComponents")
        if not isinstance(components, dict):
            continue
        dim_list = components.get("dimensionList")
        if not isinstance(dim_list, dict):
            continue
        dims = dim_list.get("dimensions") or dim_list.get("dimension")
        dim_items: list[dict[str, Any]] = []
        if isinstance(dims, list):
            dim_items = [item for item in dims if isinstance(item, dict)]
        elif isinstance(dims, dict):
            dim_items = [item for item in dims.values() if isinstance(item, dict)]
        if not dim_items:
            continue
        dim_items.sort(key=lambda d: d.get("position") or 0)
        ordered: list[str] = []
        for dim in dim_items:
            dim_id = dim.get("id") or dim.get("ID")
            if isinstance(dim_id, str):
                normalized_dim_id = dim_id.upper()
                if normalized_dim_id != DIM_TIME_PERIOD:
                    ordered.append(normalized_dim_id)
        if ordered:
            return ordered
    return []


def _normalize_selection_values(value: Any) -> str:
    if isinstance(value, str):
        tokens = [part.strip() for part in value.replace("+", ",").split(",") if part.strip()]
        return "+".join(tokens)
    if isinstance(value, (list, tuple, set)):
        tokens = [str(item).strip() for item in value if str(item).strip()]
        return "+".join(tokens)
    return ""


def _selection_tokens(value: Any) -> list[str]:
    normalized = _normalize_selection_values(value)
    if not normalized:
        return []
    return [token for token in normalized.split("+") if token]


def _codelist_codes(codelist: dict[str, Any]) -> list[dict[str, Any]]:
    codes = codelist.get("codes") or codelist.get("code") or []
    if isinstance(codes, dict):
        codes = list(codes.values())
    if not isinstance(codes, list):
        return []
    return [code for code in codes if isinstance(code, dict)]


def _code_identifier(node: Any) -> str | None:
    if isinstance(node, str):
        text = node.strip()
        return text or None
    if not isinstance(node, dict):
        return None
    for key in ("id", "ID", "codeID", "codeId", "codeRef", "value"):
        value = node.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
        if isinstance(value, dict):
            nested = _code_identifier(value)
            if nested:
                return nested
    return None


def _code_name(code: dict[str, Any]) -> str:
    return _coerce_text(code.get("name")) or _coerce_text(code.get("names"))


def _camel_key(component_id: str) -> str:
    """SCREAMING_SNAKE_CASE component ID → camelCase. E.g. EDUCATION_LEVEL → educationLevel."""
    parts = component_id.upper().split("_")
    return parts[0].lower() + "".join(p.capitalize() for p in parts[1:])


def _camel_name_key(component_id: str) -> str:
    """SCREAMING_SNAKE_CASE component ID → camelCaseName. E.g. EDUCATION_LEVEL → educationLevelName."""
    return _camel_key(component_id) + "Name"


def _dimension_code_map(payload: dict[str, Any], dimension_id: str) -> dict[str, dict[str, Any]]:
    dims = _dimension_metadata(payload)
    target = next((d for d in dims if d.get("id") == dimension_id.strip().upper()), None)
    if not target:
        return {}
    codelist_id = target.get("codelist")
    if not isinstance(codelist_id, str) or not codelist_id.strip():
        return {}
    codelists = _codelist_map(payload)
    codelist = codelists.get(codelist_id) or codelists.get(_codelist_key(codelist_id))
    if not codelist:
        return {}
    mapping: dict[str, dict[str, Any]] = {}
    for code in _codelist_codes(codelist):
        code_id = _code_identifier(code)
        if code_id:
            mapping[code_id] = code
    return mapping


def _dimension_codelist(payload: dict[str, Any], dimension_id: str) -> dict[str, Any] | None:
    dims = _dimension_metadata(payload)
    target = next((d for d in dims if d.get("id") == dimension_id.strip().upper()), None)
    if not target:
        return None
    codelist_id = target.get("codelist")
    if not isinstance(codelist_id, str) or not codelist_id.strip():
        return None
    codelists = _codelist_map(payload)
    return codelists.get(codelist_id) or codelists.get(_codelist_key(codelist_id))


def _codelist_meta(payload: dict[str, Any], dimension_id: str) -> dict[str, Any]:
    codelist = _dimension_codelist(payload, dimension_id)
    if not codelist:
        return {}
    codelist_id = str(codelist.get("id") or codelist.get("ID") or "")
    return {
        "id": codelist_id,
        "name": _coerce_text(codelist.get("name")) or _coerce_text(codelist.get("names")),
        "description": _coerce_text(codelist.get("description")) or _coerce_text(codelist.get("descriptions")),
        "key": _codelist_key(codelist_id) if codelist_id else "",
    }


def _ref_area_code_map(payload: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return _dimension_code_map(payload, DIM_REF_AREA)


def _attribute_code_map(payload: dict[str, Any], component_id: str) -> dict[str, dict[str, Any]]:
    """Return code→dict mapping for a DSD *attribute* (attributeList) component.

    Mirrors _dimension_code_map but searches attributeList instead of dimensionList.
    This handles flows where UNIT_MEASURE (and similar) is declared as an attribute.
    """
    norm_id = component_id.strip().upper()
    for ds in _extract_data_structures(payload):
        components = ds.get("dataStructureComponents")
        if not isinstance(components, dict):
            continue
        attr_list = components.get("attributeList")
        if not isinstance(attr_list, dict):
            continue
        attrs = attr_list.get("attributes") or attr_list.get("attribute") or []
        if isinstance(attrs, dict):
            attrs = list(attrs.values())
        if not isinstance(attrs, list):
            continue
        for attr in attrs:
            if not isinstance(attr, dict):
                continue
            attr_id = (attr.get("id") or attr.get("ID") or "").upper()
            if attr_id != norm_id:
                continue
            local_rep = attr.get("localRepresentation") or {}
            codelist_ref: str | None = None
            if isinstance(local_rep, dict):
                enumeration = local_rep.get("enumeration") or {}
                if isinstance(enumeration, dict):
                    codelist_ref = enumeration.get("id") or enumeration.get("ID")
                elif isinstance(enumeration, str):
                    codelist_ref = enumeration
            if not isinstance(codelist_ref, str) or not codelist_ref.strip():
                return {}
            codelists = _codelist_map(payload)
            codelist = codelists.get(codelist_ref) or codelists.get(_codelist_key(codelist_ref))
            if not codelist:
                return {}
            mapping: dict[str, dict[str, Any]] = {}
            for code in _codelist_codes(codelist):
                code_id = _code_identifier(code)
                if code_id:
                    mapping[code_id] = code
            return mapping
    return {}


def _all_coded_component_ids(payload: dict[str, Any]) -> set[str]:
    """Return all component IDs (dimensions + attributes) that have a codelist in this DSD."""
    result: set[str] = set()
    for dim in _dimension_metadata(payload):
        if dim.get("codelist"):
            result.add(dim["id"])
    for ds in _extract_data_structures(payload):
        components = ds.get("dataStructureComponents") or {}
        attr_list = components.get("attributeList") or {}
        attrs = attr_list.get("attributes") or attr_list.get("attribute") or []
        if isinstance(attrs, dict):
            attrs = list(attrs.values())
        if not isinstance(attrs, list):
            continue
        for attr in attrs:
            if not isinstance(attr, dict):
                continue
            attr_id = (attr.get("id") or attr.get("ID") or "").upper()
            if not attr_id:
                continue
            local_rep = attr.get("localRepresentation") or {}
            if isinstance(local_rep, dict) and local_rep.get("enumeration"):
                result.add(attr_id)
    return result


def _resolve_codes_from_payload(
    payload: dict[str, Any],
    dimension_id: str,
    code_ids: set[str],
) -> dict[str, str]:
    """Return {code_id: display_name} using the flow's DSD codelists.

    Falls back to the raw code ID for any entry that cannot be resolved so that
    the caller always gets a usable string, never None.
    """
    if not code_ids:
        return {}
    code_map = _dimension_code_map(payload, dimension_id)
    if not code_map:
        code_map = _attribute_code_map(payload, dimension_id)
    result: dict[str, str] = {}
    for code_id in code_ids:
        code = code_map.get(code_id)
        name = _code_name(code) if code else None
        if not name:
            logger.debug("No codelist name for %s=%s; falling back to code", dimension_id, code_id)
        result[code_id] = name or code_id
    return result


def _code_parent_links(codes: dict[str, dict[str, Any]]) -> dict[str, set[str]]:
    edges: dict[str, set[str]] = {}
    for code_id, code in codes.items():
        for key in ("parent", "parentCode", "parentID", "parentId", "parentRef"):
            raw_parent = code.get(key)
            parent_id = _code_identifier(raw_parent)
            if parent_id and parent_id in codes and parent_id != code_id:
                edges.setdefault(parent_id, set()).add(code_id)
    return edges


def _walk_hierarchy_edges(node: Any, valid_ids: set[str], edges: dict[str, set[str]], parent_id: str | None = None) -> None:
    if isinstance(node, list):
        for item in node:
            _walk_hierarchy_edges(item, valid_ids, edges, parent_id=parent_id)
        return

    if not isinstance(node, dict):
        return

    current_id = _code_identifier(node)
    current_valid = current_id if current_id in valid_ids else None
    effective_parent = parent_id
    if parent_id and current_valid and current_valid != parent_id:
        edges.setdefault(parent_id, set()).add(current_valid)
        effective_parent = current_valid
    elif current_valid:
        effective_parent = current_valid

    for key, value in node.items():
        if key in {"id", "ID", "codeID", "codeId", "codeRef", "value", "name", "names", "description", "descriptions"}:
            continue
        child_parent = effective_parent
        if isinstance(value, dict):
            nested_parent = _code_identifier(value)
            if nested_parent in valid_ids:
                child_parent = nested_parent
        _walk_hierarchy_edges(value, valid_ids, edges, parent_id=child_parent)


def _ref_area_hierarchy(payload: dict[str, Any]) -> dict[str, set[str]]:
    codes = _ref_area_code_map(payload)
    if not codes:
        return {}
    valid_ids = set(codes)
    edges = _code_parent_links(codes)
    _walk_hierarchy_edges(payload, valid_ids, edges)
    return edges


async def _configured_ref_area_hierarchy() -> tuple[dict[str, set[str]], str]:
    hierarchy_ref = os.getenv("SDMX_REF_AREA_HIERARCHY_REF", "").strip()
    if not hierarchy_ref:
        return {}, ""
    agency, hierarchy_id, version = _flow_identifiers(hierarchy_ref)
    cache_key = f"{agency}/{hierarchy_id}/{version}"
    if cache_key in _hierarchical_codelist_cache:
        return _hierarchical_codelist_cache[cache_key], hierarchy_ref
    url = _hierarchical_codelist_url(agency, hierarchy_id, version)
    status, text = await _get_text_with_status(url)
    if status == 404:
        _hierarchical_codelist_cache[cache_key] = {}
        return {}, hierarchy_ref
    if status >= 400:
        return {}, hierarchy_ref
    edges = _hierarchical_edges_from_xml(text)
    if edges:
        _hierarchical_codelist_cache[cache_key] = edges
    return edges, hierarchy_ref


async def _list_hierarchical_codelists_for_agency(agency: str) -> list[dict[str, Any]]:
    cache_key = agency.strip() or "all"
    if cache_key in _hierarchical_catalog_cache:
        return _hierarchical_catalog_cache[cache_key]
    url = _hierarchical_codelist_url(agency or "all", "all", "latest")
    status, text = await _get_text_with_status(url)
    if status == 404:
        # Registries without standalone HierarchicalCodelist artefacts (e.g. .Stat Suite)
        # return 404 here; negative-cache so discovery does not repeat the 404 per flow.
        _hierarchical_catalog_cache[cache_key] = []
        return []
    if status >= 400:
        return []
    parsed = _hierarchical_catalog_from_xml(text)
    _hierarchical_catalog_cache[cache_key] = parsed
    return parsed


async def _get_hierarchical_edges(hierarchy_ref: str) -> dict[str, set[str]]:
    agency, hierarchy_id, version = _flow_identifiers(hierarchy_ref)
    cache_key = f"{agency}/{hierarchy_id}/{version}"
    if cache_key in _hierarchical_codelist_cache:
        return _hierarchical_codelist_cache[cache_key]
    url = _hierarchical_codelist_url(agency, hierarchy_id, version)
    status, text = await _get_text_with_status(url)
    if status == 404:
        _hierarchical_codelist_cache[cache_key] = {}
        return {}
    if status >= 400:
        return {}
    edges = _hierarchical_edges_from_xml(text)
    if edges:
        _hierarchical_codelist_cache[cache_key] = edges
    return edges


def _hierarchy_dimension_candidates(
    *,
    hierarchy_id: str,
    hierarchy_name: str,
    dimensions: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    text = f"{hierarchy_id} {hierarchy_name}".lower()
    matches: list[dict[str, Any]] = []
    for dim in dimensions:
        dim_id = str(dim.get("id") or "").upper()
        codelist = str(dim.get("codelist") or "")
        codelist_key = _codelist_key(codelist).lower() if codelist else ""
        score = 0
        reasons: list[str] = []
        if dim_id and dim_id.lower() in text:
            score += 20
            reasons.append("hierarchy id/name mentions the dimension")
        if codelist_key and codelist_key in text:
            score += 40
            reasons.append("hierarchy id/name matches the dimension codelist")
        if score > 0:
            matches.append(
                {
                    "dimension": dim_id,
                    "codelist": codelist,
                    "score": score,
                    "reasons": reasons,
                }
            )
    matches.sort(key=lambda item: int(item.get("score") or 0), reverse=True)
    return matches


async def _structure_hierarchy_summaries(flowRef: str, payload: dict[str, Any]) -> list[dict[str, Any]]:
    flow_details = await _resolved_flow_details(flowRef)
    agency = flow_details.get("agencyID") or "all"
    dimensions = _dimension_metadata(payload)
    catalog = await _list_hierarchical_codelists_for_agency(agency)
    summaries: list[dict[str, Any]] = []
    for item in catalog:
        hierarchy_id = str(item.get("id") or "")
        version = str(item.get("version") or "latest")
        hierarchy_ref = _flow_ref_for(hierarchy_id, version, str(item.get("agencyID") or agency))
        dimension_matches = _hierarchy_dimension_candidates(
            hierarchy_id=hierarchy_id,
            hierarchy_name=str(item.get("name") or ""),
            dimensions=dimensions,
        )
        if not dimension_matches:
            continue
        edges = await _get_hierarchical_edges(hierarchy_ref)
        all_children = {child for children in edges.values() for child in children}
        roots = sorted(code for code in edges if code not in all_children)[:10]
        summaries.append(
            {
                "hierarchyRef": hierarchy_ref,
                "id": hierarchy_id,
                "version": version,
                "name": item.get("name") or "",
                "description": item.get("description") or "",
                "dimensionMatches": dimension_matches[:3],
                "rootCodes": roots,
                "rootCount": len(roots),
            }
        )
    summaries.sort(
        key=lambda item: max((int(match.get("score") or 0) for match in item.get("dimensionMatches", [])), default=0),
        reverse=True,
    )
    return summaries[:10]


async def _dimension_hierarchy_context(flowRef: str, payload: dict[str, Any], dimension_id: str) -> list[dict[str, Any]]:
    summaries = await _structure_hierarchy_summaries(flowRef, payload)
    relevant = []
    for item in summaries:
        matches = item.get("dimensionMatches") or []
        if any(str(match.get("dimension") or "").upper() == dimension_id.upper() for match in matches):
            relevant.append(item)
    return relevant


def _group_likelihood(text: str) -> int:
    lowered = text.lower()
    score = 0
    for token in (
        "region",
        "subregion",
        "country group",
        "countries",
        "group",
        "cluster",
        "category",
        "categories",
        "class",
        "domain",
        "area",
        "programme region",
    ):
        if token in lowered:
            score += 5
    return score


async def _search_reference_candidates(
    flowRef: str,
    query: str,
    dimension: str | None = None,
    limit: int = 20,
) -> list[dict[str, Any]]:
    payload = await _get_flow_structure(flowRef)
    dimensions = _dimension_metadata(payload)
    wanted_dimension = dimension.strip().upper() if dimension else None
    results: list[dict[str, Any]] = []

    for dim in dimensions:
        dim_id = str(dim.get("id") or "").upper()
        if wanted_dimension and dim_id != wanted_dimension:
            continue
        codelist_meta = _codelist_meta(payload, dim_id)
        code_map = _dimension_code_map(payload, dim_id)
        if codelist_meta:
            codelist_text = " ".join(
                part for part in (
                    codelist_meta.get("id", ""),
                    codelist_meta.get("key", ""),
                    codelist_meta.get("name", ""),
                    codelist_meta.get("description", ""),
                    dim_id,
                    str(dim.get("name") or ""),
                ) if part
            ).lower()
            score = _match_score(codelist_text, query) + _group_likelihood(codelist_text)
            if score > 0:
                results.append(
                    {
                        "kind": "codelist",
                        "dimension": dim_id,
                        "dimensionName": dim.get("name") or "",
                        "id": codelist_meta.get("id") or "",
                        "name": codelist_meta.get("name") or "",
                        "description": codelist_meta.get("description") or "",
                        "score": score,
                        "reason": "matched codelist metadata",
                    }
                )

        hierarchy_context = await _dimension_hierarchy_context(flowRef, payload, dim_id)
        hierarchy_edges: dict[str, dict[str, set[str]]] = {}
        for item in hierarchy_context:
            hierarchy_ref = str(item.get("hierarchyRef") or "")
            if not hierarchy_ref:
                continue
            hierarchy_edges[hierarchy_ref] = await _get_hierarchical_edges(hierarchy_ref)
            text = " ".join(
                part for part in (
                    str(item.get("id") or ""),
                    str(item.get("name") or ""),
                    str(item.get("description") or ""),
                    hierarchy_ref,
                    dim_id,
                ) if part
            ).lower()
            score = _match_score(text, query) + _group_likelihood(text)
            if score > 0:
                results.append(
                    {
                        "kind": "hierarchical_codelist",
                        "dimension": dim_id,
                        "dimensionName": dim.get("name") or "",
                        "id": item.get("id") or "",
                        "name": item.get("name") or "",
                        "description": item.get("description") or "",
                        "hierarchyRef": hierarchy_ref,
                        "score": score,
                        "reason": "matched hierarchical codelist metadata",
                    }
                )

        for code_id, code in code_map.items():
            name = _code_name(code)
            desc = _coerce_text(code.get("description")) or _coerce_text(code.get("descriptions"))
            hierarchy_matches: list[dict[str, Any]] = []
            for item in hierarchy_context:
                hierarchy_ref = str(item.get("hierarchyRef") or "")
                edges = hierarchy_edges.get(hierarchy_ref) or {}
                descendants = _ref_area_descendants(edges, code_id) if edges else []
                if not descendants:
                    continue
                members = _leaf_members(edges, descendants)
                hierarchy_matches.append(
                    {
                        "hierarchyRef": hierarchy_ref,
                        "memberCount": len(members),
                        "memberPreview": members[:10],
                    }
                )
            text = " ".join(
                part for part in (
                    code_id,
                    name,
                    desc,
                    codelist_meta.get("id", ""),
                    codelist_meta.get("name", ""),
                    codelist_meta.get("description", ""),
                    dim_id,
                    str(dim.get("name") or ""),
                ) if part
            ).lower()
            score = _match_score(text, query)
            if hierarchy_matches:
                score += _group_likelihood(text) + 5
            if score <= 0:
                continue
            results.append(
                {
                    "kind": "code",
                    "dimension": dim_id,
                    "dimensionName": dim.get("name") or "",
                    "id": code_id,
                    "name": name,
                    "description": desc,
                    "codelist": codelist_meta.get("id") or "",
                    "codelistName": codelist_meta.get("name") or "",
                    "isAggregate": bool(hierarchy_matches),
                    "hierarchyMatches": hierarchy_matches,
                    "score": score,
                    "reason": "matched code metadata",
                }
            )

    deduped: list[dict[str, Any]] = []
    seen: set[tuple[str, str, str]] = set()
    for item in sorted(results, key=lambda entry: int(entry.get("score") or 0), reverse=True):
        key = (
            str(item.get("kind") or ""),
            str(item.get("dimension") or ""),
            str(item.get("id") or item.get("hierarchyRef") or ""),
        )
        if key in seen:
            continue
        seen.add(key)
        item.pop("score", None)
        deduped.append(item)
        if len(deduped) >= limit:
            break
    return deduped


async def _preferred_ref_area_hierarchy(payload: dict[str, Any]) -> tuple[dict[str, set[str]], str]:
    configured, hierarchy_ref = await _configured_ref_area_hierarchy()
    if configured:
        return configured, hierarchy_ref
    return _ref_area_hierarchy(payload), "structure-payload-fallback"


def _hierarchy_match_score(
    *,
    hierarchy_id: str,
    hierarchy_name: str,
    requested_code: str,
    code_map: dict[str, dict[str, Any]],
    descendants: list[str],
    dimension_id: str,
    codelist_id: str,
) -> tuple[int, dict[str, Any]]:
    dimension_upper = dimension_id.upper()
    hierarchy_text = f"{hierarchy_id} {hierarchy_name}".lower()
    codelist_key = _codelist_key(codelist_id).lower() if codelist_id else ""
    requested_descendants = [item for item in descendants if item in code_map]
    score = 0
    reasons: list[str] = []

    if requested_descendants:
        score += 100 + len(requested_descendants)
        reasons.append("requested code is present with descendants that intersect the dimension code list")
    if dimension_upper.lower() in hierarchy_text:
        score += 20
        reasons.append("hierarchy id/name mentions the dimension")
    if codelist_key and codelist_key in hierarchy_text:
        score += 30
        reasons.append("hierarchy id/name matches the dimension codelist")
    if "region" in hierarchy_text and ("AREA" in dimension_upper or dimension_upper == DIM_REF_AREA):
        score += 10
        reasons.append("hierarchy looks geographically relevant to REF_AREA")
    return score, {
        "matchedDescendantCount": len(requested_descendants),
        "matchedDescendants": requested_descendants,
        "reasons": reasons,
    }


def _ref_area_descendants(hierarchy: dict[str, set[str]], root_id: str) -> list[str]:
    seen: set[str] = set()
    ordered: list[str] = []
    queue = list(sorted(hierarchy.get(root_id, set())))
    while queue:
        current = queue.pop(0)
        if current in seen or current == root_id:
            continue
        seen.add(current)
        ordered.append(current)
        queue.extend(sorted(hierarchy.get(current, set())))
    return ordered


def _leaf_ref_area_members(hierarchy: dict[str, set[str]], descendants: list[str]) -> list[str]:
    descendant_set = set(descendants)
    leaves: list[str] = []
    for code_id in descendants:
        children = hierarchy.get(code_id, set())
        if not (children & descendant_set):
            leaves.append(code_id)
    return leaves


def _leaf_members(hierarchy: dict[str, set[str]], descendants: list[str]) -> list[str]:
    descendant_set = set(descendants)
    leaves: list[str] = []
    for code_id in descendants:
        children = hierarchy.get(code_id, set())
        if not (children & descendant_set):
            leaves.append(code_id)
    return leaves


def _dimension_meta(payload: dict[str, Any], dimension_id: str) -> dict[str, Any] | None:
    target_id = dimension_id.strip().upper()
    dims = _dimension_metadata(payload)
    return next((d for d in dims if d.get("id") == target_id), None)


def _dimension_codelist_id(payload: dict[str, Any], dimension_id: str) -> str:
    dim = _dimension_meta(payload, dimension_id)
    codelist_id = dim.get("codelist") if isinstance(dim, dict) else None
    if not isinstance(codelist_id, str) or not codelist_id.strip():
        raise ValueError(f"Dimension '{dimension_id}' does not have a codelist reference.")
    return codelist_id


def _canonical_code_id(codes: list[dict[str, Any]], token: str) -> str | None:
    wanted = token.strip()
    if not wanted:
        return None
    wanted_lower = wanted.lower()
    for code in codes:
        code_id = code.get("id") or code.get("ID")
        if isinstance(code_id, str) and code_id.lower() == wanted_lower:
            return code_id
    return None


def _matching_code_label(codes: list[dict[str, Any]], token: str) -> tuple[str, str] | None:
    wanted = token.strip().lower()
    if not wanted:
        return None
    normalized_wanted = " ".join(re.findall(r"[a-z0-9]+", wanted))
    phrase_matches: list[tuple[str, str]] = []
    for code in codes:
        code_id = code.get("id") or code.get("ID")
        if not isinstance(code_id, str):
            continue
        name = _coerce_text(code.get("name")) or _coerce_text(code.get("names"))
        if name and name.strip().lower() == wanted:
            return code_id, name
        normalized_name = " ".join(re.findall(r"[a-z0-9]+", name.lower()))
        if normalized_wanted and normalized_name.startswith(normalized_wanted):
            phrase_matches.append((code_id, name))
    if phrase_matches:
        return phrase_matches[0]
    return None


async def _normalize_filters_to_code_ids(flowRef: str, filters: dict[str, Any]) -> dict[str, Any]:
    payload = await _get_flow_structure(flowRef)
    dims = {str(dim.get("id")): dim for dim in _dimension_metadata(payload) if isinstance(dim.get("id"), str)}
    codelists = _codelist_map(payload)
    normalized_filters: dict[str, Any] = {}

    for raw_dim, raw_value in filters.items():
        dim_id = str(raw_dim).upper()
        dim_meta = dims.get(dim_id)
        if not dim_meta:
            normalized_filters[dim_id] = raw_value
            continue

        codelist_ref = dim_meta.get("codelist")
        if not isinstance(codelist_ref, str) or not codelist_ref.strip():
            normalized_filters[dim_id] = raw_value
            continue

        codelist = codelists.get(codelist_ref) or codelists.get(_codelist_key(codelist_ref))
        if not codelist:
            normalized_filters[dim_id] = raw_value
            continue

        codes = _codelist_codes(codelist)
        if not codes:
            normalized_filters[dim_id] = raw_value
            continue

        canonical_tokens: list[str] = []
        for token in _selection_tokens(raw_value):
            canonical = _canonical_code_id(codes, token)
            if canonical:
                canonical_tokens.append(canonical)
                continue

            label_match = _matching_code_label(codes, token)
            if label_match:
                code_id, label = label_match
                raise ValueError(
                    f"Dimension '{dim_id}' must use code IDs, not labels. "
                    f"Use '{code_id}' instead of '{label}'."
                )

            raise ValueError(
                f"Unknown code ID '{token}' for dimension '{dim_id}'. "
                "Use list_codes to retrieve valid code IDs."
            )

        normalized_filters[dim_id] = "+".join(canonical_tokens)

    return normalized_filters


async def _dimension_order_for_flow(flowRef: str) -> list[str]:
    cache_key = flowRef.strip()
    if cache_key in _dimension_cache:
        return _dimension_cache[cache_key]
    payload = await _get_flow_structure(flowRef)
    dims = _dimension_order_from_structure(payload)
    if not dims:
        raise ValueError(f"Unable to determine dimension order for flow '{flow_ref}'.")
    _dimension_cache[cache_key] = dims
    return dims


async def _apply_auto_total_filters(
    flowRef: str,
    dimension_order: list[str],
    filters: dict[str, Any],
) -> tuple[dict[str, Any], dict[str, Any]]:
    policy = _query_dimension_policy_config().auto_apply_total
    if not policy.enabled:
        return filters, {}

    eligible_dimensions = set(policy.dimensions)
    never_apply = set(policy.never_apply)
    never_apply.add(DIM_TIME_PERIOD)
    normalized_filters = {str(key).upper(): value for key, value in filters.items()}
    candidates = [
        dim
        for dim in dimension_order
        if dim in eligible_dimensions
        and dim not in never_apply
        and dim not in normalized_filters
    ]
    if not candidates:
        return normalized_filters, {}

    payload = await _get_flow_structure(flowRef)
    applied: dict[str, Any] = {}
    for dim in candidates:
        codelist = _dimension_codelist(payload, dim)
        if not codelist:
            continue
        if _canonical_code_id(_codelist_codes(codelist), "_T"):
            applied[dim] = "_T"
    if not applied:
        return normalized_filters, {}
    return {**normalized_filters, **applied}, applied


def _wildcard_dimensions_from_filters(dimension_order: list[str], filters: dict[str, Any]) -> list[str]:
    normalized_filters = {str(key).upper(): value for key, value in filters.items()}
    wildcards: list[str] = []
    for dim in dimension_order:
        if not _normalize_selection_values(normalized_filters.get(dim)):
            wildcards.append(dim)
    return wildcards


def _build_key_from_filters(dimension_order: list[str], filters: dict[str, Any]) -> str:
    if not filters:
        raise ValueError("filters must include at least one dimension value.")
    normalized_filters = {str(k).upper(): v for k, v in filters.items()}
    unknown = sorted(k for k in normalized_filters if k not in dimension_order)
    if unknown:
        raise ValueError(
            f"Unknown dimension(s) in filters: {', '.join(unknown)}. Available: {', '.join(dimension_order)}"
        )

    parts: list[str] = []
    provided = False
    for dim in dimension_order:
        raw_value = normalized_filters.get(dim)
        selection = _normalize_selection_values(raw_value) if raw_value is not None else ""
        if selection:
            provided = True
        parts.append(selection)

    if not provided:
        raise ValueError("At least one dimension selection must contain a value.")

    return ".".join(parts)


def _normalize_manual_key(key: str, dimension_order: list[str]) -> str:
    """
    Normalize a manually provided SDMX key to the expected dimension count.
    If trailing dimensions are omitted, pad them as empty wildcard segments.
    """
    raw = (key or "").strip()
    if not raw:
        raise ValueError("key must not be empty.")

    parts = raw.split(".")
    expected = len(dimension_order)
    if len(parts) > expected:
        raise ValueError(
            f"Key has too many segments ({len(parts)}). Expected {expected} for dimensions: "
            f"{', '.join(dimension_order)}"
        )
    if len(parts) < expected:
        parts.extend([""] * (expected - len(parts)))
    return ".".join(parts)


async def _query_plan(
    *,
    flowRef: str,
    key: str | None,
    filters: dict[str, Any] | None,
    startPeriod: str | None,
    endPeriod: str | None,
    lastNObservations: int | None,
    format: str,
    labels: str | None,
    resultShape: str | None,
    allowUnboundedTime: bool = False,
) -> dict[str, Any]:
    _assert_flow_in_scope(flowRef)
    dimension_order: list[str] | None = None
    normalized_filters: dict[str, Any] | None = None
    applied_defaults: dict[str, Any] = {}
    wildcard_dimensions: list[str] = []
    effective_format = (format or "csv").strip() or "csv"
    effective_labels = labels.strip() if isinstance(labels, str) and labels.strip() else None
    if effective_format.lower() == "csv" and not effective_labels:
        effective_labels = "name"
    series_like_shapes = {"compact_series", "topline_summary"}
    normalized_shape = (resultShape or "").strip().lower()
    effective_allow_unbounded_time = (
        allowUnboundedTime
        or normalized_shape in series_like_shapes
        or not _default_last_n_observations_enabled()
    )
    effective_last_n = lastNObservations
    if (
        effective_last_n is None
        and not (startPeriod and endPeriod)
        and not effective_allow_unbounded_time
        and _default_last_n_observations_enabled()
    ):
        effective_last_n = 1

    if filters:
        dimension_order = await _dimension_order_for_flow(flowRef)
        normalized_filters = await _normalize_filters_to_code_ids(flowRef, filters)
        normalized_filters, applied_defaults = await _apply_auto_total_filters(flowRef, dimension_order, normalized_filters)
        key = _build_key_from_filters(dimension_order, normalized_filters)
        wildcard_dimensions = _wildcard_dimensions_from_filters(dimension_order, normalized_filters)
    elif key:
        dimension_order = await _dimension_order_for_flow(flowRef)
        key = _normalize_manual_key(key, dimension_order)
        wildcard_dimensions = [
            dimension_order[index]
            for index, segment in enumerate(key.split("."))
            if index < len(dimension_order) and not segment.strip()
        ]

    if not key:
        raise ValueError("Provide either a key or filters to identify the data slice.")

    if not (startPeriod and endPeriod) and not effective_last_n and not effective_allow_unbounded_time:
        raise ValueError("Provide start/end periods or lastNObservations to avoid unbounded extracts.")

    flow_details = await _resolved_flow_details(flowRef)
    flow_path = _data_path_for(flow_details["resolvedFlowRef"])
    params: list[str] = []
    if startPeriod and endPeriod:
        params.append(f"startPeriod={quote(startPeriod)}")
        params.append(f"endPeriod={quote(endPeriod)}")
    if effective_last_n is not None and not (startPeriod and endPeriod):
        params.append(f"lastNObservations={int(effective_last_n)}")
    query_string = f"?{'&'.join(params)}" if params else ""
    data_url = f"{_sdmx_base()}/data/{flow_path}/{quote(key, safe='+.')}{query_string}"
    headers: dict[str, str] = {}
    if effective_format.lower() == "csv":
        # The form this registry is known to take; an unknown one gets the URL form.
        url, headers = _data_csv_request(data_url, effective_labels, _data_request_form.get(_sdmx_base()))
    else:
        url = f"{data_url}{'&' if params else '?'}format={quote(effective_format)}"
        if effective_labels:
            url += f"&labels={quote(effective_labels)}"
    return {
        "flowDetails": flow_details,
        "dimensionOrder": dimension_order,
        "normalizedFilters": normalized_filters,
        "appliedDefaults": applied_defaults,
        "wildcardDimensions": wildcard_dimensions,
        "key": key,
        "format": effective_format,
        "labels": effective_labels,
        "headers": headers,
        "resultShape": resultShape,
        "dataURL": data_url,
        "queryURL": url,
        "startPeriod": startPeriod,
        "endPeriod": endPeriod,
        "lastNObservations": effective_last_n,
        "allowUnboundedTime": effective_allow_unbounded_time,
    }


def _dataflow_summary(df: dict[str, Any]) -> dict[str, Any] | None:
    df_id = df.get("id") or df.get("ID")
    if not isinstance(df_id, str):
        return None
    agency = df.get("agencyID") or df.get("agencyId") or "all"
    name = _coerce_text(df.get("name")) or _coerce_text(df.get("names"))
    description = _coerce_text(df.get("description")) or _coerce_text(df.get("descriptions"))
    return {
        "id": df_id,
        "agencyID": agency,
        "version": str(df.get("version") or "latest"),
        "name": name,
        "description": description,
        "flowRef": _flow_ref_for(df_id, df.get("version"), agency),
        "themeHint": _infer_theme_hint(df_id, name),
    }


async def _dataflow_summaries() -> list[dict[str, Any]]:
    payload = await _cached_dataflows()
    summaries: list[dict[str, Any]] = []
    for df in _extract_scoped_dataflows(payload):
        item = _dataflow_summary(df)
        if item:
            summaries.append(item)
    return summaries


def _codelist_to_resource_payload(codelist: dict[str, Any]) -> dict[str, Any]:
    codelist_id = str(codelist.get("id") or codelist.get("ID") or "")
    codes: list[dict[str, Any]] = []
    for code in _codelist_codes(codelist):
        code_id = _code_identifier(code)
        if not code_id:
            continue
        codes.append(
            {
                "id": code_id,
                "name": _code_name(code),
                "description": _coerce_text(code.get("description")) or _coerce_text(code.get("descriptions")) or None,
            }
        )
    return {
        "id": codelist_id,
        "name": _coerce_text(codelist.get("name")) or _coerce_text(codelist.get("names")),
        "description": _coerce_text(codelist.get("description")) or _coerce_text(codelist.get("descriptions")) or None,
        "codes": codes,
    }


async def _get_codelist_detail(codelist_ref: str) -> dict[str, Any]:
    cache_key = codelist_ref.strip()
    if cache_key in _codelist_cache:
        logger.debug("Codelist cache hit for %s", codelist_ref)
        return _codelist_cache[cache_key]

    logger.info("Fetching codelist %s", codelist_ref)
    payload = await _get_json(_codelist_url(codelist_ref))
    requested_id = _flow_identifiers(codelist_ref)[1]
    requested_key = _codelist_key(requested_id)
    codelist = None
    for candidate in _extract_codelists(payload):
        candidate_id = candidate.get("id") or candidate.get("ID")
        if not isinstance(candidate_id, str):
            continue
        if candidate_id == requested_id or _codelist_key(candidate_id) == requested_key:
            codelist = candidate
            break
    if not codelist:
        raise ValueError(f"Codelist '{codelist_ref}' was not found.")

    result = _codelist_to_resource_payload(codelist)
    _codelist_cache[cache_key] = result
    return result


def _hierarchical_name_lookup(root: ET.Element) -> dict[str, str]:
    names: dict[str, str] = {}
    for elem in root.iter():
        if _tag_name(elem) != "Code":
            continue
        code_id = _hierarchical_ref_id(elem)
        if not code_id:
            continue
        name = _element_text(elem, "Name")
        if name:
            names[code_id] = name
    return names


def _walk_hierarchical_nodes(
    node: ET.Element,
    nodes: dict[str, dict[str, Any]],
    *,
    parent_id: str | None = None,
    name_lookup: dict[str, str] | None = None,
) -> None:
    if _tag_name(node) == "HierarchicalCode":
        current_id = _hierarchical_ref_id(node)
        if current_id:
            current = nodes.setdefault(
                current_id,
                {
                    "id": current_id,
                    "name": "",
                    "parent_id": parent_id,
                    "children": [],
                },
            )
            if parent_id and current_id != parent_id:
                current["parent_id"] = parent_id
                parent = nodes.setdefault(
                    parent_id,
                    {
                        "id": parent_id,
                        "name": "",
                        "parent_id": None,
                        "children": [],
                    },
                )
                if current_id not in parent["children"]:
                    parent["children"].append(current_id)
            current_name = _element_text(node, "Name") or (name_lookup or {}).get(current_id, "")
            if current_name:
                current["name"] = current_name
            parent_id = current_id

    for child in list(node):
        _walk_hierarchical_nodes(child, nodes, parent_id=parent_id, name_lookup=name_lookup)


def _parse_hierarchical_codelist_detail(text: str) -> list[dict[str, Any]]:
    if not text.strip():
        return []
    try:
        root = _safe_ET.fromstring(text)
    except ET.ParseError:
        return []

    name_lookup = _hierarchical_name_lookup(root)
    results: list[dict[str, Any]] = []
    for elem in root.iter():
        if _tag_name(elem) != "HierarchicalCodelist":
            continue
        hierarchy_id = elem.attrib.get("id") or elem.attrib.get("ID")
        if not isinstance(hierarchy_id, str) or not hierarchy_id.strip():
            continue
        nodes: dict[str, dict[str, Any]] = {}
        for child in elem.iter():
            if _tag_name(child) == "Hierarchy":
                _walk_hierarchical_nodes(child, nodes, name_lookup=name_lookup)
        ordered_nodes = sorted(nodes.values(), key=lambda item: item["id"])
        for node in ordered_nodes:
            node["children"] = sorted(node["children"])
        results.append(
            {
                "agencyID": (elem.attrib.get("agencyID") or elem.attrib.get("agencyId") or elem.attrib.get("agency") or "").strip(),
                "id": hierarchy_id.strip(),
                "version": str(elem.attrib.get("version") or "latest").strip() or "latest",
                "name": _element_text(elem, "Name"),
                "description": _element_text(elem, "Description") or None,
                "nodes": ordered_nodes,
            }
        )
    return results


async def _get_hierarchical_codelist_detail(hierarchy_ref: str) -> dict[str, Any]:
    agency, hierarchy_id, version = _flow_identifiers(hierarchy_ref)
    cache_key = f"{agency}/{hierarchy_id}/{version}"
    if cache_key in _hierarchical_codelist_detail_cache:
        logger.debug("Hierarchical codelist cache hit for %s", hierarchy_ref)
        return _hierarchical_codelist_detail_cache[cache_key]

    logger.info("Fetching hierarchical codelist %s", hierarchy_ref)
    url = _hierarchical_codelist_url(agency, hierarchy_id, version)
    status, text = await _get_text_with_status(url)
    if status >= 400:
        raise ValueError(f"Hierarchical codelist '{hierarchy_ref}' was not found.")

    parsed = _parse_hierarchical_codelist_detail(text)
    match = next(
        (
            item for item in parsed
            if item.get("id") == hierarchy_id and (str(item.get("version") or "latest") == version or version == "latest")
        ),
        None,
    )
    if not match:
        raise ValueError(f"Hierarchical codelist '{hierarchy_ref}' was not found.")
    _hierarchical_codelist_detail_cache[cache_key] = match
    return match


def _find_dimension_from_source(
    payload: dict[str, Any],
    source: QueryDimensionSource,
) -> dict[str, Any] | None:
    dims = _dimension_metadata(payload)
    source_id = source.id.strip().upper()

    if source.type == "dimension":
        return next((dim for dim in dims if str(dim.get("id") or "").upper() == source_id), None)

    if source.type == "codelist":
        source_key = _codelist_key(source.id).upper()
        return next(
            (
                dim for dim in dims
                if _codelist_key(str(dim.get("codelist") or "")).upper() == source_key
            ),
            None,
        )

    return None


def _canonical_token_from_codes(codes: list[dict[str, Any]], token: str) -> tuple[str, str] | None:
    canonical = _canonical_code_id(codes, token)
    if canonical:
        code = next((item for item in codes if (_code_identifier(item) or "") == canonical), {})
        return canonical, _code_name(code)
    label_match = _matching_code_label(codes, token)
    if label_match:
        return label_match
    return None


def _leaf_members_from_nodes(nodes: list[dict[str, Any]], root_id: str) -> list[str]:
    node_map = {str(node.get("id") or ""): node for node in nodes if str(node.get("id") or "")}
    descendants: list[str] = []
    queue = list(node_map.get(root_id, {}).get("children") or [])
    seen: set[str] = set()
    while queue:
        current = queue.pop(0)
        if current in seen:
            continue
        seen.add(current)
        descendants.append(current)
        queue.extend(node_map.get(current, {}).get("children") or [])
    return [item for item in descendants if not (node_map.get(item, {}).get("children") or [])]


def _parse_time_range(raw_time_range: str) -> tuple[str | None, str | None, str]:
    token = raw_time_range.strip()
    if not token or token.lower() in {"latest", "current", "most_recent"}:
        return None, None, "latest"
    if token.lower() in {"all", "full", "trend", "series", "chart", "graph", "table"}:
        return None, None, "all"
    if ":" in token:
        start_period, end_period = (part.strip() for part in token.split(":", 1))
        return (start_period or None), (end_period or None), "range"
    return token, token, "range"


async def _resolve_time_value(
    flow_ref: str,
    payload: dict[str, Any],
    raw_time_range: str,
    policy: QueryDimensionPolicyEntry,
) -> TimeResolutionDict:
    start_period, end_period, time_mode = _parse_time_range(raw_time_range)
    dim = _dimension_meta(payload, DIM_TIME_PERIOD)
    dimension_id = str(dim.get("id") or DIM_TIME_PERIOD) if dim else DIM_TIME_PERIOD
    source = (
        {"type": "dimension", "id": dimension_id}
        if dim
        else {"type": "query_parameter", "id": DIM_TIME_PERIOD}
    )
    return {
        "name": policy.name,
        "role": policy.role,
        "dimension_id": dimension_id,
        "value": raw_time_range.strip(),
        "startPeriod": start_period,
        "endPeriod": end_period,
        "timeMode": time_mode,
        "useLatestObservation": time_mode == "latest",
        "useAllObservations": time_mode == "all",
        "source": source,
        "flowRef": flow_ref,
    }


def _input_aliases_for_policy(policy: QueryDimensionPolicyEntry) -> list[str]:
    aliases = {
        policy.name.strip().lower(),
        policy.role.strip().lower(),
    }
    if policy.role == ROLE_SUBJECT:
        aliases.add("indicator")
        aliases.add(ROLE_SUBJECT)
    if policy.role == ROLE_GEOGRAPHY:
        aliases.add(ROLE_GEOGRAPHY)
        aliases.add("location")
        aliases.add("ref_area")
    if policy.role == ROLE_TIME:
        aliases.add(ROLE_TIME)
        aliases.add("time_range")
        aliases.add("period")
    return [alias for alias in aliases if alias]


def _input_value_for_policy(provided_inputs: dict[str, str], policy: QueryDimensionPolicyEntry) -> str | None:
    normalized = {str(key).strip().lower(): value for key, value in provided_inputs.items()}
    for alias in _input_aliases_for_policy(policy):
        if alias in normalized:
            return normalized[alias]
    return None


def _same_flow_ref(left: str, right: str) -> bool:
    try:
        left_agency, left_id, left_version = _flow_identifiers(left)
        right_agency, right_id, right_version = _flow_identifiers(right)
    except ValueError:
        return left.strip() == right.strip()
    if left_agency != right_agency or left_id != right_id:
        return False
    if left_version in {"", "latest"} or right_version in {"", "latest"}:
        return True
    return left_version == right_version


def _dimension_for_hierarchical_source(
    payload: dict[str, Any],
    policy: QueryDimensionPolicyEntry,
    hierarchy_source: QueryDimensionSource,
) -> dict[str, Any] | None:
    non_hierarchy_sources = [source for source in policy.preferred_sources if source.type != "hierarchical_codelist"]
    candidates = []
    for source in non_hierarchy_sources:
        dim = _find_dimension_from_source(payload, source)
        if dim and not any(str(existing.get("id") or "") == str(dim.get("id") or "") for existing in candidates):
            candidates.append(dim)
    if len(candidates) == 1:
        return candidates[0]

    summaries = payload.get("hierarchicalCodelists") or []
    requested_ref = hierarchy_source.id.strip()
    for summary in summaries:
        if not isinstance(summary, dict):
            continue
        hierarchy_ref = str(summary.get("hierarchyRef") or "")
        if not hierarchy_ref or not _same_flow_ref(hierarchy_ref, requested_ref):
            continue
        matches = summary.get("dimensionMatches") or []
        for match in matches:
            dimension_id = str(match.get("dimension") or "").upper()
            dim = _dimension_meta(payload, dimension_id)
            if dim:
                return dim
    return candidates[0] if candidates else None


_FUZZY_CANDIDATE_LIMIT = 5
_FUZZY_MIN_SCORE = 1


def _fuzzy_candidates_for_token(
    payload: dict[str, Any],
    policy: QueryDimensionPolicyEntry,
    token: str,
) -> tuple[str, list[dict[str, Any]]]:
    """Gather scored candidate codes for a token across the policy's flat sources.

    Returns ``(dimension_id, candidates)`` — ``candidates`` are deduped by code
    id, sorted by score desc, capped to ``_FUZZY_CANDIDATE_LIMIT``. Empty when
    nothing scores above ``_FUZZY_MIN_SCORE``. ``dimension_id`` is the first
    flat source's dimension (or ``""`` when no source resolves).
    """
    by_id: dict[str, dict[str, Any]] = {}
    dimension_id = ""
    for source in policy.preferred_sources:
        if source.type == "hierarchical_codelist":
            continue
        dim = _find_dimension_from_source(payload, source)
        if not dim:
            continue
        dim_id = str(dim.get("id") or "")
        codelist = _dimension_codelist(payload, dim_id)
        if not codelist:
            continue
        if not dimension_id:
            dimension_id = dim_id
        for cand in _scored_code_matches(_codelist_codes(codelist), token):
            code_id = str(cand.get("id") or "")
            score = int(cand.get("_score") or 0)
            if score < _FUZZY_MIN_SCORE:
                continue
            existing = by_id.get(code_id)
            if existing is None or score > int(existing["score"]):
                by_id[code_id] = {
                    "id": code_id,
                    "name": str(cand.get("name") or ""),
                    "score": score,
                }
    ranked = sorted(by_id.values(), key=lambda c: int(c["score"]), reverse=True)
    return dimension_id, ranked[:_FUZZY_CANDIDATE_LIMIT]


async def _resolve_coded_dimension_value(
    flow_ref: str,
    payload: dict[str, Any],
    raw_value: str,
    policy: QueryDimensionPolicyEntry,
) -> dict[str, Any]:
    tokens = [part.strip() for part in raw_value.replace("+", ",").split(",") if part.strip()]
    if not tokens:
        raise ValueError(f"{policy.name} must not be empty.")

    resolved: list[dict[str, Any]] = []
    for token in tokens:
        matched = False
        for source in policy.preferred_sources:
            dim = (
                _find_dimension_from_source(payload, source)
                if source.type != "hierarchical_codelist"
                else _dimension_for_hierarchical_source(payload, policy, source)
            )
            if not dim:
                continue
            dimension_id = str(dim.get("id") or "")
            codelist = _dimension_codelist(payload, dimension_id)
            if codelist and source.type != "hierarchical_codelist":
                match = _canonical_token_from_codes(_codelist_codes(codelist), token)
                if match:
                    code_id, label = match
                    resolved.append(
                        {
                            "token": token,
                            "match_type": "flat_codelist",
                            "id": code_id,
                            "label": label,
                            "members": [code_id],
                            "source": {"type": source.type, "id": source.id},
                            "dimension_id": dimension_id,
                            "role": policy.role,
                        }
                    )
                    matched = True
                    break

            if source.type != "hierarchical_codelist" or not policy.allow_hierarchy_resolution:
                continue

            hierarchy = await _get_hierarchical_codelist_detail(source.id)
            nodes = hierarchy.get("nodes") or []
            node_map = {str(node.get("id") or "").lower(): node for node in nodes if str(node.get("id") or "")}
            name_map = {
                str(node.get("name") or "").strip().lower(): node
                for node in nodes
                if str(node.get("name") or "").strip()
            }
            node = node_map.get(token.lower()) or name_map.get(token.lower())
            if not node:
                continue
            node_id = str(node.get("id") or "")
            members = [node_id]
            if policy.allow_member_expansion:
                leaf_members = _leaf_members_from_nodes(nodes, node_id)
                if leaf_members:
                    if codelist:
                        valid_codes = {_code_identifier(code) for code in _codelist_codes(codelist)}
                        members = [member for member in leaf_members if member in valid_codes]
                    else:
                        members = leaf_members
                    if not members:
                        members = [node_id]
            resolved.append(
                {
                    "token": token,
                    "match_type": "hierarchy_node",
                    "id": node_id,
                    "label": str(node.get("name") or ""),
                    "members": members,
                    "source": {"type": source.type, "id": source.id},
                    "dimension_id": dimension_id,
                    "role": policy.role,
                }
            )
            matched = True
            break

        if not matched:
            fuzzy_dim_id, candidates = _fuzzy_candidates_for_token(payload, policy, token)
            if candidates:
                raise AmbiguousDimensionError(
                    policy_name=policy.name,
                    role=policy.role,
                    dimension_id=fuzzy_dim_id,
                    token=token,
                    candidates=candidates,
                )
            raise ValueError(f"Unable to resolve {policy.name} value '{token}' using the configured policy.")

    dimension_id = str(resolved[0].get("dimension_id") or "")
    flattened_members: list[str] = []
    for item in resolved:
        for member in item.get("members") or []:
            if member not in flattened_members:
                flattened_members.append(member)
    return {
        "name": policy.name,
        "role": policy.role,
        "dimension_id": dimension_id,
        "values": flattened_members,
        "matches": resolved,
        "flowRef": flow_ref,
    }


def _policy_dimension_ids(payload: dict[str, Any], policy: QueryDimensionPolicyEntry) -> set[str]:
    """Dimension ids this policy resolves into for the given flow.

    Used to tell whether an explicit ``filters`` entry has already pinned the
    dimension a policy would otherwise resolve from free text.
    """
    ids: set[str] = set()
    for source in policy.preferred_sources:
        dim = (
            _find_dimension_from_source(payload, source)
            if source.type != "hierarchical_codelist"
            else _dimension_for_hierarchical_source(payload, policy, source)
        )
        dim_id = str((dim or {}).get("id") or "").strip().upper()
        if dim_id:
            ids.add(dim_id)
    return ids


async def _resolve_query_dimension_inputs(
    flow_ref: str,
    provided_inputs: dict[str, str],
    pinned_dimensions: set[str] | None = None,
) -> dict[str, Any]:
    logger.info("Resolving query dimension inputs for flow %s: %s", flow_ref, list(provided_inputs.keys()))
    payload = await _get_flow_structure(flow_ref)
    pinned = {str(item).strip().upper() for item in (pinned_dimensions or set()) if str(item).strip()}
    resolved: dict[str, Any] = {}
    resolution_order: list[str] = []
    for policy in _ordered_query_dimensions():
        raw_value = _input_value_for_policy(provided_inputs, policy)
        if raw_value is None or not str(raw_value).strip():
            # An explicit filter on this policy's dimension already answers it,
            # which is what the ambiguous-subject guidance tells callers to send.
            if pinned and pinned & _policy_dimension_ids(payload, policy):
                continue
            if policy.required_for_retrieval:
                raise ValueError(f"Missing required input for query dimension '{policy.name}' ({policy.role}).")
            continue
        if policy.role == ROLE_TIME:
            resolved[policy.name] = await _resolve_time_value(flow_ref, payload, raw_value, policy)
        else:
            resolved[policy.name] = await _resolve_coded_dimension_value(flow_ref, payload, raw_value, policy)
        resolution_order.append(policy.name)
    resolved["_resolution_order"] = resolution_order
    return resolved


def _observation_rows_to_resource(
    rows: list[dict[str, Any]],
    *,
    indicator_dimension: str,
    location_dimension: str,
    time_dimension: str,
) -> list[dict[str, Any]]:
    value_column = _value_column(rows)
    observations: list[dict[str, Any]] = []
    for row in rows:
        observations.append(
            {
                "indicator": row.get(indicator_dimension),
                "geography": row.get(location_dimension),
                "time": row.get(time_dimension),
                "value": row.get(value_column) if value_column else None,
            }
        )
    return observations


async def _cached_dataflows() -> dict[str, Any]:
    """Internal cached SDMX dataflows payload for discovery tools."""
    if "dataflows" not in _dataflow_cache:
        logger.info("Fetching dataflows from %s", _dataflow_url())
        _dataflow_cache["dataflows"] = await _get_json(_dataflow_url())
    else:
        logger.debug("Dataflows cache hit")
    return _dataflow_cache["dataflows"]


async def _get_flow_structure(flowRef: str) -> dict[str, Any]:
    _assert_flow_in_scope(flowRef)
    if flowRef not in _structure_cache:
        logger.info("Fetching structure for flow %s", flowRef)
        _structure_cache[flowRef] = await _get_json(_structure_url(flowRef))
    else:
        logger.debug("Structure cache hit for flow %s", flowRef)
    payload = _structure_cache[flowRef]
    hierarchy_summaries = await _structure_hierarchy_summaries(flowRef, payload)
    enriched = dict(payload)
    enriched["hierarchicalCodelists"] = hierarchy_summaries
    enriched["assistant_guidance"] = (
        "If a selected code looks aggregate, or a query implies a region, category, or country group, "
        "inspect hierarchicalCodelists or use search_reference_candidates / resolve_hierarchy / "
        "resolve_dimension_fallback before retrying with member codes."
    )
    return enriched


async def _list_dimensions_for_flow(flow_ref: str) -> list[dict[str, Any]]:
    payload = await _get_flow_structure(flow_ref)
    return _dimension_metadata(payload)


def _truncate_csv_to_max_rows(text: str, max_rows: int) -> tuple[str, int, bool]:
    """Cap a CSV body to ``max_rows`` data rows (header preserved).

    Returns (possibly_truncated_text, original_data_row_count, was_truncated).
    """
    if max_rows <= 0 or not text:
        return text, 0, False
    lines = text.splitlines(keepends=True)
    if not lines:
        return text, 0, False
    header = lines[0]
    data_lines = lines[1:]
    # Trailing blank line preservation.
    trailing_blank: list[str] = []
    while data_lines and not data_lines[-1].strip():
        trailing_blank.insert(0, data_lines.pop())
    total = len(data_lines)
    if total <= max_rows:
        return text, total, False
    kept = data_lines[:max_rows]
    return "".join([header, *kept, *trailing_blank]), total, True


async def _execute_query_data(
    *,
    flowRef: str,
    key: Optional[str] = None,
    startPeriod: Optional[str] = None,
    endPeriod: Optional[str] = None,
    format: str = "sdmx-json",
    labels: Optional[str] = None,
    maxObs: int = 50_000,
    filters: dict[str, Any] | None = None,
    lastNObservations: Optional[int] = None,
    resultShape: Optional[str] = None,
    allowUnboundedTime: bool = False,
) -> dict[str, Any]:
    logger.info("Executing query for flow %s key=%s", flowRef, key)
    requested_format = (format or "csv").strip() or "csv"
    fetch_format = "csv"
    # Clamp caller-supplied maxObs to the server-side hard cap.
    requested_max_obs = int(maxObs) if maxObs and int(maxObs) > 0 else 0
    effective_max_obs = min(requested_max_obs, MAX_OBS_HARD_CAP) if requested_max_obs > 0 else MAX_OBS_HARD_CAP
    cap_applied = requested_max_obs > MAX_OBS_HARD_CAP
    plan = await _query_plan(
        flowRef=flowRef,
        key=key,
        filters=filters,
        startPeriod=startPeriod,
        endPeriod=endPeriod,
        lastNObservations=lastNObservations,
        format=fetch_format,
        labels=labels,
        resultShape=resultShape,
        allowUnboundedTime=allowUnboundedTime,
    )
    flow_details = plan["flowDetails"]
    dimension_order = plan["dimensionOrder"]
    normalized_filters = plan["normalizedFilters"]
    planned_key = plan["key"]
    url = plan["queryURL"]
    effective_format = str(plan["format"] or fetch_format)
    effective_labels = plan["labels"]
    effective_last_n = plan["lastNObservations"]
    applied_defaults = plan["appliedDefaults"]

    # url becomes the one that produced the reply, which differs from the planned
    # one the first time a registry refuses the query parameters; sent_headers
    # are the ones that went with it.
    status, text, url, sent_headers = await _fetch_data_csv(plan["dataURL"], effective_labels)
    # A 3xx is a redirect this server did not follow (another origin): no data came back.
    if status >= 300:
        unresolved = _unresolved_response(
            flow_details=flow_details,
            key=planned_key,
            query_url=url,
            dimension_order=dimension_order,
            format=effective_format,
            labels=effective_labels,
            startPeriod=startPeriod,
            endPeriod=endPeriod,
            lastNObservations=effective_last_n,
            filters=normalized_filters,
            appliedDefaults=applied_defaults,
            maxObs=effective_max_obs,
            status_code=status,
            raw_text=text,
        )
        if sent_headers:
            unresolved["provenance"]["requestHeaders"] = dict(sent_headers)
        return unresolved
    truncated_text, total_rows, was_truncated = _truncate_csv_to_max_rows(text, effective_max_obs)
    payload = _resolved_response(
        flow_details=flow_details,
        key=planned_key,
        query_url=url,
        dimension_order=dimension_order,
        format=effective_format,
        labels=effective_labels,
        startPeriod=startPeriod,
        endPeriod=endPeriod,
        lastNObservations=effective_last_n,
        filters=normalized_filters,
        appliedDefaults=applied_defaults,
        maxObs=effective_max_obs,
        raw_csv=truncated_text,
    )
    if sent_headers:
        payload["provenance"]["requestHeaders"] = dict(sent_headers)
    if requested_format.lower() != "csv":
        payload["notes"]["requestedFormat"] = requested_format
        payload["notes"]["formatOverride"] = "SDMX data queries are forced to CSV for efficiency and simpler downstream parsing."
    payload["notes"]["maxObsHardCap"] = MAX_OBS_HARD_CAP
    if cap_applied:
        payload["notes"]["requestedMaxObs"] = requested_max_obs
        payload["notes"]["maxObsClamped"] = True
    if was_truncated:
        payload["notes"]["truncated"] = True
        payload["notes"]["totalRows"] = total_rows
        payload["notes"]["returnedRows"] = effective_max_obs
    if resultShape:
        rows = _csv_rows(truncated_text)
        if (resultShape or "").strip().lower() == "latest_by_ref_area":
            rows = _inject_constant_dim_from_filters(rows, DIM_REF_AREA, normalized_filters)
        payload["shaped"] = _shape_rows(rows, resultShape)
    return payload


def _serialized_chars(value: Any) -> int:
    return len(json.dumps(value, ensure_ascii=False, separators=(",", ":")))


def _page_raw_csv(result: dict[str, Any], *, offset: int = 0, reserve: int = 0) -> dict[str, Any]:
    """Fit a data response under the cap by cutting raw_csv at whole rows.

    Applied at the tool boundary, never inside _execute_query_data: shaped
    answers and the compact tools read raw_csv there, and computing a latest
    value from a page of the rows would return a wrong number confidently.
    ``reserve`` leaves room for whatever a tool wraps around this result.
    """
    raw = result.get("raw_csv")
    if not isinstance(raw, str):
        return result
    offset = max(int(offset or 0), 0)
    if not offset and _serialized_chars(result) + reserve <= RESPONSE_CHAR_CAP:
        return result
    lines = [line for line in raw.splitlines(keepends=True) if line.strip()]
    if not lines:
        return result
    header, rows = lines[0], lines[1:]
    # Room for the page note as well, which is written after the rows are chosen.
    remaining = (
        RESPONSE_CHAR_CAP
        - reserve
        - _serialized_chars({key: value for key, value in result.items() if key != "raw_csv"})
        - _serialized_chars(header)
        - 500
    )
    kept: list[str] = []
    for row in rows[offset:]:
        remaining -= _serialized_chars(row) - 2
        if remaining < 0:
            break
        kept.append(row)
    next_offset = offset + len(kept)
    more = next_offset < len(rows)
    notes = dict(result.get("notes") or {})
    notes["responsePage"] = {
        "offset": offset,
        "returnedRows": len(kept),
        "totalRows": len(rows),
        "nextOffset": next_offset if more else None,
        "charCap": RESPONSE_CHAR_CAP,
    }
    if more:
        notes["responsePageGuidance"] = (
            f"raw_csv holds only rows {offset} to {next_offset - 1} of {len(rows)}. Do not treat it as "
            f"the whole result. Call query_data with offset={next_offset} for more, or narrow the filters."
        )
    return {**result, "raw_csv": "".join([header, *kept]), "notes": notes}


def _summarize_structure_section(items: Any, member_keys: tuple[str, ...]) -> Any:
    if not isinstance(items, list):
        return items
    summaries = []
    for item in items:
        if not isinstance(item, dict):
            continue
        members = next((item[key] for key in member_keys if item.get(key)), [])
        summaries.append(
            {
                "id": item.get("id"),
                "agencyID": item.get("agencyID"),
                "version": item.get("version"),
                "name": _coerce_text(item.get("name")) or _coerce_text(item.get("names")),
                "memberCount": len(members) if isinstance(members, (list, dict)) else 0,
            }
        )
    return summaries


def _cap_flow_structure(payload: dict[str, Any]) -> dict[str, Any]:
    """Replace a structure's bulkiest sections with summaries when over the cap.

    Works on a copy: the payload is the shared cached structure that every
    discovery tool reads, and those need the codelists intact.
    """
    original_chars = _serialized_chars(payload)
    data = payload.get("data")
    if original_chars <= RESPONSE_CHAR_CAP or not isinstance(data, dict):
        return payload
    capped = {**payload, "data": dict(data)}
    omitted: list[str] = []
    for section, member_keys in (("codelists", ("codes", "code")), ("conceptSchemes", ("concepts", "concept"))):
        if section in data:
            capped["data"][section] = _summarize_structure_section(data[section], member_keys)
            omitted.append(section)
        if _serialized_chars(capped) <= RESPONSE_CHAR_CAP - 500:
            break
    capped["truncation"] = {
        "truncated": True,
        "originalChars": original_chars,
        "charCap": RESPONSE_CHAR_CAP,
        "summarizedSections": omitted,
        "guidance": (
            "Members of the summarized sections were left out to fit the response limit. "
            "Use list_dimensions for the dimensions, and list_codes with query, limit and offset for a dimension's codes."
        ),
    }
    return capped


def _compact_candidate(candidate: dict[str, Any]) -> dict[str, Any]:
    """One search hit reduced to what the next call needs.

    The per-flow descriptions and repeated flow summaries were most of a search
    response, and the same flows came back for every candidate.
    """
    compact = {
        key: value
        for key, value in candidate.items()
        if key not in {"recommendedFlow", "dataflowsNote"} and value not in ("", None)
    }
    if isinstance(candidate.get("dataflows"), list):
        compact["dataflows"] = [
            {"flowRef": flow.get("flowRef"), "flowName": flow.get("flowName")}
            for flow in candidate["dataflows"]
            if isinstance(flow, dict)
        ]
    return compact


def _compact_plan(plan: dict[str, Any]) -> dict[str, Any]:
    compact = {key: value for key, value in plan.items() if key != "prioritizedDimensions"}
    compact["indicatorCandidates"] = [
        _compact_candidate(item) for item in plan.get("indicatorCandidates") or [] if isinstance(item, dict)
    ]
    return compact


def _compact_guided_discover(response: dict[str, Any]) -> dict[str, Any]:
    compact = {key: value for key, value in response.items() if key != "resolution"}
    # The chosen indicator and flow are already at the top level of an answer.
    if response.get("status") == "resolved":
        compact.pop("plan", None)
    elif isinstance(response.get("plan"), dict):
        compact["plan"] = _compact_plan(response["plan"])
    if isinstance(response.get("selectedIndicator"), dict):
        compact["selectedIndicator"] = _compact_candidate(response["selectedIndicator"])
    compact["attemptHistory"] = [
        {key: value for key, value in attempt.items() if key != "flowSummary"}
        for attempt in response.get("attemptHistory") or []
        if isinstance(attempt, dict)
    ]
    if not compact["attemptHistory"]:
        compact.pop("attemptHistory")
    if isinstance(response.get("result"), dict):
        wrapper = {key: value for key, value in compact.items() if key != "result"}
        compact["result"] = _page_raw_csv(response["result"], reserve=_serialized_chars(wrapper) + 100)
    return compact


def _area_code_in_structure(payload: dict[str, Any], dimension_id: str, value: str) -> str | None:
    """The registry's code for an area given as a code or an exact name."""
    target = next((d for d in _dimension_metadata(payload) if d.get("id") == dimension_id), None)
    codelist_id = (target or {}).get("codelist")
    if not isinstance(codelist_id, str):
        return None
    codelists = _codelist_map(payload)
    codelist = codelists.get(codelist_id) or codelists.get(_codelist_key(codelist_id))
    if not codelist:
        return None
    wanted = value.strip().casefold()
    codes = _codelist_codes(codelist)
    for code in codes:
        if str(code.get("id") or "").casefold() == wanted:
            return str(code["id"])
    for code in codes:
        if str(code.get("name") or "").strip().casefold() == wanted:
            return str(code["id"])
    return None


# A 404 is not enough. This registry sends 404 and SDMX error code 100 both for
# "no data" and for a malformed path ("Data provider does not exist"), and
# reading the second as the first told a model Egypt had no child mortality data.
_SDMX_NO_DATA = re.compile(r"\bno\s+(data|results?)\b", re.IGNORECASE)


async def _indicators_held_for_area(flow_ref: str, ref_area: str) -> set[str] | None:
    """Indicator codes a flow holds for one area, or None if that can't be known.

    None and an empty set are different answers. Only the registry saying it
    holds nothing is an empty set; a throttle, an outage or an area we could not
    identify is None, because "no data" must never stand in for "could not check".
    """
    cache_key = (flow_ref, ref_area.strip().casefold())
    if cache_key in _area_indicator_cache:
        return _area_indicator_cache[cache_key]
    try:
        payload = await _get_flow_structure(flow_ref)
        order = await _dimension_order_for_flow(flow_ref)
    except (httpx.HTTPError, ValueError, KeyError):
        return None
    geography_policy = _policy_for_role(ROLE_GEOGRAPHY)
    geography = _dimension_for_policy(payload, geography_policy) if geography_policy else None
    geography_id = str((geography or {}).get("id") or DIM_REF_AREA)
    if geography_id not in order or DIM_INDICATOR not in order:
        return None
    area = _area_code_in_structure(payload, geography_id, ref_area)
    if area is None:
        return None
    key = ".".join(area if dimension == geography_id else "" for dimension in order)
    url = f"{_sdmx_base()}/data/{_data_path_for(flow_ref)}/{quote(key, safe='.')}?detail=serieskeysonly"
    status, text, _, sent_headers = await _fetch_data_csv(url, "id")
    if status == 404 and _SDMX_NO_DATA.search(text):
        held: set[str] = set()
    elif status >= 400:
        return None
    else:
        rows = _csv_rows(text)
        if not rows and sent_headers:
            # .Stat Suite answers detail=serieskeysonly in CSV with the header
            # alone, even for an area that has series (measured on ABS, 2 December
            # 2026). That is "could not check", not "holds nothing".
            return None
        if rows and DIM_INDICATOR not in rows[0]:
            return None
        held = {str(row[DIM_INDICATOR]) for row in rows if row.get(DIM_INDICATOR)}
    _area_indicator_cache[cache_key] = held
    return held


def _candidate_flow_refs(candidate: dict[str, Any], flow_ref: str | None) -> list[str]:
    if flow_ref:
        return [flow_ref]
    refs = [str(candidate.get("recommendedFlowRef") or "")]
    refs += [str(flow.get("flowRef") or "") for flow in candidate.get("dataflows") or [] if isinstance(flow, dict)]
    return list(dict.fromkeys(ref for ref in refs if ref))


async def _annotate_area_availability(
    candidates: list[dict[str, Any]], ref_area: str, flow_ref: str | None = None
) -> tuple[str, list[str]]:
    """Mark each candidate with hasDataForArea, in place.

    Returns ("checked" | "none_held" | "unavailable", the flows read). A
    candidate is False only when every flow listed for it was read and none
    held it; otherwise it is left unmarked. Holders are moved to the front.
    """
    flows = list(dict.fromkeys(ref for item in candidates for ref in _candidate_flow_refs(item, flow_ref)))
    checked = flows[:AREA_PROBE_FLOW_LIMIT]
    if not checked:
        return "unavailable", []
    held = await asyncio.gather(*[_indicators_held_for_area(ref, ref_area) for ref in checked])
    if any(result is None for result in held):
        return "unavailable", checked
    by_flow = dict(zip(checked, held))
    for item in candidates:
        refs = _candidate_flow_refs(item, flow_ref)
        code = str(item.get("id") or "")
        if any(code in by_flow[ref] for ref in refs if ref in by_flow):
            item["hasDataForArea"] = True
        elif refs and all(ref in by_flow for ref in refs):
            item["hasDataForArea"] = False
    candidates.sort(key=lambda item: item.get("hasDataForArea") is False)
    if candidates and all(item.get("hasDataForArea") is False for item in candidates):
        return "none_held", checked
    return "checked", checked


def _no_area_data_guidance(ref_area: str, checked: list[str]) -> str:
    return (
        f"None of these indicators has data for {ref_area} in the flows checked ({', '.join(checked)}). "
        "Report that the registry holds no value there rather than estimating one. This is absence from "
        "these flows, not proof the statistic was never collected."
    )


def _compact_source(result: dict[str, Any]) -> dict[str, Any]:
    provenance = result.get("provenance") if isinstance(result.get("provenance"), dict) else {}
    return {
        "flowRef": provenance.get("resolvedFlowRef") or provenance.get("requestedFlowRef"),
        "key": provenance.get("key"),
        "queryURL": provenance.get("queryURL"),
        "filters": provenance.get("filters") or {},
        "appliedDefaults": provenance.get("appliedDefaults") or {},
        **{
            field_name: provenance[field_name]
            # requestHeaders is set when the reply came through the Accept header
            # (a .Stat Suite registry): queryURL alone does not reproduce it.
            for field_name in ("requestHeaders", "retrievedAt", "serverVersion", "licence")
            if provenance.get(field_name)
        },
    }


def _row_unit(row: dict[str, Any]) -> str | None:
    for column in ("UNIT_MEASURE", "Unit of measure", "UNIT", "Unit"):
        value = row.get(column)
        if value is not None and str(value).strip():
            return str(value).strip()
    return None


def _coded_dim_ids(payload: dict[str, Any]) -> set[str]:
    """Return component IDs that are DSD *dimensions* with codelists (not attributes)."""
    return {d["id"] for d in _dimension_metadata(payload) if d.get("codelist")}


# Fields always emitted in compact mode regardless of query shape.
_COMPACT_CORE_KEYS: frozenset[str] = frozenset({
    "value", "period", "unit",
    "refArea", "refAreaName",
    "indicator", "indicatorName",   # single-obs / time-series shape
    "INDICATOR", "indicatorName",   # table-row shape (uppercase from CSV)
    "rowCountAtLatestPeriod",
})

# Structural/status fields kept in compact single-result output.
_COMPACT_SINGLE_KEEP: frozenset[str] = frozenset({
    "status", "shape", "value", "period", "unit", "source",
    "refArea", "refAreaName",
    "indicator", "indicatorName",
    "series", "observationCount",
    # Error / partial-resolution fields that may appear:
    "message", "note", "distinctCounts", "preview",
    "latestPeriod", "latestRowCount",
})


def _project_rows(
    rows: list[dict[str, Any]],
    verbose: bool,
    coded_dim_ids: set[str],
) -> list[dict[str, Any]]:
    """Apply compact projection to indicator-table rows after resolution.

    Verbose — return rows unchanged (empty-column drop already applied by _apply_code_resolution).
    Compact — keep only:
      • Core fields (value, period, unit, refArea/Name, indicator/Name, rowCountAtLatestPeriod).
      • Every coded *dimension* column (not attribute) that VARIES across rows, plus its *Name.
      • DATA_SOURCE (high-value provenance attribute).
    Constant coded dimensions (SEX=_T everywhere, AGE=_T, …) and all other attributes
    are dropped because they carry zero information for this result set.
    """
    if verbose or not rows:
        return rows

    all_keys: set[str] = set()
    for row in rows:
        all_keys.update(row.keys())

    # Identify coded-dimension columns that are neither REF_AREA nor INDICATOR
    # (those two are always kept via _COMPACT_CORE_KEYS).
    _always_core_comps = {"REF_AREA", "INDICATOR"}
    dim_col_to_comp: dict[str, str] = {}
    for key in all_keys:
        upper = key.upper()
        if upper in coded_dim_ids and upper not in _always_core_comps:
            dim_col_to_comp[key] = upper

    # Keep a coded dimension only if it takes more than one distinct non-empty value.
    keep_dim_cols: set[str] = set()
    for col_key in dim_col_to_comp:
        unique_vals = {str(r.get(col_key) or "").strip() for r in rows}
        unique_vals.discard("")
        if len(unique_vals) > 1:
            keep_dim_cols.add(col_key)

    # Build the final keep set.
    keep: set[str] = set(_COMPACT_CORE_KEYS)
    for col_key in keep_dim_cols:
        comp_id = dim_col_to_comp[col_key]
        keep.add(col_key)
        keep.add(_camel_name_key(comp_id))
    # DATA_SOURCE is a provenance attribute kept even in compact mode.
    for key in all_keys:
        if key.upper() == "DATA_SOURCE":
            keep.add(key)

    return [{k: v for k, v in row.items() if k in keep} for row in rows]


def _project_single(result: dict[str, Any], verbose: bool) -> dict[str, Any]:
    """Apply compact projection to a single-observation or time-series result dict.

    Verbose — return unchanged.
    Compact — retain only the structural and core semantic fields; drop coded filter
    dimensions that were injected for resolution (sex/sexName, age/ageName, etc.).
    """
    if verbose:
        return result
    return {k: v for k, v in result.items() if k in _COMPACT_SINGLE_KEEP}


def _apply_code_resolution(payload: dict[str, Any], rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """DSD-driven code→label resolution for all coded components present in rows.

    For every coded component column (detected from the DSD, not hardcoded):
    - Adds a <camelCase>Name companion field with the resolved label.
    - The special 'unit' field (UNIT_MEASURE) is resolved in-place.
    - REF_AREA via 'refArea' → adds 'refAreaName'.
    - Drops non-core columns that are null/empty across all rows (attribute clutter).
    Falls back to the raw code string on any resolution failure — never null.
    """
    if not rows:
        return rows

    coded_ids = _all_coded_component_ids(payload)
    # Compact-row keys that map to DSD component IDs (not the raw CSV column name).
    _compact_key_to_comp = {"refArea": "REF_AREA", "unit": "UNIT_MEASURE"}

    all_row_keys: set[str] = set()
    for row in rows:
        all_row_keys.update(row.keys())

    # Map actual row key → component_id for every coded column present in any row.
    key_to_comp: dict[str, str] = {}
    for key in all_row_keys:
        if key in _compact_key_to_comp:
            comp_id = _compact_key_to_comp[key]
            if comp_id in coded_ids or comp_id == "UNIT_MEASURE":
                key_to_comp[key] = comp_id
        elif key.upper() in coded_ids:
            key_to_comp[key] = key.upper()

    # Collect unique code values per component.
    codes_per_comp: dict[str, set[str]] = {}
    for key, comp_id in key_to_comp.items():
        codes: set[str] = set()
        for row in rows:
            v = row.get(key)
            if v is not None and str(v).strip():
                codes.add(str(v).strip())
        if codes:
            codes_per_comp[comp_id] = codes

    # Resolve all codes via the DSD in one pass per component.
    resolution: dict[str, dict[str, str]] = {
        comp_id: _resolve_codes_from_payload(payload, comp_id, codes)
        for comp_id, codes in codes_per_comp.items()
    }

    enriched: list[dict[str, Any]] = []
    for row in rows:
        r = dict(row)

        # Resolve 'unit' in-place (UNIT_MEASURE).
        unit_val = r.get("unit")
        if unit_val and "UNIT_MEASURE" in resolution:
            r["unit"] = resolution["UNIT_MEASURE"].get(str(unit_val).strip(), unit_val)

        # For every other coded column add a companion <camelCase>Name field.
        for key, comp_id in key_to_comp.items():
            if comp_id == "UNIT_MEASURE":
                continue
            code = r.get(key)
            if code is None:
                continue
            code_str = str(code).strip()
            if not code_str:
                continue
            label = resolution.get(comp_id, {}).get(code_str, code_str)
            if comp_id == "REF_AREA":
                r["refAreaName"] = label
            elif comp_id == "INDICATOR":
                r["indicatorName"] = label
            else:
                r[_camel_name_key(comp_id)] = label

        enriched.append(r)

    # Drop non-core columns that are null/empty across every row (e.g. empty SDMX attributes).
    all_enriched_keys: set[str] = set()
    for r in enriched:
        all_enriched_keys.update(r.keys())

    _never_drop = {"refArea", "period", "value", "unit", "rowCountAtLatestPeriod"}
    to_drop: set[str] = set()
    for key in all_enriched_keys:
        # Protect core output fields and *Name labels; everything else can be dropped if empty.
        # Deliberately NOT protecting coded_ids members so empty coded-attribute columns
        # (e.g. SOWC_FLAG_A, FREQ_COLL) are removed just like any other empty column.
        if key in _never_drop or key.endswith("Name"):
            continue
        if all(r.get(key) is None or str(r.get(key) or "").strip() == "" for r in enriched):
            to_drop.add(key)
    if to_drop:
        enriched = [{k: v for k, v in r.items() if k not in to_drop} for r in enriched]

    return enriched


async def _enrich_indicator_table_rows(
    flowRef: str,
    rows: list[dict[str, Any]],
    *,
    verbose: bool = False,
) -> list[dict[str, Any]]:
    """DSD-driven code→label resolution + compact projection for indicator table rows."""
    if not rows:
        return rows
    try:
        payload = await _get_flow_structure(flowRef)
    except Exception as exc:
        logger.warning("Name enrichment skipped for %s: %s", flowRef, exc)
        return rows
    resolved = _apply_code_resolution(payload, rows)
    return _project_rows(resolved, verbose=verbose, coded_dim_ids=_coded_dim_ids(payload))


async def _enrich_single_result(
    flowRef: str,
    compact: dict[str, Any],
    query_filters: dict[str, Any],
    *,
    verbose: bool = False,
) -> dict[str, Any]:
    """Resolve all coded components from query_filters and add labels to the compact result.

    Also resolves the top-level 'unit' field and unit values embedded in time-series points.
    Compact mode (default) strips filter-dimension fields (sex/sexName, age/ageName, …) that
    carry no extra information for a single-observation or time-series result.
    Falls back to raw code on any resolution failure — never null.
    """
    if compact.get("status") not in ("resolved", "resolved_single_value"):
        return compact
    try:
        payload = await _get_flow_structure(flowRef)
    except Exception as exc:
        logger.warning("Name enrichment skipped for %s: %s", flowRef, exc)
        return compact

    result = dict(compact)
    coded_ids = _all_coded_component_ids(payload)

    for filter_key, filter_val in query_filters.items():
        comp_id = filter_key.strip().upper()
        # Skip time period (not coded) and UNIT_MEASURE (handled separately via compact["unit"]).
        if comp_id in {DIM_TIME_PERIOD, "UNIT_MEASURE"}:
            continue
        if comp_id not in coded_ids:
            continue
        # Resolver-produced filters may carry list values (single- or multi-code).
        # Single-element lists are unwrapped; multi-element lists are skipped to avoid
        # mis-labeling an OR-set as a single code.
        if isinstance(filter_val, (list, tuple)):
            if len(filter_val) != 1:
                continue
            filter_val = filter_val[0]
        val_str = str(filter_val or "").strip()
        if not val_str or "+" in val_str:
            continue
        names = _resolve_codes_from_payload(payload, comp_id, {val_str})
        label = names.get(val_str, val_str)
        if comp_id == "REF_AREA":
            result["refArea"] = val_str
            result["refAreaName"] = label
        elif comp_id == "INDICATOR":
            result["indicator"] = val_str
            result["indicatorName"] = label
        else:
            result[_camel_key(comp_id)] = val_str
            result[_camel_name_key(comp_id)] = label

    # Resolve unit at compact level (get_single_observation).
    unit_code = compact.get("unit")
    if unit_code:
        unit_map = _resolve_codes_from_payload(payload, "UNIT_MEASURE", {unit_code})
        result["unit"] = unit_map.get(unit_code, unit_code)

    # Resolve unit values embedded in time-series points (get_time_series).
    series = result.get("series")
    if isinstance(series, list):
        series_unit_codes = {
            str(pt.get("unit")).strip()
            for pt in series
            if isinstance(pt, dict) and pt.get("unit") and str(pt.get("unit")).strip()
        }
        if series_unit_codes:
            unit_map = _resolve_codes_from_payload(payload, "UNIT_MEASURE", series_unit_codes)
            result["series"] = [
                {**pt, "unit": unit_map.get(str(pt.get("unit", "")).strip(), pt.get("unit"))}
                if isinstance(pt, dict) and pt.get("unit")
                else pt
                for pt in series
            ]

    return _project_single(result, verbose=verbose)


def _upstream_failure_kind(status_code: int | None) -> tuple[str, bool, str]:
    """Classify an upstream HTTP failure as retryable transport or real non-resolution.

    A 429 and an empty result are not the same answer, and callers were given no
    way to tell them apart: both arrived as ``unresolved_from_official_flows``
    with no status, so a throttled sweep looked like a registry with no data.
    Returns (status name, retryable, default message).
    """
    if status_code == 429:
        return (
            "rate_limited",
            True,
            "The SDMX registry returned 429 Too Many Requests. The query was not "
            "answered; this does not mean the data is absent. Slow down and retry.",
        )
    if status_code is not None and 500 <= status_code < 600:
        return (
            "upstream_unavailable",
            True,
            f"The SDMX registry returned {status_code}. The query was not answered; "
            "this does not mean the data is absent. Retry later.",
        )
    if status_code in (408, 425):
        return (
            "upstream_unavailable",
            True,
            f"The SDMX registry returned {status_code} (timeout). Retry.",
        )
    return (
        "unresolved_from_official_flows",
        False,
        "Query did not resolve from the configured SDMX service.",
    )


_LEADING_DOT = re.compile(r"^([+-]?)\.(\d+)$")


def _normalize_obs_value(value: Any) -> Any:
    """Write a bare-decimal observation with its leading zero.

    The registry serialises some values as ".2138" rather than "0.2138". That
    is the same number, but an agent given ".213805064558983" for a sanitation
    indicator reported 21.38 -- multiplying by 100 because 0.21% looked
    implausible and 21.38% did not. It did the same on a second case and,
    tellingly, not on a third where the rescaled figure would have looked odd,
    so the behaviour is inconsistent rather than systematic. Two of roughly
    five such values in a 500-case run were silently changed.

    Asking a model not to do this is a request it can ignore. Writing the
    number unambiguously is a rule that cannot be. Only the representation
    changes: value, precision and sign are preserved exactly, and anything that
    is not a bare decimal is returned untouched.

    Applied to the compact tools' value fields, which is what an agent reads.
    raw_csv stays byte-faithful to the registry, so query_data remains a
    passthrough and the fidelity sweep still compares like with like.
    """
    if not isinstance(value, str):
        return value
    match = _LEADING_DOT.match(value.strip())
    if not match:
        return value
    sign, digits = match.groups()
    return f"{sign}0.{digits}"


def _compact_unresolved(result: dict[str, Any], *, shape: str) -> dict[str, Any]:
    error = result.get("error") if isinstance(result.get("error"), dict) else {}
    status_code = error.get("status")
    # Carry the upstream status and retryability through the compact projection.
    # Dropping them is what made throttling indistinguishable from no-data.
    _, retryable, _ = _upstream_failure_kind(status_code)
    return {
        "status": result.get("status") or "unresolved",
        "shape": shape,
        "value": None,
        "httpStatus": status_code,
        "retryable": bool(result.get("retryable", retryable)),
        "message": error.get("message") or result.get("assistant_guidance") or "The official SDMX query did not resolve.",
        "source": _compact_source(result),
    }


def _compact_ambiguous(exc: "AmbiguousDimensionError", *, shape: str) -> dict[str, Any]:
    """Soft-fail payload for a fuzzy resolver miss with candidate suggestions.

    Returned instead of raising so the model (or user) can disambiguate by
    re-calling with an explicit ``filters={dimension: <code id>}``.
    """
    return {
        "status": f"ambiguous_{exc.role}",
        "shape": shape,
        "value": None,
        "dimension": exc.dimension_id,
        "input": exc.token,
        "candidates": exc.candidates,
        "assistant_guidance": (
            f"No exact match for {exc.role} input {exc.token!r}. The {len(exc.candidates)} "
            f"closest matches are listed under 'candidates'. Re-call this tool with "
            f"filters={{{exc.dimension_id!r}: '<candidate id>'}} to disambiguate."
        ),
    }


def _compact_single_observation(result: dict[str, Any]) -> dict[str, Any]:
    if result.get("status") != "resolved":
        return _compact_unresolved(result, shape="single_observation")

    shaped = result.get("shaped") if isinstance(result.get("shaped"), dict) else {}
    source = _compact_source(result)
    if shaped.get("status") != "resolved_single_value":
        return {
            "status": shaped.get("status") or "not_resolved_single_value",
            "shape": "single_observation",
            "value": None,
            "period": shaped.get("latestPeriod"),
            "message": shaped.get("message") or "The official query did not resolve to exactly one observation.",
            "source": source,
        }

    observation = shaped.get("observation") if isinstance(shaped.get("observation"), dict) else {}
    return {
        "status": "resolved",
        "shape": "single_observation",
        "value": _normalize_obs_value(shaped.get("value")),
        "period": shaped.get("latestPeriod"),
        "unit": _row_unit(observation),
        "source": source,
    }


def _compact_indicator_table(result: dict[str, Any], max_rows: int) -> dict[str, Any]:
    if result.get("status") != "resolved":
        return _compact_unresolved(result, shape="indicator_table")

    shaped = result.get("shaped") if isinstance(result.get("shaped"), dict) else {}

    if shaped.get("status") == "shape_degraded":
        # Observations exist but REF_AREA was absent from the SDMX response even after
        # injection; fall back to long-form rows rather than returning nothing.
        raw_rows = shaped.get("rows") or []
        time_col = _time_column(raw_rows)
        value_col = _value_column(raw_rows)
        rows = []
        for raw in raw_rows[:max_rows]:
            if not isinstance(raw, dict):
                continue
            rows.append({
                "refArea": None,
                "period": raw.get(time_col) if time_col else None,
                "value": raw.get(value_col) if value_col else None,
                "unit": _row_unit(raw),
                "rowCountAtLatestPeriod": 1,
            })
        return {
            "status": "resolved",
            "shape": "indicator_table",
            "rows": rows,
            "rowCount": len(rows),
            "note": shaped.get("reason"),
            "source": _compact_source(result),
        }

    if shaped.get("status") != "resolved":
        return {
            "status": shaped.get("status") or "not_resolved_table",
            "shape": "indicator_table",
            "message": shaped.get("reason") or "The official query did not resolve to a table.",
            "source": _compact_source(result),
            "rows": [],
        }

    # Columns to absorb into the standard output keys rather than pass through as extra dims.
    _ref_area_upper = {a.upper() for a in _dimension_column_aliases(DIM_REF_AREA)}
    _always_absorbed = _ref_area_upper | {
        "OBS_VALUE", "VALUE",
        "TIME_PERIOD", "TIME",
        "UNIT_MEASURE", "UNIT OF MEASURE", "UNIT",
        "OBS_STATUS", "OBSERVATION STATUS",
        "LOWER_BOUND", "UPPER_BOUND", "REF_PERIOD",
    }

    rows = []
    for item in (shaped.get("results") or []):
        if not isinstance(item, dict) or len(rows) >= max_rows:
            break
        item_obs = [r for r in (item.get("rows") or []) if isinstance(r, dict)]
        item_value = item.get("value")

        if item_value is not None or len(item_obs) <= 1:
            # Single scalar — emit the compact collapsed row.
            # Also pass through coded dimension columns (INDICATOR, SEX, AGE, …) so
            # that downstream enrichment produces the same schema as multi-series rows.
            first_row = item_obs[0] if item_obs else {}
            time_col = _time_column(item_obs)
            value_col = _value_column(item_obs)
            absorbed_single = _always_absorbed | {(time_col or "").upper(), (value_col or "").upper()}
            extra_dims = {k: v for k, v in first_row.items() if k.upper() not in absorbed_single}
            rows.append({
                "refArea": item.get("refArea"),
                "period": item.get("latestPeriod"),
                "value": _normalize_obs_value(item_value),
                "unit": _row_unit(first_row),
                "rowCountAtLatestPeriod": item.get("rowCountAtLatestPeriod"),
                **extra_dims,
            })
        else:
            # Multiple series for this refArea — expand tidy/long, one row per observation.
            time_col = _time_column(item_obs)
            value_col = _value_column(item_obs)
            absorbed = _always_absorbed | {(time_col or "").upper(), (value_col or "").upper()}
            for obs in item_obs:
                if len(rows) >= max_rows:
                    break
                extra_dims = {k: v for k, v in obs.items() if k.upper() not in absorbed}
                rows.append({
                    "refArea": item.get("refArea"),
                    "period": obs.get(time_col) if time_col else item.get("latestPeriod"),
                    "value": _normalize_obs_value(obs.get(value_col) if value_col else None),
                    "unit": _row_unit(obs),
                    **extra_dims,
                })
    return {
        "status": "resolved",
        "shape": "indicator_table",
        "rows": rows,
        "rowCount": len(rows),
        "source": _compact_source(result),
    }


def _compact_time_series(result: dict[str, Any], max_observations: int) -> dict[str, Any]:
    if result.get("status") != "resolved":
        return _compact_unresolved(result, shape="time_series")

    shaped = result.get("shaped") if isinstance(result.get("shaped"), dict) else {}
    if shaped.get("status") != "resolved":
        return {
            "status": shaped.get("status") or "not_resolved_series",
            "shape": "time_series",
            "message": "The official query did not resolve to a time series.",
            "source": _compact_source(result),
            "series": [],
        }

    time_column = shaped.get("timeColumn")
    value_column = shaped.get("valueColumn")
    raw_series = [row for row in (shaped.get("series") or []) if isinstance(row, dict)]
    provenance = result.get("provenance") if isinstance(result.get("provenance"), dict) else {}
    signature_columns = _unfiltered_dimension_columns(raw_series[0], provenance) if raw_series else set()
    signatures = {
        _series_signature(row, time_column=time_column, value_column=value_column, columns=signature_columns)
        for row in raw_series
    }
    if len(signatures) > 1:
        summary = shaped.get("summary") if isinstance(shaped.get("summary"), dict) else {}
        return {
            "status": "not_a_single_series",
            "shape": "time_series",
            "message": "The official query returned multiple distinct series. Narrow more dimensions before returning a time series.",
            "source": _compact_source(result),
            "distinctCounts": summary.get("distinctCounts") or {},
            "preview": raw_series[: min(max_observations, 10)],
        }
    series = []
    for row in raw_series[:max_observations]:
        series.append(
            {
                "period": row.get(time_column) if isinstance(time_column, str) else None,
                "value": _normalize_obs_value(
                    row.get(value_column) if isinstance(value_column, str) else None
                ),
                "unit": _row_unit(row),
            }
        )
    return {
        "status": "resolved",
        "shape": "time_series",
        "series": series,
        "observationCount": len(series),
        "source": _compact_source(result),
    }


def _merge_filters(filters: dict[str, Any] | None, extra_filters: dict[str, Any] | None) -> dict[str, Any] | None:
    merged: dict[str, Any] = {}
    if filters:
        merged.update({str(key).upper(): value for key, value in filters.items()})
    if extra_filters:
        merged.update({str(key).upper(): value for key, value in extra_filters.items()})
    return merged or None


async def _compact_query_args(
    *,
    flowRef: str,
    filters: dict[str, Any] | None,
    subject: str | None,
    location: str | list[str] | None,
    time: str | None,
    extraFilters: dict[str, Any] | None,
) -> tuple[dict[str, Any], str | None, str | None, int | None, bool]:
    merged_filters = _merge_filters(filters, extraFilters)
    location_value = "+".join(location) if isinstance(location, list) else location
    has_text_inputs = bool(str(subject or "").strip() or str(location_value or "").strip())
    if not has_text_inputs:
        start_period, end_period, time_mode = _parse_time_range(time or "latest")
        return (
            merged_filters or {},
            start_period,
            end_period,
            1 if time_mode == "latest" else None,
            time_mode == "all",
        )

    provided_inputs = {
        "subject": str(subject or "").strip(),
        "location": str(location_value or "").strip(),
        "time": str(time or "latest").strip(),
    }
    resolved = await _resolve_query_dimension_inputs(
        flowRef,
        provided_inputs,
        pinned_dimensions=set(merged_filters or {}),
    )
    resolved_filters, time_resolution, _, _ = _query_args_from_resolved_inputs(resolved)
    query_filters = dict(resolved_filters)
    if merged_filters:
        query_filters.update(merged_filters)
    return (
        query_filters,
        time_resolution.get("startPeriod"),
        time_resolution.get("endPeriod"),
        1 if time_resolution.get("useLatestObservation") else None,
        bool(time_resolution.get("useAllObservations")),
    )


async def dataflows_resource() -> dict[str, Any]:
    return {"dataflows": await _dataflow_summaries()}


@mcp.resource(
    "sdmx://discover/subject",
    name="discover_by_subject",
    title="Discover by Subject",
    description="Guided entry point for topic-first discovery.",
    mime_type="text/markdown",
)
def discover_by_subject_resource() -> str:
    return _discovery_resource_markdown("subject")


@mcp.resource(
    "sdmx://discover/location",
    name="discover_by_location",
    title="Discover by Location",
    description="Guided entry point for geography-first discovery.",
    mime_type="text/markdown",
)
def discover_by_location_resource() -> str:
    return _discovery_resource_markdown("location")


@mcp.resource(
    "sdmx://discover/time",
    name="discover_by_time",
    title="Discover by Time",
    description="Guided entry point for time-first discovery.",
    mime_type="text/markdown",
)
def discover_by_time_resource() -> str:
    return _discovery_resource_markdown("time")


async def dimensions_for_dataflow_resource(dataflow_id: str) -> dict[str, Any]:
    return {
        "dataflow_id": dataflow_id,
        "dimensions": await _list_dimensions_for_flow(dataflow_id),
    }


async def codelist_resource(id: str) -> dict[str, Any]:
    return await _get_codelist_detail(id)


async def hierarchical_codelist_resource(id: str) -> dict[str, Any]:
    return await _get_hierarchical_codelist_detail(id)


def query_dimension_policy_resource() -> dict[str, Any]:
    return _query_dimension_policy_payload()


async def observations_resource(
    dataflow_id: str,
    indicator: str,
    geography: str,
    time_range: str,
) -> dict[str, Any]:
    resolved = await _resolve_query_dimension_inputs(
        dataflow_id,
        {
            "indicator": indicator,
            "geography": geography,
            "time_range": time_range,
        },
    )
    time_resolution = next(
        value for key, value in resolved.items() if key != "_resolution_order" and value.get("role") == "time"
    )
    coded_resolutions = [
        value for key, value in resolved.items() if key != "_resolution_order" and value.get("role") != "time"
    ]
    filters = {}
    for item in coded_resolutions:
        values = item.get("values")
        filters[item["dimension_id"]] = values if values is not None else item.get("value")
    result = await _execute_query_data(
        flowRef=dataflow_id,
        filters=filters,
        startPeriod=time_resolution["startPeriod"],
        endPeriod=time_resolution["endPeriod"],
        lastNObservations=1 if time_resolution.get("useLatestObservation") else None,
        format="csv",
        labels="name",
        allowUnboundedTime=bool(time_resolution.get("useAllObservations")),
    )
    if result.get("status") != "resolved":
        return {
            "dataflow_id": dataflow_id,
            "query": {
                "indicator": indicator,
                "geography": geography,
                "time_range": time_range,
            },
            "resolution": resolved,
            "status": result.get("status"),
            "error": result.get("error"),
        }

    rows = _csv_rows(result.get("raw_csv") or "")
    subject_resolution = next((item for item in coded_resolutions if item.get("role") == "subject"), None)
    geography_resolution = next((item for item in coded_resolutions if item.get("role") == "geography"), None)
    observations = _observation_rows_to_resource(
        rows,
        indicator_dimension=str(subject_resolution.get("dimension_id") if subject_resolution else ""),
        location_dimension=str(geography_resolution.get("dimension_id") if geography_resolution else ""),
        time_dimension=time_resolution["dimension_id"],
    )
    return {
        "dataflow_id": dataflow_id,
        "query": {
            "indicator": indicator,
            "geography": geography,
            "time_range": time_range,
        },
        "resolution": resolved,
        "observations": observations,
        "provenance": result.get("provenance"),
    }


def reload_config() -> dict[str, str]:
    """Clear cached policy configs so they are reloaded from disk on next use."""
    _query_dimension_policy_config.cache_clear()
    _discovery_policy_config.cache_clear()
    logger.info("Policy config caches cleared")
    return {"status": "ok", "message": "Policy caches cleared. Configs will be reloaded on next use."}


@mcp.tool()
async def list_agencies(limit: int = 50) -> list[dict[str, Any]]:
    """
    List agencies from the configured SDMX service with optional descriptions.
    """
    payload = await _cached_dataflows()
    scoped_flows = _extract_scoped_dataflows(payload)
    scoped_agency_ids = {
        str(df.get("agencyID") or df.get("agencyId"))
        for df in scoped_flows
        if isinstance(df.get("agencyID") or df.get("agencyId"), str)
    }
    agencies = _extract_agencies(payload)
    if scoped_agency_ids:
        agencies = [
            agency
            for agency in agencies
            if isinstance(agency.get("id") or agency.get("ID"), str)
            and str(agency.get("id") or agency.get("ID")) in scoped_agency_ids
        ]
    if not agencies:
        # Fall back to agencies inferred from scoped dataflows.
        for df in scoped_flows:
            agency = df.get("agencyID") or df.get("agencyId")
            if isinstance(agency, str):
                agencies.append({"id": agency})
    seen: set[str] = set()
    results: list[dict[str, Any]] = []
    for agency in agencies:
        agency_id = agency.get("id") or agency.get("ID")
        if not isinstance(agency_id, str) or agency_id in seen:
            continue
        seen.add(agency_id)
        results.append(
            {
                "id": agency_id,
                "name": _coerce_text(agency.get("name")) or _coerce_text(agency.get("names")),
                "description": _coerce_text(agency.get("description")) or _coerce_text(agency.get("descriptions")),
            }
        )
        if len(results) >= limit:
            break
    return results


def _label_column_for(fieldnames: list[str], code_column: str) -> str | None:
    """The label column paired with a code column in a `labels=both` CSV.

    SDMX-CSV with labels=both emits the code column immediately followed by its
    human label under the concept's own name -- "UNIT_MEASURE" then "Unit of
    measure", "INDICATOR" then "Indicator". The label header therefore differs
    per registry and per concept, so it is found by position rather than by
    guessing names. The codes themselves are not readable: D_PER_1000_B says
    far less to an agent than "Deaths per 1,000 live births".
    """
    try:
        index = fieldnames.index(code_column)
    except ValueError:
        return None
    if index + 1 >= len(fieldnames):
        return None
    candidate = fieldnames[index + 1]
    # A label column is never itself a known code column.
    if candidate.isupper() and "_" in candidate:
        return None
    return candidate


def _combined_code_column(fieldnames: list[str], code_column: str) -> str | None:
    """Find a combined SDMX-CSV `labels=both` column such as `UNIT_MEASURE: Unit of measure`."""
    prefix = f"{code_column}:"
    for name in fieldnames:
        if name.startswith(prefix):
            return name
    return None


def _read_code_and_label(
    row: dict[str, Any],
    code_column: str,
    label_column: str | None,
    combined_column: str | None,
) -> tuple[str, str]:
    """Read `(code, label)` from either paired columns or a combined `CODE: Label` column."""
    if combined_column:
        raw = str(row.get(combined_column) or "").strip()
        if not raw:
            return "", ""
        if ":" in raw:
            code, label = raw.split(":", 1)
            return code.strip(), label.strip()
        return raw, ""
    code = str(row.get(code_column) or "").strip()
    label = str(row.get(label_column) or "").strip() if label_column else ""
    return code, label


def _parse_unit_rows(text: str) -> dict[str, dict[str, str]]:
    """Read {indicator: {unit, unitCode, unitMultiplier}} out of a CSV probe.

    The first row seen for an indicator wins: the unit does not vary by area,
    so one row is enough and the rest of the probe need not be held.
    Supports both paired code/label columns (Fusion `?format=csv&labels=both`,
    SDMX-CSV 2.0 `labels=name`) and combined `CODE: Label` columns (standard
    SDMX-CSV `Accept: application/vnd.sdmx.data+csv;labels=both`).
    """
    reader = csv.DictReader(text.splitlines())
    fieldnames = list(reader.fieldnames or [])
    if not fieldnames:
        return {}
    indicator_combined_col = _combined_code_column(fieldnames, DIM_INDICATOR)
    unit_combined_col = _combined_code_column(fieldnames, "UNIT_MEASURE")
    multiplier_combined_col = _combined_code_column(fieldnames, "UNIT_MULTIPLIER")
    unit_label_col = None if unit_combined_col else _label_column_for(fieldnames, "UNIT_MEASURE")
    multiplier_label_col = None if multiplier_combined_col else _label_column_for(fieldnames, "UNIT_MULTIPLIER")

    out: dict[str, dict[str, str]] = {}
    for row in reader:
        indicator, _ = _read_code_and_label(row, DIM_INDICATOR, None, indicator_combined_col)
        if not indicator or indicator in out:
            continue
        unit_code, unit_label = _read_code_and_label(
            row, "UNIT_MEASURE", unit_label_col, unit_combined_col
        )
        if not unit_code and not unit_label:
            continue
        entry = {"unit": unit_label or unit_code}
        if unit_code and unit_label:
            entry["unitCode"] = unit_code
        multiplier_code, multiplier_label = _read_code_and_label(
            row, "UNIT_MULTIPLIER", multiplier_label_col, multiplier_combined_col
        )
        # 10^0 is no scaling at all, so reporting it would invite an agent to
        # apply a multiplier that does not exist. A population written 56.084
        # with multiplier "Thousands" is the case worth carrying.
        if multiplier_code not in ("", "0") and (multiplier_label or multiplier_code):
            entry["unitMultiplier"] = multiplier_label or multiplier_code
        out[indicator] = entry
    return out


async def _probe_indicator_units(flow_ref: str, indicators: list[str]) -> dict[str, dict[str, str]]:
    """One bulk data probe for several indicators' units."""
    if not indicators:
        return {}
    try:
        path = await _data_path_for_query(flow_ref)
    except (httpx.HTTPError, ValueError, KeyError) as exc:
        logger.debug("Unit probe could not resolve flow path for %s: %s", flow_ref, exc)
        return {}

    try:
        structure = await _get_flow_structure(flow_ref)
    except (httpx.HTTPError, ValueError, KeyError) as exc:
        logger.debug("Unit probe could not read structure for %s: %s", flow_ref, exc)
        return {}
    dimension_ids = [
        str(dim.get("id") or "")
        for dim in _dimension_metadata(structure)
        if str(dim.get("id") or "") and str(dim.get("role") or "") != ROLE_TIME
    ]
    if DIM_INDICATOR not in dimension_ids:
        return {}

    # Place the indicator codes at the indicator dimension's own position and
    # leave the rest wild, so this works for any DSD rather than assuming
    # REF_AREA.INDICATOR.SEX.
    segments: list[str] = []
    for dim in dimension_ids:
        if dim == DIM_INDICATOR:
            segments.append("+".join(indicators))
        elif dim == DIM_REF_AREA and UNIT_PROBE_AREAS:
            segments.append("+".join(UNIT_PROBE_AREAS))
        else:
            segments.append("")
    key = ".".join(segments)

    url = f"{_sdmx_base()}/data/{path}/{key}?lastNObservations=1"
    try:
        status, text, _, _ = await _fetch_data_csv(url, "both")
    except httpx.HTTPError as exc:
        logger.debug("Unit probe failed for %s: %s", flow_ref, exc)
        return {}
    if status >= 400 or not text.strip():
        return {}
    return _parse_unit_rows(text)


async def _indicator_units(flow_ref: str, indicators: list[str]) -> dict[str, dict[str, str]]:
    """Units for the given indicators, cached, with a narrow then wide probe.

    Correctness must not depend on the probe-area list: an indicator that has
    no data in those areas is probed again without the restriction, so a
    deployment can tune the areas for speed without risking a wrong or missing
    unit.
    """
    wanted = [code for code in dict.fromkeys(indicators) if code]
    if not wanted:
        return {}

    resolved: dict[str, dict[str, str]] = {}
    missing: list[str] = []
    for code in wanted:
        cache_key = (flow_ref, code)
        if cache_key in _indicator_unit_cache:
            cached = _indicator_unit_cache[cache_key]
            if cached:
                resolved[code] = cached
        else:
            missing.append(code)
    if not missing:
        return resolved

    found = await _probe_indicator_units(flow_ref, missing)
    if UNIT_PROBE_AREAS:
        still_missing = [code for code in missing if code not in found]
        if still_missing:
            saved_areas = UNIT_PROBE_AREAS
            try:
                globals()["UNIT_PROBE_AREAS"] = ()
                found.update(await _probe_indicator_units(flow_ref, still_missing))
            finally:
                globals()["UNIT_PROBE_AREAS"] = saved_areas

    for code in missing:
        entry = found.get(code) or {}
        # Cache the miss as well, so an indicator with no observations is not
        # re-probed on every discovery call.
        _indicator_unit_cache[(flow_ref, code)] = entry
        if entry:
            resolved[code] = entry
    return resolved


async def _find_indicator_candidates_impl(
    *,
    query: str,
    flowRef: str | None = None,
    limit: int = 10,
    flowQuery: str | None = None,
    flowLimit: int = 200,
    includeUnits: bool = True,
) -> list[dict[str, Any]]:
    q = (query or "").strip()
    if not q:
        return []

    if flowRef:
        payload = await _get_flow_structure(flowRef)
        codes = _indicator_codes_from_payload(payload)
        if not codes:
            raise ValueError(f"No '{DIM_INDICATOR}' dimension or codelist found for flow '{flowRef}'.")
        ranked_for_flow = _ranked_code_matches(codes, q, limit=limit)
        await _annotate_units(flowRef, ranked_for_flow, include_units=includeUnits)
        return ranked_for_flow

    payload = await _cached_dataflows()
    flows = _extract_scoped_dataflows(payload)
    if flowQuery:
        flow_q = flowQuery.strip().lower()
        scored_flows: list[tuple[int, dict[str, Any]]] = []
        for df in flows:
            df_id = str(df.get("id") or df.get("ID") or "")
            name = _coerce_text(df.get("name")) or _coerce_text(df.get("names"))
            desc = _coerce_text(df.get("description")) or _coerce_text(df.get("descriptions"))
            score = _match_score(f"{df_id} {name} {desc}".lower(), flow_q)
            if score > 0:
                scored_flows.append((score, df))
        scored_flows.sort(key=lambda item: item[0], reverse=True)
        flows = [item[1] for item in scored_flows]

    if flowLimit > 0:
        flows = flows[:flowLimit]

    # Build flow metadata list, skipping entries without an id.
    flow_metas: list[tuple[str, str, str, str, str, str]] = []
    for df in flows:
        df_id = str(df.get("id") or df.get("ID") or "").strip()
        if not df_id:
            continue
        agency = str(df.get("agencyID") or df.get("agencyId") or "all")
        version = str(df.get("version") or "latest")
        flow_ref = _flow_ref_for(df_id, version, agency)
        flow_name = _coerce_text(df.get("name")) or _coerce_text(df.get("names"))
        flow_desc = _coerce_text(df.get("description")) or _coerce_text(df.get("descriptions"))
        flow_metas.append((df_id, agency, version, flow_ref, flow_name, flow_desc))

    async def _fetch_safe(
        flow_ref: str,
    ) -> tuple[dict[str, Any] | None, httpx.HTTPError | None]:
        async with _STRUCTURE_FETCH_SEMAPHORE:
            try:
                return await _get_flow_structure(flow_ref), None
            except httpx.HTTPError as exc:
                # Remembered rather than discarded: skipping one unreadable flow
                # among many is right, but when every flow fails the transport
                # the empty candidate list that follows is a statement about the
                # registry, not about the data. A model reads it as "no such
                # indicator exists" and abstains -- which is what a registry
                # outage did to a whole eval run.
                logger.debug("Transport failure for flow %s: %s", flow_ref, exc)
                return None, exc
            except (ValueError, KeyError) as exc:
                logger.debug("Skipping flow %s: %s", flow_ref, exc)
                return None, None

    fetched = await asyncio.gather(*[_fetch_safe(meta[3]) for meta in flow_metas])
    structures = [structure for structure, _ in fetched]
    if flow_metas and not any(s is not None for s in structures):
        transport_failure = next((exc for _, exc in fetched if exc is not None), None)
        if transport_failure is not None:
            raise transport_failure

    merged: dict[str, dict[str, Any]] = {}
    for (df_id, agency, version, flow_ref, flow_name, flow_desc), structure in zip(flow_metas, structures):
        if structure is None:
            continue

        codes = _indicator_codes_from_payload(structure)
        if not codes:
            continue
        for item in _scored_code_matches(codes, q):
            code_id = str(item.get("id") or "").strip()
            if not code_id:
                continue
            bucket = merged.setdefault(
                code_id,
                {
                    "id": code_id,
                    "name": item.get("name") or "",
                    "description": item.get("description") or "",
                    "_score": int(item.get("_score") or 0),
                    "dataflows": [],
                },
            )

            item_score = int(item.get("_score") or 0)
            if item_score > int(bucket.get("_score") or 0):
                bucket["_score"] = item_score
                bucket["name"] = item.get("name") or bucket.get("name") or ""
                bucket["description"] = item.get("description") or bucket.get("description") or ""

            flow_candidates: list[dict[str, Any]] = bucket["dataflows"]
            if any(existing.get("flowRef") == flow_ref for existing in flow_candidates):
                continue
            flow_candidates.append(
                {
                    "flowRef": flow_ref,
                    "agencyID": agency,
                    "flowID": df_id,
                    "flowName": flow_name,
                    "flowDescription": flow_desc,
                    "isCrossSectional": _is_cross_sectional_flow(df_id, flow_name, flow_desc),
                }
            )

    ranked = sorted(
        merged.values(),
        key=lambda item: (int(item.get("_score") or 0), len(item.get("dataflows") or [])),
        reverse=True,
    )[:limit]

    for item in ranked:
        candidates = item.get("dataflows") or []
        indicator_text = f"{item.get('id') or ''} {item.get('name') or ''} {item.get('description') or ''}"
        candidates.sort(key=lambda candidate: _flow_topic_score(candidate, q, indicator_text), reverse=True)
        recommended = _pick_recommended_flow(candidates, q, indicator_text)
        item["recommendedFlowRef"] = recommended.get("flowRef") if isinstance(recommended, dict) else None
        item.pop("_score", None)

        # These flows share one INDICATOR codelist, so membership is not
        # evidence that a flow holds data for this code -- every indicator
        # matches every flow, and the untrimmed list came back byte-identical
        # for all candidates. Measured on one query it was 95% of a 57KB
        # payload (~16k tokens), repeated ten times, carrying no information
        # that distinguishes one candidate from another.
        #
        # Keep the best-scoring few and say how many were dropped. A caller
        # that genuinely needs the full set can call search_dataflows.
        total_flows = len(candidates)
        if INDICATOR_FLOW_LIMIT and total_flows > INDICATOR_FLOW_LIMIT:
            item["dataflows"] = candidates[:INDICATOR_FLOW_LIMIT]
            item["dataflowsTotal"] = total_flows
            item["dataflowsNote"] = (
                f"Showing the {INDICATOR_FLOW_LIMIT} best-matching of {total_flows} flows whose "
                "codelist includes this indicator. Codelist membership does not mean the flow "
                "holds data for it; prefer recommendedFlowRef."
            )

    if includeUnits and DISCOVERY_UNITS:
        # Group by the flow each candidate would actually be read from, so each
        # flow is probed once rather than once per candidate.
        by_flow: dict[str, list[dict[str, Any]]] = {}
        for item in ranked:
            recommended = item.get("recommendedFlowRef")
            if isinstance(recommended, str) and recommended:
                by_flow.setdefault(recommended, []).append(item)
        await asyncio.gather(*[
            _annotate_units(flow, items, include_units=True)
            for flow, items in by_flow.items()
        ])

    return ranked


async def _annotate_units(
    flow_ref: str, items: list[dict[str, Any]], *, include_units: bool
) -> None:
    """Attach unit of measure to discovery candidates, in place.

    The unit is the strongest signal for separating sibling indicators that a
    label alone leaves close -- a mortality rate from a death count, a
    percentage from a number affected. Discovery previously returned id, name
    and description only, so the agent had to pick an indicator, query it, and
    only then learn from the observation that it had chosen a count.

    A failure here must never fail discovery: the candidates are still useful
    without a unit, so the annotation is best-effort and silent.
    """
    if not DISCOVERY_UNITS or not include_units or not items or not flow_ref:
        return
    targets = items[:UNIT_ANNOTATE_LIMIT]
    codes = [str(item.get("id") or "") for item in targets]
    try:
        units = await _indicator_units(flow_ref, codes)
    except Exception as exc:  # noqa: BLE001 -- an annotation is not worth failing over
        logger.debug("Unit annotation skipped for %s: %s", flow_ref, exc)
        return
    for item in targets:
        entry = units.get(str(item.get("id") or ""))
        if entry:
            item.update(entry)


async def _plan_topic_query_impl(
    question: str,
    flowQuery: str | None = None,
    indicatorLimit: int = 10,
    flowLimit: int = 200,
) -> dict[str, Any]:
    """Internal implementation for topic planning."""
    q = (question or "").strip()
    if not q:
        raise ValueError("question must not be empty.")

    policy = _sorted_query_dimension_policies()
    prioritized_dimensions = [
        {
            "name": item.name,
            "role": item.role,
            "requiredForRetrieval": item.required_for_retrieval,
            "priority": item.priority,
            "preferredSources": [asdict(source) for source in item.preferred_sources],
            "allowHierarchyResolution": item.allow_hierarchy_resolution,
            "allowMemberExpansion": item.allow_member_expansion,
        }
        for item in policy
    ]

    first_required = next((item for item in policy if item.required_for_retrieval), None)
    indicator_candidates: list[dict[str, Any]] = []
    if first_required and first_required.role == ROLE_SUBJECT:
        indicator_candidates = await _find_indicator_candidates_impl(
            query=q,
            flowQuery=flowQuery,
            limit=indicatorLimit,
            flowLimit=flowLimit,
        )

    flow_summaries = await _dataflow_summaries()
    flow_summary_by_ref = {
        str(item.get("flowRef") or "").strip(): item
        for item in flow_summaries
        if isinstance(item, dict) and str(item.get("flowRef") or "").strip()
    }

    recommended_flow_refs: list[str] = []
    recommended_flows: list[dict[str, Any]] = []
    for item in indicator_candidates:
        flow_ref = str(item.get("recommendedFlowRef") or "").strip()
        if flow_ref and flow_ref not in recommended_flow_refs:
            recommended_flow_refs.append(flow_ref)
            summary = flow_summary_by_ref.get(flow_ref)
            if summary:
                recommended_flows.append(summary)

        dataflows = item.get("dataflows") or []
        enriched_dataflows: list[dict[str, Any]] = []
        for dataflow in dataflows:
            if not isinstance(dataflow, dict):
                continue
            candidate_flow_ref = str(dataflow.get("flowRef") or "").strip()
            summary = flow_summary_by_ref.get(candidate_flow_ref)
            enriched = dict(dataflow)
            if summary:
                enriched["flowSummary"] = summary
            enriched_dataflows.append(enriched)
        item["dataflows"] = enriched_dataflows
        if flow_ref and flow_ref in flow_summary_by_ref:
            item["recommendedFlow"] = flow_summary_by_ref[flow_ref]

    return {
        "question": q,
        "policyDrivenDiscovery": True,
        "prioritizedDimensions": prioritized_dimensions,
        "firstRequiredDimension": (
            {
                "name": first_required.name,
                "role": first_required.role,
                "priority": first_required.priority,
            }
            if first_required
            else None
        ),
        "indicatorCandidates": indicator_candidates,
        "recommendedFlowRefs": recommended_flow_refs,
        "recommendedFlows": recommended_flows,
        "recommendedSequence": [
            "Use the recommended indicator candidate and its recommendedFlow first; do not call search_dataflows unless the returned flow metadata is insufficient.",
            "If needed, choose among the candidate's enriched dataflows using the attached flowSummary metadata.",
            "Only then constrain geography and time with list_codes/search_reference_candidates/expand_ref_area_group.",
            "Call validate_query_scope before query_data or resolve_and_query_data.",
        ],
        "assistant_guidance": (
            "For topical questions, resolve the subject dimension first and prefer the attached recommendedFlow metadata. "
            "Do not call search_dataflows unless the user is explicitly asking for a dataset or flow, or the returned flow summaries are insufficient."
        ),
    }


def _time_input_from_question(question: str) -> str:
    q = (question or "").strip().lower()
    if not q:
        return "latest"
    if any(token in q for token in ["trend", "over time", "time series", "series", "by year", "historical"]):
        return "all"
    if any(token in q for token in ["latest", "most recent", "current", "today"]):
        return "latest"
    return "latest"


def _guided_result_shape(question: str, requested_shape: str) -> str:
    normalized_requested = (requested_shape or "").strip().lower() or "topline_summary"
    q = (question or "").strip().lower()
    if normalized_requested != "topline_summary":
        return requested_shape
    if any(token in q for token in ["table", "by country", "country table", "dashboard", "widget"]):
        return "latest_by_ref_area"
    if any(token in q for token in ["trend", "over time", "time series", "series", "chart", "graph"]):
        return "compact_series"
    return requested_shape


def _fallback_time_resolution(question: str) -> dict[str, Any]:
    time_input = _time_input_from_question(question)
    use_all = time_input == "all"
    return {
        "name": ROLE_TIME,
        "role": ROLE_TIME,
        "dimension_id": "",
        "value": time_input,
        "startPeriod": None,
        "endPeriod": None,
        "timeMode": "all" if use_all else "latest",
        "useLatestObservation": not use_all,
        "useAllObservations": use_all,
        "source": {"type": "fallback", "id": "no_time_dimension"},
        "flowRef": "",
    }


def _dimension_for_policy(payload: dict[str, Any], policy: QueryDimensionPolicyEntry) -> dict[str, Any] | None:
    for source in policy.preferred_sources:
        dim = (
            _find_dimension_from_source(payload, source)
            if source.type != "hierarchical_codelist"
            else _dimension_for_hierarchical_source(payload, policy, source)
        )
        if dim:
            return dim
    return None


def _query_args_from_resolved_inputs(resolved: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any] | None, dict[str, Any] | None]:
    time_resolution = next(
        value for key, value in resolved.items() if key != "_resolution_order" and value.get("role") == "time"
    )
    coded_resolutions = [
        value for key, value in resolved.items() if key != "_resolution_order" and value.get("role") != "time"
    ]
    filters: dict[str, Any] = {}
    subject_resolution: dict[str, Any] | None = None
    geography_resolution: dict[str, Any] | None = None
    for item in coded_resolutions:
        values = item.get("values")
        filters[item["dimension_id"]] = values if values is not None else item.get("value")
        if item.get("role") == "subject":
            subject_resolution = item
        if item.get("role") == "geography":
            geography_resolution = item
    return filters, time_resolution, subject_resolution, geography_resolution


def _ordered_flow_candidates_for_indicator(indicator_candidate: dict[str, Any]) -> list[dict[str, Any]]:
    ordered: list[dict[str, Any]] = []
    seen: set[str] = set()

    recommended_flow_ref = str(indicator_candidate.get("recommendedFlowRef") or "").strip()
    recommended_flow = indicator_candidate.get("recommendedFlow")
    if recommended_flow_ref:
        ordered.append(
            {
                "flowRef": recommended_flow_ref,
                "flowSummary": recommended_flow if isinstance(recommended_flow, dict) else None,
            }
        )
        seen.add(recommended_flow_ref)

    for item in indicator_candidate.get("dataflows") or []:
        if not isinstance(item, dict):
            continue
        flow_ref = str(item.get("flowRef") or "").strip()
        if not flow_ref or flow_ref in seen:
            continue
        ordered.append({"flowRef": flow_ref, "flowSummary": item.get("flowSummary")})
        seen.add(flow_ref)

    return ordered


async def _guided_discover_impl(
    *,
    question: str,
    discoveryMode: str,
    flowQuery: str | None = None,
    indicatorLimit: int = 10,
    flowLimit: int = 200,
    labels: str | None = "name",
    resultShape: str = "topline_summary",
) -> dict[str, Any]:
    normalized_mode = _normalized_discovery_role(discoveryMode)
    effective_result_shape = _guided_result_shape(question, resultShape)
    plan = await _plan_topic_query_impl(
        question=question,
        flowQuery=flowQuery,
        indicatorLimit=indicatorLimit,
        flowLimit=flowLimit,
    )
    indicator_candidates = plan.get("indicatorCandidates") or []
    if not indicator_candidates:
        return {
            "status": "unresolved",
            "discoveryMode": _discovery_slug_for_role(normalized_mode),
            "question": question,
            "plan": plan,
            "recommendedNextAction": "Refine the question or policy sources, then retry guided_discover. Do not switch to generic discovery tools yet.",
            "assistant_guidance": "No indicator candidates were found. Refine the subject wording or adjust the policy sources.",
        }

    selected_indicator = next(
        (item for item in indicator_candidates if isinstance(item, dict) and item.get("recommendedFlowRef")),
        indicator_candidates[0],
    )
    candidate_flows = _ordered_flow_candidates_for_indicator(selected_indicator)
    if not candidate_flows:
        return {
            "status": "unresolved",
            "discoveryMode": _discovery_slug_for_role(normalized_mode),
            "question": question,
            "plan": plan,
            "selectedIndicator": selected_indicator,
            "recommendedNextAction": "Refine the question or flowQuery, then retry guided_discover. Avoid generic flow search unless the user is explicitly asking for a dataset.",
            "assistant_guidance": "An indicator candidate was found, but no recommended flow could be selected.",
        }
    attempt_history: list[dict[str, Any]] = []
    time_input = _time_input_from_question(question)
    geography_policy = _policy_for_role("geography")

    for candidate in candidate_flows:
        flow_ref = str(candidate.get("flowRef") or "").strip()
        if not flow_ref:
            continue
        payload = await _get_flow_structure(flow_ref)
        geography_dimension = _dimension_for_policy(payload, geography_policy) if geography_policy else None
        geography_candidates = await _search_reference_candidates(
            flowRef=flow_ref,
            query=question,
            dimension=str(geography_dimension.get("id") or "") if geography_dimension else None,
            limit=10,
        )
        selected_geography = next(
            (item for item in geography_candidates if isinstance(item, dict) and item.get("kind") == "code"),
            None,
        )
        if not selected_geography:
            selected_geography = next((item for item in geography_candidates if isinstance(item, dict)), None)

        provided_inputs = {
            "subject": str(selected_indicator.get("id") or ""),
            "time": time_input,
        }
        if selected_geography and selected_geography.get("id"):
            provided_inputs["location"] = str(selected_geography.get("id"))

        time_resolution_error: str | None = None
        try:
            resolved = await _resolve_query_dimension_inputs(flow_ref, provided_inputs)
        except Exception as exc:
            payload_dimensions = {str(item.get("id") or "").upper() for item in _dimension_metadata(payload)}
            if DIM_TIME_PERIOD not in payload_dimensions:
                resolved = {
                    ROLE_SUBJECT: {
                        "name": ROLE_SUBJECT,
                        "role": ROLE_SUBJECT,
                        "dimension_id": "",
                        "values": [str(selected_indicator.get("id") or "")],
                        "flowRef": flow_ref,
                    },
                    "_resolution_order": [ROLE_SUBJECT],
                }
                if selected_geography and selected_geography.get("id"):
                    resolved["location"] = {
                        "name": "location",
                        "role": ROLE_GEOGRAPHY,
                        "dimension_id": str(geography_dimension.get("id") or "") if geography_dimension else "",
                        "values": [str(selected_geography.get("id"))],
                        "flowRef": flow_ref,
                    }
                    resolved["_resolution_order"].append("location")
                time_resolution_error = str(exc)
            else:
                attempt_history.append(
                    {
                        "flowRef": flow_ref,
                        "flowSummary": candidate.get("flowSummary"),
                        "status": "resolution_error",
                        "error": str(exc),
                    }
                )
                continue

        if any(value.get("role") == "time" for key, value in resolved.items() if key != "_resolution_order"):
            filters, time_resolution, subject_resolution, geography_resolution = _query_args_from_resolved_inputs(resolved)
        else:
            coded_resolutions = [value for key, value in resolved.items() if key != "_resolution_order"]
            filters = {}
            subject_resolution = None
            geography_resolution = None
            for item in coded_resolutions:
                values = item.get("values")
                dimension_id = str(item.get("dimension_id") or "")
                if dimension_id:
                    filters[dimension_id] = values if values is not None else item.get("value")
                if item.get("role") == "subject":
                    subject_resolution = item
                if item.get("role") == "geography":
                    geography_resolution = item
            time_resolution = _fallback_time_resolution(question)
            time_resolution["flowRef"] = flow_ref

        result = await _execute_query_data(
            flowRef=flow_ref,
            filters=filters,
            startPeriod=time_resolution["startPeriod"],
            endPeriod=time_resolution["endPeriod"],
            lastNObservations=1 if time_resolution.get("useLatestObservation") else None,
            format="csv",
            labels=labels,
            resultShape=effective_result_shape,
            allowUnboundedTime=bool(time_resolution.get("useAllObservations")),
        )

        attempt_history.append(
            {
                "flowRef": flow_ref,
                "flowSummary": candidate.get("flowSummary"),
                "status": result.get("status"),
                "selectedGeography": selected_geography,
                "timeResolutionFallback": (
                    {"used": True, "reason": time_resolution_error, "applied": time_resolution}
                    if time_resolution_error
                    else {"used": False}
                ),
                "error": result.get("error"),
            }
        )

        if result.get("status") == "resolved":
            return {
                "status": result.get("status"),
                "discoveryMode": _discovery_slug_for_role(normalized_mode),
                "question": question,
                "plan": plan,
                "selectedIndicator": selected_indicator,
                "selectedFlowRef": flow_ref,
                "selectedFlow": candidate.get("flowSummary") or selected_indicator.get("recommendedFlow"),
                "selectedGeography": selected_geography,
                "geographyCandidates": geography_candidates,
                "timeInput": time_input,
                "timeResolutionFallback": (
                    {
                        "used": True,
                        "reason": time_resolution_error,
                        "applied": time_resolution,
                    }
                    if time_resolution_error
                    else {"used": False}
                ),
                "resolution": resolved,
                "resolvedSubject": subject_resolution,
                "resolvedGeography": geography_resolution,
                "resolvedTime": time_resolution,
                "attemptHistory": attempt_history,
                "result": result,
                "recommendedNextAction": (
                    "Answer directly from result. Avoid search_dataflows, expand_ref_area_group, list_codes, or resolve_and_query_data unless the result is unresolved or missing a required slice."
                ),
                "assistant_guidance": (
                    "This guided discovery path uses the chosen discovery mode as the user-facing entry point, "
                    "but final query construction still follows the configured policy priority. "
                    "If the result is resolved, answer from it directly instead of issuing more discovery calls."
                ),
            }

    return {
        "status": "unresolved_from_official_flows",
        "discoveryMode": _discovery_slug_for_role(normalized_mode),
        "question": question,
        "plan": plan,
        "selectedIndicator": selected_indicator,
        "attemptHistory": attempt_history,
        "recommendedNextAction": "Report that the indicator was found but no candidate flow resolved from the official flows. Do not guess a flow; refine flowQuery or inspect attemptHistory.",
        "assistant_guidance": "The indicator candidate was found, but none of its candidate flows resolved from the official flows. Do not guess a flow.",
    }


@mcp.tool()
async def plan_topic_query(
    question: str,
    flowQuery: str | None = None,
    indicatorLimit: int = 10,
    flowLimit: int = 200,
    refArea: str | None = None,
) -> dict[str, Any]:
    """
    Plan a topical user question into an indicator-first SDMX workflow.

    Use this as the first tool for questions about a phenomenon or metric such as
    stunting, wasting, mortality, literacy, vaccination, or similar subject-matter topics.
    This tool reads the configured query-dimension policy, highlights the highest-priority
    required dimension, and returns ranked indicator candidates before any flow-level query.
    Do not start with search_dataflows for topical questions unless the user explicitly asks
    for a dataset or dataflow by name.

    For a one-country question, pass refArea; if no candidate has data the response says so.
    """
    plan = await _plan_topic_query_impl(
        question=question,
        flowQuery=flowQuery,
        indicatorLimit=indicatorLimit,
        flowLimit=flowLimit,
    )
    if refArea and refArea.strip():
        candidates = plan.get("indicatorCandidates") or []
        outcome, checked = await _annotate_area_availability(candidates, refArea)
        if outcome == "none_held":
            return {
                "status": "no_data_in_checked_flows",
                "question": plan.get("question"),
                "refArea": refArea,
                "checkedFlows": checked,
                "indicatorCandidates": [
                    {"id": item.get("id"), "name": item.get("name")} for item in candidates[:3]
                ],
                "assistant_guidance": _no_area_data_guidance(refArea, checked),
            }
        plan["areaCheck"] = {"refArea": refArea, "outcome": outcome, "checkedFlows": checked}
    return _compact_plan(plan)


@mcp.tool()
async def search_dataflows(query: str, limit: int = 10) -> list[dict[str, Any]]:
    """
    Search SDMX dataflows by id/name/description.
    Returns lightweight matches with a flowRef you can pass to other tools.

    Prefer find_indicator_candidates or plan_topic_query for topical metric questions
    such as stunting, wasting, mortality, immunization, literacy, or similar phenomena.
    Use search_dataflows when the user is asking for a known dataset, domain, or flow,
    not when the main problem is to identify the right indicator first.
    If a discovery resource is attached or guided_discover is available, calling this first is usually redundant
    and increases cost. Avoid it for topic-first questions unless guided_discover returned unresolved.
    """
    payload = await _cached_dataflows()
    flows = _extract_scoped_dataflows(payload)
    matches: list[dict[str, Any]] = []
    q = query.strip()

    for df in flows:
        df_id = df.get("id") or df.get("ID")
        if not isinstance(df_id, str):
            continue
        agency = df.get("agencyID") or df.get("agencyId") or "all"
        name = _coerce_text(df.get("name")) or _coerce_text(df.get("names"))
        desc = _coerce_text(df.get("description")) or _coerce_text(df.get("descriptions"))
        theme_hint = _infer_theme_hint(df_id, name)
        text = f"{df_id} {name} {desc}".lower()
        score = _match_score(text, q) if q else 0
        if q and score == 0:
            continue
        matches.append(
            {
                "id": df_id,
                "agencyID": agency,
                "name": name,
                "description": desc,
                "themeHint": theme_hint,
                "_score": score,
                "flowRef": _flow_ref_for(df_id, df.get("version"), agency),
            }
        )
    if q:
        matches.sort(key=lambda item: item.get("_score", 0), reverse=True)
    trimmed = matches[:limit]
    for item in trimmed:
        item.pop("_score", None)
    return trimmed


@mcp.tool()
async def list_dataflows_grouped(
    query: str | None = None,
    prefixMap: dict[str, str] | None = None,
    limitPerTheme: int = 50,
) -> list[dict[str, Any]]:
    """
    List dataflows grouped by a theme hint inferred from flow IDs.
    Optionally pass prefixMap to map id prefixes to human-friendly labels.
    """
    payload = await _cached_dataflows()
    flows = _extract_scoped_dataflows(payload)
    if prefixMap is None:
        prefixMap = DEFAULT_THEME_PREFIX_MAP
    q = (query or "").strip()
    grouped: dict[str, dict[str, Any]] = {}
    for df in flows:
        df_id = df.get("id") or df.get("ID")
        if not isinstance(df_id, str):
            continue
        agency = df.get("agencyID") or df.get("agencyId") or "all"
        name = _coerce_text(df.get("name")) or _coerce_text(df.get("names"))
        desc = _coerce_text(df.get("description")) or _coerce_text(df.get("descriptions"))
        text = f"{df_id} {name} {desc}".lower()
        score = _match_score(text, q) if q else 0
        if q and score == 0:
            continue
        theme_hint = _infer_theme_hint(df_id, name, prefixMap)
        theme_key = theme_hint["code"] or df_id
        if theme_key not in grouped:
            grouped[theme_key] = {
                "themeCode": theme_key,
                "themeLabel": theme_hint.get("label") or theme_key,
                "flows": [],
            }
        bucket = grouped[theme_key]["flows"]
        if len(bucket) >= limitPerTheme:
            continue
        bucket.append(
            {
                "id": df_id,
                "agencyID": agency,
                "name": name,
                "description": desc,
                "flowRef": _flow_ref_for(df_id, df.get("version"), agency),
            }
        )
    return sorted(grouped.values(), key=lambda item: item["themeLabel"])


@mcp.tool()
async def get_default_theme_prefix_map() -> dict[str, str]:
    """
    Return the starter mapping of flow id prefixes to theme labels.
    """
    return DEFAULT_THEME_PREFIX_MAP


@mcp.tool()
async def list_theme_prefixes(limit: int = 50) -> list[dict[str, Any]]:
    """
    Scan dataflows and return common id prefixes with counts and examples.
    """
    payload = await _cached_dataflows()
    flows = _extract_scoped_dataflows(payload)
    counts: dict[str, dict[str, Any]] = {}
    for df in flows:
        df_id = df.get("id") or df.get("ID")
        if not isinstance(df_id, str):
            continue
        prefix = _theme_code_from_id(df_id)
        if prefix not in counts:
            counts[prefix] = {"prefix": prefix, "count": 0, "examples": []}
        bucket = counts[prefix]
        bucket["count"] += 1
        examples = bucket["examples"]
        if len(examples) < 3:
            name = _coerce_text(df.get("name")) or _coerce_text(df.get("names"))
            examples.append({"id": df_id, "name": name})
    ranked = sorted(counts.values(), key=lambda item: item["count"], reverse=True)
    return ranked[:limit]


@mcp.tool()
async def list_theme_prefix_conflicts(limit: int = 100) -> list[dict[str, Any]]:
    """
    List prefixes that map to multiple domains in the configured theme-prefix CSV.
    """
    conflicts = _theme_prefix_conflicts_from_csv(_theme_prefix_csv_path())
    return conflicts[:limit]


@mcp.tool()
async def describe_flow(flowRef: str) -> dict[str, Any]:
    """
    Return a human-friendly summary of a dataflow, including dimension info.
    """
    payload = await _get_flow_structure(flowRef)
    flows = _extract_dataflows(payload)
    flow_meta: dict[str, Any] = {}
    agency, df_id, version = _flow_identifiers(flowRef)
    for df in flows:
        df_id_match = df.get("id") or df.get("ID")
        agency_match = df.get("agencyID") or df.get("agencyId") or agency
        if isinstance(df_id_match, str) and df_id_match == df_id and agency_match == agency:
            flow_meta = df
            break
    dims = _dimension_metadata(payload)
    return {
        "id": df_id,
        "agencyID": agency,
        "version": version,
        "name": _coerce_text(flow_meta.get("name")) or _coerce_text(flow_meta.get("names")),
        "description": _coerce_text(flow_meta.get("description")) or _coerce_text(flow_meta.get("descriptions")),
        "dimensions": dims,
    }


@mcp.tool()
async def list_dimensions(flowRef: str) -> list[dict[str, Any]]:
    """
    List ordered dimensions for a flow with codelist references.
    """
    return await _list_dimensions_for_flow(flowRef)


@mcp.tool()
async def list_codes(
    flowRef: str,
    dimension: str,
    query: str | None = None,
    limit: int = 50,
    includeHierarchyHints: bool = True,
    offset: int = 0,
) -> list[dict[str, Any]]:
    """
    List codes for a specific dimension, optionally filtered by a query string.
    Results can be enriched with hierarchy-aware hints so callers can see whether
    a code looks atomic, aggregate, or structurally ambiguous at discovery time.
    """
    payload = await _get_flow_structure(flowRef)
    dims = _dimension_metadata(payload)
    dim_id = dimension.strip().upper()
    target = next((d for d in dims if d.get("id") == dim_id), None)
    if not target:
        raise ValueError(f"Unknown dimension '{dimension}'.")
    codelist_id = target.get("codelist")
    if not codelist_id:
        raise ValueError(f"Dimension '{dimension}' does not have a codelist reference.")
    codelists = _codelist_map(payload)
    key = _codelist_key(codelist_id)
    codelist = codelists.get(codelist_id) or codelists.get(key)
    if not codelist:
        raise ValueError(f"Codelist '{codelist_id}' not found in structure payload.")
    codes = codelist.get("codes") or codelist.get("code") or []
    if isinstance(codes, dict):
        codes = list(codes.values())
    if not isinstance(codes, list):
        codes = []
    q = (query or "").strip().lower()
    code_map = {
        str(code.get("id") or code.get("ID")): code
        for code in codes
        if isinstance(code, dict) and isinstance(code.get("id") or code.get("ID"), str)
    }
    parent_links = _code_parent_links(code_map)
    reverse_parent_links: dict[str, str] = {}
    for parent_id, children in parent_links.items():
        for child_id in children:
            reverse_parent_links[child_id] = parent_id

    hierarchy_context = await _dimension_hierarchy_context(flowRef, payload, dim_id) if includeHierarchyHints else []
    hierarchy_edges: dict[str, dict[str, set[str]]] = {}
    for item in hierarchy_context:
        hierarchy_ref = str(item.get("hierarchyRef") or "")
        if not hierarchy_ref:
            continue
        hierarchy_edges[hierarchy_ref] = await _get_hierarchical_edges(hierarchy_ref)
    results: list[dict[str, Any]] = []
    to_skip = max(int(offset or 0), 0)
    for code in codes:
        if not isinstance(code, dict):
            continue
        code_id = code.get("id") or code.get("ID")
        if not isinstance(code_id, str):
            continue
        name = _coerce_text(code.get("name")) or _coerce_text(code.get("names"))
        desc = _coerce_text(code.get("description")) or _coerce_text(code.get("descriptions"))
        codelist_children = sorted(parent_links.get(code_id, set()))
        hierarchy_matches: list[dict[str, Any]] = []
        if includeHierarchyHints:
            for item in hierarchy_context:
                hierarchy_ref = str(item.get("hierarchyRef") or "")
                edges = hierarchy_edges.get(hierarchy_ref) or {}
                descendants = _ref_area_descendants(edges, code_id) if edges else []
                if not descendants:
                    continue
                members = _leaf_members(edges, descendants)
                hierarchy_matches.append(
                    {
                        "hierarchyRef": hierarchy_ref,
                        "name": item.get("name") or "",
                        "memberCount": len(members),
                        "memberPreview": members[:10],
                    }
                )
        hierarchy_text = " ".join(
            f"{match.get('hierarchyRef','')} {match.get('name','')}" for match in hierarchy_matches
        )
        text = f"{code_id} {name} {desc} {hierarchy_text}".lower()
        if q and q not in text:
            continue
        if to_skip > 0:
            to_skip -= 1
            continue
        has_children = bool(codelist_children) or bool(hierarchy_matches)
        structural_evidence_available = includeHierarchyHints and (bool(parent_links) or bool(hierarchy_context))
        if has_children:
            kind = "aggregate"
        elif structural_evidence_available:
            kind = "leaf"
        else:
            kind = "unknown"
        results.append(
            {
                "id": code_id,
                "name": name,
                "description": desc,
                "kind": kind,
                "expandable": has_children,
                "hasChildren": has_children,
                "memberCount": max(
                    [len(codelist_children)] + [int(match.get("memberCount") or 0) for match in hierarchy_matches],
                    default=0,
                ),
                "hierarchySource": (hierarchy_matches[0].get("hierarchyRef") if hierarchy_matches else ""),
                "childrenPreview": codelist_children[:10],
                "parentCode": reverse_parent_links.get(code_id) or "",
                "hierarchyMatches": hierarchy_matches if includeHierarchyHints else [],
                "hierarchyHintsIncluded": includeHierarchyHints,
            }
        )
        if len(results) >= limit:
            break
    return results


@mcp.tool()
async def search_reference_candidates(
    flowRef: str,
    query: str,
    dimension: str | None = None,
    limit: int = 20,
) -> list[dict[str, Any]]:
    """
    Search group-like reference structures across ordinary codelists, codes, and hierarchical codelists.
    Use this when a user query implies a region, category, country group, or other aggregate concept.
    """
    q = (query or "").strip()
    if not q:
        return []
    return await _search_reference_candidates(
        flowRef=flowRef,
        query=q,
        dimension=dimension,
        limit=limit,
    )


@mcp.tool()
async def find_indicator_candidates(
    query: str,
    flowRef: str | None = None,
    limit: int = 10,
    flowQuery: str | None = None,
    flowLimit: int = 200,
    includeUnits: bool = True,
    refArea: str | None = None,
) -> list[dict[str, Any]]:
    """
    Rank indicator codes by matching query text against codelist labels/descriptions.
    If flowRef is omitted, scan scoped flows and return indicator candidates with matching dataflows.

    This is the preferred first step for topical user questions where the subject/metric
    is not already resolved. For requests such as "stunting in Latin America" or
    "vaccination coverage in West Africa", call this before search_dataflows so the
    subject dimension is resolved before flow selection.

    Each candidate carries 'unit' (and 'unitMultiplier' where the registry sets one)
    when it can be resolved. Use it to choose between siblings whose labels are close:
    a mortality rate reads 'Deaths per 1,000 live births' while the matching count
    reads 'Number of deaths'. Pass includeUnits=false to skip the lookup.

    For a one-country question, pass refArea to mark candidates with hasDataForArea.
    """
    candidates = await _find_indicator_candidates_impl(
        query=query,
        flowRef=flowRef,
        limit=limit,
        flowQuery=flowQuery,
        flowLimit=flowLimit,
        includeUnits=includeUnits,
    )
    if refArea and refArea.strip():
        outcome, checked = await _annotate_area_availability(candidates, refArea, flowRef)
        if outcome == "none_held":
            stubs = [
                {"id": item.get("id"), "name": item.get("name"), "hasDataForArea": False}
                for item in candidates[:3]
            ]
            stubs[0]["assistant_guidance"] = _no_area_data_guidance(refArea, checked)
            return stubs
    return [_compact_candidate(item) for item in candidates]


@mcp.tool()
async def search_indicators(
    query: str,
    flowRef: str | None = None,
    limit: int = 10,
    flowQuery: str | None = None,
    flowLimit: int = 200,
    includeUnits: bool = True,
) -> list[dict[str, Any]]:
    """
    Alias for find_indicator_candidates with identical behavior and parameters.
    """
    return await _find_indicator_candidates_impl(
        query=query,
        flowRef=flowRef,
        limit=limit,
        flowQuery=flowQuery,
        flowLimit=flowLimit,
        includeUnits=includeUnits,
    )


@mcp.tool()
async def guided_discover(
    question: str,
    discoveryMode: str,
    flowQuery: str | None = None,
    indicatorLimit: int = 10,
    flowLimit: int = 200,
    labels: str | None = "name",
    resultShape: str = "topline_summary",
) -> dict[str, Any]:
    """
    Execute a guided SDMX discovery flow from one of three user-facing entry modes:
    subject, location, or time.

    This tool is intended to be called after attaching one of the discovery resources.
    The selected discovery mode is the visible user entry path, but backend query
    construction still follows the configured query-dimension policy order.
    For cost control, prefer this single tool over chaining search_dataflows, expand_ref_area_group,
    list_codes, and resolve_and_query_data after a discovery resource has been attached.
    """
    response = await _guided_discover_impl(
        question=question,
        discoveryMode=discoveryMode,
        flowQuery=flowQuery,
        indicatorLimit=indicatorLimit,
        flowLimit=flowLimit,
        labels=labels,
        resultShape=resultShape,
    )
    return _compact_guided_discover(response)


@mcp.tool()
async def get_flow_structure(flowRef: str) -> dict[str, Any]:
    """
    Fetch a flow's structure. Large ones summarize codelists; use list_codes for codes.
    """
    return _cap_flow_structure(await _get_flow_structure(flowRef))


@mcp.tool()
async def build_key(flowRef: str, selections: dict[str, Any] | None = None) -> dict[str, Any]:
    """
    Build an SDMX key string from human-friendly dimension selections.
    Pass a mapping of dimension names to a single value or list of values.
    """
    if not selections:
        raise ValueError("selections must include at least one dimension.")
    dimension_order = await _dimension_order_for_flow(flowRef)
    normalized_selections = await _normalize_filters_to_code_ids(flowRef, selections)
    key = _build_key_from_filters(dimension_order, normalized_selections)
    return {
        "key": key,
        "dimensionOrder": dimension_order,
        "notes": {
            "multipleValues": "Use arrays or comma-separated strings to include multiple codes per dimension.",
            "placeholders": "Dimensions without selections are filled automatically with empty segments.",
            "codeIdsOnly": "For codelist-backed dimensions, selections must use code IDs exactly as returned by list_codes.",
        },
    }


@mcp.tool()
async def list_hierarchical_codelists(
    agency: str | None = None,
    query: str | None = None,
    limit: int = 50,
) -> list[dict[str, Any]]:
    """
    List hierarchical codelists for an agency, optionally filtered by text.
    """
    chosen_agency = (agency or "all").strip() or "all"
    items = await _list_hierarchical_codelists_for_agency(chosen_agency)
    if AGENCY_ALLOWLIST and chosen_agency == "all":
        items = [item for item in items if item.get("agencyID") in AGENCY_ALLOWLIST]
    q = (query or "").strip().lower()
    results: list[dict[str, Any]] = []
    for item in items:
        text = f"{item.get('id','')} {item.get('name','')} {item.get('description','')}".lower()
        score = _match_score(text, q) if q else 0
        if q and score == 0:
            continue
        results.append(
            {
                "agencyID": item.get("agencyID"),
                "id": item.get("id"),
                "version": item.get("version"),
                "name": item.get("name"),
                "description": item.get("description"),
                "hierarchyRef": _flow_ref_for(str(item.get("id") or ""), str(item.get("version") or "latest"), str(item.get("agencyID") or "all")),
                "_score": score,
            }
        )
    if q:
        results.sort(key=lambda item: item.get("_score", 0), reverse=True)
    trimmed = results[:limit]
    for item in trimmed:
        item.pop("_score", None)
    return trimmed


@mcp.tool()
async def describe_hierarchical_codelist(hierarchyRef: str) -> dict[str, Any]:
    """
    Describe a hierarchical codelist and expose its immediate roots.
    """
    agency, hierarchy_id, version = _flow_identifiers(hierarchyRef)
    catalog = await _list_hierarchical_codelists_for_agency(agency)
    meta = next(
        (
            item for item in catalog
            if item.get("id") == hierarchy_id and (str(item.get("version") or "latest") == version or version == "latest")
        ),
        {},
    )
    edges = await _get_hierarchical_edges(hierarchyRef)
    all_children = {child for children in edges.values() for child in children}
    roots = sorted(code for code in edges if code not in all_children)
    return {
        "agencyID": agency,
        "id": hierarchy_id,
        "version": version,
        "name": meta.get("name") or "",
        "description": meta.get("description") or "",
        "hierarchyRef": _flow_ref_for(hierarchy_id, version, agency),
        "rootCodes": roots,
        "rootCount": len(roots),
        "edgeCount": sum(len(children) for children in edges.values()),
    }


@mcp.tool()
async def resolve_hierarchy(flowRef: str, dimension: str, code: str) -> dict[str, Any]:
    """
    Resolve the best agency hierarchy for a flow dimension/code.
    Returns resolved, ambiguous, or unresolved so the assistant does not guess.
    """
    payload = await _get_flow_structure(flowRef)
    dim_meta = _dimension_meta(payload, dimension)
    if not dim_meta:
        raise ValueError(f"Unknown dimension '{dimension}'.")
    dimension_id = str(dim_meta.get("id") or "").upper()
    codelist_id = _dimension_codelist_id(payload, dimension_id)
    code_map = _dimension_code_map(payload, dimension_id)
    code_id = code.strip()
    if code_id not in code_map:
        raise ValueError(
            f"Unknown code '{code_id}' for dimension '{dimension_id}'. Use list_codes(flowRef, '{dimension_id}') to retrieve valid codes."
        )

    flow_details = await _resolved_flow_details(flowRef)
    agency = flow_details.get("agencyID") or "all"
    candidates = await _list_hierarchical_codelists_for_agency(agency)
    scored: list[dict[str, Any]] = []
    for candidate in candidates:
        hierarchy_id = str(candidate.get("id") or "")
        version = str(candidate.get("version") or "latest")
        hierarchy_ref = _flow_ref_for(hierarchy_id, version, str(candidate.get("agencyID") or agency))
        edges = await _get_hierarchical_edges(hierarchy_ref)
        if not edges:
            continue
        descendants = [item for item in _ref_area_descendants(edges, code_id) if item in code_map]
        score, detail = _hierarchy_match_score(
            hierarchy_id=hierarchy_id,
            hierarchy_name=str(candidate.get("name") or ""),
            requested_code=code_id,
            code_map=code_map,
            descendants=descendants,
            dimension_id=dimension_id,
            codelist_id=codelist_id,
        )
        if score <= 0:
            continue
        leaf_members = _leaf_members(edges, descendants)
        scored.append(
            {
                "hierarchyRef": hierarchy_ref,
                "agencyID": candidate.get("agencyID"),
                "id": hierarchy_id,
                "version": version,
                "name": candidate.get("name") or "",
                "description": candidate.get("description") or "",
                "score": score,
                "matchedDescendantCount": detail["matchedDescendantCount"],
                "matchedDescendants": detail["matchedDescendants"],
                "matchedLeafMembers": leaf_members,
                "reasons": detail["reasons"],
            }
        )

    scored.sort(key=lambda item: (int(item.get("score") or 0), int(item.get("matchedDescendantCount") or 0)), reverse=True)
    if not scored:
        return {
            "status": "unresolved",
            "flowRef": flow_details.get("resolvedFlowRef"),
            "dimension": dimension_id,
            "code": code_id,
            "assistant_guidance": "No hierarchy could be tied confidently to this dimension/code. Do not guess a hierarchy.",
        }

    top = scored[0]
    same_score = [item for item in scored if item.get("score") == top.get("score")]
    if len(same_score) > 1:
        return {
            "status": "ambiguous",
            "flowRef": flow_details.get("resolvedFlowRef"),
            "dimension": dimension_id,
            "code": code_id,
            "candidates": same_score[:5],
            "assistant_guidance": "Multiple hierarchies plausibly match. Ask the user which hierarchy to use.",
        }

    return {
        "status": "resolved",
        "flowRef": flow_details.get("resolvedFlowRef"),
        "dimension": dimension_id,
        "code": code_id,
        "codelist": codelist_id,
        "hierarchy": top,
        "assistant_guidance": "Use this hierarchy for member expansion and fallback planning.",
    }


@mcp.tool()
async def expand_dimension_group(flowRef: str, dimension: str, code: str) -> dict[str, Any]:
    """
    Expand a dimension code through the best matching agency hierarchy.
    """
    payload = await _get_flow_structure(flowRef)
    dimension_id = dimension.strip().upper()
    code_map = _dimension_code_map(payload, dimension_id)
    if not code_map:
        raise ValueError(f"Unknown dimension '{dimension_id}' or no codelist codes were available.")
    resolution = await resolve_hierarchy(flowRef=flowRef, dimension=dimension_id, code=code)
    if resolution.get("status") != "resolved":
        return resolution
    hierarchy_info = resolution["hierarchy"]
    hierarchy_ref = str(hierarchy_info.get("hierarchyRef"))
    edges = await _get_hierarchical_edges(hierarchy_ref)
    descendants = [item for item in _ref_area_descendants(edges, code) if item in code_map]
    members = _leaf_members(edges, descendants)
    return {
        "status": "resolved",
        "flowRef": resolution.get("flowRef"),
        "dimension": dimension_id,
        "code": code,
        "label": _code_name(code_map.get(code, {})),
        "hierarchy": hierarchy_info,
        "descendants": [{"id": item, "name": _code_name(code_map.get(item, {}))} for item in descendants],
        "members": [{"id": item, "name": _code_name(code_map.get(item, {}))} for item in members],
        "assistant_guidance": (
            "If the aggregate dimension code does not resolve, retry using the member codes and return member-level observations "
            "unless the official flow provides an aggregate."
        ),
    }


@mcp.tool()
async def expand_ref_area_group(flowRef: str, refAreaCode: str) -> dict[str, Any]:
    """
    Expand an aggregate REF_AREA code into its descendant members using hierarchy metadata
    present in the official SDMX structure payload when available.
    """
    result = await expand_dimension_group(flowRef=flowRef, dimension=DIM_REF_AREA, code=refAreaCode)
    if result.get("status") != "resolved":
        return result
    hierarchy = result.get("hierarchy") or {}
    descendants = result.get("descendants") or []
    members = result.get("members") or []
    return {
        "refAreaCode": refAreaCode.strip(),
        "label": result.get("label") or "",
        "kind": "aggregate" if descendants else "leaf",
        "hierarchySource": hierarchy.get("hierarchyRef") or "",
        "hierarchyAvailable": True,
        "descendantCount": len(descendants),
        "memberCount": len(members),
        "members": members,
        "descendants": descendants,
        "assistant_guidance": result.get("assistant_guidance"),
    }


async def _validate_query_scope_impl(
    *,
    flowRef: str,
    key: Optional[str] = None,
    filters: dict[str, Any] | None = None,
    startPeriod: Optional[str] = None,
    endPeriod: Optional[str] = None,
    lastNObservations: Optional[int] = None,
    labels: Optional[str] = "name",
) -> dict[str, Any]:
    result = await _execute_query_data(
        flowRef=flowRef,
        key=key,
        filters=filters,
        startPeriod=startPeriod,
        endPeriod=endPeriod,
        lastNObservations=lastNObservations,
        format="csv",
        labels=labels,
        maxObs=1,
    )
    return {
        "status": result.get("status"),
        "sourceScope": result.get("sourceScope"),
        "provenance": result.get("provenance"),
        "assistant_guidance": result.get("assistant_guidance"),
        "error": result.get("error"),
    }


async def _resolve_dimension_fallback_impl(
    flowRef: str,
    dimension: str,
    code: str,
    filters: dict[str, Any] | None = None,
    startPeriod: Optional[str] = None,
    endPeriod: Optional[str] = None,
    lastNObservations: Optional[int] = None,
    labels: Optional[str] = None,
) -> dict[str, Any]:
    """
    Validate an aggregate dimension code and, when unresolved, return a hierarchy-based retry plan.
    """
    payload = await _get_flow_structure(flowRef)
    dimension_id = dimension.strip().upper()
    code_map = _dimension_code_map(payload, dimension_id)
    if code.strip() not in code_map:
        raise ValueError(
            f"Unknown code '{code}' for dimension '{dimension_id}'. Use list_codes(flowRef, '{dimension_id}') to retrieve valid codes."
        )

    aggregate_filters = dict(filters or {})
    aggregate_filters[dimension_id] = code.strip()
    aggregate_result = await _validate_query_scope_impl(
        flowRef=flowRef,
        filters=aggregate_filters,
        startPeriod=startPeriod,
        endPeriod=endPeriod,
        lastNObservations=lastNObservations,
        labels=labels,
    )
    expansion = await expand_dimension_group(flowRef=flowRef, dimension=dimension_id, code=code.strip())

    if aggregate_result.get("status") == "resolved":
        return {
            "status": "aggregate_query_resolved",
            "dimension": dimension_id,
            "aggregate": aggregate_result,
            "group": expansion,
            "assistant_guidance": "The aggregate dimension code resolved from official flows. Use that series directly.",
        }

    if expansion.get("status") == "ambiguous":
        return {
            "status": "ambiguous",
            "dimension": dimension_id,
            "aggregate": aggregate_result,
            "group": expansion,
            "assistant_guidance": "Multiple hierarchies plausibly match. Ask the user which hierarchy to use.",
        }

    if expansion.get("status") != "resolved":
        return {
            "status": "unresolved_no_hierarchy",
            "dimension": dimension_id,
            "aggregate": aggregate_result,
            "group": expansion,
            "assistant_guidance": "No hierarchy could be resolved for this aggregate code. Report the unresolved official query without guessing.",
        }

    member_ids = [item.get("id") for item in expansion.get("members", []) if isinstance(item, dict) and item.get("id")]
    if member_ids:
        retry_filters = dict(filters or {})
        retry_filters[dimension_id] = member_ids
        member_result = await _validate_query_scope_impl(
            flowRef=flowRef,
            filters=retry_filters,
            startPeriod=startPeriod,
            endPeriod=endPeriod,
            lastNObservations=lastNObservations,
            labels=labels,
        )
        return {
            "status": "retry_with_members",
            "dimension": dimension_id,
            "reason": aggregate_result.get("error", {}).get("message") or "Aggregate dimension code did not resolve.",
            "aggregate": aggregate_result,
            "group": expansion,
            "retryPlan": {
                "dimension": dimension_id,
                "memberCodes": member_ids,
                "filters": retry_filters,
                "aggregationRecommended": "return member-level rows; do not compute a rolled-up aggregate unless the official flow provides one",
            },
            "memberValidation": member_result,
            "assistant_guidance": (
                "If member validation resolves, return member-level observations only. "
                "Do not synthesize an aggregate unless the official flow publishes one."
            ),
        }

    return {
        "status": "unresolved_no_members",
        "dimension": dimension_id,
        "aggregate": aggregate_result,
        "group": expansion,
        "assistant_guidance": "The hierarchy resolved, but no member codes were available for a retry plan.",
    }


@mcp.tool()
async def resolve_dimension_fallback(
    flowRef: str,
    dimension: str,
    code: str,
    filters: dict[str, Any] | None = None,
    startPeriod: Optional[str] = None,
    endPeriod: Optional[str] = None,
    lastNObservations: Optional[int] = None,
    labels: Optional[str] = None,
) -> dict[str, Any]:
    """
    Validate an aggregate dimension code and, when unresolved, return a hierarchy-based retry plan.
    """
    return await _resolve_dimension_fallback_impl(
        flowRef=flowRef,
        dimension=dimension,
        code=code,
        filters=filters,
        startPeriod=startPeriod,
        endPeriod=endPeriod,
        lastNObservations=lastNObservations,
        labels=labels,
    )


@mcp.tool()
async def resolve_ref_area_fallback(
    flowRef: str,
    refAreaCode: str,
    filters: dict[str, Any] | None = None,
    startPeriod: Optional[str] = None,
    endPeriod: Optional[str] = None,
    lastNObservations: Optional[int] = None,
    labels: Optional[str] = None,
) -> dict[str, Any]:
    """
    Validate an aggregate REF_AREA query and, when it does not resolve, return an official retry plan
    based on hierarchy-derived member REF_AREA codes.
    """
    result = await _resolve_dimension_fallback_impl(
        flowRef=flowRef,
        dimension=DIM_REF_AREA,
        code=refAreaCode,
        filters=filters,
        startPeriod=startPeriod,
        endPeriod=endPeriod,
        lastNObservations=lastNObservations,
        labels=labels,
    )
    if "group" in result:
        result["refArea"] = result.pop("group")
    retry_plan = result.get("retryPlan")
    if isinstance(retry_plan, dict) and "memberCodes" in retry_plan:
        retry_plan["refAreaCodes"] = retry_plan.pop("memberCodes")
    return result


@mcp.tool()
async def plan_query(
    flowRef: str,
    key: Optional[str] = None,
    filters: dict[str, Any] | None = None,
    startPeriod: Optional[str] = None,
    endPeriod: Optional[str] = None,
    lastNObservations: Optional[int] = None,
    format: str = "csv",
    labels: Optional[str] = "name",
    resultShape: Optional[str] = None,
    allowUnboundedTime: bool = False,
) -> dict[str, Any]:
    """
    Resolve a query into a concrete SDMX URL and highlight wildcard dimensions before execution.
    """
    plan = await _query_plan(
        flowRef=flowRef,
        key=key,
        filters=filters,
        startPeriod=startPeriod,
        endPeriod=endPeriod,
        lastNObservations=lastNObservations,
        format=format,
        labels=labels,
        resultShape=resultShape,
        allowUnboundedTime=allowUnboundedTime,
    )
    return {
        "status": "planned",
        "flowRef": plan["flowDetails"].get("resolvedFlowRef"),
        "key": plan["key"],
        "queryURL": plan["queryURL"],
        "dimensionOrder": plan["dimensionOrder"] or [],
        "filters": plan["normalizedFilters"] or {},
        "appliedDefaults": plan["appliedDefaults"],
        "wildcardDimensions": plan["wildcardDimensions"],
        "shape": resultShape,
        "notes": {
            "format": format,
            "labels": labels,
            "warning": (
                "Wildcard dimensions mean the query can return multiple series or multiple rows. "
                "Use resultShape='latest_single_value' only when the remaining wildcard dimensions cannot split the result."
            ),
        },
    }


@mcp.tool()
async def validate_query_scope(
    flowRef: str,
    key: Optional[str] = None,
    filters: dict[str, Any] | None = None,
    startPeriod: Optional[str] = None,
    endPeriod: Optional[str] = None,
    lastNObservations: Optional[int] = None,
    labels: Optional[str] = "name",
) -> dict[str, Any]:
    """
    Preflight whether a concrete query resolves from the configured SDMX service.
    This is intended to fail early before any narrative answer is attempted.
    """
    return await _validate_query_scope_impl(
        flowRef=flowRef,
        key=key,
        filters=filters,
        startPeriod=startPeriod,
        endPeriod=endPeriod,
        lastNObservations=lastNObservations,
        labels=labels,
    )


@mcp.tool()
async def query_data(
    flowRef: str,
    key: Optional[str] = None,
    startPeriod: Optional[str] = None,
    endPeriod: Optional[str] = None,
    format: str = "csv",
    labels: Optional[str] = "name",
    maxObs: int = 50_000,
    filters: dict[str, Any] | None = None,
    lastNObservations: Optional[int] = None,
    resultShape: Optional[str] = None,
    allowUnboundedTime: bool = False,
    offset: int = 0,
) -> dict[str, Any]:
    """
    Query SDMX data with guardrails.
    - Requires a bounded time window unless caller explicitly accepts the risk.
    - Returns CSV rows and the query URL. Long results are cut at whole rows; see notes.responsePage.
    """
    result = await _execute_query_data(
        flowRef=flowRef,
        key=key,
        startPeriod=startPeriod,
        endPeriod=endPeriod,
        format=format,
        labels=labels,
        maxObs=maxObs,
        filters=filters,
        lastNObservations=lastNObservations,
        resultShape=resultShape,
        allowUnboundedTime=allowUnboundedTime,
    )
    return _page_raw_csv(result, offset=offset)


@mcp.tool()
async def get_single_observation(
    flowRef: str,
    filters: dict[str, Any] | None = None,
    subject: Optional[str] = None,
    location: Optional[str] = None,
    time: Optional[str] = "latest",
    extraFilters: dict[str, Any] | None = None,
    labels: Optional[str] = None,
    verbose: bool = False,
) -> dict[str, Any]:
    """
    Compact exact-value tool.

    Use this when the user asks for one indicator, one location, and one period/latest value.
    Prefer code-level filters when available. Otherwise provide subject/location/time text and
    the configured query-dimension policy will resolve them.
    Returns only a compact value payload; it does not return raw CSV.
    Set verbose=true to include all coded filter dimensions and provenance attributes.
    """
    try:
        query_filters, start_period, end_period, last_n, allow_unbounded = await _compact_query_args(
            flowRef=flowRef,
            filters=filters,
            subject=subject,
            location=location,
            time=time,
            extraFilters=extraFilters,
        )
    except AmbiguousDimensionError as exc:
        return _compact_ambiguous(exc, shape="single_observation")
    result = await _execute_query_data(
        flowRef=flowRef,
        filters=query_filters,
        startPeriod=start_period,
        endPeriod=end_period,
        lastNObservations=last_n,
        format="csv",
        labels="id",
        maxObs=100,
        resultShape="latest_single_value",
        allowUnboundedTime=allow_unbounded,
    )
    compact = _compact_single_observation(result)
    return await _enrich_single_result(flowRef, compact, query_filters, verbose=verbose)


@mcp.tool()
async def get_indicator_table(
    flowRef: str,
    filters: dict[str, Any] | None = None,
    subject: Optional[str] = None,
    locations: list[str] | None = None,
    location: Optional[str] = None,
    time: Optional[str] = "latest",
    extraFilters: dict[str, Any] | None = None,
    labels: Optional[str] = None,
    maxRows: int = 200,
    verbose: bool = False,
) -> dict[str, Any]:
    """
    Compact latest-by-location table tool.

    Use this when the user asks for multiple countries, a region/group table, a comparison,
    or a ranking for one indicator and one period/latest value.
    Returns compact rows rather than raw CSV.
    Set verbose=true to include constant coded dimensions and provenance attributes in every row.
    """
    location_input: str | list[str] | None = locations if locations else location
    try:
        query_filters, start_period, end_period, last_n, allow_unbounded = await _compact_query_args(
            flowRef=flowRef,
            filters=filters,
            subject=subject,
            location=location_input,
            time=time,
            extraFilters=extraFilters,
        )
    except AmbiguousDimensionError as exc:
        return _compact_ambiguous(exc, shape="indicator_table")
    result = await _execute_query_data(
        flowRef=flowRef,
        filters=query_filters,
        startPeriod=start_period,
        endPeriod=end_period,
        lastNObservations=last_n,
        format="csv",
        labels="id",
        maxObs=maxRows,
        resultShape="latest_by_ref_area",
        allowUnboundedTime=allow_unbounded,
    )
    compact = _compact_indicator_table(result, max_rows=max(1, maxRows))
    if compact.get("status") == "resolved" and compact.get("rows"):
        compact["rows"] = await _enrich_indicator_table_rows(flowRef, compact["rows"], verbose=verbose)
    return compact


@mcp.tool()
async def get_time_series(
    flowRef: str,
    filters: dict[str, Any] | None = None,
    subject: Optional[str] = None,
    location: Optional[str] = None,
    time: Optional[str] = "all",
    extraFilters: dict[str, Any] | None = None,
    labels: Optional[str] = None,
    maxObservations: int = 500,
    verbose: bool = False,
) -> dict[str, Any]:
    """
    Compact time-series tool.

    Use this when the user asks for trends, change over time, a chart, or a series.
    Set time to a single period, a range like '2000:2024', or 'all'.
    Returns compact period/value rows rather than raw CSV.
    Set verbose=true to include coded filter dimensions and provenance attributes.
    """
    try:
        query_filters, start_period, end_period, last_n, allow_unbounded = await _compact_query_args(
            flowRef=flowRef,
            filters=filters,
            subject=subject,
            location=location,
            time=time,
            extraFilters=extraFilters,
        )
    except AmbiguousDimensionError as exc:
        return _compact_ambiguous(exc, shape="time_series")
    result = await _execute_query_data(
        flowRef=flowRef,
        filters=query_filters,
        startPeriod=start_period,
        endPeriod=end_period,
        lastNObservations=last_n,
        format="csv",
        labels="id",
        maxObs=maxObservations,
        resultShape="compact_series",
        allowUnboundedTime=True if allow_unbounded else bool(start_period and end_period),
    )
    compact = _compact_time_series(result, max_observations=max(1, maxObservations))
    return await _enrich_single_result(flowRef, compact, query_filters, verbose=verbose)


@mcp.tool()
async def ping() -> dict[str, Any]:
    """
    Returns server and build information.

    Use this to verify which version of the server is running after a deploy,
    or to confirm the server is reachable before making data queries.
    """
    return {
        "status": "ok",
        "server": MCP_NAME,
        "version": SERVER_VERSION,
        "commit": BUILD_COMMIT,
        "sdmxBase": BASE or None,
    }


@mcp.tool()
async def resolve_and_query_data(
    flowRef: str,
    filters: dict[str, Any],
    startPeriod: Optional[str] = None,
    endPeriod: Optional[str] = None,
    lastNObservations: Optional[int] = None,
    labels: Optional[str] = "name",
    resultShape: str = "latest_single_value",
) -> dict[str, Any]:
    """
    Validate a query, try one hierarchy-based aggregate fallback when needed, and then return a shaped result.
    This is intended for common user-facing questions that expect one compact answer rather than raw SDMX payloads.

    Use this only after the subject/indicator dimension has already been resolved to a concrete code
    and a suitable flowRef has already been chosen. Do not use this as the first discovery step for
    topical questions such as stunting or wasting.
    """
    if not filters:
        raise ValueError("filters must include at least one dimension value.")
    allow_unbounded_time = (resultShape or "").strip().lower() in {"compact_series", "topline_summary"}

    validation = await _validate_query_scope_impl(
        flowRef=flowRef,
        filters=filters,
        startPeriod=startPeriod,
        endPeriod=endPeriod,
        lastNObservations=None if allow_unbounded_time and not (startPeriod and endPeriod) else lastNObservations,
        labels=labels,
    )
    if validation.get("status") == "resolved":
        result = await _execute_query_data(
            flowRef=flowRef,
            filters=filters,
            startPeriod=startPeriod,
            endPeriod=endPeriod,
            lastNObservations=None if allow_unbounded_time and not (startPeriod and endPeriod) else lastNObservations,
            format="csv",
            labels=labels,
            resultShape=resultShape,
            allowUnboundedTime=allow_unbounded_time,
        )
        return {
            "status": "resolved",
            "resolutionPath": "direct",
            "validation": validation,
            "result": _page_raw_csv(result, reserve=_serialized_chars(validation) + 100),
        }

    single_value_dimensions = []
    for raw_dimension, raw_value in filters.items():
        tokens = _selection_tokens(raw_value)
        if len(tokens) == 1:
            single_value_dimensions.append((str(raw_dimension).upper(), tokens[0]))

    fallback_attempts: list[dict[str, Any]] = []
    for dimension_id, code in single_value_dimensions:
        fallback = await _resolve_dimension_fallback_impl(
            flowRef=flowRef,
            dimension=dimension_id,
            code=code,
            filters=filters,
            startPeriod=startPeriod,
            endPeriod=endPeriod,
            lastNObservations=None if allow_unbounded_time and not (startPeriod and endPeriod) else lastNObservations,
            labels=labels,
        )
        fallback_attempts.append(fallback)
        if fallback.get("status") != "retry_with_members":
            continue
        retry_plan = fallback.get("retryPlan") or {}
        retry_filters = retry_plan.get("filters")
        if not isinstance(retry_filters, dict):
            continue
        result = await _execute_query_data(
            flowRef=flowRef,
            filters=retry_filters,
            startPeriod=startPeriod,
            endPeriod=endPeriod,
            lastNObservations=None if allow_unbounded_time and not (startPeriod and endPeriod) else lastNObservations,
            format="csv",
            labels=labels,
            resultShape=resultShape,
            allowUnboundedTime=allow_unbounded_time,
        )
        return {
            "status": "resolved_with_fallback",
            "resolutionPath": "member_fallback",
            "validation": validation,
            "fallback": fallback,
            "result": _page_raw_csv(result, reserve=_serialized_chars([validation, fallback]) + 100),
        }

    return {
        "status": "unresolved",
        "resolutionPath": "direct_failed",
        "validation": validation,
        "fallbackAttempts": fallback_attempts,
        "assistant_guidance": (
            "The direct query did not resolve, and no single hierarchy-based fallback path produced a retry plan. "
            "Do not guess a single value."
        ),
    }
