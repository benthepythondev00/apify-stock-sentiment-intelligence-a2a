#!/usr/bin/env python3
"""A2A v1.0 Agent Card and JSON-RPC server for the Stock Sentiment Intelligence Apify Actor.

Serves the Agent-to-Agent discovery files and a working JSON-RPC 2.0 binding that
executes the public Apify Actor benthepythondev/stock-sentiment-intelligence and returns
normalized Reddit stock and crypto sentiment rows (and a deterministic result summary)
as A2A task artifacts.

Routes:
    GET  /.well-known/agent-card.json   A2A v1.0 AgentCard
    GET  /.well-known/agents.json       agents.json catalog (array of agents)
    POST /a2a                           A2A JSON-RPC 2.0 binding
    GET  /health                        health check
    GET  /                              endpoint index

Environment:
    APIFY_TOKEN          Apify API token used to run the Actor (required for requests)
    A2A_PUBLIC_URL       public origin for advertised URLs, e.g. https://agent.example.com
    APIFY_BASE_URL       override the Apify API base (default https://api.apify.com)
    A2A_ACTOR_ID         override the Actor id (default benthepythondev~stock-sentiment-intelligence)
    A2A_BEARER_TOKEN     when set, POST /a2a requires Authorization: Bearer <token>
    A2A_RUN_TIMEOUT      seconds to wait for an Actor run (default 240)
"""
from __future__ import annotations

import argparse
import base64
import copy
import hashlib
import hmac
import json
import math
import os
import pathlib
import re
import sys
import threading
import time
import uuid
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlparse
from urllib.request import Request, urlopen

ROOT = pathlib.Path(__file__).resolve().parent
CARD_PATH = ROOT / "agent-card.json"
AGENTS_PATH = ROOT / "agents.json"

PRODUCT_URL = "https://apify.com/benthepythondev/stock-sentiment-intelligence"
DEFAULT_ACTOR = "benthepythondev~stock-sentiment-intelligence"
DEFAULT_APIFY_BASE = "https://api.apify.com"
A2A_VERSION = "1.0"
MAX_BODY_BYTES = 1_000_000
MAX_TASKS = 500
MIN_RESULTS = 1
MAX_RESULTS = 500
DEFAULT_MAX_RESULTS = 10
MAX_TICKERS = 50
MAX_TICKER_LENGTH = 10

FILTERS = (
    "all-stocks",
    "all-crypto",
    "wallstreetbets",
    "stocks",
    "investing",
    "cryptocurrency",
    "pennystocks",
    "options",
    "daytrading",
    "robinhood",
    "stockmarket",
)
DEFAULT_FILTER = "all-stocks"
DEFAULT_SOURCES = ("wallstreetbets", "stocks", "investing")

SKILL_TRENDING = "stock.trending"
SKILL_TICKERS = "stock.tickers"
SKILL_MULTI_SOURCE = "stock.multi_source"
SKILL_SUMMARY = "stock.sentiment_summary"
SKILL_IDS = (SKILL_TRENDING, SKILL_TICKERS, SKILL_MULTI_SOURCE, SKILL_SUMMARY)
MODES = ("trending", "specific_tickers", "multi_source")

MODE_FIELDS = {
    "trending": ("filterType", "maxResults", "includeCrypto"),
    "specific_tickers": ("tickers",),
    "multi_source": ("sources", "maxResults"),
}

_TICKER_TOKEN_RE = re.compile(r"^[A-Z0-9][A-Z0-9.-]{0,9}$")

TERMINAL_STATES = {
    "TASK_STATE_COMPLETED",
    "TASK_STATE_FAILED",
    "TASK_STATE_CANCELED",
    "TASK_STATE_REJECTED",
}
TASK_STATES = {
    "TASK_STATE_SUBMITTED",
    "TASK_STATE_WORKING",
    "TASK_STATE_COMPLETED",
    "TASK_STATE_FAILED",
    "TASK_STATE_CANCELED",
    "TASK_STATE_REJECTED",
    "TASK_STATE_INPUT_REQUIRED",
    "TASK_STATE_AUTH_REQUIRED",
}


def _now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


class A2AError(Exception):
    def __init__(self, code: int, message: str, reason: str = "", metadata: dict | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.reason = reason
        self.metadata = metadata or {}


class InvalidParams(A2AError):
    def __init__(self, message: str, metadata: dict | None = None):
        super().__init__(-32602, message, "INVALID_PARAMS", metadata)


class ConfigError(Exception):
    pass


class ApifyRunError(Exception):
    pass


class TaskCanceled(Exception):
    def __init__(self, run_id: str = ""):
        super().__init__("task canceled")
        self.run_id = run_id


def _rpc_error(rpc_id, code: int, message: str, reason: str = "", metadata: dict | None = None) -> dict:
    err: dict = {"code": code, "message": message}
    if reason:
        err["data"] = [
            {
                "@type": "type.googleapis.com/google.rpc.ErrorInfo",
                "reason": reason,
                "domain": "a2a-protocol.org",
                "metadata": metadata or {},
            }
        ]
    return {"jsonrpc": "2.0", "id": rpc_id, "error": err}


def _agent_message(text: str, task_id: str, context_id: str) -> dict:
    return {
        "messageId": uuid.uuid4().hex,
        "role": "ROLE_AGENT",
        "taskId": task_id,
        "contextId": context_id,
        "parts": [{"text": text, "mediaType": "text/plain"}],
    }


# ---- Input parsing ------------------------------------------------------------------------------------------------

_TICKER_STOPWORDS = {
    "A", "AI", "ALL", "AM", "AND", "APIFY", "ARE", "AUD", "BUY", "CAD",
    "CEO", "CRYPTO", "CSV", "CURRENT", "DOWN", "EPS", "ETF", "ETFS", "ET", "EU", "EUR",
    "FAQ", "FETCH", "FIND", "FOR", "FROM", "GBP", "GDP", "GET", "GIVE", "HOLD", "HOT",
    "I", "IN", "IPO", "IS", "JSON", "JPY", "LIST", "LIVE", "LOOK", "MENTIONS", "MORE",
    "MOST", "NEW", "NOW", "NYSE", "OF", "OK", "ON", "OPTIONS", "OR", "PE", "PLEASE",
    "REDDIT", "REPORT", "RIGHT", "RSS", "SEC", "SELL", "SHOW", "STOCK", "STOCKS",
    "SUMMARISE", "SUMMARIZE", "THE", "TICKER", "TICKERS", "TO", "TODAY", "TOP",
    "TRENDING", "UK", "UP", "UPVOTES", "URL", "US", "USD", "VS", "WHAT", "WHICH",
    "WSB", "A2A", "ACROSS", "ANALYSE", "ANALYZE", "COMPARE", "GAINING", "LOSING",
    "SUBJECT", "ABOUT", "AROUND", "BETWEEN", "INTO", "LIKE", "USING", "WITH",
}

_NOT_TICKER_WORDS = _TICKER_STOPWORDS | {
    "SENTIMENT", "STOCK", "STOCKS", "CRYPTO", "DATA", "NEWS", "REDDIT", "FROM",
    "WITH", "WITHOUT", "ACROSS", "BETWEEN", "INTO", "AROUND", "ABOUT", "LIKE",
    "USING", "RIGHT", "NOW", "TODAY", "CURRENTLY", "PLEASE", "LOOKUP",
}

_COUNT_PATTERNS = (
    re.compile(
        r"\b(?:top|first|latest|limit(?:\s+to)?|max(?:imum)?(?:\s+(?:results?|stocks?|tickers?|rows?|items?|records?))?(?:\s+of)?|maxResults)"
        r"\s*[:=]?\s*(\d{1,4})\b",
        re.IGNORECASE,
    ),
    re.compile(
        r"\b(\d{1,4})\s+(?:(?:recent|latest|newest|top|first|trending|hot|popular|crypto|stock|reddit)\s+){0,3}"
        r"(?:stocks?|tickers?|results?|rows?|items?|records?|coins?)\b",
        re.IGNORECASE,
    ),
)

# One left-to-right scan over community and aggregation keywords. Longer phrases first.
_COMMUNITY_RE = re.compile(
    r"(?P<rsub>r/(?:wallstreetbets|stocks|investing|cryptocurrency|pennystocks|options|daytrading|robinhood|stockmarket))\b"
    r"|\b(?P<all_stocks>all[\s-]?stocks)\b"
    r"|\b(?P<all_crypto>all[\s-]?crypto)\b"
    r"|\b(?P<wallstreetbets>wall\s*street\s*bets|wallstreetbets|wsb)\b"
    r"|\b(?P<pennystocks>pennystocks|penny\s+stocks?)\b"
    r"|\b(?P<daytrading>day\s*trading|daytrading)\b"
    r"|\b(?P<stockmarket>stock\s*market|stockmarket)\b"
    r"|\b(?P<robinhood>robinhood)\b"
    r"|\b(?P<cryptocurrency>cryptocurrency|crypto)\b"
    r"|\b(?P<options>options)\b"
    r"|\b(?P<investing>investing)\b",
    re.IGNORECASE,
)
_BARE_STOCKS_RE = re.compile(r"\bstocks\b", re.IGNORECASE)
_LIST_BEFORE_RE = re.compile(r"(?:across|from|compare|comparison|between|and|,|;|/)\s*$", re.IGNORECASE)
_LIST_AFTER_RE = re.compile(r"^\s*(?:,|;|/|\band\b)", re.IGNORECASE)
_INCLUDE_CRYPTO_BEFORE_RE = re.compile(r"\b(?:with|include|includes|including|add|adding)\s+(?:top\s+)?$", re.IGNORECASE)

_CASHTAG_RE = re.compile(r"\$([A-Za-z][A-Za-z0-9.\-]{0,9})\b")
_CAPS_TICKER_RE = re.compile(r"\b([A-Z]{1,5}(?:\.[A-Z]{1,2})?)\b")
_AFTER_TICKERS_RE = re.compile(
    r"\btickers?\b\s*(?:[:=]|for|is|are|of)?\s*([A-Za-z0-9$.\-]+(?:\s*(?:,|/|&|\band\b)\s*[A-Za-z0-9$.\-]+)*)",
    re.IGNORECASE,
)


def _maybe_json(text: str):
    text = (text or "").strip()
    if not text or text[0] not in "[{":
        return None
    try:
        return json.loads(text)
    except ValueError:
        return None


def _community_token(match: re.Match) -> str:
    groups = match.groupdict()
    if groups.get("rsub"):
        return match.group("rsub")[2:].lower()
    raw = match.group(0).lower().strip()
    if groups.get("all_stocks"):
        return "all-stocks"
    if groups.get("all_crypto"):
        return "all-crypto"
    if groups.get("wallstreetbets"):
        return "wallstreetbets"
    if groups.get("pennystocks"):
        return "pennystocks"
    if groups.get("daytrading"):
        return "daytrading"
    if groups.get("stockmarket"):
        return "stockmarket"
    if groups.get("robinhood"):
        return "robinhood"
    if groups.get("cryptocurrency"):
        return "cryptocurrency" if raw == "cryptocurrency" else "all-crypto"
    if groups.get("options"):
        return "options"
    if groups.get("investing"):
        return "investing"
    return "stocks"


def _extract_communities(text: str) -> list[str]:
    items: list[tuple[int, str]] = []
    occupied: list[tuple[int, int]] = []
    for match in _COMMUNITY_RE.finditer(text or ""):
        token = _community_token(match)
        if token == "all-crypto":
            before = (text or "")[max(0, match.start() - 24) : match.start()]
            if _INCLUDE_CRYPTO_BEFORE_RE.search(before):
                continue
        items.append((match.start(), token))
        if match.groupdict().get("rsub"):
            occupied.append(match.span())
    # Bare "stocks" is a community only inside a comparison list, not in "trending stocks".
    for match in _BARE_STOCKS_RE.finditer(text or ""):
        if any(start <= match.start() < end for start, end in occupied):
            continue
        before = (text or "")[max(0, match.start() - 24) : match.start()]
        after = (text or "")[match.end() : match.end() + 24]
        if _LIST_BEFORE_RE.search(before) or _LIST_AFTER_RE.search(after):
            items.append((match.start(), "stocks"))
    items.sort(key=lambda item: item[0])
    out: list[str] = []
    for _, token in items:
        if token not in out:
            out.append(token)
    return out


def _normalize_text_ticker(token: str) -> str | None:
    clean = token.strip().rstrip(".,;:!?")
    if clean.startswith("$"):
        clean = clean[1:]
    clean = clean.upper()
    if not clean or len(clean) > MAX_TICKER_LENGTH or not _TICKER_TOKEN_RE.fullmatch(clean):
        return None
    return clean


def _extract_tickers(text: str) -> list[str]:
    found: list[tuple[int, str]] = []
    for match in _CASHTAG_RE.finditer(text or ""):
        token = _normalize_text_ticker(match.group(1))
        if token:
            found.append((match.start(), token))
    for match in _CAPS_TICKER_RE.finditer(text or ""):
        raw = match.group(1)
        if raw.upper() in _TICKER_STOPWORDS:
            continue
        token = _normalize_text_ticker(raw)
        if token:
            found.append((match.start(), token))
    for match in _AFTER_TICKERS_RE.finditer(text or ""):
        base = match.start(1)
        for offset_match in re.finditer(r"[A-Za-z0-9$.\-]+", match.group(1)):
            raw = offset_match.group(0)
            upper = raw.upper()
            if raw.upper() in _NOT_TICKER_WORDS or raw.lower() in {"sentiment", "sentiment", "ticker", "tickers", "lookup", "stock", "stocks", "crypto", "data", "news", "reddit"}:
                continue
            if raw.startswith("$") or raw == raw.upper():
                token = _normalize_text_ticker(raw)
                if token:
                    found.append((base + offset_match.start(), token))
    found.sort(key=lambda item: item[0])
    out: list[str] = []
    for _, token in found:
        if token not in out:
            out.append(token)
    return out


def _parse_text(text: str) -> dict:
    """Deterministically extract Actor input from a plain-text request."""
    out: dict = {}
    best_pos: int | None = None
    for pattern in _COUNT_PATTERNS:
        for match in pattern.finditer(text or ""):
            if best_pos is None or match.start() < best_pos:
                best_pos = match.start()
                out["maxResults"] = int(match.group(1))
            break
    communities = _extract_communities(text)
    if communities:
        out["filterType"] = communities[0]
        if len(communities) >= 2 or _wants_multi_source(text):
            out["sources"] = communities
    tickers = _extract_tickers(text)
    if tickers:
        out["tickers"] = tickers
    low = (text or "").lower()
    if re.search(r"\b(include|add|with)\s+(?:top\s+)?crypto\b", low) and "all-crypto" not in communities:
        out["includeCrypto"] = True
    return out


def _wants_summary(text: str) -> bool:
    low = (text or "").lower()
    keywords = (
        "summary",
        "summarize",
        "summarise",
        "statistics",
        "stats",
        "breakdown",
        "analysis",
        "analyze",
        "analyse",
        "report",
        "overview",
        "distribution",
        "average",
        "mean",
        "median",
        "top movers",
        "top gainer",
        "top loser",
        "biggest gainer",
        "biggest loser",
        "most mentions",
        "how many",
        "sentiment signals",
        "sentiment breakdown",
        "which tickers",
        "bullish vs bearish",
        "momentum leaders",
        "share of mentions",
    )
    return any(k in low for k in keywords)


def _wants_multi_source(text: str) -> bool:
    low = (text or "").lower()
    if any(
        k in low
        for k in (
            "multi-source",
            "multi source",
            "multiple sources",
            "side by side",
            "compare",
            "comparison",
            "across",
        )
    ):
        return True
    return len(_extract_communities(text)) >= 2


def _text_keys_for(skill: str) -> set[str]:
    if skill == SKILL_SUMMARY:
        return {"mode", "filterType", "tickers", "sources", "maxResults", "includeCrypto"}
    if skill == SKILL_TICKERS:
        return {"tickers"}
    if skill == SKILL_MULTI_SOURCE:
        return {"sources", "maxResults"}
    return {"filterType", "maxResults", "includeCrypto"}


def parse_intent(message: dict) -> tuple[str, dict]:
    """Return (skill_id, raw_input) from an A2A Message."""
    data: dict = {}
    texts: list[str] = []
    for part in message.get("parts") or []:
        if not isinstance(part, dict):
            continue
        if isinstance(part.get("data"), dict):
            data.update(part["data"])
        elif isinstance(part.get("text"), str):
            texts.append(part["text"])
    text = " ".join(texts).strip()

    skill = data.pop("skill", None) or data.pop("skillId", None)
    if isinstance(data.get("arguments"), dict):
        args = dict(data.pop("arguments"))
        args.pop("skill", None)
        args.update({k: v for k, v in data.items() if k != "arguments"})
        data = args
    elif isinstance(data.get("input"), dict):
        args = dict(data.pop("input"))
        args.pop("skill", None)
        args.update({k: v for k, v in data.items() if k != "input"})
        data = args

    parsed_text: dict = {}
    if text:
        parsed = _maybe_json(text)
        if isinstance(parsed, dict):
            if isinstance(parsed.get("skill"), str) and not skill:
                skill = parsed.pop("skill")
            parsed_text = parsed
        else:
            parsed_text = _parse_text(text)

    peek = dict(parsed_text)
    peek.update(data)
    text_tickers = _extract_tickers(text) if text else []
    if skill is None:
        if text and _wants_summary(text):
            skill = SKILL_SUMMARY
        elif text_tickers or "tickers" in peek:
            skill = SKILL_TICKERS
        elif _wants_multi_source(text) or "sources" in peek:
            skill = SKILL_MULTI_SOURCE
        else:
            skill = SKILL_TRENDING
    if not isinstance(skill, str) or skill not in SKILL_IDS:
        raise InvalidParams(
            f"unknown skill: {skill!r}; supported skills: {', '.join(SKILL_IDS)}",
            {"skill": str(skill)},
        )
    allowed_text_keys = _text_keys_for(skill)
    if skill == SKILL_SUMMARY:
        explicit_mode = data.get("mode")
        if explicit_mode == "specific_tickers" or (explicit_mode is None and "tickers" in data):
            allowed_text_keys = {"tickers"}
        elif explicit_mode == "multi_source" or (explicit_mode is None and "sources" in data):
            allowed_text_keys = {"sources", "maxResults"}
        elif explicit_mode == "trending":
            allowed_text_keys = {"filterType", "maxResults", "includeCrypto"}
        elif "tickers" in parsed_text:
            allowed_text_keys = {"tickers"}
        elif "sources" in parsed_text:
            allowed_text_keys = {"sources", "maxResults"}
        else:
            allowed_text_keys = {"filterType", "maxResults", "includeCrypto"}
    filtered_text = {k: v for k, v in parsed_text.items() if k in allowed_text_keys}
    merged = dict(filtered_text)
    merged.update(data)
    return skill, merged


def _coerce_int(value, field: str) -> int:
    if isinstance(value, bool):
        raise InvalidParams(f"{field} must be an integer", {"field": field})
    if isinstance(value, int):
        return value
    if isinstance(value, str) and re.fullmatch(r"[+-]?\d+", value.strip()):
        return int(value.strip())
    raise InvalidParams(f"{field} must be an integer", {"field": field})


def _coerce_bool(value, field: str) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        low = value.strip().lower()
        if low in ("true", "1", "yes"):
            return True
        if low in ("false", "0", "no"):
            return False
    raise InvalidParams(f"{field} must be a boolean", {"field": field})


def _normalize_filter(value) -> str:
    if value is None:
        return DEFAULT_FILTER
    if not isinstance(value, str):
        raise InvalidParams(
            f"filterType must be one of: {', '.join(FILTERS)}",
            {"field": "filterType", "allowed": list(FILTERS)},
        )
    clean = value.strip().lower()
    if clean not in FILTERS:
        raise InvalidParams(
            f"filterType must be one of: {', '.join(FILTERS)}",
            {"field": "filterType", "allowed": list(FILTERS), "value": value},
        )
    return clean


def _coerce_tickers(value) -> list[str]:
    if value is None:
        raise InvalidParams("tickers is required for specific ticker lookups", {"field": "tickers"})
    if isinstance(value, str):
        parts = [p for p in re.split(r"[\s,;]+", value.strip()) if p]
    elif isinstance(value, list):
        parts = []
        for idx, item in enumerate(value):
            if not isinstance(item, str):
                raise InvalidParams(f"tickers[{idx}] must be a string", {"field": "tickers"})
            parts.extend(p for p in re.split(r"[\s,;]+", item.strip()) if p)
    else:
        raise InvalidParams("tickers must be an array of strings or a comma-separated string", {"field": "tickers"})

    out: list[str] = []
    for part in parts:
        token = _normalize_text_ticker(part)
        if not token:
            raise InvalidParams(
                f"invalid ticker: {part!r}; use 1 to {MAX_TICKER_LENGTH} letters, digits, '.' or '-'",
                {"field": "tickers"},
            )
        if token not in out:
            out.append(token)
    if not out:
        raise InvalidParams("tickers must contain at least one symbol", {"field": "tickers"})
    if len(out) > MAX_TICKERS:
        raise InvalidParams(
            f"tickers may contain at most {MAX_TICKERS} symbols",
            {"field": "tickers", "max": MAX_TICKERS},
        )
    return out


def _coerce_sources(value) -> list[str]:
    if value is None:
        return list(DEFAULT_SOURCES)
    if isinstance(value, str):
        parts = [p for p in re.split(r"[\s,;]+", value.strip()) if p]
    elif isinstance(value, list):
        parts = []
        for idx, item in enumerate(value):
            if not isinstance(item, str):
                raise InvalidParams(f"sources[{idx}] must be a string", {"field": "sources"})
            parts.extend(p for p in re.split(r"[\s,;]+", item.strip()) if p)
    else:
        raise InvalidParams("sources must be an array of strings or a comma-separated string", {"field": "sources"})

    out: list[str] = []
    for part in parts:
        token = part.strip().lower()
        if token.startswith("r/"):
            token = token[2:]
        if token not in FILTERS:
            raise InvalidParams(
                f"unknown source: {part!r}; allowed sources: {', '.join(FILTERS)}",
                {"field": "sources", "allowed": list(FILTERS)},
            )
        if token not in out:
            out.append(token)
    if not out:
        raise InvalidParams("sources must contain at least one community", {"field": "sources"})
    return out


def build_actor_input(raw: dict, skill: str | None = None) -> dict:
    if not isinstance(raw, dict):
        raise InvalidParams("input must be a JSON object")
    data = dict(raw)
    explicit_mode = data.pop("mode", None)
    if explicit_mode is not None:
        if not isinstance(explicit_mode, str) or explicit_mode not in MODES:
            raise InvalidParams(
                f"mode must be one of: {', '.join(MODES)}",
                {"field": "mode", "allowed": list(MODES)},
            )

    skill_mode = {
        SKILL_TRENDING: "trending",
        SKILL_TICKERS: "specific_tickers",
        SKILL_MULTI_SOURCE: "multi_source",
    }.get(skill or "")
    if skill == SKILL_SUMMARY:
        if explicit_mode:
            mode = explicit_mode
        elif "tickers" in data:
            mode = "specific_tickers"
        elif "sources" in data:
            mode = "multi_source"
        else:
            mode = "trending"
    elif skill_mode:
        mode = skill_mode
        if explicit_mode is not None and explicit_mode != mode:
            raise InvalidParams(
                f"mode {explicit_mode!r} does not match skill {skill!r}",
                {"field": "mode", "skill": skill, "mode": explicit_mode},
            )
    else:
        if explicit_mode:
            mode = explicit_mode
        elif "tickers" in data:
            mode = "specific_tickers"
        elif "sources" in data:
            mode = "multi_source"
        else:
            mode = "trending"

    allowed = MODE_FIELDS[mode]
    unknown = [k for k in data if k not in allowed]
    if unknown:
        raise InvalidParams(
            f"unknown input field(s) for {mode} mode: {', '.join(sorted(map(str, unknown)))}",
            {"allowed": list(allowed), "mode": mode},
        )

    if mode == "specific_tickers":
        return {"mode": "specific_tickers", "tickers": _coerce_tickers(data.get("tickers"))}

    raw_value = data.get("maxResults")
    if raw_value is None:
        raw_value = DEFAULT_MAX_RESULTS
    max_results = _coerce_int(raw_value, "maxResults")
    if max_results < MIN_RESULTS or max_results > MAX_RESULTS:
        raise InvalidParams(
            f"maxResults must be an integer from {MIN_RESULTS} to {MAX_RESULTS}",
            {"field": "maxResults", "min": MIN_RESULTS, "max": MAX_RESULTS, "value": max_results},
        )

    if mode == "trending":
        return {
            "mode": "trending",
            "filterType": _normalize_filter(data.get("filterType")),
            "maxResults": max_results,
            "includeCrypto": _coerce_bool(data.get("includeCrypto", False), "includeCrypto"),
        }
    return {
        "mode": "multi_source",
        "sources": _coerce_sources(data.get("sources")),
        "maxResults": max_results,
    }


# ---- Deterministic aggregation over returned rows ------------------------------------------------------------------

CORE_ROW_FIELDS = (
    "ticker",
    "name",
    "rank",
    "mentions_24h",
    "upvotes_24h",
    "rank_24h_ago",
    "mentions_24h_ago",
    "mention_change_pct",
    "rank_change",
    "engagement_ratio",
    "sentiment_signal",
    "source",
    "scraped_at",
)
NUMERIC_ROW_FIELDS = (
    "mentions_24h",
    "upvotes_24h",
    "mentions_24h_ago",
    "mention_change_pct",
    "rank_change",
    "engagement_ratio",
)
SENTIMENT_ORDER = (
    "STRONG_BULLISH",
    "BULLISH",
    "NEUTRAL",
    "BEARISH",
    "STRONG_BEARISH",
    "NOT_FOUND",
)


def _num(value):
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        value = float(value)
        return value if math.isfinite(value) else None
    if isinstance(value, str):
        try:
            num = float(value.replace(",", "."))
        except ValueError:
            return None
        return num if math.isfinite(num) else None
    return None


def _is_missing(value) -> bool:
    if value is None:
        return True
    if isinstance(value, str):
        return not value.strip()
    if isinstance(value, (list, dict)):
        return len(value) == 0
    return False


def _mean(values: list[float], digits: int = 4) -> float | None:
    if not values:
        return None
    return round(sum(values) / len(values), digits)


def summarize_sentiment(items: list) -> dict:
    rows = [r for r in items if isinstance(r, dict)]
    result_count = len(rows)

    source_counts: Counter = Counter()
    sentiment_counts: Counter = Counter()
    numeric_values: dict[str, list[float]] = {field: [] for field in NUMERIC_ROW_FIELDS}
    missing: Counter = Counter()
    not_found_tickers: list[str] = []
    mention_rows: list[tuple[float, str, dict]] = []
    momentum_rows: list[tuple[float, str, dict]] = []
    first_result = None

    for row in rows:
        source = str(row.get("source") or "").strip() or "unknown"
        source_counts[source] += 1

        signal = str(row.get("sentiment_signal") or "").strip().upper() or "UNKNOWN"
        sentiment_counts[signal] += 1
        ticker = str(row.get("ticker") or "").strip().upper()

        for field in NUMERIC_ROW_FIELDS:
            value = _num(row.get(field))
            if value is not None:
                numeric_values[field].append(value)

        if first_result is None:
            first_result = {field: row.get(field) for field in CORE_ROW_FIELDS}
        for field in CORE_ROW_FIELDS:
            if _is_missing(row.get(field)):
                missing[field] += 1

        if signal == "NOT_FOUND":
            if ticker and ticker not in not_found_tickers:
                not_found_tickers.append(ticker)
            continue

        mentions = _num(row.get("mentions_24h"))
        if ticker and mentions is not None:
            mention_rows.append((mentions, ticker, row))
        change = _num(row.get("mention_change_pct"))
        if ticker and change is not None:
            momentum_rows.append((change, ticker, row))

    sources = [
        {
            "source": key,
            "results": count,
            "share": round(count / result_count, 4) if result_count else None,
        }
        for key, count in sorted(source_counts.items(), key=lambda kv: (-kv[1], str(kv[0]).lower(), str(kv[0])))
    ]

    ordered_signals = [k for k in SENTIMENT_ORDER if k in sentiment_counts]
    ordered_signals += sorted(k for k in sentiment_counts if k not in SENTIMENT_ORDER)
    sentiment_signals = {key: sentiment_counts[key] for key in ordered_signals}

    totals = {
        field: round(sum(numeric_values[field]), 4) if numeric_values[field] else 0
        for field in ("mentions_24h", "upvotes_24h", "mentions_24h_ago")
    }
    averages = {
        field: {
            "count": len(numeric_values[field]),
            "mean": _mean(numeric_values[field]),
        }
        for field in NUMERIC_ROW_FIELDS
    }

    def _digest(row: dict, fields: tuple[str, ...]) -> dict:
        return {field: row.get(field) for field in fields}

    mention_rows.sort(key=lambda item: (-item[0], item[1]))
    top_tickers = [
        _digest(row, ("ticker", "name", "mentions_24h", "mention_change_pct", "sentiment_signal", "source"))
        for _, _, row in mention_rows[:5]
    ]

    gainers = sorted(momentum_rows, key=lambda item: (-item[0], item[1]))
    losers = sorted(momentum_rows, key=lambda item: (item[0], item[1]))
    momentum_fields = ("ticker", "mention_change_pct", "sentiment_signal", "source")
    top_gainers = [_digest(row, momentum_fields) for _, _, row in gainers[:5]]
    top_losers = [_digest(row, momentum_fields) for _, _, row in losers[:5]]

    return {
        "result_count": result_count,
        "sources": sources,
        "sentiment_signals": sentiment_signals,
        "totals": totals,
        "averages": averages,
        "top_tickers_by_mentions": top_tickers,
        "top_gainers": top_gainers,
        "top_losers": top_losers,
        "not_found": {"count": sum(1 for row in rows if str(row.get("sentiment_signal") or "").strip().upper() == "NOT_FOUND"), "tickers": sorted(not_found_tickers)},
        "missing_fields": {field: missing[field] for field in sorted(missing)},
        "first_result": first_result,
        "note": (
            "Computed only from the rows returned by the Stock Sentiment Intelligence run. Totals sum numeric "
            "mentions_24h, upvotes_24h and mentions_24h_ago values; averages report count and mean over numeric "
            "values only; source shares divide by result_count; top_tickers_by_mentions ranks up to 5 rows by "
            "mentions_24h descending; top_gainers ranks up to 5 rows by mention_change_pct descending and "
            "top_losers by mention_change_pct ascending; rows with sentiment_signal NOT_FOUND are counted in "
            "not_found and excluded from mentions and momentum rankings; missing_fields counts core output fields "
            "with at least one null or empty value. No figure is estimated or invented."
        ),
    }


# ---- Apify API client ----------------------------------------------------------------------------------------------


class ApifyClient:
    def __init__(
        self,
        token: str | None = None,
        base_url: str | None = None,
        actor: str | None = None,
        timeout: float | None = None,
        poll_interval: float = 1.0,
    ):
        self.token = (token if token is not None else os.environ.get("APIFY_TOKEN", "")).strip()
        self.base_url = (base_url or os.environ.get("APIFY_BASE_URL") or DEFAULT_APIFY_BASE).rstrip("/")
        self.actor = actor or os.environ.get("A2A_ACTOR_ID") or DEFAULT_ACTOR
        if timeout is None:
            try:
                timeout = float(os.environ.get("A2A_RUN_TIMEOUT", "240"))
            except ValueError:
                timeout = 240.0
        self.timeout = timeout
        self.poll_interval = poll_interval

    def _request(self, method: str, path: str, payload: dict | None = None) -> dict:
        if not self.token:
            raise ConfigError(
                "APIFY_TOKEN is not set on the server; add it to the environment and restart so the agent can run the Actor."
            )
        query = urlencode({"token": self.token})
        url = f"{self.base_url}{path}?{query}"
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        headers = {"Accept": "application/json", "User-Agent": "stock-sentiment-a2a/1.0"}
        if data is not None:
            headers["Content-Type"] = "application/json"
        request = Request(url, data=data, method=method, headers=headers)
        try:
            with urlopen(request, timeout=30) as response:
                body = response.read()
        except HTTPError as exc:
            detail = ""
            try:
                detail = exc.read().decode("utf-8", "replace")[:300]
            except Exception:
                pass
            raise ApifyRunError(f"Apify API returned HTTP {exc.code}: {detail or exc.reason}") from None
        except (URLError, TimeoutError, OSError) as exc:
            raise ApifyRunError(f"Apify API request failed: {exc}") from None
        try:
            return json.loads(body.decode("utf-8"))
        except ValueError:
            raise ApifyRunError("Apify API returned a non-JSON response") from None

    def start_run(self, actor_input: dict) -> dict:
        result = self._request("POST", f"/v2/acts/{quote(self.actor, safe='~')}/runs", actor_input)
        data = result.get("data") if isinstance(result, dict) else None
        if not isinstance(data, dict) or not data.get("id"):
            raise ApifyRunError("Apify API did not return a run object")
        return data

    def get_run(self, run_id: str) -> dict:
        result = self._request("GET", f"/v2/actor-runs/{quote(run_id)}")
        return result.get("data") or {}

    def abort_run(self, run_id: str) -> dict:
        result = self._request("POST", f"/v2/actor-runs/{quote(run_id)}/abort")
        return result.get("data") or {}

    def dataset_items(self, dataset_id: str, limit: int = 1000) -> list:
        query = urlencode({"token": self.token, "clean": "true", "limit": str(limit)})
        url = f"{self.base_url}/v2/datasets/{quote(dataset_id)}/items?{query}"
        request = Request(url, method="GET", headers={"Accept": "application/json", "User-Agent": "stock-sentiment-a2a/1.0"})
        try:
            with urlopen(request, timeout=60) as response:
                payload = json.loads(response.read().decode("utf-8"))
        except HTTPError as exc:
            raise ApifyRunError(f"Apify dataset request returned HTTP {exc.code}") from None
        except (URLError, TimeoutError, OSError, ValueError) as exc:
            raise ApifyRunError(f"Apify dataset request failed: {exc}") from None
        return payload if isinstance(payload, list) else []

    def run_and_collect(self, actor_input: dict, cancel_event: threading.Event | None = None, on_run=None) -> tuple[dict, list]:
        run = self.start_run(actor_input)
        run_id = run["id"]
        if on_run:
            on_run(run)
        deadline = time.time() + self.timeout
        while True:
            if cancel_event is not None and cancel_event.is_set():
                try:
                    self.abort_run(run_id)
                except Exception:
                    pass
                raise TaskCanceled(run_id)
            status = run.get("status")
            if status == "SUCCEEDED":
                break
            if status in {"FAILED", "ABORTED", "TIMED-OUT"}:
                detail = run.get("statusMessage") or status
                raise ApifyRunError(f"Actor run {run_id} ended with {status}: {detail}")
            if time.time() > deadline:
                try:
                    self.abort_run(run_id)
                except Exception:
                    pass
                raise ApifyRunError(f"Actor run {run_id} did not finish within {int(self.timeout)} seconds")
            time.sleep(self.poll_interval)
            run = self.get_run(run_id)
        dataset_id = run.get("defaultDatasetId")
        if not dataset_id:
            raise ApifyRunError(f"Actor run {run_id} succeeded without a default dataset")
        raw_items = self.dataset_items(dataset_id, limit=MAX_RESULTS)
        # The Actor pushes a no_results sentinel row when a run returns nothing; never present it as a ticker row.
        items = [
            item
            for item in raw_items
            if not (isinstance(item, dict) and item.get("status") == "no_results" and "ticker" not in item)
        ]
        return run, items


# ---- In-memory task store ------------------------------------------------------------------------------------------


class TaskStore:
    def __init__(self, max_tasks: int = MAX_TASKS):
        self._lock = threading.Lock()
        self._tasks: dict[str, dict] = {}
        self._order: list[str] = []
        self._events: dict[str, threading.Event] = {}
        self._runs: dict[str, str] = {}
        self.max_tasks = max_tasks

    def create(self, context_id: str, message: dict) -> tuple[dict, threading.Event]:
        now = _now()
        task_id = uuid.uuid4().hex
        task = {
            "id": task_id,
            "contextId": context_id,
            "status": {"state": "TASK_STATE_SUBMITTED", "timestamp": now},
            "history": [message],
            "artifacts": [],
        }
        event = threading.Event()
        with self._lock:
            self._tasks[task_id] = task
            self._order.append(task_id)
            self._events[task_id] = event
            while len(self._order) > self.max_tasks:
                old = self._order.pop(0)
                self._tasks.pop(old, None)
                self._events.pop(old, None)
                self._runs.pop(old, None)
        return self._copy(task), event

    def _copy(self, task: dict) -> dict:
        return copy.deepcopy(task)

    def get(self, task_id: str) -> dict | None:
        with self._lock:
            task = self._tasks.get(task_id)
            return self._copy(task) if task else None

    def event(self, task_id: str) -> threading.Event | None:
        with self._lock:
            return self._events.get(task_id)

    def set_run(self, task_id: str, run_id: str) -> None:
        with self._lock:
            self._runs[task_id] = run_id

    def set_state(
        self,
        task_id: str,
        state: str,
        message: dict | None = None,
        artifacts: list | None = None,
        record_history: bool = False,
    ) -> None:
        with self._lock:
            task = self._tasks.get(task_id)
            if not task:
                return
            if task["status"]["state"] in TERMINAL_STATES:
                return
            task["status"]["state"] = state
            task["status"]["timestamp"] = _now()
            if message is not None:
                task["status"]["message"] = message
                if record_history:
                    task["history"].append(message)
            if artifacts is not None:
                task["artifacts"] = artifacts

    def fail(self, task_id: str, text: str) -> None:
        with self._lock:
            task = self._tasks.get(task_id)
            if not task or task["status"]["state"] in TERMINAL_STATES:
                return
            message = _agent_message(text, task_id, task["contextId"])
            task["status"]["state"] = "TASK_STATE_FAILED"
            task["status"]["timestamp"] = _now()
            task["status"]["message"] = message
            task["history"].append(message)

    def cancel(self, task_id: str) -> tuple[dict | None, bool]:
        with self._lock:
            task = self._tasks.get(task_id)
            if not task:
                return None, False
            if task["status"]["state"] in TERMINAL_STATES:
                return self._copy(task), False
            event = self._events.get(task_id)
            if event is not None:
                event.set()
            message = _agent_message("Task canceled by the client.", task_id, task["contextId"])
            task["status"]["state"] = "TASK_STATE_CANCELED"
            task["status"]["timestamp"] = _now()
            task["status"]["message"] = message
            task["history"].append(message)
            return self._copy(task), True

    def list_tasks(self, context_id: str | None, status: str | None, page_size: int, offset: int, history_length: int | None, include_artifacts: bool) -> dict:
        with self._lock:
            tasks = [copy.deepcopy(t) for t in self._tasks.values()]
        tasks.sort(key=lambda t: t["status"].get("timestamp") or "", reverse=True)
        if context_id:
            tasks = [t for t in tasks if t.get("contextId") == context_id]
        if status:
            tasks = [t for t in tasks if t["status"].get("state") == status]
        total = len(tasks)
        page = tasks[offset : offset + page_size]
        rendered = []
        for task in page:
            if history_length is not None:
                if history_length <= 0:
                    task.pop("history", None)
                else:
                    task["history"] = (task.get("history") or [])[-history_length:]
            if not include_artifacts:
                task.pop("artifacts", None)
            rendered.append(task)
        next_offset = offset + page_size
        token = ""
        if next_offset < total:
            token = base64.urlsafe_b64encode(str(next_offset).encode()).decode().rstrip("=")
        return {"tasks": rendered, "nextPageToken": token, "pageSize": page_size, "totalSize": total}


# ---- A2A service ---------------------------------------------------------------------------------------------------


class A2AService:
    def __init__(self, card_template: dict, agents_template: list, client: ApifyClient, store: TaskStore):
        self.card_template = card_template
        self.agents_template = agents_template
        self.client = client
        self.store = store
        self.public_url = ""
        self.bearer_token = ""

    def card_for(self, origin: str) -> dict:
        card = copy.deepcopy(self.card_template)
        interfaces = card.get("supportedInterfaces") or []
        if interfaces:
            interfaces[0]["url"] = origin.rstrip("/") + "/a2a"
        if self.bearer_token:
            card["securitySchemes"] = {
                "bearerAuth": {"httpAuthSecurityScheme": {"scheme": "Bearer"}}
            }
            card["securityRequirements"] = [{"schemes": {"bearerAuth": {"list": []}}}]
        return card

    def agents_for(self, origin: str) -> list:
        clean = origin.rstrip("/")
        catalog = copy.deepcopy(self.agents_template)
        for agent in catalog:
            agent["url"] = clean + "/a2a"
            if "agent_card_url" in agent:
                agent["agent_card_url"] = clean + "/.well-known/agent-card.json"
            if self.bearer_token:
                agent["authentication"] = {"type": "bearer", "header": "Authorization", "scheme": "Bearer"}
        return catalog

    def execute(self, task_id: str, context_id: str, skill: str, actor_input: dict, event: threading.Event) -> None:
        self.store.set_state(
            task_id,
            "TASK_STATE_WORKING",
            _agent_message(
                f"Running Stock Sentiment Intelligence on Apify for {_params_text(actor_input)}.",
                task_id,
                context_id,
            ),
        )
        try:
            run, items = self.client.run_and_collect(
                actor_input, cancel_event=event, on_run=lambda r: self.store.set_run(task_id, r.get("id", ""))
            )
        except TaskCanceled:
            return
        except ConfigError as exc:
            self.store.fail(task_id, str(exc))
            return
        except ApifyRunError as exc:
            self.store.fail(task_id, f"The Stock Sentiment Intelligence run failed: {exc}")
            return
        except Exception as exc:  # keep the task machine-readable on unexpected errors
            self.store.fail(task_id, f"Unexpected server error: {exc}")
            return

        if event.is_set():
            return

        payload = {
            "skill": skill,
            "mode": actor_input.get("mode"),
            "input": actor_input,
            "count": len(items),
            "items": items,
            "runId": run.get("id"),
            "datasetId": run.get("defaultDatasetId"),
            "source": PRODUCT_URL,
        }
        if skill == SKILL_SUMMARY:
            summary = summarize_sentiment(items)
            payload["summary"] = summary
            text = _summary_text(summary, actor_input)
        else:
            text = _data_text(len(items), actor_input)
        artifact = {
            "artifactId": uuid.uuid4().hex,
            "name": "stock-sentiment" if skill != SKILL_SUMMARY else "stock-sentiment-summary",
            "description": (
                "Stock and crypto ticker sentiment rows returned by the Stock Sentiment Intelligence Apify Actor."
                if skill != SKILL_SUMMARY
                else "Deterministic ticker sentiment summary computed from the returned rows."
            ),
            "parts": [
                {"data": payload, "mediaType": "application/json"},
                {"text": text, "mediaType": "text/plain"},
            ],
            "metadata": {
                "provider": "benthepythondev",
                "actor": self.client.actor.replace("~", "/"),
                "product_url": PRODUCT_URL,
                "run_id": run.get("id"),
                "dataset_id": run.get("defaultDatasetId"),
            },
        }
        message = _agent_message(text, task_id, context_id)
        self.store.set_state(task_id, "TASK_STATE_COMPLETED", message, artifacts=[artifact], record_history=True)

    def handle_rpc(self, request: dict, headers: dict) -> dict | None:
        if not isinstance(request, dict):
            raise A2AError(-32600, "Request payload validation error", "INVALID_REQUEST")
        rpc_id = request.get("id")
        if request.get("jsonrpc") != "2.0":
            return _rpc_error(rpc_id, -32600, "Request payload validation error", "INVALID_REQUEST")
        method = request.get("method")
        if not isinstance(method, str) or not method:
            return _rpc_error(rpc_id, -32600, "Request payload validation error", "INVALID_REQUEST")
        params = request.get("params")
        if params is None:
            params = {}
        if not isinstance(params, dict):
            return _rpc_error(rpc_id, -32602, "Invalid parameters", "INVALID_PARAMS")

        version = (headers.get("A2A-Version") or headers.get("a2a-version") or "").strip()
        if version and version not in (A2A_VERSION, A2A_VERSION + ".0", "1"):
            return _rpc_error(
                rpc_id,
                -32009,
                f"Unsupported A2A protocol version: {version}",
                "VERSION_NOT_SUPPORTED",
                {"version": version},
            )

        try:
            result = self.dispatch(method, params)
        except A2AError as exc:
            return _rpc_error(rpc_id, exc.code, exc.message, exc.reason, exc.metadata)
        except Exception as exc:
            return _rpc_error(rpc_id, -32603, "Internal error", "INTERNAL_ERROR", {"detail": str(exc)})

        if "id" not in request:
            return None
        return {"jsonrpc": "2.0", "id": rpc_id, "result": result}

    def dispatch(self, method: str, params: dict):
        if method == "SendMessage":
            return self.send_message(params)
        if method == "GetTask":
            return self.get_task(params)
        if method == "ListTasks":
            return self.list_tasks(params)
        if method == "CancelTask":
            return self.cancel_task(params)
        if method in ("SendStreamingMessage", "SubscribeToTask", "GetExtendedAgentCard"):
            raise A2AError(-32004, f"{method} is not supported by this agent (streaming and extended cards are disabled)", "UNSUPPORTED_OPERATION")
        if method in (
            "CreateTaskPushNotificationConfig",
            "GetTaskPushNotificationConfig",
            "ListTaskPushNotificationConfigs",
            "DeleteTaskPushNotificationConfig",
        ):
            raise A2AError(-32003, "Push notifications are not supported by this agent", "PUSH_NOTIFICATION_NOT_SUPPORTED")
        raise A2AError(-32601, f"Method not found: {method}", "METHOD_NOT_FOUND")

    def send_message(self, params: dict) -> dict:
        message = params.get("message")
        if not isinstance(message, dict):
            raise InvalidParams("message is required", {"field": "message"})
        message_id = message.get("messageId")
        if not isinstance(message_id, str) or not message_id.strip():
            raise InvalidParams("message.messageId is required", {"field": "message.messageId"})
        role = message.get("role")
        if not isinstance(role, str) or role.lower() not in ("role_user", "user"):
            raise InvalidParams("message.role must be ROLE_USER", {"field": "message.role"})
        parts = message.get("parts")
        if not isinstance(parts, list) or not parts:
            raise InvalidParams("message.parts must be a non-empty array", {"field": "message.parts"})
        for idx, part in enumerate(parts):
            if not isinstance(part, dict) or not any(k in part for k in ("text", "raw", "url", "data")):
                raise InvalidParams(f"message.parts[{idx}] must contain text, raw, url or data", {"field": f"message.parts[{idx}]"})

        skill, raw_input = parse_intent(message)
        actor_input = build_actor_input(raw_input, skill)

        context_id = message.get("contextId") or uuid.uuid4().hex
        user_message = {
            "messageId": message_id,
            "role": "ROLE_USER",
            "contextId": context_id,
            "parts": parts,
        }
        if message.get("taskId"):
            user_message["taskId"] = message["taskId"]
        task, event = self.store.create(context_id, user_message)
        configuration = params.get("configuration") or {}
        if not isinstance(configuration, dict):
            raise InvalidParams("configuration must be an object", {"field": "configuration"})
        return_immediately = bool(configuration.get("returnImmediately"))

        if return_immediately:
            thread = threading.Thread(
                target=self.execute, args=(task["id"], context_id, skill, actor_input, event), daemon=True
            )
            thread.start()
            return {"task": task}

        self.execute(task["id"], context_id, skill, actor_input, event)
        return {"task": self.store.get(task["id"]) or task}

    def get_task(self, params: dict) -> dict:
        task_id = params.get("id")
        if not isinstance(task_id, str) or not task_id:
            raise InvalidParams("id is required", {"field": "id"})
        task = self.store.get(task_id)
        if not task:
            raise A2AError(-32001, "Task not found", "TASK_NOT_FOUND", {"taskId": task_id})
        history_length = params.get("historyLength")
        if history_length is not None:
            if isinstance(history_length, bool) or not isinstance(history_length, int) or history_length < 0:
                raise InvalidParams("historyLength must be a non-negative integer", {"field": "historyLength"})
            if history_length == 0:
                task.pop("history", None)
            else:
                task["history"] = (task.get("history") or [])[-history_length:]
        return task

    def list_tasks(self, params: dict) -> dict:
        context_id = params.get("contextId")
        if context_id is not None and not isinstance(context_id, str):
            raise InvalidParams("contextId must be a string", {"field": "contextId"})
        status = params.get("status")
        if status is not None and (not isinstance(status, str) or status not in TASK_STATES):
            raise InvalidParams("status must be a valid TaskState name", {"field": "status"})
        page_size = params.get("pageSize", 20)
        if isinstance(page_size, bool) or not isinstance(page_size, int) or page_size < 1 or page_size > 100:
            raise InvalidParams("pageSize must be an integer from 1 to 100", {"field": "pageSize"})
        page_token = params.get("pageToken") or ""
        offset = 0
        if page_token:
            try:
                padded = page_token + "=" * (-len(page_token) % 4)
                offset = int(base64.urlsafe_b64decode(padded.encode()).decode())
            except Exception:
                raise InvalidParams("pageToken is invalid", {"field": "pageToken"}) from None
            if offset < 0:
                raise InvalidParams("pageToken is invalid", {"field": "pageToken"})
        history_length = params.get("historyLength")
        if history_length is not None and (
            isinstance(history_length, bool) or not isinstance(history_length, int) or history_length < 0
        ):
            raise InvalidParams("historyLength must be a non-negative integer", {"field": "historyLength"})
        include_artifacts = bool(params.get("includeArtifacts", False))
        return self.store.list_tasks(context_id, status, page_size, offset, history_length, include_artifacts)

    def cancel_task(self, params: dict) -> dict:
        task_id = params.get("id")
        if not isinstance(task_id, str) or not task_id:
            raise InvalidParams("id is required", {"field": "id"})
        task, ok = self.store.cancel(task_id)
        if task is None:
            raise A2AError(-32001, "Task not found", "TASK_NOT_FOUND", {"taskId": task_id})
        if not ok:
            raise A2AError(-32002, "Task is not cancelable", "TASK_NOT_CANCELABLE", {"taskId": task_id})
        return task


def _params_text(actor_input: dict) -> str:
    mode = actor_input.get("mode")
    if mode == "specific_tickers":
        return f"mode=specific_tickers, tickers={','.join(actor_input.get('tickers') or [])}"
    if mode == "multi_source":
        return (
            f"mode=multi_source, sources={','.join(actor_input.get('sources') or [])}, "
            f"maxResults={actor_input.get('maxResults', DEFAULT_MAX_RESULTS)}"
        )
    return (
        f"mode=trending, filterType={actor_input.get('filterType', DEFAULT_FILTER)}, "
        f"maxResults={actor_input.get('maxResults', DEFAULT_MAX_RESULTS)}, "
        f"includeCrypto={'true' if actor_input.get('includeCrypto') else 'false'}"
    )


def _data_text(count: int, actor_input: dict) -> str:
    if count == 0:
        return (
            f"Stock Sentiment Intelligence returned no ticker rows for {_params_text(actor_input)}. "
            "The selected community may have no current chatter or the run returned an empty dataset. "
            f"Actor page: {PRODUCT_URL}"
        )
    return (
        f"Stock Sentiment Intelligence returned {count} ticker row(s) for {_params_text(actor_input)}. "
        f"Rows are in the task artifact as JSON. Actor page: {PRODUCT_URL}"
    )


def _summary_text(summary: dict, actor_input: dict) -> str:
    if not summary.get("result_count"):
        return (
            f"No ticker rows were returned for {_params_text(actor_input)}, so there is nothing to summarize. "
            f"Actor page: {PRODUCT_URL}"
        )
    parts = [f"Stock sentiment summary of {summary['result_count']} row(s) for {_params_text(actor_input)}."]
    top = summary.get("top_tickers_by_mentions") or []
    if top:
        parts.append(
            "Top tickers by mentions: "
            + ", ".join(f"{row.get('ticker')} ({row.get('mentions_24h')})" for row in top)
            + "."
        )
    signals = summary.get("sentiment_signals") or {}
    if signals:
        parts.append(
            "Sentiment signals: " + ", ".join(f"{key} x{value}" for key, value in signals.items()) + "."
        )
    sources = summary.get("sources") or []
    if sources:
        parts.append("Sources: " + ", ".join(f"{row.get('source')} ({row.get('results')})" for row in sources) + ".")
    gainers = summary.get("top_gainers") or []
    if gainers:
        parts.append(
            "Top gainers: "
            + ", ".join(f"{row.get('ticker')} ({row.get('mention_change_pct')}%)" for row in gainers)
            + "."
        )
    losers = summary.get("top_losers") or []
    if losers:
        parts.append(
            "Top losers: "
            + ", ".join(f"{row.get('ticker')} ({row.get('mention_change_pct')}%)" for row in losers)
            + "."
        )
    averages = summary.get("averages") or {}
    avg_parts = []
    labels = {
        "mentions_24h": "mentions 24h",
        "upvotes_24h": "upvotes 24h",
        "mentions_24h_ago": "mentions 24h ago",
        "mention_change_pct": "mention change pct",
        "rank_change": "rank change",
        "engagement_ratio": "engagement ratio",
    }
    for key, label in labels.items():
        entry = averages.get(key) or {}
        if entry.get("mean") is not None:
            avg_parts.append(f"{label} mean {entry['mean']} over {entry['count']} value(s)")
    if avg_parts:
        parts.append("Averages: " + ", ".join(avg_parts) + ".")
    not_found = summary.get("not_found") or {}
    if not_found.get("count"):
        tickers = ", ".join(not_found.get("tickers") or [])
        parts.append(f"Not found: {not_found['count']} ({tickers}).")
    if summary.get("missing_fields"):
        field_text = ", ".join(f"{key} x{value}" for key, value in summary["missing_fields"].items())
        parts.append(f"Missing values: {field_text}.")
    parts.append(f"Actor page: {PRODUCT_URL}")
    return " ".join(parts)


# ---- HTTP layer ----------------------------------------------------------------------------------------------------


class A2AHandler(BaseHTTPRequestHandler):
    server_version = "StockSentimentA2AServer/1.0"
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):  # never log request paths that could carry tokens
        status = args[1] if len(args) > 1 else ""
        sys.stderr.write(f"[stock-sentiment-a2a] {self.command} {status}\n")

    def _cors(self) -> None:
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, Authorization, A2A-Version, A2A-Extensions")

    def _send_json(self, status: int, payload, extra_headers: dict | None = None) -> None:
        body = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self._cors()
        for key, value in (extra_headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _origin(self) -> str:
        public = (self.server.a2a.public_url or "").strip() if hasattr(self.server, "a2a") else ""
        if public:
            return public.rstrip("/")
        host = self.headers.get("Host") or "127.0.0.1"
        proto = self.headers.get("X-Forwarded-Proto") or (
            "http" if host.startswith(("127.0.0.1", "localhost", "[::1]")) else "https"
        )
        return f"{proto}://{host}"

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Content-Length", "0")
        self._cors()
        self.end_headers()

    def do_HEAD(self):
        self.do_GET()

    def do_GET(self):
        path = urlparse(self.path).path
        service: A2AService = self.server.a2a
        if path in ("/.well-known/agent-card.json", "/agent-card.json"):
            card = service.card_for(self._origin())
            body = json.dumps(card, ensure_ascii=False, sort_keys=True).encode("utf-8")
            etag = '"' + hashlib.sha256(body).hexdigest()[:32] + '"'
            if self.headers.get("If-None-Match") == etag:
                self.send_response(304)
                self.send_header("ETag", etag)
                self.send_header("Cache-Control", "public, max-age=3600")
                self._cors()
                self.end_headers()
                return
            self._send_json(200, card, {"Cache-Control": "public, max-age=3600", "ETag": etag})
            return
        if path in ("/.well-known/agents.json", "/agents.json"):
            catalog = service.agents_for(self._origin())
            self._send_json(200, catalog, {"Cache-Control": "public, max-age=3600"})
            return
        if path == "/health":
            self._send_json(200, {"status": "healthy", "service": "stock-sentiment-a2a", "a2a_version": A2A_VERSION})
            return
        if path in ("/", ""):
            origin = self._origin()
            self._send_json(
                200,
                {
                    "name": "Stock Sentiment Intelligence A2A agent",
                    "protocol": "A2A 1.0 (JSON-RPC 2.0 binding)",
                    "agent_card": origin + "/.well-known/agent-card.json",
                    "agents_catalog": origin + "/.well-known/agents.json",
                    "rpc_endpoint": origin + "/a2a",
                    "product_url": PRODUCT_URL,
                },
            )
            return
        if path == "/a2a":
            self._send_json(405, {"error": "method_not_allowed", "detail": "POST JSON-RPC 2.0 to /a2a"})
            return
        self._send_json(404, {"error": "not_found"})

    def do_POST(self):
        path = urlparse(self.path).path
        if path not in ("/a2a", "/"):
            self._send_json(404, {"error": "not_found"})
            return
        service: A2AService = self.server.a2a
        token = service.bearer_token
        if token:
            header = self.headers.get("Authorization") or ""
            expected = "Bearer " + token
            if not hmac.compare_digest(header.encode(), expected.encode()):
                self._send_json(401, {"error": "unauthorized", "detail": "Bearer token required"}, {"WWW-Authenticate": "Bearer"})
                return
        length_header = self.headers.get("Content-Length") or "0"
        try:
            length = int(length_header)
        except ValueError:
            length = -1
        if length < 0 or length > MAX_BODY_BYTES:
            self._send_json(413 if length > MAX_BODY_BYTES else 400, {"error": "invalid_body"})
            return
        raw = self.rfile.read(length) if length else b""
        try:
            payload = json.loads(raw.decode("utf-8")) if raw else None
        except (ValueError, UnicodeDecodeError):
            self._send_json(200, _rpc_error(None, -32700, "Invalid JSON payload", "JSON_PARSE_ERROR"))
            return
        headers = {k: v for k, v in self.headers.items()}
        if isinstance(payload, list):
            if not payload:
                self._send_json(200, _rpc_error(None, -32600, "Request payload validation error", "INVALID_REQUEST"))
                return
            responses = []
            for item in payload:
                try:
                    response = service.handle_rpc(item, headers)
                except A2AError as exc:
                    response = _rpc_error(item.get("id") if isinstance(item, dict) else None, exc.code, exc.message, exc.reason, exc.metadata)
                if response is not None:
                    responses.append(response)
            if not responses:
                self.send_response(204)
                self.send_header("Content-Length", "0")
                self._cors()
                self.end_headers()
                return
            self._send_json(200, responses)
            return
        if not isinstance(payload, dict):
            self._send_json(200, _rpc_error(None, -32600, "Request payload validation error", "INVALID_REQUEST"))
            return
        response = service.handle_rpc(payload, headers)
        if response is None:
            self.send_response(204)
            self.send_header("Content-Length", "0")
            self._cors()
            self.end_headers()
            return
        self._send_json(200, response)


class A2AServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address, service: A2AService, public_url: str = ""):
        self.a2a = service
        self.a2a.public_url = public_url
        super().__init__(address, A2AHandler)


def load_json(path: pathlib.Path):
    return json.loads(path.read_text(encoding="utf-8"))


def create_server(
    host: str = "127.0.0.1",
    port: int = 8787,
    *,
    client: ApifyClient | None = None,
    store: TaskStore | None = None,
    card: dict | None = None,
    agents: list | None = None,
    public_url: str | None = None,
    bearer_token: str | None = None,
) -> A2AServer:
    card_template = card if card is not None else load_json(CARD_PATH)
    agents_template = agents if agents is not None else load_json(AGENTS_PATH)
    service = A2AService(
        card_template,
        agents_template,
        client or ApifyClient(),
        store or TaskStore(),
    )
    service.bearer_token = (bearer_token if bearer_token is not None else os.environ.get("A2A_BEARER_TOKEN", "")).strip()
    resolved_public = public_url if public_url is not None else os.environ.get("A2A_PUBLIC_URL", "")
    return A2AServer((host, port), service, public_url=resolved_public)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="A2A v1.0 server for the Stock Sentiment Intelligence Apify Actor")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8787)
    parser.add_argument("--actor", default=None, help="Apify Actor id (default benthepythondev~stock-sentiment-intelligence)")
    parser.add_argument("--apify-base", default=None, help="Apify API base URL (default https://api.apify.com)")
    parser.add_argument("--max-run-timeout", type=float, default=None, help="seconds to wait for one Actor run")
    args = parser.parse_args(argv)

    client = ApifyClient(actor=args.actor, base_url=args.apify_base, timeout=args.max_run_timeout)
    httpd = create_server(args.host, args.port, client=client)
    print(f"Stock Sentiment Intelligence A2A server on http://{args.host}:{args.port}")
    print(f"Agent Card: http://{args.host}:{args.port}/.well-known/agent-card.json")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
