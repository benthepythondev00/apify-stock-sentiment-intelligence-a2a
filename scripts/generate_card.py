#!/usr/bin/env python3
"""Generate the A2A v1.0 Agent Card, agents.json catalog and Actor snapshot for Stock Sentiment Intelligence.

Reads the public Apify Store API (no key required):
    GET https://api.apify.com/v2/acts/benthepythondev~stock-sentiment-intelligence

Usage:
    python3 scripts/generate_card.py --write
    python3 scripts/generate_card.py --check

--write regenerates data/stock-sentiment-intelligence-actor.json, agent-card.json and agents.json.
--check compares live Store metadata with the committed files and exits non-zero on drift.
Use --base-url (or A2A_PUBLIC_URL) to change the deployment origin baked into the files.
"""
from __future__ import annotations

import argparse
import copy
import json
import os
import pathlib
import urllib.error
import urllib.request
from datetime import datetime, timezone

ROOT = pathlib.Path(__file__).resolve().parents[1]
SNAPSHOT_PATH = ROOT / "data" / "stock-sentiment-intelligence-actor.json"
CARD_PATH = ROOT / "agent-card.json"
AGENTS_PATH = ROOT / "agents.json"

ACTOR_OWNER = "benthepythondev"
ACTOR_NAME = "stock-sentiment-intelligence"
ACTOR_API_URL = f"https://api.apify.com/v2/acts/{ACTOR_OWNER}~{ACTOR_NAME}"
ACTOR_PRODUCT_URL = f"https://apify.com/{ACTOR_OWNER}/{ACTOR_NAME}"
PROVIDER_ORG = "benthepythondev"
PROVIDER_URL = f"https://apify.com/{ACTOR_OWNER}"
REPO_URL = "https://github.com/benthepythondev00/apify-stock-sentiment-intelligence-a2a"
DEFAULT_BASE_URL = "https://apify-stock-sentiment-intelligence-a2a.example.com"
A2A_PATH = "/a2a"
CARD_VERSION = "1.0.0"

SKILL_TRENDING_ID = "stock.trending"
SKILL_TICKERS_ID = "stock.tickers"
SKILL_MULTI_SOURCE_ID = "stock.multi_source"
SKILL_SUMMARY_ID = "stock.sentiment_summary"

FILTER_TYPES = [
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
]
DEFAULT_FILTER = "all-stocks"
DEFAULT_SOURCES = ["wallstreetbets", "stocks", "investing"]
MAX_RESULTS = 500
MIN_RESULTS = 1
DEFAULT_MAX_RESULTS = 10
MAX_TICKERS = 50
MAX_TICKER_LENGTH = 10


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _fetch_json(url: str) -> dict:
    request = urllib.request.Request(
        url,
        method="GET",
        headers={
            "Accept": "application/json",
            "User-Agent": "stock-sentiment-a2a-generator/1.0",
            "X-IE-Probe": "1",
        },
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.loads(response.read().decode("utf-8"))


def fetch_actor() -> dict:
    payload = _fetch_json(ACTOR_API_URL)
    data = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(data, dict) or data.get("name") != ACTOR_NAME:
        raise RuntimeError(f"unexpected Apify Store response for {ACTOR_API_URL}")
    return data


def _current_pricing(actor: dict) -> dict:
    infos = actor.get("pricingInfos") or []
    if not infos:
        return {"model": "UNKNOWN", "events": []}
    current = infos[-1]
    events = []
    for key, event in (current.get("pricingPerEvent") or {}).get("actorChargeEvents", {}).items():
        tiered = event.get("eventTieredPricingUsd") or {}
        free_tier = tiered.get("FREE") or {}
        price = free_tier.get("tieredEventPriceUsd")
        if price is None:
            price = event.get("eventPriceUsd")
        events.append(
            {
                "key": key,
                "title": event.get("eventTitle") or key,
                "description": event.get("eventDescription") or "",
                "price_usd_free": price,
                "primary": bool(event.get("isPrimaryEvent")),
                "one_time": bool(event.get("isOneTimeEvent")),
            }
        )
    events.sort(key=lambda e: (not e["one_time"], e["key"]))
    return {"model": current.get("pricingModel") or "UNKNOWN", "events": events}


def _latest_version(actor: dict) -> str:
    latest = (actor.get("taggedBuilds") or {}).get("latest") or {}
    build = str(latest.get("buildNumber") or "").strip()
    if build and build.count(".") == 2:
        return build
    return CARD_VERSION


def _example_input(actor: dict) -> dict:
    raw = (actor.get("exampleRunInput") or {}).get("body") or "{}"
    try:
        parsed = json.loads(raw)
    except ValueError:
        parsed = {}
    return parsed if isinstance(parsed, dict) else {}


def snapshot_from_actor(actor: dict) -> dict:
    stats = actor.get("stats") or {}
    return {
        "actor": f"{ACTOR_OWNER}/{ACTOR_NAME}",
        "actor_id": actor.get("id"),
        "name": actor.get("name"),
        "title": actor.get("title"),
        "username": actor.get("username"),
        "description": actor.get("description"),
        "categories": actor.get("categories") or [],
        "picture_url": actor.get("pictureUrl") or "",
        "store_url": ACTOR_PRODUCT_URL,
        "version": _latest_version(actor),
        "pricing": _current_pricing(actor),
        "example_input": _example_input(actor),
        "stats": {
            "total_runs": stats.get("totalRuns"),
            "total_users": stats.get("totalUsers"),
            "users_30d": stats.get("totalUsers30Days"),
        },
        "generated_at": _now(),
    }


def _input_schema() -> dict:
    return {
        "type": "object",
        "properties": {
            "mode": {
                "type": "string",
                "enum": ["trending", "specific_tickers", "multi_source"],
                "description": (
                    "Underlying mode for stock.sentiment_summary only; the other skills fix the mode. "
                    "Defaults to specific_tickers when tickers is supplied, multi_source when sources is "
                    "supplied, otherwise trending."
                ),
            },
            "filterType": {
                "type": "string",
                "enum": FILTER_TYPES,
                "default": DEFAULT_FILTER,
                "description": (
                    "Community or aggregation for trending runs: all-stocks, all-crypto, wallstreetbets, "
                    "stocks, investing, cryptocurrency, pennystocks, options, daytrading, robinhood or "
                    "stockmarket. Defaults to all-stocks."
                ),
            },
            "tickers": {
                "type": "array",
                "items": {"type": "string"},
                "maxItems": MAX_TICKERS,
                "description": (
                    "Stock or crypto symbols to look up, up to 50, for stock.tickers and specific_tickers "
                    "summaries. A leading $ is accepted and symbols are upper-cased, for example NVDA, TSLA, BTC."
                ),
            },
            "sources": {
                "type": "array",
                "items": {"type": "string", "enum": FILTER_TYPES},
                "default": DEFAULT_SOURCES,
                "description": (
                    "Reddit communities to compare for stock.multi_source and multi_source summaries. "
                    "Defaults to wallstreetbets, stocks and investing."
                ),
            },
            "maxResults": {
                "type": "integer",
                "minimum": MIN_RESULTS,
                "maximum": MAX_RESULTS,
                "default": DEFAULT_MAX_RESULTS,
                "description": (
                    "Rows to return, 1 to 500. Defaults to 10, matching the Actor input schema. In "
                    "multi_source mode the Actor returns maxResults divided by the number of sources "
                    "from each community."
                ),
            },
            "includeCrypto": {
                "type": "boolean",
                "default": False,
                "description": "When true and filterType is all-stocks, also return top crypto sentiment rows.",
            },
        },
        "additionalProperties": False,
        "required": [],
    }


def _row_schema() -> dict:
    return {
        "type": "object",
        "properties": {
            "ticker": {"type": "string"},
            "name": {"type": ["string", "null"]},
            "rank": {"type": ["integer", "null"]},
            "mentions_24h": {"type": "integer"},
            "upvotes_24h": {"type": ["integer", "null"]},
            "rank_24h_ago": {"type": ["integer", "null"]},
            "mentions_24h_ago": {"type": ["integer", "null"]},
            "mention_change_pct": {"type": ["number", "null"]},
            "rank_change": {"type": ["integer", "null"]},
            "engagement_ratio": {"type": ["number", "null"]},
            "sentiment_signal": {
                "type": "string",
                "description": (
                    "STRONG_BULLISH, BULLISH, NEUTRAL, BEARISH or STRONG_BEARISH from 24-hour mention and "
                    "rank momentum; NOT_FOUND marks a requested ticker with no current Reddit chatter."
                ),
            },
            "source": {"type": "string"},
            "scraped_at": {"type": "string"},
        },
        "required": ["ticker", "sentiment_signal", "source", "scraped_at"],
    }


def _base_output_schema() -> dict:
    return {
        "type": "object",
        "properties": {
            "skill": {"type": "string"},
            "mode": {"type": "string", "enum": ["trending", "specific_tickers", "multi_source"]},
            "input": {"type": "object"},
            "count": {"type": "integer"},
            "items": {"type": "array", "items": _row_schema()},
            "runId": {"type": "string"},
            "datasetId": {"type": "string"},
            "source": {"type": "string"},
        },
    }


def _summary_output_schema() -> dict:
    schema = _base_output_schema()
    schema["properties"]["summary"] = {
        "type": "object",
        "properties": {
            "result_count": {"type": "integer"},
            "sources": {"type": "array", "items": {"type": "object"}},
            "sentiment_signals": {"type": "object"},
            "totals": {"type": "object"},
            "averages": {"type": "object"},
            "top_tickers_by_mentions": {"type": "array", "items": {"type": "object"}},
            "top_gainers": {"type": "array", "items": {"type": "object"}},
            "top_losers": {"type": "array", "items": {"type": "object"}},
            "not_found": {"type": "object"},
            "missing_fields": {"type": "object"},
            "first_result": {"type": ["object", "null"]},
            "note": {"type": "string"},
        },
    }
    return schema


def _skills() -> list[dict]:
    return [
        {
            "id": SKILL_TRENDING_ID,
            "name": "Get trending Reddit stock and crypto mentions with sentiment signals",
            "description": (
                "Return the tickers Reddit is talking about right now, ranked by the Apify Stock Sentiment "
                "Intelligence Actor. Covers the aggregated all-stocks and all-crypto feeds plus "
                "r/wallstreetbets, r/stocks, r/investing, r/CryptoCurrency, r/pennystocks, r/options, "
                "r/Daytrading, r/Robinhood and r/StockMarket. Each row has ticker, name, rank, mentions_24h, "
                "upvotes_24h, rank_24h_ago, mentions_24h_ago, mention_change_pct, rank_change, "
                "engagement_ratio, sentiment_signal (STRONG_BULLISH, BULLISH, NEUTRAL, BEARISH or "
                "STRONG_BEARISH), source and scraped_at. Choose filterType (default all-stocks), maxResults "
                "from 1 to 500 (default 10), and includeCrypto to add top crypto rows to an all-stocks run. "
                "Maps to the Apify Actor input mode trending."
            ),
            "tags": [
                "stock-sentiment",
                "reddit",
                "wallstreetbets",
                "trending-stocks",
                "crypto",
                "mentions",
                "momentum",
                "sentiment",
                "alternative-data",
                "apify",
            ],
            "examples": [
                "What are the top trending stocks on WallStreetBets right now?",
                "Get 20 trending stock tickers from all-stocks",
                '{"filterType": "wallstreetbets", "maxResults": 10, "includeCrypto": false}',
            ],
            "inputModes": ["application/json", "text/plain"],
            "outputModes": ["application/json", "text/plain"],
        },
        {
            "id": SKILL_TICKERS_ID,
            "name": "Look up Reddit sentiment for specific stock or crypto tickers",
            "description": (
                "Look up one or more tickers on the Reddit mention leaderboard and return one row per "
                "requested ticker with rank, mentions_24h, upvotes_24h, mentions_24h_ago, rank_24h_ago, "
                "mention_change_pct, rank_change, engagement_ratio, sentiment_signal, source and "
                "scraped_at. Tickers with no current chatter return a row with sentiment_signal NOT_FOUND "
                "and source not_found. Pass up to 50 tickers in tickers as an array or comma-separated "
                "string such as NVDA, TSLA, BTC; symbols are upper-cased and a leading $ is accepted. Maps "
                "to the Apify Actor input mode specific_tickers."
            ),
            "tags": [
                "ticker-lookup",
                "stock-sentiment",
                "reddit",
                "mentions",
                "nvda",
                "tsla",
                "crypto",
                "sentiment",
                "apify",
            ],
            "examples": [
                "Look up Reddit sentiment for NVDA and TSLA",
                "Get mention momentum for $BTC and $ETH",
                '{"tickers": ["NVDA", "TSLA", "BTC"]}',
            ],
            "inputModes": ["application/json", "text/plain"],
            "outputModes": ["application/json", "text/plain"],
        },
        {
            "id": SKILL_MULTI_SOURCE_ID,
            "name": "Compare Reddit stock sentiment across subreddits",
            "description": (
                "Fetch the trending ticker leaderboard from several Reddit communities in one run so you "
                "can compare them side by side. Pass up to 11 sources from all-stocks, all-crypto, "
                "wallstreetbets, stocks, investing, cryptocurrency, pennystocks, options, daytrading, "
                "robinhood and stockmarket (default wallstreetbets, stocks, investing) and maxResults from "
                "1 to 500 (default 10). The Actor returns maxResults divided by the number of sources from "
                "each community, so keep maxResults at least the number of sources. Each row carries its "
                "source, ticker, name, rank, mentions_24h, upvotes_24h, mention_change_pct, rank_change, "
                "engagement_ratio, sentiment_signal and scraped_at. Maps to the Apify Actor input mode "
                "multi_source."
            ),
            "tags": [
                "reddit",
                "subreddit-comparison",
                "wallstreetbets",
                "stocks",
                "investing",
                "crypto",
                "sentiment",
                "multi-source",
                "apify",
            ],
            "examples": [
                "Compare trending stock sentiment across wallstreetbets, stocks and investing",
                "Get the top tickers from r/options and r/pennystocks",
                '{"sources": ["wallstreetbets", "stocks", "investing"], "maxResults": 30}',
            ],
            "inputModes": ["application/json", "text/plain"],
            "outputModes": ["application/json", "text/plain"],
        },
        {
            "id": SKILL_SUMMARY_ID,
            "name": "Summarize Reddit stock sentiment rows into deterministic statistics",
            "description": (
                "Run the same Stock Sentiment Intelligence request and return deterministic aggregates "
                "calculated only from the returned rows: result count, source distribution, counts for "
                "each sentiment_signal, total mentions_24h, upvotes_24h and mentions_24h_ago, averages "
                "for mentions_24h, mention_change_pct, rank_change and engagement_ratio, the top 5 "
                "tickers by mentions_24h, top 5 gainers and top 5 losers by mention_change_pct, NOT_FOUND "
                "tickers, and missing-field counts. Choose the underlying mode with mode (trending, "
                "specific_tickers or multi_source; inferred from tickers or sources when omitted) and "
                "pass that mode's fields (filterType, includeCrypto, tickers, sources, maxResults). No "
                "figure is estimated or invented; NOT_FOUND rows are counted separately and excluded "
                "from momentum rankings."
            ),
            "tags": [
                "stock-sentiment",
                "summary",
                "statistics",
                "analytics",
                "reddit",
                "wallstreetbets",
                "momentum",
                "top-gainers",
                "apify",
            ],
            "examples": [
                "Summarize trending stock sentiment on wallstreetbets",
                "Which tickers are gaining the most mentions on Reddit today?",
                '{"skill": "stock.sentiment_summary", "mode": "trending", "filterType": "all-stocks", "maxResults": 25}',
            ],
            "inputModes": ["application/json", "text/plain"],
            "outputModes": ["application/json", "text/plain"],
        },
    ]


def build_card(snapshot: dict, base_url: str) -> dict:
    clean = (base_url or DEFAULT_BASE_URL).rstrip("/")
    card = {
        "name": snapshot["title"],
        "description": snapshot["description"],
        "supportedInterfaces": [
            {"url": clean + A2A_PATH, "protocolBinding": "JSONRPC", "protocolVersion": "1.0"}
        ],
        "provider": {"organization": PROVIDER_ORG, "url": PROVIDER_URL},
        "version": snapshot["version"],
        "documentationUrl": snapshot["store_url"],
        "capabilities": {"streaming": False, "pushNotifications": False, "extendedAgentCard": False},
        "defaultInputModes": ["application/json", "text/plain"],
        "defaultOutputModes": ["application/json", "text/plain"],
        "skills": _skills(),
    }
    if snapshot.get("picture_url"):
        card["iconUrl"] = snapshot["picture_url"]
    return card


def build_agents(snapshot: dict, base_url: str) -> list[dict]:
    clean = (base_url or DEFAULT_BASE_URL).rstrip("/")
    input_schema = _input_schema()
    return [
        {
            "name": snapshot["title"],
            "description": snapshot["description"],
            "url": clean + A2A_PATH,
            "version": snapshot["version"],
            "capabilities": [
                {
                    "name": "trending",
                    "description": (
                        "Return the trending Reddit stock or crypto ticker leaderboard for one filter or "
                        "community, with mention counts, momentum and sentiment signals."
                    ),
                    "input_schema": input_schema,
                    "output_schema": _base_output_schema(),
                },
                {
                    "name": "tickers",
                    "description": (
                        "Look up up to 50 stock or crypto tickers and return one sentiment row per "
                        "ticker, with NOT_FOUND rows for symbols without current chatter."
                    ),
                    "input_schema": input_schema,
                    "output_schema": _base_output_schema(),
                },
                {
                    "name": "multi_source",
                    "description": (
                        "Fetch the trending ticker leaderboard from several Reddit communities in one "
                        "run, tagged with each row's source."
                    ),
                    "input_schema": input_schema,
                    "output_schema": _base_output_schema(),
                },
                {
                    "name": "sentiment_summary",
                    "description": (
                        "Aggregate the returned rows into deterministic sentiment counts, source shares, "
                        "mention and upvote totals, averages, top tickers, top gainers, top losers and "
                        "missing-field counts."
                    ),
                    "input_schema": input_schema,
                    "output_schema": _summary_output_schema(),
                },
            ],
            "authentication": {"type": "none"},
            "logo_url": snapshot.get("picture_url", ""),
            "agent_card_url": clean + "/.well-known/agent-card.json",
            "documentation_url": snapshot["store_url"],
        }
    ]


def _dump(path: pathlib.Path, payload) -> None:
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def _stable_snapshot(snapshot: dict) -> dict:
    data = copy.deepcopy(snapshot)
    data.pop("generated_at", None)
    data.pop("stats", None)
    return data


def _committed_base_url() -> str:
    if CARD_PATH.is_file():
        try:
            card = json.loads(CARD_PATH.read_text(encoding="utf-8"))
            url = (card.get("supportedInterfaces") or [{}])[0].get("url") or ""
            if url.endswith(A2A_PATH):
                return url[: -len(A2A_PATH)]
        except ValueError:
            pass
    return os.environ.get("A2A_PUBLIC_URL") or DEFAULT_BASE_URL


def write_all(base_url: str | None = None) -> dict:
    base = (base_url or os.environ.get("A2A_PUBLIC_URL") or _committed_base_url()).rstrip("/")
    snapshot = snapshot_from_actor(fetch_actor())
    _dump(SNAPSHOT_PATH, snapshot)
    _dump(CARD_PATH, build_card(snapshot, base))
    _dump(AGENTS_PATH, build_agents(snapshot, base))
    return snapshot


def check(base_url: str | None = None) -> tuple[bool, str]:
    base = (base_url or _committed_base_url()).rstrip("/")
    live = snapshot_from_actor(fetch_actor())
    committed = json.loads(SNAPSHOT_PATH.read_text(encoding="utf-8"))
    card = json.loads(CARD_PATH.read_text(encoding="utf-8"))
    agents = json.loads(AGENTS_PATH.read_text(encoding="utf-8"))

    problems = []
    if _stable_snapshot(live) != _stable_snapshot(committed):
        for key in sorted(set(_stable_snapshot(live)) | set(_stable_snapshot(committed))):
            if _stable_snapshot(live).get(key) != _stable_snapshot(committed).get(key):
                problems.append(f"snapshot field drift: {key}")
    if card != build_card(live, base):
        problems.append("agent-card.json does not match live Store metadata")
    if agents != build_agents(live, base):
        problems.append("agents.json does not match live Store metadata")
    if problems:
        return False, "FAILED: " + "; ".join(problems)
    return True, (
        f"ok: {live['title']} v{live['version']} matches the committed snapshot, "
        f"agent-card.json and agents.json (base {base})"
    )


def validate_card(card: dict) -> list[str]:
    errors = []
    for field in ("name", "description", "version"):
        if not isinstance(card.get(field), str) or not card[field].strip():
            errors.append(f"missing required field: {field}")
    interfaces = card.get("supportedInterfaces")
    if not isinstance(interfaces, list) or not interfaces:
        errors.append("supportedInterfaces must be a non-empty array")
    else:
        first = interfaces[0]
        if not isinstance(first, dict):
            errors.append("supportedInterfaces[0] must be an object")
        else:
            if not str(first.get("url", "")).startswith("https://"):
                errors.append("supportedInterfaces[0].url must be an https URL")
            if first.get("protocolBinding") != "JSONRPC":
                errors.append("supportedInterfaces[0].protocolBinding must be JSONRPC")
            if first.get("protocolVersion") != "1.0":
                errors.append("supportedInterfaces[0].protocolVersion must be 1.0")
    provider = card.get("provider")
    if not isinstance(provider, dict) or not provider.get("organization") or not provider.get("url"):
        errors.append("provider.organization and provider.url are required")
    caps = card.get("capabilities")
    if not isinstance(caps, dict) or not all(
        isinstance(caps.get(k), bool) for k in ("streaming", "pushNotifications", "extendedAgentCard")
    ):
        errors.append("capabilities must declare streaming, pushNotifications and extendedAgentCard booleans")
    for mode_field in ("defaultInputModes", "defaultOutputModes"):
        modes = card.get(mode_field)
        if not isinstance(modes, list) or not modes:
            errors.append(f"{mode_field} must be a non-empty array")
    skills = card.get("skills")
    if not isinstance(skills, list) or not skills:
        errors.append("skills must be a non-empty array")
    else:
        for idx, skill in enumerate(skills):
            if not isinstance(skill, dict):
                errors.append(f"skills[{idx}] must be an object")
                continue
            for key in ("id", "name", "description", "tags"):
                if not skill.get(key):
                    errors.append(f"skills[{idx}].{key} is required")
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate A2A discovery files for Stock Sentiment Intelligence")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--write", action="store_true", help="regenerate the committed files from the live Store API")
    mode.add_argument("--check", action="store_true", help="verify the committed files match the live Store API")
    parser.add_argument(
        "--base-url", default=None, help="public deployment origin (default from agent-card.json or A2A_PUBLIC_URL)"
    )
    args = parser.parse_args(argv)

    if args.check:
        ok, message = check(args.base_url)
        print(message)
        return 0 if ok else 1

    snapshot = write_all(args.base_url)
    card = json.loads(CARD_PATH.read_text(encoding="utf-8"))
    errors = validate_card(card)
    if errors:
        print("generated card failed validation: " + "; ".join(errors))
        return 1
    print(
        f"wrote agent-card.json, agents.json and data/stock-sentiment-intelligence-actor.json for "
        f"{snapshot['title']} (v{snapshot['version']}, {len(card['skills'])} skills)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
