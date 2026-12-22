# Stock Sentiment Intelligence A2A Agent

A self-hostable [Agent-to-Agent (A2A) protocol v1.0](https://a2a-protocol.org/latest/) Agent Card and JSON-RPC 2.0 server for the public [Stock Sentiment Intelligence Apify Actor](https://apify.com/benthepythondev/stock-sentiment-intelligence). AI agents discover the card at `/.well-known/agent-card.json`, read its four skills, and send tasks to `POST /a2a`. The server runs the Apify Actor and returns Reddit stock and crypto mention leaderboards, per-ticker sentiment rows, cross-subreddit comparisons, or a deterministic sentiment summary computed from those rows.

Stock Sentiment Intelligence answers one question for AI agents and market-data workflows: which stocks and crypto tickers is Reddit talking about right now, how fast is that chatter growing, and does the 24-hour momentum read bullish or bearish? Send a subreddit or aggregated filter, up to 50 ticker symbols, or several communities, and get one structured row per ticker with rank, mentions, upvotes, mention growth, rank change, engagement ratio, a sentiment signal and a run timestamp. Everything uses the Python standard library (Python 3.9 or newer). There are no third-party dependencies.

## What is in this repository

| File | Purpose |
| --- | --- |
| `server.py` | A2A v1.0 HTTP server: `GET /.well-known/agent-card.json`, `GET /.well-known/agents.json`, `POST /a2a` (JSON-RPC 2.0), `GET /health`, `GET /`. |
| `agent-card.json` | Committed A2A v1.0 Agent Card for the Stock Sentiment Intelligence agent. |
| `agents.json` | `agents.json` catalog entry (array format) with the four capabilities and JSON Schemas. |
| `data/stock-sentiment-intelligence-actor.json` | Snapshot of the live Apify Store metadata used to build the card. |
| `scripts/generate_card.py` | Regenerates the card, catalog and snapshot from the public Apify Store API (`--write`, `--check`). |
| `tests/test_server.py` | Offline test suite: card schema, JSON-RPC methods, task lifecycle, cancellation, auth, input validation, text intent parsing, summary calculations and a local mock of the Apify API. |
| `Dockerfile` | Container entry point for the server. |

## Quick start

```bash
git clone https://github.com/benthepythondev00/apify-stock-sentiment-intelligence-a2a.git
cd apify-stock-sentiment-intelligence-a2a
python3 -m unittest discover -s tests -v

export APIFY_TOKEN=<your Apify API token>
export A2A_PUBLIC_URL=https://your-agent-host.example
python3 server.py --host 127.0.0.1 --port 8787
```

`GET /health` returns `{"status": "healthy"}`. The Agent Card is served at `http://127.0.0.1:8787/.well-known/agent-card.json`.

Environment variables:

| Variable | Required | Purpose |
| --- | --- | --- |
| `APIFY_TOKEN` | yes for runs | Apify API token used to run `benthepythondev/stock-sentiment-intelligence`. Never exposed to A2A clients. |
| `A2A_PUBLIC_URL` | recommended | Public HTTPS origin baked into the served card and catalog URLs. |
| `A2A_BEARER_TOKEN` | when exposed publicly | When set, `POST /a2a` requires `Authorization: Bearer <token>` and the served card declares the bearer scheme. |
| `APIFY_BASE_URL` | no | Override the Apify API base (default `https://api.apify.com`). |
| `A2A_ACTOR_ID` | no | Override the Actor id (default `benthepythondev~stock-sentiment-intelligence`). |
| `A2A_RUN_TIMEOUT` | no | Seconds to wait for one Actor run (default `240`). |

The committed `agent-card.json` and `agents.json` use the RFC 2606 reserved host `https://apify-stock-sentiment-intelligence-a2a.example.com` as the deployment placeholder. The server replaces that origin at request time with `A2A_PUBLIC_URL` (or the request `Host` header), so the card served at `/.well-known/agent-card.json` always advertises the real endpoint. If you deploy the server at `https://agent.example.org`, set `A2A_PUBLIC_URL=https://agent.example.org` and the served interface URL becomes `https://agent.example.org/a2a`.

## Agent Card

The card at `GET /.well-known/agent-card.json` follows the A2A v1.0 AgentCard shape:

- `supportedInterfaces`: one JSON-RPC interface (`protocolBinding: "JSONRPC"`, `protocolVersion: "1.0"`) at `/a2a`.
- `provider`: `benthepythondev`, `https://apify.com/benthepythondev`.
- `documentationUrl`: the live product page on apify.com.
- `capabilities`: `streaming`, `pushNotifications` and `extendedAgentCard` are `false`.
- `skills`: `stock.trending`, `stock.tickers`, `stock.multi_source` and `stock.sentiment_summary`.
- Caching headers: `Cache-Control: public, max-age=3600` and an `ETag` (conditional `If-None-Match` returns 304).

The same server serves `GET /.well-known/agents.json`, an array-based multi-agent catalog entry with each capability's `input_schema` and `output_schema` (see the [agents.json spec](https://www.a2a-registry.org/resources/agents-json-spec)).

## Input fields

All four skills map to one Apify Actor input. Fields that do not belong to a mode are rejected with `-32602` and the allowed field list.

| Field | Type | Default | Notes |
| --- | --- | --- | --- |
| `mode` | string | inferred | `trending`, `specific_tickers` or `multi_source`. Only used by `stock.sentiment_summary`; the other skills fix the mode. Summary mode defaults to `specific_tickers` when `tickers` is supplied, `multi_source` when `sources` is supplied, otherwise `trending`. |
| `filterType` | string | `all-stocks` | Trending filter: `all-stocks`, `all-crypto`, `wallstreetbets`, `stocks`, `investing`, `cryptocurrency`, `pennystocks`, `options`, `daytrading`, `robinhood` or `stockmarket`. |
| `tickers` | array or string | required for ticker lookups | Up to 50 stock or crypto symbols such as `NVDA`, `TSLA`, `BTC`. A leading `$` is accepted, symbols are upper-cased and duplicates are removed. |
| `sources` | array or string | `wallstreetbets`, `stocks`, `investing` | Communities for multi-source runs; any `filterType` value is allowed. |
| `maxResults` | integer | `10` | Rows to return, 1 to 500. In `multi_source` mode the Actor returns `maxResults` divided by the number of sources from each community, so keep `maxResults` at least the number of sources. |
| `includeCrypto` | boolean | `false` | When true and `filterType` is `all-stocks`, also return top crypto sentiment rows. |

Returned row fields: `ticker`, `name`, `rank`, `mentions_24h`, `upvotes_24h`, `rank_24h_ago`, `mentions_24h_ago`, `mention_change_pct`, `rank_change`, `engagement_ratio`, `sentiment_signal`, `source` and `scraped_at`. `sentiment_signal` is one of `STRONG_BULLISH`, `BULLISH`, `NEUTRAL`, `BEARISH` or `STRONG_BEARISH`, derived from 24-hour mention change and rank change. A ticker with no current chatter returns `sentiment_signal: "NOT_FOUND"` and `source: "not_found"` instead of a missing row.

## Skills

### `stock.trending`

Returns the ranked ticker leaderboard for one aggregated feed or subreddit. This is the default skill when a request names no tickers, sources or summary.

Example task:

```json
{"filterType": "wallstreetbets", "maxResults": 10, "includeCrypto": false}
```

Returned rows keep the Actor's per-ticker fields. Output artifact: JSON with `skill`, `mode`, `input`, `count`, `items`, `runId`, `datasetId` and `source` (the apify.com product URL), plus a plain-text summary part.

### `stock.tickers`

Looks up up to 50 tickers and returns one row per requested symbol, including `NOT_FOUND` rows. This is the default skill when `tickers` is supplied.

Example task:

```json
{"tickers": ["NVDA", "TSLA", "BTC"]}
```

### `stock.multi_source`

Fetches the leaderboard from several communities in one run and tags every row with its `source`. This is the default skill when `sources` is supplied or the text asks to compare communities.

Example task:

```json
{"sources": ["wallstreetbets", "stocks", "investing"], "maxResults": 30}
```

### `stock.sentiment_summary`

Runs the same lookup and computes deterministic aggregates from the returned rows only:

- `result_count`, `sources` (count and share per source), `sentiment_signals` (count per observed signal)
- `totals` for `mentions_24h`, `upvotes_24h` and `mentions_24h_ago`
- `averages` (`count` and `mean`) for `mentions_24h`, `upvotes_24h`, `mentions_24h_ago`, `mention_change_pct`, `rank_change` and `engagement_ratio`
- `top_tickers_by_mentions` (up to 5), `top_gainers` and `top_losers` by `mention_change_pct` (up to 5 each)
- `not_found` (count and sorted ticker list), `missing_fields` (core fields with at least one null or empty value) and `first_result`

Rows with `sentiment_signal: "NOT_FOUND"` are counted in `not_found` and excluded from mention and momentum rankings. No figure is estimated or invented.

Example task:

```json
{"skill": "stock.sentiment_summary", "mode": "trending", "filterType": "all-stocks", "maxResults": 25}
```

## JSON-RPC endpoint

Send JSON-RPC 2.0 requests to `POST /a2a` with the A2A `A2A-Version: 1.0` header. Methods implemented: `SendMessage`, `GetTask`, `ListTasks`, `CancelTask`. Unsupported capabilities return the A2A error codes: `-32004` for streaming and extended card requests, `-32003` for push notification configuration, `-32001` for unknown tasks, `-32002` for canceling a finished task, `-32009` for an unsupported `A2A-Version`.

Example with a data part:

```bash
curl -s -X POST http://127.0.0.1:8787/a2a \
  -H 'Content-Type: application/json' \
  -H 'A2A-Version: 1.0' \
  -d '{
    "jsonrpc": "2.0",
    "id": 1,
    "method": "SendMessage",
    "params": {
      "message": {
        "messageId": "msg-1",
        "role": "ROLE_USER",
        "parts": [
          {"data": {"filterType": "wallstreetbets", "maxResults": 10}}
        ]
      }
    }
  }'
```

A plain-text part also works and maps deterministically to the same input. For example, `"What are the top trending stocks on WallStreetBets right now?"` selects `stock.trending` for `wallstreetbets`; `"Look up Reddit sentiment for NVDA and TSLA"` selects `stock.tickers` with `NVDA` and `TSLA`; `"Compare trending stock sentiment across wallstreetbets, stocks and investing"` selects `stock.multi_source` with those three sources; `"Summarize trending stock sentiment on wallstreetbets"` selects `stock.sentiment_summary` in trending mode; `"Summarize NVDA sentiment"` selects `stock.sentiment_summary` in ticker mode.

The response is `{"result": {"task": {...}}}` with `status.state` set to `TASK_STATE_COMPLETED` and the rows in `artifacts[0].parts[0].data`. Add `configuration.returnImmediately: true` to return the task before the Actor finishes, then poll `GetTask` or call `CancelTask`.

When the Actor returns nothing, the server filters its `no_results` sentinel row and returns a completed task with `count: 0` and an empty `items` array.

A task is kept in process memory (last 500 tasks) and is not persisted across restarts. Use `historyLength` and `includeArtifacts` on `GetTask` and `ListTasks` to control response size.

## Deploying

Run behind an HTTPS reverse proxy and set `A2A_PUBLIC_URL` to the public origin. Set `A2A_BEARER_TOKEN` whenever the endpoint is reachable from the public internet, because every successful request runs the paid Apify Actor on the server's Apify account.

```bash
docker build -t stock-sentiment-a2a .
docker run --rm -p 8787:8787 \
  -e APIFY_TOKEN=<your Apify token> \
  -e A2A_PUBLIC_URL=https://your-agent-host.example \
  -e A2A_BEARER_TOKEN=<random token> \
  stock-sentiment-a2a
```

## Registry discovery

- Agent Card: `https://<your-host>/.well-known/agent-card.json`
- Multi-agent catalog: `https://<your-host>/.well-known/agents.json`
- Public A2A registries can index the card URL once the server is reachable; the A2A protocol discovery guide lists well-known URI and registry mechanisms: https://a2a-protocol.org/latest/topics/agent-discovery/

## Keeping the card current

```bash
python3 scripts/generate_card.py --check   # compares live Apify Store metadata with the committed files
python3 scripts/generate_card.py --write   # refreshes data/stock-sentiment-intelligence-actor.json, agent-card.json and agents.json
```

The generator reads the public Apify Store API and needs no key. `--check` exits non-zero if the Actor title, description, version, icon, categories, pricing model or example input drifts from the committed snapshot.

## FAQ

**What does this agent return?** Ranked Reddit stock and crypto sentiment rows: ticker, name, rank, 24-hour mentions and upvotes, mention growth percent, rank change, engagement ratio, a bullish, bearish or neutral `sentiment_signal`, source community and timestamp, plus optional deterministic summary statistics.

**Who is it for?** Traders, quant researchers, fintech builders and AI agents that need retail attention and momentum data for tickers without scraping Reddit threads or building their own mention pipeline.

**Which Reddit communities are covered?** The all-stocks and all-crypto aggregations plus r/wallstreetbets, r/stocks, r/investing, r/CryptoCurrency, r/pennystocks, r/options, r/Daytrading, r/Robinhood and r/StockMarket.

**Does it need a Reddit login or API key?** No. The Apify Actor reads public Reddit discussion metrics through the ApeWisdom API and needs no Reddit credentials. The self-hosted A2A server needs an Apify API token server-side to run the Actor.

**What does it cost?** The Apify Actor is pay-per-event. In the committed snapshot of the live Free plan pricing, each result is $0.001 ($1.00 per 1,000 results) and the Actor start event is $0.00005 per GB with a minimum of one event. Bronze, Silver and Gold plans have lower per-result rates. The live prices, plan discounts, limits and terms are on the product page: https://apify.com/benthepythondev/stock-sentiment-intelligence

**Is this financial advice?** No. It aggregates publicly available discussion metrics for research and information only. It is not financial, investment or trading advice.

## Pricing and terms

The Stock Sentiment Intelligence Actor is pay-per-event on Apify. In the committed snapshot of the live Free plan pricing, each exported result is $0.001 ($1.00 per 1,000 results) and the Actor start event is $0.00005 per GB with a minimum of one event; Bronze, Silver, Gold, Platinum and Diamond plans have lower per-event rates. The live prices, plan discounts, limits and terms are on the product page:
https://apify.com/benthepythondev/stock-sentiment-intelligence

The underlying mention metrics come from the public ApeWisdom API over Reddit discussion data. Figures change continuously; verify consequential trading, accounting or compliance decisions against primary sources and with a qualified professional.

This project is an independent A2A wrapper around the public Apify Actor. It is not endorsed by Apify, Reddit or ApeWisdom. The Actor page on apify.com is the authoritative source for pricing and terms.

## License

MIT. See `LICENSE`.
