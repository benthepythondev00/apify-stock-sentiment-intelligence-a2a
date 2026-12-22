import http.server
import json
import pathlib
import sys
import threading
import time
import unittest
import urllib.error
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
import generate_card  # noqa: E402
import server  # noqa: E402

SCRAPED_AT = "2026-12-20T18:18:57+00:00"

FIXTURE_TRENDING = [
    {
        "ticker": "NVDA",
        "name": "NVIDIA",
        "rank": 1,
        "mentions_24h": 848,
        "upvotes_24h": 6095,
        "rank_24h_ago": 3,
        "mentions_24h_ago": 412,
        "mention_change_pct": 105.83,
        "rank_change": 2,
        "engagement_ratio": 7.19,
        "sentiment_signal": "STRONG_BULLISH",
        "source": "wallstreetbets",
        "scraped_at": SCRAPED_AT,
    },
    {
        "ticker": "TSLA",
        "name": "Tesla",
        "rank": 2,
        "mentions_24h": 540,
        "upvotes_24h": 2160,
        "rank_24h_ago": 1,
        "mentions_24h_ago": 700,
        "mention_change_pct": -22.86,
        "rank_change": -1,
        "engagement_ratio": 4.0,
        "sentiment_signal": "BEARISH",
        "source": "wallstreetbets",
        "scraped_at": SCRAPED_AT,
    },
    {
        "ticker": "GME",
        "name": "GameStop",
        "rank": 5,
        "mentions_24h": 300,
        "upvotes_24h": 900,
        "rank_24h_ago": 5,
        "mentions_24h_ago": 250,
        "mention_change_pct": 20.0,
        "rank_change": 0,
        "engagement_ratio": 3.0,
        "sentiment_signal": "NEUTRAL",
        "source": "wallstreetbets",
        "scraped_at": SCRAPED_AT,
    },
    {
        "ticker": "AMC",
        "name": "AMC Entertainment",
        "rank": 7,
        "mentions_24h": 150,
        "upvotes_24h": 450,
        "rank_24h_ago": 9,
        "mentions_24h_ago": 300,
        "mention_change_pct": -50.0,
        "rank_change": 2,
        "engagement_ratio": 3.0,
        "sentiment_signal": "NEUTRAL",
        "source": "wallstreetbets",
        "scraped_at": SCRAPED_AT,
    },
]

FIXTURE_CRYPTO = {
    "ticker": "BTC",
    "name": "Bitcoin",
    "rank": 1,
    "mentions_24h": 420,
    "upvotes_24h": 1680,
    "rank_24h_ago": 2,
    "mentions_24h_ago": 350,
    "mention_change_pct": 20.0,
    "rank_change": 1,
    "engagement_ratio": 4.0,
    "sentiment_signal": "BULLISH",
    "source": "all-crypto",
    "scraped_at": SCRAPED_AT,
}

FIXTURE_STOCKS = [
    {
        "ticker": "AAPL",
        "name": "Apple",
        "rank": 1,
        "mentions_24h": 210,
        "upvotes_24h": 1050,
        "rank_24h_ago": 2,
        "mentions_24h_ago": 180,
        "mention_change_pct": 16.67,
        "rank_change": 1,
        "engagement_ratio": 5.0,
        "sentiment_signal": "NEUTRAL",
        "source": "stocks",
        "scraped_at": SCRAPED_AT,
    },
    {
        "ticker": "MSFT",
        "name": "Microsoft",
        "rank": 2,
        "mentions_24h": 120,
        "upvotes_24h": 360,
        "rank_24h_ago": 2,
        "mentions_24h_ago": 100,
        "mention_change_pct": 20.0,
        "rank_change": 0,
        "engagement_ratio": 3.0,
        "sentiment_signal": "NEUTRAL",
        "source": "stocks",
        "scraped_at": SCRAPED_AT,
    },
]

FIXTURE_INVESTING = [
    {
        "ticker": "NVDA",
        "name": "NVIDIA",
        "rank": 1,
        "mentions_24h": 180,
        "upvotes_24h": 720,
        "rank_24h_ago": 1,
        "mentions_24h_ago": 150,
        "mention_change_pct": 20.0,
        "rank_change": 0,
        "engagement_ratio": 4.0,
        "sentiment_signal": "NEUTRAL",
        "source": "investing",
        "scraped_at": SCRAPED_AT,
    },
]

FIXTURE_BY_SOURCE = {
    "wallstreetbets": FIXTURE_TRENDING,
    "stocks": FIXTURE_STOCKS,
    "investing": FIXTURE_INVESTING,
}

NOT_FOUND_ROW = {
    "ticker": "FAKE",
    "name": None,
    "mentions_24h": 0,
    "sentiment_signal": "NOT_FOUND",
    "source": "not_found",
    "scraped_at": SCRAPED_AT,
}


class MockApify(http.server.ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address):
        super().__init__(address, MockApifyHandler)
        self.lock = threading.Lock()
        self.actor_inputs = []
        self.runs = {}
        self.datasets = {}
        self.aborts = []
        self.counter = 0
        self.token = "test-token"


class MockApifyHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        return

    def _send(self, status, payload):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _authorized(self):
        query = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
        return query.get("token", [""])[0] == self.server.token

    def do_POST(self):
        if not self._authorized():
            return self._send(401, {"error": {"type": "unauthorized"}})
        path = urllib.parse.urlparse(self.path).path
        length = int(self.headers.get("Content-Length") or 0)
        body = json.loads(self.rfile.read(length).decode("utf-8")) if length else {}
        if path == "/v2/acts/benthepythondev~stock-sentiment-intelligence/runs":
            mode = body.get("mode", "trending")
            tickers = [str(t).upper() for t in (body.get("tickers") or [])]
            status = "RUNNING"
            message = ""
            slow = False
            if mode == "specific_tickers":
                items = []
                for ticker in tickers:
                    if ticker in {"NVDA", "TSLA"}:
                        row = dict(FIXTURE_TRENDING[0 if ticker == "NVDA" else 1])
                        row["ticker"] = ticker
                        items.append(row)
                    elif ticker == "BTC":
                        items.append(dict(FIXTURE_CRYPTO))
                    elif ticker == "FAKE":
                        items.append(dict(NOT_FOUND_ROW))
                    else:
                        row = dict(NOT_FOUND_ROW)
                        row["ticker"] = ticker
                        items.append(row)
                if "FAILRUN" in tickers:
                    status = "FAILED"
                    message = "Simulated actor failure"
                elif "NOROWS" in tickers:
                    items = [{"status": "no_results", "message": "The run finished and found no results for this input."}]
                elif "EMPTY" in tickers:
                    items = []
                elif "SLOWRUN" in tickers:
                    slow = True
            elif mode == "multi_source":
                sources = body.get("sources") or []
                max_results = int(body.get("maxResults", 10))
                per_source = max_results // len(sources) if sources else 0
                items = []
                for source_name in sources:
                    for row in FIXTURE_BY_SOURCE.get(source_name, [])[:per_source]:
                        item = dict(row)
                        item["source"] = source_name
                        items.append(item)
            else:
                filter_type = body.get("filterType", "all-stocks")
                max_results = int(body.get("maxResults", 10))
                items = [dict(row) for row in FIXTURE_TRENDING[:max_results]]
                if filter_type == "all-crypto":
                    items = [dict(FIXTURE_CRYPTO)]
                if body.get("includeCrypto") and filter_type == "all-stocks":
                    items.append(dict(FIXTURE_CRYPTO))
            with self.server.lock:
                self.server.counter += 1
                run_id = f"run-{self.server.counter}"
                dataset_id = f"ds-{self.server.counter}"
                run = {
                    "id": run_id,
                    "status": status,
                    "defaultDatasetId": dataset_id,
                    "statusMessage": message,
                    "slow": slow,
                }
                self.server.runs[run_id] = run
                self.server.datasets[dataset_id] = items
                self.server.actor_inputs.append(body)
            return self._send(200, {"data": run})
        if path.startswith("/v2/actor-runs/") and path.endswith("/abort"):
            run_id = path.split("/")[3]
            with self.server.lock:
                run = self.server.runs.get(run_id)
                if run:
                    run["status"] = "ABORTED"
                self.server.aborts.append(run_id)
            return self._send(200, {"data": run or {}})
        return self._send(404, {"error": {"type": "record-not-found"}})

    def do_GET(self):
        if not self._authorized():
            return self._send(401, {"error": {"type": "unauthorized"}})
        path = urllib.parse.urlparse(self.path).path
        if path.startswith("/v2/actor-runs/"):
            run_id = path.split("/")[3]
            with self.server.lock:
                run = self.server.runs.get(run_id)
                if not run:
                    return self._send(404, {"error": {"type": "record-not-found"}})
                if run["status"] == "RUNNING" and not run.get("slow"):
                    run["status"] = "SUCCEEDED"
                payload = dict(run)
            return self._send(200, {"data": payload})
        if path.startswith("/v2/datasets/") and path.endswith("/items"):
            dataset_id = path.split("/")[3]
            with self.server.lock:
                items = self.server.datasets.get(dataset_id, [])
            return self._send(200, items)
        return self._send(404, {"error": {"type": "record-not-found"}})


def request(url, method="GET", payload=None, headers=None, raw=None):
    data = None
    request_headers = {"X-IE-Probe": "1"}
    if raw is not None:
        data = raw.encode("utf-8") if isinstance(raw, str) else raw
        request_headers["Content-Type"] = "application/json"
    elif payload is not None:
        data = json.dumps(payload).encode("utf-8")
        request_headers["Content-Type"] = "application/json"
    if headers:
        request_headers.update(headers)
    req = urllib.request.Request(url, data=data, method=method, headers=request_headers)
    try:
        with urllib.request.urlopen(req, timeout=20) as response:
            return response.status, response.headers, response.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.headers, exc.read()


class A2AServerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.mock = MockApify(("127.0.0.1", 0))
        cls.mock_url = f"http://127.0.0.1:{cls.mock.server_address[1]}"
        cls.mock_thread = threading.Thread(target=cls.mock.serve_forever, daemon=True)
        cls.mock_thread.start()
        client = server.ApifyClient(
            token="test-token",
            base_url=cls.mock_url,
            actor="benthepythondev~stock-sentiment-intelligence",
            timeout=5,
            poll_interval=0.01,
        )
        cls.httpd = server.create_server("127.0.0.1", 0, client=client, public_url="", bearer_token="")
        cls.base = f"http://127.0.0.1:{cls.httpd.server_address[1]}"
        cls.thread = threading.Thread(target=cls.httpd.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.httpd.shutdown()
        cls.httpd.server_close()
        cls.mock.shutdown()
        cls.mock.server_close()

    def rpc(self, method, params=None, headers=None, request_id=1):
        payload = {"jsonrpc": "2.0", "id": request_id, "method": method}
        if params is not None:
            payload["params"] = params
        status, resp_headers, body = request(self.base + "/a2a", "POST", payload, headers)
        self.assertEqual(status, 200)
        return json.loads(body.decode("utf-8"))

    def message(self, data=None, text=None, context_id=None, task_id=None):
        parts = []
        if data is not None:
            parts.append({"data": data, "mediaType": "application/json"})
        if text is not None:
            parts.append({"text": text, "mediaType": "text/plain"})
        message = {"messageId": "msg-" + str(time.time_ns()), "role": "ROLE_USER", "parts": parts}
        if context_id:
            message["contextId"] = context_id
        if task_id:
            message["taskId"] = task_id
        return message

    def send(self, data=None, text=None, skill=None, context_id=None, **params):
        payload_data = dict(data or {})
        if skill:
            payload_data["skill"] = skill
        msg = self.message(data=payload_data if payload_data else None, text=text, context_id=context_id)
        params = dict(params)
        params["message"] = msg
        return self.rpc("SendMessage", params)

    def last_actor_input(self):
        with self.mock.lock:
            return self.mock.actor_inputs[-1]

    # ---- discovery files -------------------------------------------------------------------------------------------

    def test_card_is_valid_a2a_v1(self):
        status, headers, body = request(self.base + "/.well-known/agent-card.json")
        self.assertEqual(status, 200)
        self.assertEqual(headers.get("Access-Control-Allow-Origin"), "*")
        self.assertIn("max-age=3600", headers.get("Cache-Control", ""))
        self.assertTrue(headers.get("ETag"))
        card = json.loads(body)
        committed = json.loads((ROOT / "agent-card.json").read_text(encoding="utf-8"))
        self.assertEqual(generate_card.validate_card(committed), [])
        self.assertEqual(card["name"], committed["name"])
        self.assertEqual(card["documentationUrl"], server.PRODUCT_URL)
        self.assertEqual(card["provider"], {"organization": "benthepythondev", "url": "https://apify.com/benthepythondev"})
        self.assertEqual(card["capabilities"], {"streaming": False, "pushNotifications": False, "extendedAgentCard": False})
        interface = card["supportedInterfaces"][0]
        self.assertEqual(interface["url"], self.base + "/a2a")
        self.assertEqual(interface["protocolBinding"], "JSONRPC")
        self.assertEqual(interface["protocolVersion"], "1.0")
        self.assertEqual(
            [skill["id"] for skill in card["skills"]],
            ["stock.trending", "stock.tickers", "stock.multi_source", "stock.sentiment_summary"],
        )
        self.assertIn("iconUrl", card)

    def test_card_etag_conditional_304(self):
        status, headers, _ = request(self.base + "/.well-known/agent-card.json")
        etag = headers.get("ETag")
        status2, headers2, body2 = request(
            self.base + "/.well-known/agent-card.json", headers={"If-None-Match": etag}
        )
        self.assertEqual(status2, 304)
        self.assertEqual(body2, b"")

    def test_card_uses_request_host_and_public_url(self):
        service = server.A2AService(
            json.loads((ROOT / "agent-card.json").read_text(encoding="utf-8")),
            json.loads((ROOT / "agents.json").read_text(encoding="utf-8")),
            server.ApifyClient(token="x"),
            server.TaskStore(),
        )
        card = service.card_for("https://agent.example.org")
        self.assertEqual(card["supportedInterfaces"][0]["url"], "https://agent.example.org/a2a")
        catalog = service.agents_for("https://agent.example.org")
        self.assertEqual(catalog[0]["agent_card_url"], "https://agent.example.org/.well-known/agent-card.json")
        self.assertEqual(catalog[0]["url"], "https://agent.example.org/a2a")

    def test_agents_catalog_served(self):
        status, headers, body = request(self.base + "/.well-known/agents.json")
        self.assertEqual(status, 200)
        self.assertIn("max-age=3600", headers.get("Cache-Control", ""))
        catalog = json.loads(body)
        committed = json.loads((ROOT / "agents.json").read_text(encoding="utf-8"))
        self.assertEqual(len(catalog), 1)
        self.assertEqual(catalog[0]["name"], committed[0]["name"])
        self.assertEqual(catalog[0]["url"], self.base + "/a2a")
        self.assertEqual(catalog[0]["agent_card_url"], self.base + "/.well-known/agent-card.json")
        self.assertEqual(catalog[0]["documentation_url"], server.PRODUCT_URL)
        self.assertEqual(catalog[0]["authentication"], {"type": "none"})
        self.assertEqual(
            [cap["name"] for cap in catalog[0]["capabilities"]],
            ["trending", "tickers", "multi_source", "sentiment_summary"],
        )
        for capability in catalog[0]["capabilities"]:
            self.assertEqual(capability["input_schema"]["type"], "object")
            self.assertEqual(capability["output_schema"]["type"], "object")
        self.assertIn("summary", catalog[0]["capabilities"][3]["output_schema"]["properties"])

    def test_health_root_and_errors(self):
        status, _, body = request(self.base + "/health")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["status"], "healthy")
        status, _, body = request(self.base + "/")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["rpc_endpoint"], self.base + "/a2a")
        status, _, body = request(self.base + "/a2a")
        self.assertEqual(status, 405)
        self.assertEqual(json.loads(body)["error"], "method_not_allowed")
        status, _, body = request(self.base + "/nope")
        self.assertEqual(status, 404)
        status, headers, body = request(self.base + "/.well-known/agent-card.json", method="OPTIONS")
        self.assertEqual(status, 204)
        self.assertEqual(headers.get("Access-Control-Allow-Origin"), "*")
        status, headers, body = request(self.base + "/health", method="HEAD")
        self.assertEqual(status, 200)
        self.assertEqual(body, b"")

    def test_committed_files_and_prose_policy(self):
        snapshot = json.loads((ROOT / "data" / "stock-sentiment-intelligence-actor.json").read_text(encoding="utf-8"))
        card = json.loads((ROOT / "agent-card.json").read_text(encoding="utf-8"))
        agents = json.loads((ROOT / "agents.json").read_text(encoding="utf-8"))
        self.assertEqual(snapshot["actor"], "benthepythondev/stock-sentiment-intelligence")
        self.assertEqual(snapshot["store_url"], server.PRODUCT_URL)
        self.assertEqual(card["name"], snapshot["title"])
        self.assertEqual(card["version"], snapshot["version"])
        self.assertEqual(card["documentationUrl"], snapshot["store_url"])
        self.assertEqual(agents[0]["version"], snapshot["version"])
        self.assertEqual(
            generate_card.build_card(snapshot, generate_card.DEFAULT_BASE_URL),
            card,
        )
        self.assertEqual(
            generate_card.build_agents(snapshot, generate_card.DEFAULT_BASE_URL),
            agents,
        )
        readme = (ROOT / "README.md").read_text(encoding="utf-8")
        llms = (ROOT / "llms.txt").read_text(encoding="utf-8")
        for text in (readme, llms):
            self.assertIn(server.PRODUCT_URL, text)
            low = text.lower()
            for banned in (
                "github.io",
                "stripe.com",
                "gumroad",
                "rapidapi",
                "api.market",
                "mcpize",
                "lemonsqueezy",
                "paypal",
                "also available on",
            ):
                self.assertNotIn(banned, low)
        for path in ("LICENSE", "Dockerfile", ".github/workflows/tests.yml", ".gitignore"):
            self.assertTrue((ROOT / path).is_file(), path)

    # ---- task execution --------------------------------------------------------------------------------------------

    def test_trending_task_completes(self):
        response = self.send(data={"filterType": "wallstreetbets", "maxResults": 5}, skill="stock.trending")
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["skill"], "stock.trending")
        self.assertEqual(payload["mode"], "trending")
        self.assertEqual(payload["count"], 4)
        self.assertEqual(payload["items"][0]["ticker"], "NVDA")
        self.assertEqual(payload["source"], server.PRODUCT_URL)
        self.assertTrue(payload["runId"])
        self.assertTrue(payload["datasetId"])
        self.assertEqual(
            self.last_actor_input(),
            {"mode": "trending", "filterType": "wallstreetbets", "maxResults": 5, "includeCrypto": False},
        )
        text_part = task["artifacts"][0]["parts"][1]["text"]
        self.assertIn("returned 4 ticker row(s)", text_part)
        self.assertIn(server.PRODUCT_URL, text_part)
        self.assertEqual(task["history"][-1]["role"], "ROLE_AGENT")

    def test_trending_default_input(self):
        response = self.send(data={}, skill="stock.trending")
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        self.assertEqual(
            self.last_actor_input(),
            {"mode": "trending", "filterType": "all-stocks", "maxResults": 10, "includeCrypto": False},
        )

    def test_trending_include_crypto(self):
        response = self.send(
            data={"filterType": "all-stocks", "maxResults": 10, "includeCrypto": True},
            skill="stock.trending",
        )
        payload = response["result"]["task"]["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["count"], 5)
        self.assertEqual(payload["items"][-1]["ticker"], "BTC")
        self.assertTrue(self.last_actor_input()["includeCrypto"])

    def test_trending_all_crypto_filter(self):
        response = self.send(data={"filterType": "all-crypto"}, skill="stock.trending")
        payload = response["result"]["task"]["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["count"], 1)
        self.assertEqual(payload["items"][0]["source"], "all-crypto")

    def test_specific_tickers_task(self):
        response = self.send(data={"tickers": ["nvda", "$TSLA", "FAKE"]}, skill="stock.tickers")
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["mode"], "specific_tickers")
        self.assertEqual(payload["input"], {"mode": "specific_tickers", "tickers": ["NVDA", "TSLA", "FAKE"]})
        self.assertEqual(payload["count"], 3)
        self.assertEqual([row["ticker"] for row in payload["items"]], ["NVDA", "TSLA", "FAKE"])
        self.assertEqual(payload["items"][2]["sentiment_signal"], "NOT_FOUND")
        self.assertEqual(payload["items"][2]["source"], "not_found")
        self.assertEqual(self.last_actor_input(), {"mode": "specific_tickers", "tickers": ["NVDA", "TSLA", "FAKE"]})

    def test_multi_source_task(self):
        response = self.send(
            data={"sources": ["wallstreetbets", "stocks", "investing"], "maxResults": 30},
            skill="stock.multi_source",
        )
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["mode"], "multi_source")
        self.assertEqual(payload["count"], 7)
        self.assertEqual(
            self.last_actor_input(),
            {"mode": "multi_source", "sources": ["wallstreetbets", "stocks", "investing"], "maxResults": 30},
        )
        sources = [row["source"] for row in payload["items"]]
        self.assertEqual(sources.count("wallstreetbets"), 4)
        self.assertEqual(sources.count("stocks"), 2)
        self.assertEqual(sources.count("investing"), 1)

    # ---- summaries -------------------------------------------------------------------------------------------------

    def test_summary_trending(self):
        response = self.send(
            data={"mode": "trending", "filterType": "wallstreetbets", "maxResults": 5},
            skill="stock.sentiment_summary",
        )
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["skill"], "stock.sentiment_summary")
        self.assertEqual(payload["mode"], "trending")
        summary = payload["summary"]
        self.assertEqual(summary["result_count"], 4)
        self.assertEqual(summary["sources"], [{"source": "wallstreetbets", "results": 4, "share": 1.0}])
        self.assertEqual(summary["sentiment_signals"], {"STRONG_BULLISH": 1, "NEUTRAL": 2, "BEARISH": 1})
        self.assertEqual(summary["totals"], {"mentions_24h": 1838, "upvotes_24h": 9605, "mentions_24h_ago": 1662})
        self.assertEqual(summary["averages"]["mentions_24h"], {"count": 4, "mean": 459.5})
        self.assertEqual(summary["averages"]["upvotes_24h"], {"count": 4, "mean": 2401.25})
        self.assertEqual(summary["averages"]["mention_change_pct"], {"count": 4, "mean": 13.2425})
        self.assertEqual(summary["averages"]["engagement_ratio"], {"count": 4, "mean": 4.2975})
        self.assertEqual(summary["averages"]["rank_change"], {"count": 4, "mean": 0.75})
        self.assertEqual(
            [row["ticker"] for row in summary["top_tickers_by_mentions"]],
            ["NVDA", "TSLA", "GME", "AMC"],
        )
        self.assertEqual([row["ticker"] for row in summary["top_gainers"]], ["NVDA", "GME", "TSLA", "AMC"])
        self.assertEqual([row["ticker"] for row in summary["top_losers"]], ["AMC", "TSLA", "GME", "NVDA"])
        self.assertEqual(summary["not_found"], {"count": 0, "tickers": []})
        self.assertEqual(summary["missing_fields"], {})
        self.assertEqual(summary["first_result"]["ticker"], "NVDA")
        self.assertIn("Computed only from the rows returned", summary["note"])
        text_part = task["artifacts"][0]["parts"][1]["text"]
        self.assertIn("Stock sentiment summary of 4 row(s)", text_part)
        self.assertIn("NVDA (848)", text_part)
        self.assertIn("Actor page:", text_part)

    def test_summary_infers_specific_tickers(self):
        response = self.send(data={"tickers": ["NVDA", "TSLA", "FAKE"]}, skill="stock.sentiment_summary")
        payload = response["result"]["task"]["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["mode"], "specific_tickers")
        summary = payload["summary"]
        self.assertEqual(summary["result_count"], 3)
        self.assertEqual(summary["not_found"], {"count": 1, "tickers": ["FAKE"]})
        self.assertEqual(
            summary["sources"],
            [
                {"source": "wallstreetbets", "results": 2, "share": 0.6667},
                {"source": "not_found", "results": 1, "share": 0.3333},
            ],
        )
        self.assertEqual(summary["totals"]["mentions_24h"], 1388)
        self.assertEqual([row["ticker"] for row in summary["top_gainers"]], ["NVDA", "TSLA"])
        self.assertEqual([row["ticker"] for row in summary["top_losers"]], ["TSLA", "NVDA"])
        self.assertEqual(
            summary["missing_fields"],
            {
                "engagement_ratio": 1,
                "mention_change_pct": 1,
                "mentions_24h_ago": 1,
                "name": 1,
                "rank": 1,
                "rank_24h_ago": 1,
                "rank_change": 1,
                "upvotes_24h": 1,
            },
        )
        text_part = response["result"]["task"]["artifacts"][0]["parts"][1]["text"]
        self.assertIn("Not found: 1 (FAKE)", text_part)

    def test_summary_infers_multi_source(self):
        response = self.send(
            data={"sources": ["wallstreetbets", "stocks", "investing"], "maxResults": 30},
            skill="stock.sentiment_summary",
        )
        payload = response["result"]["task"]["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["mode"], "multi_source")
        summary = payload["summary"]
        self.assertEqual(summary["result_count"], 7)
        self.assertEqual(
            summary["sources"],
            [
                {"source": "wallstreetbets", "results": 4, "share": 0.5714},
                {"source": "stocks", "results": 2, "share": 0.2857},
                {"source": "investing", "results": 1, "share": 0.1429},
            ],
        )
        self.assertEqual(summary["top_tickers_by_mentions"][0]["ticker"], "NVDA")
        self.assertEqual(summary["top_tickers_by_mentions"][0]["mentions_24h"], 848)

    def test_empty_actor_run_completes_with_zero_rows(self):
        response = self.send(data={"tickers": ["NOROWS"]}, skill="stock.tickers")
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["count"], 0)
        self.assertEqual(payload["items"], [])
        self.assertIn("returned no ticker rows", task["artifacts"][0]["parts"][1]["text"])

    def test_truly_empty_dataset_completes_with_zero_rows(self):
        response = self.send(data={"tickers": ["EMPTY"]}, skill="stock.tickers")
        payload = response["result"]["task"]["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["count"], 0)
        self.assertEqual(payload["items"], [])

    def test_empty_summary_has_zero_count(self):
        response = self.send(data={"tickers": ["NOROWS"]}, skill="stock.sentiment_summary")
        payload = response["result"]["task"]["artifacts"][0]["parts"][0]["data"]
        summary = payload["summary"]
        self.assertEqual(summary["result_count"], 0)
        self.assertEqual(summary["sources"], [])
        self.assertEqual(summary["sentiment_signals"], {})
        self.assertIsNone(summary["first_result"])
        self.assertIn("nothing to summarize", response["result"]["task"]["artifacts"][0]["parts"][1]["text"])

    # ---- plain-text intents ----------------------------------------------------------------------------------------

    def test_plain_text_trending_intent(self):
        response = self.send(text="What are the top trending stocks on WallStreetBets right now?")
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        self.assertEqual(
            self.last_actor_input(),
            {"mode": "trending", "filterType": "wallstreetbets", "maxResults": 10, "includeCrypto": False},
        )

    def test_plain_text_tickers_intent(self):
        response = self.send(text="Look up Reddit sentiment for NVDA and TSLA")
        payload = response["result"]["task"]["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["mode"], "specific_tickers")
        self.assertEqual(payload["input"]["tickers"], ["NVDA", "TSLA"])

    def test_plain_text_cashtag_tickers_intent(self):
        response = self.send(text="Get mention momentum for $BTC and $ETH")
        payload = response["result"]["task"]["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["mode"], "specific_tickers")
        self.assertEqual(payload["input"]["tickers"], ["BTC", "ETH"])

    def test_plain_text_multi_source_intent(self):
        response = self.send(text="Compare trending stock sentiment across wallstreetbets, stocks and investing")
        payload = response["result"]["task"]["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["mode"], "multi_source")
        self.assertEqual(payload["input"]["sources"], ["wallstreetbets", "stocks", "investing"])

    def test_plain_text_summary_intent(self):
        response = self.send(text="Summarize trending stock sentiment on wallstreetbets")
        payload = response["result"]["task"]["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["skill"], "stock.sentiment_summary")
        self.assertEqual(payload["mode"], "trending")
        self.assertEqual(payload["input"]["filterType"], "wallstreetbets")

    def test_plain_text_multi_source_summary_intent(self):
        response = self.send(text="Summarize the top movers across wallstreetbets, stocks and investing")
        payload = response["result"]["task"]["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["skill"], "stock.sentiment_summary")
        self.assertEqual(payload["mode"], "multi_source")
        self.assertEqual(payload["input"]["sources"], ["wallstreetbets", "stocks", "investing"])

    def test_plain_text_ticker_summary_intent(self):
        response = self.send(text="Summarize NVDA sentiment")
        payload = response["result"]["task"]["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["skill"], "stock.sentiment_summary")
        self.assertEqual(payload["mode"], "specific_tickers")
        self.assertEqual(payload["input"]["tickers"], ["NVDA"])

    def test_plain_text_json_part(self):
        response = self.send(text='{"tickers": ["NVDA", "TSLA", "BTC"]}')
        payload = response["result"]["task"]["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["mode"], "specific_tickers")
        self.assertEqual(payload["input"]["tickers"], ["NVDA", "TSLA", "BTC"])

    # ---- validation ------------------------------------------------------------------------------------------------

    def test_invalid_params_errors(self):
        cases = [
            ({"skill": "stock.unknown"}, "unknown skill"),
            ({"skill": "stock.trending", "filterType": "nasdaq"}, "filterType"),
            ({"skill": "stock.trending", "maxResults": 0}, "maxResults"),
            ({"skill": "stock.trending", "maxResults": 501}, "maxResults"),
            ({"skill": "stock.trending", "maxResults": "ten"}, "maxResults"),
            ({"skill": "stock.trending", "maxResults": True}, "maxResults"),
            ({"skill": "stock.trending", "tickers": ["NVDA"]}, "unknown input field"),
            ({"skill": "stock.trending", "includeCrypto": "maybe"}, "includeCrypto"),
            ({"skill": "stock.tickers"}, "tickers"),
            ({"skill": "stock.tickers", "tickers": []}, "tickers"),
            ({"skill": "stock.tickers", "tickers": ["BAD$TICKER"]}, "invalid ticker"),
            ({"skill": "stock.tickers", "tickers": ["NVDA"], "filterType": "stocks"}, "unknown input field"),
            ({"skill": "stock.multi_source", "sources": ["nosuch"]}, "unknown source"),
            ({"skill": "stock.multi_source", "sources": []}, "sources"),
            ({"skill": "stock.summary_bad"}, "unknown skill"),
            ({"skill": "stock.trending", "mode": "multi_source"}, "does not match skill"),
            ({"skill": "stock.sentiment_summary", "mode": "bogus"}, "mode"),
        ]
        for data, expected in cases:
            response = self.send(data=data)
            error = response.get("error")
            self.assertIsNotNone(error, data)
            self.assertEqual(error["code"], -32602, data)
            self.assertIn(expected, error["message"], data)

    def test_invalid_message_shapes(self):
        base = self.rpc("SendMessage", {"message": {"role": "ROLE_USER", "parts": [{"data": {}}]}})
        self.assertEqual(base["error"]["code"], -32602)
        no_role = self.rpc("SendMessage", {"message": {"messageId": "m", "parts": [{"data": {}}]}})
        self.assertEqual(no_role["error"]["code"], -32602)
        bad_role = self.rpc("SendMessage", {"message": {"messageId": "m", "role": "ROLE_AGENT", "parts": [{"data": {}}]}})
        self.assertEqual(bad_role["error"]["code"], -32602)
        no_parts = self.rpc("SendMessage", {"message": {"messageId": "m", "role": "ROLE_USER", "parts": []}})
        self.assertEqual(no_parts["error"]["code"], -32602)
        bad_part = self.rpc("SendMessage", {"message": {"messageId": "m", "role": "ROLE_USER", "parts": [{"foo": 1}]}})
        self.assertEqual(bad_part["error"]["code"], -32602)
        no_message = self.rpc("SendMessage", {})
        self.assertEqual(no_message["error"]["code"], -32602)

    # ---- task lifecycle --------------------------------------------------------------------------------------------

    def test_task_lifecycle_and_listing(self):
        context_id = "ctx-lifecycle"
        response = self.send(data={"tickers": ["NVDA"]}, context_id=context_id)
        task_id = response["result"]["task"]["id"]
        got = self.rpc("GetTask", {"id": task_id})
        self.assertEqual(got["result"]["id"], task_id)
        listed = self.rpc("ListTasks", {"contextId": context_id, "pageSize": 10})
        self.assertEqual(listed["result"]["totalSize"], 1)
        self.assertEqual(listed["result"]["tasks"][0]["id"], task_id)
        self.assertEqual(listed["result"]["tasks"][0]["status"]["state"], "TASK_STATE_COMPLETED")
        self.assertNotIn("artifacts", listed["result"]["tasks"][0])
        with_artifacts = self.rpc(
            "ListTasks", {"contextId": context_id, "pageSize": 10, "includeArtifacts": True, "historyLength": 1}
        )
        self.assertIn("artifacts", with_artifacts["result"]["tasks"][0])
        self.assertEqual(len(with_artifacts["result"]["tasks"][0]["history"]), 1)
        by_status = self.rpc("ListTasks", {"status": "TASK_STATE_COMPLETED", "pageSize": 100})
        self.assertGreaterEqual(by_status["result"]["totalSize"], 1)

    def test_list_tasks_pagination(self):
        context_id = "ctx-pagination"
        for _ in range(3):
            self.send(data={"tickers": ["NVDA"]}, context_id=context_id)
        page1 = self.rpc("ListTasks", {"contextId": context_id, "pageSize": 2})
        self.assertEqual(len(page1["result"]["tasks"]), 2)
        self.assertTrue(page1["result"]["nextPageToken"])
        page2 = self.rpc("ListTasks", {"contextId": context_id, "pageSize": 2, "pageToken": page1["result"]["nextPageToken"]})
        self.assertEqual(len(page2["result"]["tasks"]), 1)
        self.assertEqual(page2["result"]["nextPageToken"], "")
        bad = self.rpc("ListTasks", {"pageToken": "!!!"})
        self.assertEqual(bad["error"]["code"], -32602)
        bad_status = self.rpc("ListTasks", {"status": "NOPE"})
        self.assertEqual(bad_status["error"]["code"], -32602)

    def test_get_and_cancel_unknown_and_terminal(self):
        unknown = self.rpc("GetTask", {"id": "missing"})
        self.assertEqual(unknown["error"]["code"], -32001)
        cancel_unknown = self.rpc("CancelTask", {"id": "missing"})
        self.assertEqual(cancel_unknown["error"]["code"], -32001)
        response = self.send(data={"tickers": ["NVDA"]})
        task_id = response["result"]["task"]["id"]
        cancel_done = self.rpc("CancelTask", {"id": task_id})
        self.assertEqual(cancel_done["error"]["code"], -32002)
        bad_history = self.rpc("GetTask", {"id": task_id, "historyLength": -1})
        self.assertEqual(bad_history["error"]["code"], -32602)
        stripped = self.rpc("GetTask", {"id": task_id, "historyLength": 0})
        self.assertNotIn("history", stripped["result"])

    def test_unknown_method_and_unsupported_capabilities(self):
        unknown = self.rpc("NoSuchMethod", {})
        self.assertEqual(unknown["error"]["code"], -32601)
        streaming = self.rpc("SendStreamingMessage", {})
        self.assertEqual(streaming["error"]["code"], -32004)
        extended = self.rpc("GetExtendedAgentCard", {})
        self.assertEqual(extended["error"]["code"], -32004)
        push = self.rpc("CreateTaskPushNotificationConfig", {})
        self.assertEqual(push["error"]["code"], -32003)
        self.assertEqual(push["error"]["data"][0]["reason"], "PUSH_NOTIFICATION_NOT_SUPPORTED")

    def test_version_header(self):
        ok = self.rpc("ListTasks", {}, headers={"A2A-Version": "1.0"})
        self.assertIn("result", ok)
        bad = self.rpc("ListTasks", {}, headers={"A2A-Version": "2.0"})
        self.assertEqual(bad["error"]["code"], -32009)
        self.assertEqual(bad["error"]["data"][0]["reason"], "VERSION_NOT_SUPPORTED")

    def test_return_immediately_and_cancel(self):
        msg = self.message(data={"tickers": ["SLOWRUN"]})
        response = self.rpc("SendMessage", {"message": msg, "configuration": {"returnImmediately": True}})
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_SUBMITTED")
        deadline = time.time() + 5
        state = "TASK_STATE_SUBMITTED"
        while time.time() < deadline:
            got = self.rpc("GetTask", {"id": task["id"]})
            state = got["result"]["status"]["state"]
            if state != "TASK_STATE_SUBMITTED":
                break
            time.sleep(0.02)
        self.assertEqual(state, "TASK_STATE_WORKING")
        canceled = self.rpc("CancelTask", {"id": task["id"]})
        self.assertEqual(canceled["result"]["status"]["state"], "TASK_STATE_CANCELED")
        deadline = time.time() + 5
        while time.time() < deadline:
            with self.mock.lock:
                if self.mock.aborts:
                    break
            time.sleep(0.02)
        with self.mock.lock:
            self.assertTrue(self.mock.aborts)

    def test_return_immediately_completes(self):
        msg = self.message(data={"tickers": ["NVDA"]})
        response = self.rpc("SendMessage", {"message": msg, "configuration": {"returnImmediately": True}})
        task_id = response["result"]["task"]["id"]
        deadline = time.time() + 5
        state = ""
        while time.time() < deadline:
            got = self.rpc("GetTask", {"id": task_id})
            state = got["result"]["status"]["state"]
            if state == "TASK_STATE_COMPLETED":
                break
            time.sleep(0.02)
        self.assertEqual(state, "TASK_STATE_COMPLETED")
        final = self.rpc("GetTask", {"id": task_id})
        self.assertEqual(final["result"]["artifacts"][0]["parts"][0]["data"]["count"], 1)

    def test_actor_failure_becomes_failed_task(self):
        response = self.send(data={"tickers": ["FAILRUN"]}, skill="stock.tickers")
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_FAILED")
        self.assertIn("Simulated actor failure", task["status"]["message"]["parts"][0]["text"])

    def test_json_rpc_protocol_errors(self):
        cases = [
            ({"jsonrpc": "1.0", "id": 1, "method": "ListTasks"}, -32600),
            ({"jsonrpc": "2.0", "id": 1}, -32600),
            ({"jsonrpc": "2.0", "id": 1, "method": "ListTasks", "params": []}, -32602),
        ]
        for payload, code in cases:
            status, _, body = request(self.base + "/a2a", "POST", payload)
            self.assertEqual(status, 200)
            self.assertEqual(json.loads(body)["error"]["code"], code)
        status, _, body = request(self.base + "/a2a", "POST", raw="{not json")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["error"]["code"], -32700)
        status, _, body = request(self.base + "/a2a", "POST", raw="[]")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["error"]["code"], -32600)

    def test_batch_requests(self):
        payload = [
            {"jsonrpc": "2.0", "id": 1, "method": "ListTasks", "params": {"pageSize": 1}},
            {"jsonrpc": "2.0", "id": 2, "method": "GetTask", "params": {"id": "missing"}},
            {"jsonrpc": "2.0", "method": "ListTasks", "params": {"pageSize": 1}},
        ]
        status, _, body = request(self.base + "/a2a", "POST", payload)
        self.assertEqual(status, 200)
        responses = json.loads(body)
        self.assertEqual(len(responses), 2)
        self.assertIn("result", responses[0])
        self.assertEqual(responses[1]["error"]["code"], -32001)
        silent = request(
            self.base + "/a2a",
            "POST",
            [{"jsonrpc": "2.0", "method": "ListTasks", "params": {"pageSize": 1}}],
        )
        self.assertEqual(silent[0], 204)

    def test_notification_returns_no_content(self):
        payload = {"jsonrpc": "2.0", "method": "ListTasks", "params": {"pageSize": 1}}
        status, _, body = request(self.base + "/a2a", "POST", payload)
        self.assertEqual(status, 204)
        self.assertEqual(body, b"")


class AuthAndConfigTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.mock = MockApify(("127.0.0.1", 0))
        cls.mock_url = f"http://127.0.0.1:{cls.mock.server_address[1]}"
        cls.thread = threading.Thread(target=cls.mock.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.mock.shutdown()
        cls.mock.server_close()

    def start(self, token="test-token", bearer=""):
        client = server.ApifyClient(
            token=token,
            base_url=self.mock_url,
            actor="benthepythondev~stock-sentiment-intelligence",
            timeout=5,
            poll_interval=0.01,
        )
        httpd = server.create_server("127.0.0.1", 0, client=client, public_url="", bearer_token=bearer)
        thread = threading.Thread(target=httpd.serve_forever, daemon=True)
        thread.start()
        return httpd, f"http://127.0.0.1:{httpd.server_address[1]}"

    def test_bearer_token_protects_rpc_and_card_declares_scheme(self):
        httpd, base = self.start(bearer="secret-token")
        try:
            status, _, body = request(base + "/.well-known/agent-card.json")
            card = json.loads(body)
            self.assertIn("bearerAuth", card["securitySchemes"])
            self.assertEqual(card["securityRequirements"], [{"schemes": {"bearerAuth": {"list": []}}}])
            catalog = json.loads(request(base + "/.well-known/agents.json")[2])
            self.assertEqual(catalog[0]["authentication"]["type"], "bearer")
            payload = {"jsonrpc": "2.0", "id": 1, "method": "ListTasks", "params": {}}
            status, _, _ = request(base + "/a2a", "POST", payload)
            self.assertEqual(status, 401)
            status, _, body = request(base + "/a2a", "POST", payload, headers={"Authorization": "Bearer secret-token"})
            self.assertEqual(status, 200)
            self.assertIn("result", json.loads(body))
            health = request(base + "/health")
            self.assertEqual(health[0], 200)
        finally:
            httpd.shutdown()
            httpd.server_close()

    def test_missing_apify_token_fails_task_with_actionable_message(self):
        httpd, base = self.start(token="")
        try:
            payload = {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "SendMessage",
                "params": {
                    "message": {
                        "messageId": "m1",
                        "role": "ROLE_USER",
                        "parts": [{"data": {"filterType": "wallstreetbets"}}],
                    }
                },
            }
            status, _, body = request(base + "/a2a", "POST", payload)
            self.assertEqual(status, 200)
            task = json.loads(body)["result"]["task"]
            self.assertEqual(task["status"]["state"], "TASK_STATE_FAILED")
            self.assertIn("APIFY_TOKEN is not set", task["status"]["message"]["parts"][0]["text"])
        finally:
            httpd.shutdown()
            httpd.server_close()

    def test_bad_apify_token_is_failed_not_crash(self):
        httpd, base = self.start(token="wrong-token")
        try:
            payload = {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "SendMessage",
                "params": {
                    "message": {
                        "messageId": "m1",
                        "role": "ROLE_USER",
                        "parts": [{"data": {"filterType": "wallstreetbets"}}],
                    }
                },
            }
            status, _, body = request(base + "/a2a", "POST", payload)
            self.assertEqual(status, 200)
            task = json.loads(body)["result"]["task"]
            self.assertEqual(task["status"]["state"], "TASK_STATE_FAILED")
            self.assertIn("HTTP 401", task["status"]["message"]["parts"][0]["text"])
        finally:
            httpd.shutdown()
            httpd.server_close()


class HelperTests(unittest.TestCase):
    def test_build_actor_input_defaults_and_validation(self):
        self.assertEqual(
            server.build_actor_input({}, server.SKILL_TRENDING),
            {"mode": "trending", "filterType": "all-stocks", "maxResults": 10, "includeCrypto": False},
        )
        self.assertEqual(
            server.build_actor_input({"maxResults": "25", "includeCrypto": "true", "filterType": "WallStreetBets"}, "stock.trending"),
            {"mode": "trending", "filterType": "wallstreetbets", "maxResults": 25, "includeCrypto": True},
        )
        self.assertEqual(
            server.build_actor_input({"tickers": "nvda, $tsla btc"}, "stock.tickers"),
            {"mode": "specific_tickers", "tickers": ["NVDA", "TSLA", "BTC"]},
        )
        self.assertEqual(
            server.build_actor_input({"sources": ["r/stocks", "wallstreetbets", "stocks"]}, "stock.multi_source"),
            {"mode": "multi_source", "sources": ["stocks", "wallstreetbets"], "maxResults": 10},
        )
        self.assertEqual(
            server.build_actor_input({"mode": "specific_tickers", "tickers": ["NVDA"]}, "stock.sentiment_summary"),
            {"mode": "specific_tickers", "tickers": ["NVDA"]},
        )
        self.assertEqual(
            server.build_actor_input({"mode": "multi_source", "sources": ["stocks"]}, "stock.sentiment_summary"),
            {"mode": "multi_source", "sources": ["stocks"], "maxResults": 10},
        )
        self.assertEqual(
            server.build_actor_input({"filterType": "stocks"}, "stock.sentiment_summary"),
            {"mode": "trending", "filterType": "stocks", "maxResults": 10, "includeCrypto": False},
        )
        with self.assertRaises(server.InvalidParams):
            server.build_actor_input({"tickers": ["x" * 11]}, server.SKILL_TICKERS)
        with self.assertRaises(server.InvalidParams):
            server.build_actor_input({"tickers": [str(i) for i in range(51)]}, server.SKILL_TICKERS)
        with self.assertRaises(server.InvalidParams):
            server.build_actor_input({"tickers": [123]}, server.SKILL_TICKERS)
        with self.assertRaises(server.InvalidParams):
            server.build_actor_input({"sources": [123]}, server.SKILL_MULTI_SOURCE)
        with self.assertRaises(server.InvalidParams):
            server.build_actor_input("not a dict", server.SKILL_TRENDING)

    def test_parse_intent_skills_and_pruning(self):
        def parse(data=None, text=None):
            parts = []
            if data is not None:
                parts.append({"data": data})
            if text is not None:
                parts.append({"text": text})
            return server.parse_intent({"parts": parts})

        self.assertEqual(parse({"tickers": ["NVDA"]}), ("stock.tickers", {"tickers": ["NVDA"]}))
        self.assertEqual(parse({"sources": ["stocks"]}), ("stock.multi_source", {"sources": ["stocks"]}))
        self.assertEqual(parse({"filterType": "stocks"}), ("stock.trending", {"filterType": "stocks"}))
        self.assertEqual(parse(text="Look up sentiment for NVDA")[0], "stock.tickers")
        self.assertEqual(parse(text="Compare wallstreetbets and stocks")[0], "stock.multi_source")
        self.assertEqual(parse(text="Summarize wallstreetbets")[0], "stock.sentiment_summary")
        skill, data = parse(data={"skill": "stock.trending", "filterType": "stocks"}, text="top 5 stocks on wallstreetbets")
        self.assertEqual(skill, "stock.trending")
        self.assertEqual(data, {"filterType": "stocks", "maxResults": 5})
        skill, data = parse(data={"skill": "stock.sentiment_summary", "mode": "trending"}, text="compare wallstreetbets and stocks")
        self.assertEqual(skill, "stock.sentiment_summary")
        self.assertNotIn("sources", data)
        skill, data = parse(data={"arguments": {"skill": "stock.tickers", "tickers": ["NVDA"]}})
        self.assertEqual((skill, data), ("stock.tickers", {"tickers": ["NVDA"]}))
        with self.assertRaises(server.InvalidParams):
            parse(data={"skill": "bogus"})

    def test_parse_text_extracts_targets_and_filters(self):
        self.assertEqual(
            server._parse_text("What are the top trending stocks on WallStreetBets right now?"),
            {"filterType": "wallstreetbets"},
        )
        self.assertEqual(
            server._parse_text("Get 20 trending stock tickers from all-stocks"),
            {"maxResults": 20, "filterType": "all-stocks"},
        )
        self.assertEqual(
            server._parse_text("Compare trending stock sentiment across wallstreetbets, stocks and investing"),
            {"filterType": "wallstreetbets", "sources": ["wallstreetbets", "stocks", "investing"]},
        )
        self.assertEqual(
            server._parse_text("Get the top tickers from r/options and r/pennystocks"),
            {"filterType": "options", "sources": ["options", "pennystocks"]},
        )
        self.assertEqual(server._parse_text("Show 15 crypto tickers on all-crypto")["maxResults"], 15)
        self.assertEqual(
            server._parse_text("Get 5 stocks from r/wallstreetbets with crypto"),
            {"maxResults": 5, "filterType": "wallstreetbets", "includeCrypto": True},
        )
        self.assertEqual(server._parse_text("Get mention momentum for $BTC and $ETH")["tickers"], ["BTC", "ETH"])

    def test_wants_summary(self):
        self.assertTrue(server._wants_summary("Summarize trending stock sentiment"))
        self.assertTrue(server._wants_summary("Which tickers are gaining the most mentions today?"))
        self.assertTrue(server._wants_summary("Give me a sentiment breakdown"))
        self.assertFalse(server._wants_summary("Look up NVDA sentiment"))
        self.assertFalse(server._wants_summary("Get the top 10 trending stocks"))

    def test_summarize_handles_empty_and_malformed_rows(self):
        empty = server.summarize_sentiment([])
        self.assertEqual(empty["result_count"], 0)
        self.assertEqual(empty["sources"], [])
        self.assertEqual(empty["sentiment_signals"], {})
        self.assertEqual(empty["totals"], {"mentions_24h": 0, "upvotes_24h": 0, "mentions_24h_ago": 0})
        self.assertIsNone(empty["first_result"])
        malformed = server.summarize_sentiment(
            [
                None,
                "row",
                {"ticker": "X", "mentions_24h": "abc", "mention_change_pct": None, "sentiment_signal": ""},
                {"ticker": "Y", "mentions_24h": 10, "mention_change_pct": "5.5", "sentiment_signal": "BULLISH", "source": "stocks"},
                {"ticker": "Z", "mentions_24h": 0, "sentiment_signal": "NOT_FOUND", "source": "not_found"},
            ]
        )
        self.assertEqual(malformed["result_count"], 3)
        self.assertEqual(malformed["sentiment_signals"], {"BULLISH": 1, "UNKNOWN": 1, "NOT_FOUND": 1})
        self.assertEqual(malformed["not_found"], {"count": 1, "tickers": ["Z"]})
        self.assertEqual(malformed["totals"]["mentions_24h"], 10.0)
        self.assertEqual([row["ticker"] for row in malformed["top_gainers"]], ["Y"])
        self.assertEqual(malformed["missing_fields"]["rank"], 3)

    def test_summarize_ranks_top_five_only(self):
        rows = [
            {
                "ticker": f"T{i}",
                "name": f"Ticker {i}",
                "rank": i,
                "mentions_24h": 100 - i,
                "upvotes_24h": 100,
                "rank_24h_ago": i,
                "mentions_24h_ago": 50,
                "mention_change_pct": float(i),
                "rank_change": 0,
                "engagement_ratio": 1.0,
                "sentiment_signal": "NEUTRAL",
                "source": "stocks",
                "scraped_at": SCRAPED_AT,
            }
            for i in range(8)
        ]
        summary = server.summarize_sentiment(rows)
        self.assertEqual(len(summary["top_tickers_by_mentions"]), 5)
        self.assertEqual(summary["top_tickers_by_mentions"][0]["ticker"], "T0")
        self.assertEqual(len(summary["top_gainers"]), 5)
        self.assertEqual(summary["top_gainers"][0]["ticker"], "T7")
        self.assertEqual(summary["top_losers"][0]["ticker"], "T0")

    def test_validate_card(self):
        card = json.loads((ROOT / "agent-card.json").read_text(encoding="utf-8"))
        self.assertEqual(generate_card.validate_card(card), [])
        broken = json.loads(json.dumps(card))
        broken["supportedInterfaces"][0]["protocolBinding"] = "GRPC"
        broken["skills"] = []
        errors = generate_card.validate_card(broken)
        self.assertIn("supportedInterfaces[0].protocolBinding must be JSONRPC", errors)
        self.assertIn("skills must be a non-empty array", errors)
        self.assertTrue(generate_card.validate_card({}))


if __name__ == "__main__":
    unittest.main()
