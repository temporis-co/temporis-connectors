import asyncio
import json
import logging
import os
import signal
import ssl
import time
from datetime import datetime
from http.client import HTTPException
from urllib import error, parse, request

import certifi
from dotenv import load_dotenv

KALSHI_TRADES_URL = "https://api.elections.kalshi.com/trade-api/v2/markets/trades"
TEMPORIS_INGEST_URL = "https://api.temporis.co/v1/data_streams/ingest"
POLL_INTERVAL_SECONDS = 10
OVERLAP_SECONDS = 30
MAX_WINDOW_SECONDS = 300
FETCH_TIMEOUT_SECONDS = 10
INGEST_TIMEOUT_SECONDS = 10
MAX_INGEST_RECORDS = 10000
SSL_CONTEXT = ssl.create_default_context(cafile=certifi.where())

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)


def load_config():
    load_dotenv()
    with open("config.json") as f:
        config = json.load(f)
    config["temporis"]["access_token"] = os.environ["TS_TOKEN"]
    return config


def parse_event(data):
    try:
        created = datetime.fromisoformat(data["created_time"].replace("Z", "+00:00"))
        if created.tzinfo is None or isinstance(data["yes_price_dollars"], bool):
            return None
        event_time = int(created.timestamp())
        ticker = data["ticker"].strip().upper()
        price = float(data["yes_price_dollars"])
    except (KeyError, AttributeError, TypeError, ValueError, OverflowError, OSError):
        return None
    if not ticker or event_time < 0 or not 0 <= price <= 1:
        return None
    return event_time, ticker, price


def fetch_trades(ticker, start, end):
    params = {"ticker": ticker, "min_ts": start, "max_ts": end, "limit": 1000}
    trades = {}
    cursors = set()
    while True:
        url = f"{KALSHI_TRADES_URL}?{parse.urlencode(params)}"
        with request.urlopen(url, timeout=FETCH_TIMEOUT_SECONDS, context=SSL_CONTEXT) as response:
            page = json.load(response)
        if not isinstance(page, dict) or not isinstance(page.get("trades"), list):
            raise RuntimeError("unexpected Kalshi trades response")
        for data in page["trades"]:
            event = parse_event(data)
            if not event or event[1] != ticker or not start <= event[0] <= end:
                continue
            trade_id = data.get("trade_id")
            if isinstance(trade_id, str) and trade_id.strip():
                trades[trade_id] = event
        cursor = page.get("cursor")
        if not cursor:
            return trades
        if not isinstance(cursor, str) or cursor in cursors:
            raise RuntimeError("invalid Kalshi pagination cursor")
        cursors.add(cursor)
        params["cursor"] = cursor


def ingest_rows(config, rows):
    payload = {
        "data_stream": config["temporis"]["data_stream"],
        "records": [
            {"timestamp": event_time, "name": name, "value": value}
            for event_time, name, value in rows
        ],
    }
    body = json.dumps(payload).encode("utf-8")
    ingest_request = request.Request(
        TEMPORIS_INGEST_URL,
        data=body,
        headers={
            "Authorization": f'Bearer {config["temporis"]["access_token"]}',
            "Content-Type": "application/json",
        },
        method="POST",
    )

    try:
        with request.urlopen(ingest_request, timeout=INGEST_TIMEOUT_SECONDS, context=SSL_CONTEXT) as response:
            if response.status != 204:
                response_body = response.read().decode("utf-8", errors="replace")
                raise RuntimeError(f"ingest failed with {response.status}: {response_body}")
    except error.HTTPError as exc:
        response_body = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"ingest failed with {exc.code}: {response_body}") from exc
    except OSError as exc:
        raise RuntimeError(f"ingest request failed: {exc}") from exc


async def poll_ticker(config, ticker, name=None):
    start = int(time.time())
    sent = {}
    while True:
        await asyncio.sleep(POLL_INTERVAL_SECONDS)
        # Bound the amount fetched at once when catching up after an outage.
        end = min(int(time.time()), start + MAX_WINDOW_SECONDS)
        try:
            trades = await asyncio.to_thread(fetch_trades, ticker, start, end)
            # Kalshi lists newest first, including trades in the same Unix second.
            pending = [(key, row) for key, row in reversed(trades.items()) if key not in sent]
            pending.sort(key=lambda item: item[1][0])
            for i in range(0, len(pending), MAX_INGEST_RECORDS):
                batch = pending[i:i + MAX_INGEST_RECORDS]
                rows = [(ts, name or symbol, price) for _, (ts, symbol, price) in batch]
                await asyncio.to_thread(ingest_rows, config, rows)
                sent.update((key, row[0]) for key, row in batch)
                logger.info(
                    "ingest accepted (HTTP 204) stream=%s ticker=%s records=%s",
                    config["temporis"]["data_stream"], ticker, len(batch),
                )
        except (OSError, HTTPException, ValueError, RuntimeError) as exc:
            logger.warning("%s: %s", ticker, exc)
            continue

        # Recheck recent seconds for delayed trades, skipping IDs already accepted.
        start = max(start, end - OVERLAP_SECONDS)
        sent = {key: ts for key, ts in sent.items() if ts >= start}


async def run():
    config = load_config()
    settings = config["kalshi"]
    if "markets" in settings:
        names = {}
        for name, ticker in settings["markets"].items():
            name, ticker = name.strip(), ticker.strip().upper()
            if not name or not ticker or ticker in names or name in names.values():
                raise ValueError("Provide a unique name and Kalshi ticker for each market")
            names[ticker] = name
    else:
        # Existing ticker lists keep their original Temporis names.
        names = {t.strip().upper(): t.strip().upper() for t in settings["tickers"] if t.strip()}
    if not names:
        raise ValueError("Set kalshi.markets in config.json to at least one market ticker")
    logger.info("polling Kalshi trades for %s", ", ".join(names.values()))
    await asyncio.gather(*(poll_ticker(config, ticker, name) for ticker, name in names.items()))


async def main():
    task = asyncio.current_task()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, task.cancel)
    try:
        await run()
    except asyncio.CancelledError:
        pass


if __name__ == "__main__":
    asyncio.run(main())
