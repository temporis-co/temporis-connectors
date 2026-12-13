import asyncio
import json
import logging
import os
import signal
import ssl
import time
from urllib import error, request

import certifi
from dotenv import load_dotenv
from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

POLYMARKET_WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
TEMPORIS_INGEST_URL = "https://api.temporis.co/v1/data_streams/ingest"
HEARTBEAT_INTERVAL_SECONDS = 10
MESSAGE_TIMEOUT_SECONDS = 300
RECONNECT_DELAY_SECONDS = 5
FLUSH_INTERVAL_SECONDS = 10
INGEST_TIMEOUT_SECONDS = 10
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
    if not isinstance(data, dict) or data.get("event_type") != "last_trade_price":
        return None
    try:
        event_time = int(data["timestamp"]) // 1000
        asset_id = data["asset_id"].strip()
        price = float(data["price"])
    except (KeyError, AttributeError, TypeError, ValueError, OverflowError):
        return None
    if not asset_id or event_time < 0 or not 0 <= price <= 1:
        return None
    return event_time, asset_id, price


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


async def send_heartbeat(ws):
    while True:
        await asyncio.sleep(HEARTBEAT_INTERVAL_SECONDS)
        await ws.send("PING")


async def run():
    config = load_config()
    asset_ids = [asset_id.strip() for asset_id in config["polymarket"]["asset_ids"] if asset_id.strip()]
    if not asset_ids:
        raise ValueError("Set polymarket.asset_ids in config.json to at least one outcome asset ID")
    subscribed_ids = set(asset_ids)

    rows = []
    last_flush = time.monotonic()
    while True:
        try:
            async with connect(
                POLYMARKET_WS_URL,
                ssl=SSL_CONTEXT,
                ping_interval=None,
                open_timeout=20,
                close_timeout=5,
            ) as ws:
                await ws.send(json.dumps({
                    "type": "market",
                    "assets_ids": asset_ids,
                }))
                logger.info("subscribed to %s assets", len(asset_ids))
                heartbeat = asyncio.create_task(send_heartbeat(ws))
                try:
                    while True:
                        raw = await asyncio.wait_for(ws.recv(), timeout=MESSAGE_TIMEOUT_SECONDS)
                        if raw != "PONG":
                            try:
                                message = json.loads(raw)
                            except json.JSONDecodeError:
                                logger.warning("unexpected market message: %r", raw)
                                continue
                            events = message if isinstance(message, list) else [message]
                            for data in events:
                                event = parse_event(data)
                                if event and event[1] in subscribed_ids:
                                    rows.append(event)

                        now = time.monotonic()
                        if rows and now - last_flush >= FLUSH_INTERVAL_SECONDS:
                            try:
                                await asyncio.to_thread(ingest_rows, config, rows)
                            except RuntimeError as exc:
                                logger.warning("%s", exc)
                            else:
                                logger.info(
                                    "ingest accepted (HTTP 204) stream=%s records=%s",
                                    config["temporis"]["data_stream"], len(rows),
                                )
                            rows.clear()
                            last_flush = time.monotonic()
                finally:
                    heartbeat.cancel()
                    await asyncio.gather(heartbeat, return_exceptions=True)
        except (OSError, asyncio.TimeoutError, WebSocketException) as exc:
            logger.warning("reconnecting after error: %s: %s", type(exc).__name__, exc)
            await asyncio.sleep(RECONNECT_DELAY_SECONDS)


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
