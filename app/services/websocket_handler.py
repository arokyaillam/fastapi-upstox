import asyncio
import ssl
import json
import requests
import websockets
from datetime import datetime
from google.protobuf.json_format import MessageToDict
import MarketDataFeedV3_pb2 as pb
from app.core.config import settings
from app.core.logger import logger
from app.services.connection_manager import ConnectionManager

manager = ConnectionManager()

def get_market_data_feed_authorize_v3():
    headers = {
        "Accept": "application/json",
        "Authorization": f"Bearer {settings.access_token}"
    }
    url = "https://api.upstox.com/v3/feed/market-data-feed/authorize"
    r = requests.get(url, headers=headers, timeout=10)
    r.raise_for_status()
    return r.json()

def decode_protobuf(buffer):
    try:
        msg = pb.FeedResponse()
        msg.ParseFromString(buffer)
        return msg
    except Exception as e:
        logger.error(f"Protobuf decode failed: {e}")
        return None

async def maintain_websocket_connection(instrument_keys: list[str]):
    reconnect_attempts = 0
    while reconnect_attempts < settings.max_reconnect_attempts:
        try:
            ssl_context = ssl.create_default_context()
            ssl_context.check_hostname = False
            ssl_context.verify_mode = ssl.CERT_NONE

            auth = get_market_data_feed_authorize_v3()
            ws_uri = auth["data"]["authorized_redirect_uri"]

            async with websockets.connect(ws_uri, ssl=ssl_context, ping_interval=20, ping_timeout=10) as ws:
                manager.ws_connection = ws
                manager.is_connected = True
                manager.stats["start_time"] = datetime.now().isoformat()
                reconnect_attempts = 0

                logger.info("WebSocket connected successfully.")
                subscription_data = {
                    "guid": f"stream-{datetime.now().timestamp()}",
                    "method": "sub",
                    "data": {"mode": "full_d30", "instrumentKeys": instrument_keys}
                }
                await ws.send(json.dumps(subscription_data).encode("utf-8"))
                manager.subscribed_instruments = set(instrument_keys)

                await manager.broadcast({"type": "connection", "status": "connected", "instruments": instrument_keys})

                while True:
                    try:
                        message = await ws.recv()
                        decoded = decode_protobuf(message)
                        if decoded:
                            await manager.broadcast({
                                "type": "market_data",
                                "data": MessageToDict(decoded),
                                "timestamp": datetime.now().isoformat()
                            })
                    except Exception as e:
                        logger.warning(f"Message error: {e}")
                        break

        except Exception as e:
            reconnect_attempts += 1
            logger.error(f"WebSocket error: {e}. Reconnecting in {settings.reconnect_delay}s...")
            await asyncio.sleep(settings.reconnect_delay)
    logger.error("Max reconnect attempts reached. Stopping.")
