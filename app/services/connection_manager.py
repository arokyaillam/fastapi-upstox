import asyncio
from datetime import datetime
from typing import Dict, Optional, Set
from app.core.logger import logger

class ConnectionManager:
    def __init__(self):
        self.active_connections: Dict[str, asyncio.Queue] = {}
        self.ws_connection = None
        self.subscribed_instruments: Set[str] = set()
        self.is_connected: bool = False
        self.reconnect_task: Optional[asyncio.Task] = None
        self.stats = {
            "total_messages": 0,
            "total_errors": 0,
            "start_time": None,
            "last_message_time": None
        }

    async def add_connection(self, client_id: str):
        queue = asyncio.Queue(maxsize=100)
        self.active_connections[client_id] = queue
        logger.info(f"Client {client_id} connected ({len(self.active_connections)} total).")
        return queue

    def remove_connection(self, client_id: str):
        if client_id in self.active_connections:
            del self.active_connections[client_id]
            logger.info(f"Client {client_id} disconnected ({len(self.active_connections)} total).")

    async def broadcast(self, message: dict):
        self.stats["total_messages"] += 1
        self.stats["last_message_time"] = datetime.now().isoformat()
        for client_id, queue in list(self.active_connections.items()):
            try:
                if queue.full():
                    queue.get_nowait()
                await queue.put(message)
            except Exception as e:
                logger.error(f"Broadcast error to {client_id}: {e}")
                self.remove_connection(client_id)
