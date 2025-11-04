from fastapi import APIRouter, Request, Query, HTTPException
from fastapi.responses import StreamingResponse, JSONResponse
from datetime import datetime
import asyncio
import json
from app.services.websocket_handler import manager, maintain_websocket_connection

router = APIRouter()

async def event_generator(client_id: str):
    queue = await manager.add_connection(client_id)
    try:
        while True:
            msg = await queue.get()
            yield f"data: {json.dumps(msg)}\n\n"
    finally:
        manager.remove_connection(client_id)

@router.get("/")
async def root():
    return JSONResponse({
        "service": "Upstox Market Data SSE API",
        "version": "2.0.0",
        "status": "active"
    })

@router.get("/stream")
async def stream_market_data(request: Request, instruments: str = Query(...)):
    instrument_keys = [i.strip() for i in instruments.split(",")]
    client_id = f"client_{id(request)}_{datetime.now().timestamp()}"

    if not manager.is_connected:
        manager.reconnect_task = asyncio.create_task(maintain_websocket_connection(instrument_keys))

    return StreamingResponse(event_generator(client_id), media_type="text/event-stream")
