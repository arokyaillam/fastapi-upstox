from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from contextlib import asynccontextmanager
from app.core.logger import logger
from app.api.routes import router
from app.services.websocket_handler import manager

@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("App startup...")
    yield
    logger.info("App shutdown...")
    if manager.ws_connection:
        await manager.ws_connection.close()

app = FastAPI(title="Upstox Market Data SSE", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"]
)

app.include_router(router)
