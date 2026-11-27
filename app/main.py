import asyncio
import logging
import os

from concurrent.futures import ProcessPoolExecutor
from contextlib import asynccontextmanager

import httpx

from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import Response
from pydantic import BaseModel

from app.database import (
    init_db,
    close_db,
    reserve_event,
    save_processed_event,
    mark_delivered,
    mark_failed,
)

from app.downstream import forward_event
from app.processor import scrub_and_fingerprint


# ==========================================
# CONFIGURATION
# ==========================================

CPU_WORKERS = 1
DELIVERY_WORKERS = 8

DIAGNOSTICS_ENABLED = (
    os.getenv("WEBHOOK_DIAGNOSTICS", "0") == "1"
)

logging.basicConfig(
    level=logging.INFO
    if DIAGNOSTICS_ENABLED
    else logging.WARNING
)

logger = logging.getLogger(__name__)


# ==========================================
# REQUEST MODEL
# ==========================================

class WebhookPayload(BaseModel):
    event_id: str
    tenant_id: str
    content: str


# ==========================================
# CPU PROCESSING WORKER
# ==========================================

async def processing_worker(
    processing_queue: asyncio.Queue,
    delivery_queue: asyncio.Queue,
    executor: ProcessPoolExecutor,
):
    loop = asyncio.get_running_loop()

    while True:
        idempotency_key, payload = (
            await processing_queue.get()
        )

        try:
            cleaned_text, fingerprint = (
                await loop.run_in_executor(
                    executor,
                    scrub_and_fingerprint,
                    payload.content,
                )
            )

            await save_processed_event(
                idempotency_key,
                cleaned_text,
                fingerprint,
            )

            await delivery_queue.put(
                (
                    idempotency_key,
                    payload.event_id,
                    cleaned_text,
                    fingerprint,
                )
            )

        except Exception:
            logger.exception(
                "Processing failed for event %s",
                payload.event_id,
            )

            try:
                await mark_failed(idempotency_key)
            except Exception:
                logger.exception(
                    "Failed to update event status"
                )

        finally:
            processing_queue.task_done()


# ==========================================
# DOWNSTREAM DELIVERY WORKER
# ==========================================

async def delivery_worker(
    delivery_queue: asyncio.Queue,
    client: httpx.AsyncClient,
):
    while True:

        (
            idempotency_key,
            event_id,
            cleaned_text,
            fingerprint,
        ) = await delivery_queue.get()

        try:
            await forward_event(
                client,
                event_id,
                cleaned_text,
                fingerprint,
            )

            await mark_delivered(idempotency_key)

            logger.info(
                "Successfully delivered event %s",
                event_id,
            )

        except Exception:
            logger.exception(
                "Delivery failed for event %s",
                event_id,
            )

            try:
                await mark_failed(idempotency_key)
            except Exception:
                logger.exception(
                    "Failed to update event status"
                )

        finally:
            delivery_queue.task_done()


# ==========================================
# EVENT LOOP MONITOR
# ==========================================

async def monitor_event_loop():
    loop = asyncio.get_running_loop()
    interval = 0.01

    maximum_delay_ms = 0.0

    try:
        while True:
            expected = loop.time() + interval

            await asyncio.sleep(interval)

            delay_ms = max(
                0.0,
                (loop.time() - expected) * 1000,
            )

            maximum_delay_ms = max(
                maximum_delay_ms,
                delay_ms,
            )

            if delay_ms > 20:
                logger.warning(
                    "Event loop delay: %.2f ms",
                    delay_ms,
                )

    except asyncio.CancelledError:
        logger.info(
            "Maximum event loop delay: %.2f ms",
            maximum_delay_ms,
        )
        raise


# ==========================================
# APPLICATION LIFESPAN
# ==========================================

@asynccontextmanager
async def lifespan(app: FastAPI):

    await init_db()

    executor = ProcessPoolExecutor(
        max_workers=CPU_WORKERS,
    )

    client = httpx.AsyncClient(
        timeout=httpx.Timeout(5.0),
        limits=httpx.Limits(
            max_connections=16,
            max_keepalive_connections=8,
        ),
    )

    processing_queue = asyncio.Queue()
    delivery_queue = asyncio.Queue(maxsize=64)

    processing_tasks = []
    delivery_tasks = []
    monitor_task = None

    try:
        loop = asyncio.get_running_loop()

        # Warm up the process pool before serving traffic.

        await asyncio.gather(
            *[
                loop.run_in_executor(
                    executor,
                    scrub_and_fingerprint,
                    "Worker initialization",
                )
                for _ in range(CPU_WORKERS)
            ]
        )

        app.state.processing_queue = processing_queue

        # Start CPU processing workers.

        processing_tasks = [
            asyncio.create_task(
                processing_worker(
                    processing_queue,
                    delivery_queue,
                    executor,
                )
            )
            for _ in range(CPU_WORKERS)
        ]

        # Start independent delivery workers.

        delivery_tasks = [
            asyncio.create_task(
                delivery_worker(
                    delivery_queue,
                    client,
                )
            )
            for _ in range(DELIVERY_WORKERS)
        ]

        if DIAGNOSTICS_ENABLED:
            monitor_task = asyncio.create_task(
                monitor_event_loop()
            )

        logger.info(
            "Service started: %d CPU workers, "
            "%d delivery workers",
            CPU_WORKERS,
            DELIVERY_WORKERS,
        )

        yield

    finally:

        # Finish processing before draining delivery.

        if processing_tasks:
            await processing_queue.join()

        if delivery_tasks:
            await delivery_queue.join()

        tasks = processing_tasks + delivery_tasks

        if monitor_task is not None:
            tasks.append(monitor_task)

        for task in tasks:
            task.cancel()

        if tasks:
            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )

        await client.aclose()

        await asyncio.to_thread(
            executor.shutdown,
            wait=True,
        )

        await close_db()


# ==========================================
# FASTAPI APPLICATION
# ==========================================

app = FastAPI(
    title="Webhook Ingestion Service",
    lifespan=lifespan,
)


# ==========================================
# HEALTH ENDPOINT
# ==========================================

@app.get("/health")
async def health():
    return Response(
        content=b'{"status":"ok"}',
        media_type="application/json",
    )


# ==========================================
# WEBHOOK INGESTION ENDPOINT
# ==========================================

@app.post("/webhooks/ingest", status_code=202)
async def ingest_webhook(
    payload: WebhookPayload,
    x_idempotency_key: str | None = Header(default=None),
):

    if (
        not x_idempotency_key
        or not x_idempotency_key.strip()
    ):
        raise HTTPException(
            status_code=400,
            detail="Missing X-Idempotency-Key header",
        )

    idempotency_key = x_idempotency_key.strip()

    inserted = await reserve_event(
        idempotency_key,
        payload.event_id,
        payload.tenant_id,
    )

    if not inserted:
        return {
            "status": "duplicate",
            "event_id": payload.event_id,
        }

    app.state.processing_queue.put_nowait(
        (idempotency_key, payload)
    )

    return {
        "status": "accepted",
        "event_id": payload.event_id,
    }
