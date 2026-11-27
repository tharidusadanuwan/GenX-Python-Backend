import asyncio
import os

import httpx


DOWNSTREAM_URL = os.getenv(
    "DOWNSTREAM_URL",
    "http://127.0.0.1:9001/events",
)

MAX_ATTEMPTS = 4
INITIAL_BACKOFF = 0.1


async def forward_event(
    client: httpx.AsyncClient,
    event_id: str,
    cleaned_text: str,
    fingerprint: str,
) -> dict:
    """
    Deliver a processed event using a shared HTTP client.

    Retry explicit HTTP 503 responses with
    exponential backoff.
    """

    payload = {
        "event_id": event_id,
        "text": cleaned_text,
        "fingerprint": fingerprint,
    }

    for attempt in range(MAX_ATTEMPTS):

        response = await client.post(
            DOWNSTREAM_URL,
            json=payload,
        )

        # Retry temporary downstream failures.
        if (
            response.status_code == 503
            and attempt < MAX_ATTEMPTS - 1
        ):
            delay = INITIAL_BACKOFF * (2 ** attempt)

            await asyncio.sleep(delay)

            continue

        # Raise for permanent errors or exhausted retries.
        response.raise_for_status()

        return response.json()

    raise RuntimeError(
        f"Downstream delivery failed for event {event_id}"
    )