"""Enrichment worker: makes the archive somebody opens in TM Vault readable.

An archive item is stored as the opaque blob Exchange exported. When a page of an archive is opened, snapshot-service
publishes the items on it that have no preview yet to ``enrich.priority``; this worker converts those first and then the
rest of the snapshots they are in (shared/archive_enrichment.py). It reads the stored blobs only: it has no Microsoft
client and never writes to a mailbox. Backup, restore and export never wait on it.

Nothing runs by itself: a sweep over all archives would read every row of the history each time.
"""
import asyncio
import json
import logging
import os
from uuid import UUID

from shared.config import settings
from shared.database import async_session_factory, init_db
from shared.message_bus import message_bus
from shared import archive_enrichment as eng

logging.basicConfig(level=logging.INFO)
# httpx logs each request URL at INFO; a presigned storage URL carries its signature.
logging.getLogger("httpx").setLevel(logging.WARNING)
logger = logging.getLogger("enrichment-worker")

WORKER_ID = os.environ.get("HOSTNAME") or os.environ.get("RAILWAY_REPLICA_ID") or "enrich"
ENRICH_QUEUE = "enrich.priority"

_rest: dict = {}                    # snapshot id -> the task converting what is left of it
_rest_slots = asyncio.Semaphore(2)  # so that a page never waits for another user's whole archive


async def _convert_rest(snapshot_id):
    try:
        async with _rest_slots:
            count = await eng.enrich_snapshot(async_session_factory, snapshot_id, worker_id=WORKER_ID)
            logger.info("[%s] archive snapshot %s: %d items converted", WORKER_ID, snapshot_id, count)
    except Exception as e:  # noqa: BLE001 - the next opening asks again
        logger.exception("[%s] archive snapshot %s: %s", WORKER_ID, snapshot_id, e)
    finally:
        _rest.pop(snapshot_id, None)


async def handle(body: dict) -> None:
    resource_id = body.get("resourceId") or (body.get("spec") or {}).get("resourceId")
    if not resource_id:
        logger.warning("[%s] enrich message with no resourceId — skip", WORKER_ID)
        return
    count, snapshots = await eng.enrich_page(async_session_factory, UUID(str(resource_id)), body.get("itemIds"), worker_id=WORKER_ID)
    logger.info("[%s] archive %s: %d items of the opened page converted", WORKER_ID, resource_id, count)
    for snapshot_id in snapshots:
        if snapshot_id not in _rest:
            _rest[snapshot_id] = asyncio.create_task(_convert_rest(snapshot_id))


async def consume_enrich_priority():
    max_retries = 30
    for attempt in range(max_retries):
        try:
            await message_bus.connect()
            if message_bus.channel:
                break
            raise RuntimeError("Channel is None after connect")
        except Exception as e:  # noqa: BLE001
            if attempt < max_retries - 1:
                logger.warning("[%s] RabbitMQ not ready (%d/%d): %s", WORKER_ID, attempt + 1, max_retries, e)
                await asyncio.sleep(5)
            else:
                logger.error("[%s] Failed to connect to RabbitMQ after %d attempts", WORKER_ID, max_retries)
                raise

    queue = await message_bus.channel.get_queue(ENRICH_QUEUE)
    logger.info("[%s] Listening on %s (on-demand enrichment)...", WORKER_ID, ENRICH_QUEUE)

    async with queue.iterator() as queue_iter:
        async for message in queue_iter:
            # Acknowledged on receipt: the broker closes the channel of a consumer that holds a message for 30 minutes.
            # A request that is lost costs nothing, the next opening asks again.
            try:
                await message.ack()
                await handle(json.loads(message.body.decode()))
            except Exception as e:  # noqa: BLE001
                logger.exception("[%s] error processing enrich message: %s", WORKER_ID, e)


async def main():
    from shared.storage.startup import startup_router
    from shared import core_metrics

    core_metrics.init()
    await startup_router()
    logger.info("=== Enrichment Worker Starting ===")
    logger.info("[%s] DB: %s@%s:%s/%s schema=%s", WORKER_ID,
                settings.DB_USERNAME, settings.DB_HOST, settings.DB_PORT, settings.DB_NAME, settings.DB_SCHEMA)

    await init_db()

    # At-rest encryption hook so enrichment can read encrypted archive blobs
    # (no-op unless BACKUP_ENCRYPTION_* env is configured).
    from shared.crypto import bootstrap as _enc_bootstrap
    if await _enc_bootstrap.install(async_session_factory):
        logger.info("[%s] at-rest encryption hook installed", WORKER_ID)

    await consume_enrich_priority()


if __name__ == "__main__":
    asyncio.run(main())
