"""A restarted reader must recover both sides of a tenant key rotation."""
import asyncio
import os
from pathlib import Path
import sys

from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from shared.crypto import kek, runtime
from shared.crypto.dek_manager import DekManager
from shared.crypto.store import SqlDekStore


def manager(master, factory):
    return DekManager(kek.EnvKek(master, kek_id="restart-test"), SqlDekStore(factory))


async def chunks(data):
    for offset in range(0, len(data), 65537):
        yield data[offset:offset + 65537]


async def read_after_restart(schema, directory):
    # Only the configured wrapping key, persisted PostgreSQL rows and stored
    # objects survive the restart. No inherited tenant key cache.
    engine = create_async_engine(os.environ["TMVAULT_TEST_DATABASE_URL"],
        connect_args={"server_settings": {"search_path": schema}})
    try:
        fresh = manager(sys.stdin.buffer.read(32), async_sessionmaker(engine))
        runtime.configure(fresh, write_enabled=False)
        for label in ("before", "after"):
            data = (directory / label).read_bytes()
            plain = await runtime.maybe_decrypt(data)
            streamed = b"".join([part async for part in runtime.decrypt_stream(chunks(data), 32768)])
            if plain != streamed:
                raise RuntimeError("streamed restore differs from buffered restore")
            (directory / (label + ".recovered")).write_bytes(plain)
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(read_after_restart(sys.argv[1], Path(sys.argv[2])))
else:
    import pytest
    from test_chat_catalogue_postgres import store

    @pytest.mark.integration
    async def test_rotated_files_readable_by_fresh_process(store, tmp_path):
        tenant = str(store.tenant)
        master = os.urandom(32)
        writer = manager(master, store.factory)
        originals = {"before": os.urandom(1_100_000), "after": b"new recovery point"}
        runtime.configure(writer, write_enabled=True)
        try:
            for label, body in originals.items():
                if label == "after":
                    await writer.rotate_dek(tenant)
                stored, encrypted = await runtime.maybe_encrypt(body, tenant)
                assert encrypted and stored != body
                (tmp_path / label).write_bytes(stored)
        finally:
            runtime.configure(None)

        proc = await asyncio.create_subprocess_exec(
            sys.executable, __file__, store.schema, str(tmp_path),
            stdin=asyncio.subprocess.PIPE,
            env={**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[2])})
        await proc.communicate(master)
        assert proc.returncode == 0
        for label, expected in originals.items():
            assert (tmp_path / (label + ".recovered")).read_bytes() == expected
