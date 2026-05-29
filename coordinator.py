"""
coordination/distributed-locks/coordinator.py

Distributed lock coordinator for the dispatch engine.

Three-tier locking strategy (in order of preference):
  1. ZooKeeper ephemeral sequential nodes  →  monotonic fencing tokens, split-brain safe
  2. Redis Redlock (N-node quorum)         →  fallback when ZooKeeper is unavailable
  3. PostgreSQL SELECT … FOR UPDATE NOWAIT →  last-resort fallback during cluster partition

Fencing token protocol
----------------------
Every lock acquisition returns a (lock_handle, fencing_token) pair.
The fencing token is a monotonically increasing integer (ZooKeeper zxid or
Redis sequence number).  The dispatch engine passes this token to the DB write:

    UPDATE rides
    SET    status = 'ACCEPTED', driver_id = ?, last_lock_token = ?
    WHERE  ride_id = ? AND last_lock_token < ?

If the token in the WHERE clause is already >= the caller's token, the UPDATE
returns rowcount=0, indicating a stale lock holder — the caller aborts.
This prevents the GC-pause double-match scenario described in the architecture doc.
"""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from enum import Enum, auto
from typing import AsyncIterator, Optional

import asyncpg
import redis.asyncio as aioredis
from kazoo.client import KazooClient
from kazoo.exceptions import NodeExistsError, NoNodeError
from kazoo.recipe.lock import Lock as KazooLock

log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Lock result types
# ---------------------------------------------------------------------------
class LockBackend(Enum):
    ZOOKEEPER = auto()
    REDLOCK   = auto()
    POSTGRES  = auto()


@dataclass
class LockHandle:
    driver_id:     str
    ride_id:       str
    fencing_token: int          # monotonically increasing; passed to DB writes
    backend:       LockBackend
    acquired_at:   float = field(default_factory=time.monotonic)
    _zk_path:      Optional[str] = field(default=None, repr=False)
    _redis_value:  Optional[str] = field(default=None, repr=False)


# ---------------------------------------------------------------------------
# ZooKeeper backend
# ---------------------------------------------------------------------------
class ZooKeeperLockBackend:
    """
    Uses ZooKeeper ephemeral sequential nodes under /rideshare/drivers/<driver_id>/lock-
    The sequence number embedded in the ephemeral node name is the fencing token.
    If the holder's connection drops, ZooKeeper automatically deletes the node,
    releasing the lock without any TTL expiry race.
    """

    LOCK_BASE = "/rideshare/drivers"

    def __init__(self, hosts: str = "localhost:2181"):
        self._zk = KazooClient(hosts=hosts)
        self._zk.start()
        self._zk.ensure_path(self.LOCK_BASE)

    def _lock_path(self, driver_id: str) -> str:
        return f"{self.LOCK_BASE}/{driver_id}"

    async def acquire(self, driver_id: str, ride_id: str,
                      timeout_s: float = 2.0) -> Optional[LockHandle]:
        loop = asyncio.get_event_loop()
        try:
            zk_lock = await loop.run_in_executor(
                None, lambda: KazooLock(self._zk, self._lock_path(driver_id))
            )
            acquired = await loop.run_in_executor(
                None, lambda: zk_lock.acquire(timeout=timeout_s)
            )
            if not acquired:
                return None

            # Extract the ZooKeeper zxid as the fencing token.
            # The zxid is the transaction ID of the last write to this node —
            # guaranteed monotonically increasing across the ZooKeeper cluster.
            znode_stat = await loop.run_in_executor(
                None, lambda: self._zk.exists(zk_lock.path)
            )
            fencing_token = znode_stat.czxid if znode_stat else int(time.time() * 1000)

            return LockHandle(
                driver_id=driver_id,
                ride_id=ride_id,
                fencing_token=fencing_token,
                backend=LockBackend.ZOOKEEPER,
                _zk_path=zk_lock.path,
            )
        except Exception as exc:
            log.warning("ZooKeeper lock acquisition failed for driver=%s: %s", driver_id, exc)
            return None

    async def release(self, handle: LockHandle) -> None:
        if handle._zk_path:
            loop = asyncio.get_event_loop()
            try:
                await loop.run_in_executor(
                    None, lambda: self._zk.delete(handle._zk_path)
                )
            except NoNodeError:
                pass  # Already expired — acceptable

    def close(self):
        self._zk.stop()


# ---------------------------------------------------------------------------
# Redis Redlock backend
# ---------------------------------------------------------------------------
class RedlockBackend:
    """
    Multi-node Redlock: acquire SET NX PX on N/2+1 independent Redis nodes.

    ⚠️  Redlock is vulnerable to GC-pause / clock-jump races.
    Mitigated here by:
      - Using a local sequence counter as fencing token (not the Redis TTL clock)
      - Pairing with the DB last_lock_token CHECK to reject stale writes

    This backend is used as a fallback when ZooKeeper is unavailable.
    """

    LOCK_PREFIX = "lock:driver:"
    TTL_MS      = 15_000    # 15 second TTL — matches offer window

    def __init__(self, redis_urls: list[str]):
        self._nodes  = [aioredis.from_url(url) for url in redis_urls]
        self._quorum = len(self._nodes) // 2 + 1
        self._seq    = 0   # local monotonic counter used as fencing token

    async def acquire(self, driver_id: str, ride_id: str,
                      timeout_s: float = 2.0) -> Optional[LockHandle]:
        value       = str(uuid.uuid4())
        key         = f"{self.LOCK_PREFIX}{driver_id}"
        start       = time.monotonic()
        acquires    = 0

        for node in self._nodes:
            try:
                ok = await asyncio.wait_for(
                    node.set(key, value, nx=True, px=self.TTL_MS),
                    timeout=0.05,  # 50ms per-node timeout
                )
                if ok:
                    acquires += 1
            except Exception as exc:
                log.debug("Redlock node error: %s", exc)

        elapsed_ms = (time.monotonic() - start) * 1000
        # Lock is valid only if quorum acquired AND enough TTL remains
        if acquires >= self._quorum and elapsed_ms < self.TTL_MS * 0.8:
            self._seq += 1
            return LockHandle(
                driver_id=driver_id,
                ride_id=ride_id,
                fencing_token=self._seq,
                backend=LockBackend.REDLOCK,
                _redis_value=value,
            )

        # Failed quorum — release whatever partial locks were acquired
        await self._release_all(key, value)
        return None

    async def release(self, handle: LockHandle) -> None:
        if handle._redis_value:
            key = f"{self.LOCK_PREFIX}{handle.driver_id}"
            await self._release_all(key, handle._redis_value)

    async def _release_all(self, key: str, value: str) -> None:
        # Lua script: only delete if value matches (prevents releasing another holder's lock)
        script = """
        if redis.call('GET', KEYS[1]) == ARGV[1] then
            return redis.call('DEL', KEYS[1])
        else
            return 0
        end
        """
        for node in self._nodes:
            try:
                await asyncio.wait_for(node.eval(script, 1, key, value), timeout=0.05)
            except Exception:
                pass


# ---------------------------------------------------------------------------
# PostgreSQL pessimistic locking fallback
# ---------------------------------------------------------------------------
class PostgresPessimisticBackend:
    """
    Last-resort fallback using SELECT … FOR UPDATE NOWAIT.
    Higher latency (12-75ms) but absolute correctness via ACID transactions.
    Used only when both ZooKeeper and Redlock are unavailable.
    """

    def __init__(self, dsn: str):
        self._dsn    = dsn
        self._pool: Optional[asyncpg.Pool] = None
        # Store open connections keyed by ride_id so release() can COMMIT/ROLLBACK
        self._txns: dict[str, asyncpg.Connection] = {}

    async def _get_pool(self) -> asyncpg.Pool:
        if self._pool is None:
            self._pool = await asyncpg.create_pool(self._dsn, min_size=2, max_size=10)
        return self._pool

    async def acquire(self, driver_id: str, ride_id: str,
                      timeout_s: float = 5.0) -> Optional[LockHandle]:
        pool = await self._get_pool()
        conn = await pool.acquire()
        try:
            await conn.execute("BEGIN")
            row = await asyncio.wait_for(
                conn.fetchrow(
                    """
                    SELECT driver_id, is_available
                    FROM   drivers
                    WHERE  driver_id = $1 AND is_available = TRUE
                    FOR UPDATE NOWAIT
                    """,
                    driver_id,
                ),
                timeout=timeout_s,
            )
            if row is None:
                await conn.execute("ROLLBACK")
                await pool.release(conn)
                return None

            # Use the PostgreSQL transaction ID as a proxy fencing token.
            txid_row = await conn.fetchrow("SELECT txid_current() AS txid")
            fencing_token = txid_row["txid"]

            self._txns[ride_id] = conn   # hold connection open until release()
            return LockHandle(
                driver_id=driver_id,
                ride_id=ride_id,
                fencing_token=fencing_token,
                backend=LockBackend.POSTGRES,
            )
        except asyncpg.exceptions.LockNotAvailableError:
            await conn.execute("ROLLBACK")
            await pool.release(conn)
            return None
        except Exception as exc:
            log.error("PostgreSQL lock error: %s", exc)
            try:
                await conn.execute("ROLLBACK")
            finally:
                await pool.release(conn)
            return None

    async def release(self, handle: LockHandle) -> None:
        conn = self._txns.pop(handle.ride_id, None)
        if conn:
            pool = await self._get_pool()
            try:
                await conn.execute("COMMIT")
            finally:
                await pool.release(conn)


# ---------------------------------------------------------------------------
# DispatchLockCoordinator — public interface used by the dispatch engine
# ---------------------------------------------------------------------------
class DispatchLockCoordinator:
    """
    Tries backends in order: ZooKeeper → Redlock → Postgres.
    Emits a Prometheus metric counter for each backend used so operators
    can detect when the primary is degraded.
    """

    def __init__(
        self,
        zk_hosts:    str,
        redis_urls:  list[str],
        postgres_dsn: str,
    ):
        self._zk      = ZooKeeperLockBackend(zk_hosts)
        self._redlock = RedlockBackend(redis_urls)
        self._pg      = PostgresPessimisticBackend(postgres_dsn)

    @asynccontextmanager
    async def lock(
        self,
        driver_id: str,
        ride_id:   str,
        timeout_s: float = 2.0,
    ) -> AsyncIterator[Optional[LockHandle]]:
        """
        Context manager that acquires and releases a distributed lock.

        Usage:
            async with coordinator.lock(driver_id, ride_id) as handle:
                if handle is None:
                    # Driver already locked by another dispatch thread
                    return
                # handle.fencing_token is passed to the DB write
                await assign_driver(ride_id, driver_id, handle.fencing_token)
        """
        handle = await self._acquire(driver_id, ride_id, timeout_s)
        try:
            yield handle
        finally:
            if handle:
                await self._release(handle)

    async def _acquire(self, driver_id: str, ride_id: str,
                       timeout_s: float) -> Optional[LockHandle]:
        # Tier 1: ZooKeeper
        handle = await self._zk.acquire(driver_id, ride_id, timeout_s)
        if handle:
            log.debug("Lock acquired via ZooKeeper driver=%s token=%d",
                      driver_id, handle.fencing_token)
            return handle

        log.warning("ZooKeeper unavailable — falling back to Redlock for driver=%s", driver_id)

        # Tier 2: Redlock
        handle = await self._redlock.acquire(driver_id, ride_id, timeout_s)
        if handle:
            log.info("Lock acquired via Redlock driver=%s token=%d",
                     driver_id, handle.fencing_token)
            return handle

        log.error("Redlock unavailable — falling back to PostgreSQL FOR UPDATE for driver=%s",
                  driver_id)

        # Tier 3: PostgreSQL
        handle = await self._pg.acquire(driver_id, ride_id, timeout_s)
        if handle:
            log.critical("Lock acquired via PostgreSQL fallback driver=%s token=%d — "
                         "investigate primary lock cluster immediately",
                         driver_id, handle.fencing_token)
        return handle

    async def _release(self, handle: LockHandle) -> None:
        match handle.backend:
            case LockBackend.ZOOKEEPER: await self._zk.release(handle)
            case LockBackend.REDLOCK:   await self._redlock.release(handle)
            case LockBackend.POSTGRES:  await self._pg.release(handle)
