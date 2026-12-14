#!/usr/bin/env python3
"""
Ethereum Wallet Balance Checker v4.1

Reliable high-throughput Ethereum balance checker using JSON-RPC batch requests.

Highlights:
- Multiple RPC endpoints with adaptive scoring and circuit breaking
- Per-node concurrency limits and latency EWMA
- Retry on a different RPC endpoint
- Partial batch recovery for missing / failed RPC items and interrupted split batches
- Single-request fallback when RPC providers reject JSON-RPC batches
- Exact uint256 balance conversion without Decimal precision loss
- Thread-local HTTP sessions with connection pooling
- Bounded producer/worker/writer pipeline
- Streaming JSONL output, interrupted-tail repair, and ordered resume-index commits
- Graceful Ctrl+C shutdown without inventing failed records
- RPC chain-id preflight prevents mixing nodes from different networks
- Retry-After supports both seconds and HTTP-date values
- Input validation, deduplication, optional zero-balance filtering
- Periodic progress and per-node diagnostics

Python: 3.10+
Dependencies: requests, web3
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import math
import os
import queue
import random
import re
import signal
import threading
import time
from collections import deque
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass
from decimal import Decimal
from email.utils import parsedate_to_datetime
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Dict, Iterator, List, Optional, Sequence, Set, Tuple
from urllib.parse import unquote, urlsplit, urlunsplit

import requests
from requests.adapters import HTTPAdapter
from web3 import Web3

WEI_PER_ETH = 10**18

DEFAULT_BATCH_SIZE = 50
DEFAULT_WORKERS = 40
DEFAULT_MAX_INFLIGHT = 80
DEFAULT_MAX_RETRIES = 4
DEFAULT_CONNECT_TIMEOUT = 5.0
DEFAULT_READ_TIMEOUT = 15.0
DEFAULT_NODE_CONCURRENCY = 8

BASE_COOLDOWN_SEC = 1.5
MAX_COOLDOWN_SEC = 90.0
HTTP_POOL_SIZE = 16
PROGRESS_EVERY_SEC = 5.0
WRITER_FLUSH_EVERY_LINES = 250
WRITER_FLUSH_EVERY_SEC = 2.0

_thread_local = threading.local()


def monotonic() -> float:
    return time.monotonic()


def get_session(user_agent: str) -> requests.Session:
    # Keep one pooled session per thread and User-Agent. This avoids silently
    # reusing stale headers when the checker is embedded and called repeatedly.
    sessions = getattr(_thread_local, "sessions", None)
    if sessions is None:
        sessions = {}
        _thread_local.sessions = sessions

    session = sessions.get(user_agent)
    if session is None:
        session = requests.Session()
        adapter = HTTPAdapter(
            pool_connections=HTTP_POOL_SIZE,
            pool_maxsize=1,  # Each session belongs to one thread.
            max_retries=0,
            pool_block=True,
        )
        session.mount("http://", adapter)
        session.mount("https://", adapter)
        session.headers.update(
            {
                "Accept": "application/json",
                "Content-Type": "application/json",
                "User-Agent": user_agent,
            }
        )
        sessions[user_agent] = session
    return session


@dataclass(slots=True)
class BalanceResult:
    address: str
    balance_wei: Optional[int]
    balance_eth: Optional[Decimal]
    error: Optional[str]
    latency_ms: float
    node: Optional[str] = None
    attempts: int = 1
    retry_after: Optional[float] = None  # Internal transport metadata; not serialized.

    @property
    def ok(self) -> bool:
        return self.error is None and self.balance_wei is not None

    def dump(self) -> dict:
        # Avoid dataclasses.asdict's recursive deep-copy cost for each wallet.
        return {
            "address": self.address,
            "balance_wei": self.balance_wei,
            "balance_eth": (
                format(self.balance_eth, ".18f") if self.balance_eth is not None else None
            ),
            "error": self.error,
            "latency_ms": self.latency_ms,
            "node": self.node,
            "attempts": self.attempts,
        }


@dataclass(slots=True)
class NodeState:
    score: float = 0.0
    cooldown_until: float = 0.0
    fail_streak: int = 0
    success_streak: int = 0
    success_count: int = 0
    fail_count: int = 0
    rate_limit_count: int = 0
    inflight: int = 0
    current_limit: int = 1
    batch_limit: Optional[int] = None
    ewma_latency_ms: Optional[float] = None


class NodeUnavailable(RuntimeError):
    pass


def is_rate_limit_error(code: object, message: str) -> bool:
    text = message.lower()
    return code in (-32005, 429) or any(
        marker in text
        for marker in (
            "rate limit", "rate exceeded", "request limit", "too many requests",
            "quota exceeded", "throttl", "rpc_error[-32005]", "rpc_error[429]",
        )
    )


class BatchTransportError(RuntimeError):
    def __init__(
        self,
        message: str,
        *,
        rate_limited: bool = False,
        server_error: bool = False,
        retry_after: Optional[float] = None,
    ) -> None:
        super().__init__(message)
        self.rate_limited = rate_limited
        self.server_error = server_error
        self.retry_after = retry_after
        self.partial_results: List[BalanceResult] = []


class NodeManager:
    def __init__(self, nodes: Sequence[str], per_node_limit: int):
        if not nodes:
            raise ValueError("RPC node list is empty")
        if per_node_limit < 1:
            raise ValueError("per_node_limit must be >= 1")

        self.nodes = list(dict.fromkeys(nodes))
        self.per_node_limit = per_node_limit
        self.state: Dict[str, NodeState] = {
            node: NodeState(current_limit=per_node_limit) for node in self.nodes
        }
        self._cv = threading.Condition()

    def acquire_node(
        self,
        exclude: Optional[Set[str]],
        stop_event: threading.Event,
    ) -> str:
        excluded = exclude or set()

        with self._cv:
            while not stop_event.is_set():
                now = monotonic()
                eligible = [
                    node
                    for node in self.nodes
                    if node not in excluded
                    and self.state[node].cooldown_until <= now
                    and self.state[node].inflight < self.state[node].current_limit
                ]

                if eligible:
                    node = min(eligible, key=self._effective_score)
                    self.state[node].inflight += 1
                    return node

                available_pool = [node for node in self.nodes if node not in excluded]
                if not available_pool:
                    raise NodeUnavailable("all nodes excluded")

                wake_in = 0.25
                cooldowns = [
                    self.state[node].cooldown_until - now
                    for node in available_pool
                    if self.state[node].cooldown_until > now
                ]
                if cooldowns:
                    wake_in = max(0.05, min(0.5, min(cooldowns)))
                self._cv.wait(timeout=wake_in)

        raise NodeUnavailable("shutdown requested")

    def release_node(
        self,
        node: str,
        *,
        success: bool,
        latency_ms: Optional[float] = None,
        rate_limited: bool = False,
        server_error: bool = False,
        cooldown_hint: Optional[float] = None,
    ) -> None:
        with self._cv:
            state = self.state[node]
            state.inflight = max(0, state.inflight - 1)

            if latency_ms is not None:
                if state.ewma_latency_ms is None:
                    state.ewma_latency_ms = latency_ms
                else:
                    state.ewma_latency_ms = state.ewma_latency_ms * 0.80 + latency_ms * 0.20

            # A batch can return both valid balances and per-item rate limits.
            # Keep its successful balances, but still throttle the endpoint.
            if success and not rate_limited:
                state.success_count += 1
                state.success_streak += 1
                state.fail_streak = 0
                state.score = max(0.0, state.score * 0.92 - 0.25)

                # Additive recovery after sustained success. A node that was
                # throttled by 429s slowly earns its configured concurrency back.
                if state.current_limit < self.per_node_limit and state.success_streak >= 20:
                    state.current_limit += 1
                    state.success_streak = 0
            else:
                state.fail_count += 1
                state.fail_streak += 1
                state.success_streak = 0

                if rate_limited:
                    state.rate_limit_count += 1
                    state.score += 10.0
                    # Multiplicative decrease: stop hammering a throttled RPC.
                    state.current_limit = max(1, state.current_limit // 2)
                    cooldown = BASE_COOLDOWN_SEC * (3.0 + state.fail_streak * 2.0)
                elif server_error:
                    state.score += 5.0
                    cooldown = BASE_COOLDOWN_SEC * (2 ** min(state.fail_streak - 1, 5))
                else:
                    state.score += 3.0
                    cooldown = BASE_COOLDOWN_SEC * min(state.fail_streak, 5)

                # Cap our own exponential backoff, but honor longer server-specified
                # Retry-After delays instead of retrying before the provider permits it.
                cooldown = min(MAX_COOLDOWN_SEC, cooldown)
                if cooldown_hint is not None and math.isfinite(cooldown_hint):
                    cooldown = max(cooldown, max(0.0, cooldown_hint))
                state.cooldown_until = max(
                    state.cooldown_until, monotonic() + cooldown + random.random()
                )

            self._cv.notify_all()

    def batch_limit(self, node: str) -> Optional[int]:
        with self._cv:
            return self.state[node].batch_limit

    def note_batch_rejected(self, node: str, size: int) -> None:
        # Remember a conservative working size. Otherwise batch-incompatible
        # providers reject every future batch before it gets split again.
        with self._cv:
            state = self.state[node]
            reduced = max(1, size // 2)
            if state.batch_limit is None or reduced < state.batch_limit:
                state.batch_limit = reduced

    def wake_all(self) -> None:
        with self._cv:
            self._cv.notify_all()

    def _effective_score(self, node: str) -> float:
        state = self.state[node]
        latency_penalty = (state.ewma_latency_ms or 0.0) / 750.0
        utilization_penalty = (state.inflight / max(1, state.current_limit)) * 4.0
        return state.score + state.fail_streak * 4.0 + latency_penalty + utilization_penalty

    def snapshot(self) -> dict:
        with self._cv:
            now = monotonic()
            return {
                mask_url(node): {
                    "score": round(state.score, 2),
                    "fail_streak": state.fail_streak,
                    "success": state.success_count,
                    "fail": state.fail_count,
                    "429": state.rate_limit_count,
                    "inflight": state.inflight,
                    "limit": state.current_limit,
                    "batch_limit": state.batch_limit,
                    "latency_ms": (
                        round(state.ewma_latency_ms, 1)
                        if state.ewma_latency_ms is not None
                        else None
                    ),
                    "cooldown_left": max(0.0, round(state.cooldown_until - now, 1)),
                }
                for node, state in self.state.items()
            }


def mask_url(url: str) -> str:
    try:
        parts = urlsplit(url)
        if not parts.scheme or not parts.netloc:
            digest = hashlib.sha256(url.encode("utf-8", errors="replace")).hexdigest()[:8]
            return f"rpc:{digest}"

        host = parts.hostname or ""
        if ":" in host:  # Bracket IPv6 literals in displayed URLs.
            host = f"[{host}]"
        if parts.port is not None:
            host = f"{host}:{parts.port}"
        netloc = f"***@{host}" if parts.username or parts.password else host
        path = "/..." if parts.path not in {"", "/"} else parts.path
        display = urlunsplit((parts.scheme, netloc, path, "", ""))
        # Different API keys or paths on one host must not overwrite each other
        # in diagnostics; show a stable identifier without exposing secrets.
        if parts.username or parts.password or parts.query or parts.path not in {"", "/"}:
            digest = hashlib.sha256(url.encode("utf-8")).hexdigest()[:8]
            display += f" [id:{digest}]"
        return display
    except Exception:
        digest = hashlib.sha256(url.encode("utf-8", errors="replace")).hexdigest()[:8]
        return f"rpc:{digest}"


def safe_rpc_error(message: object, node: str) -> str:
    """Redact endpoint URLs and credentials echoed in RPC error messages."""
    text = str(message)
    try:
        parts = urlsplit(node)
        masked = mask_url(node)
        # Providers may echo a URL without its scheme (Host + request path).
        resource = parts.netloc + parts.path
        if parts.query:
            resource += "?" + parts.query
        request_target = parts.path + ("?" + parts.query if parts.query else "")
        for value in (node, resource, request_target if len(request_target) > 1 else ""):
            if value:
                text = text.replace(value, masked)
        # Some providers echo only an API token, not the URL containing it.
        credentials = [parts.username, parts.password]
        credentials.extend(segment for segment in parts.path.split("/") if segment)
        credentials.extend(
            pair.partition("=")[2] for pair in parts.query.split("&") if "=" in pair
        )
        for value in credentials:
            if value:
                for spelling in (value, unquote(value)):
                    if len(spelling) >= 4:
                        text = text.replace(spelling, "***")
    except ValueError:
        text = text.replace(node, mask_url(node))
    return text


class Writer:
    def __init__(
        self,
        out_path: Path,
        done_path: Path,
        *,
        queue_size: int,
        fsync: bool,
        write_errors: bool,
        nonzero_only: bool,
    ):
        self.out_path = out_path
        self.done_path = done_path
        self.fsync = fsync
        self.write_errors = write_errors
        self.nonzero_only = nonzero_only
        self.q: queue.Queue[Optional[List[BalanceResult]]] = queue.Queue(maxsize=queue_size)
        self.thread = threading.Thread(target=self._run, name="result-writer", daemon=False)
        self.error: Optional[BaseException] = None
        self.written_records = 0
        self._lock = threading.Lock()

        out_path.parent.mkdir(parents=True, exist_ok=True)
        done_path.parent.mkdir(parents=True, exist_ok=True)
        self.thread.start()

    def push(self, results: List[BalanceResult], stop_event: threading.Event) -> None:
        while True:
            self.raise_if_failed()
            try:
                self.q.put(results, timeout=0.25)
                return
            except queue.Full:
                if stop_event.is_set() and not self.thread.is_alive():
                    self.raise_if_failed()
                    raise RuntimeError("writer stopped unexpectedly")

    def stop(self) -> None:
        # Never block forever trying to enqueue the sentinel after a writer crash.
        while self.thread.is_alive():
            self.raise_if_failed()
            try:
                self.q.put(None, timeout=0.25)
                break
            except queue.Full:
                continue
        if self.thread.is_alive():
            self.thread.join()
        self.raise_if_failed()

    def raise_if_failed(self) -> None:
        if self.error is not None:
            raise RuntimeError("writer thread failed") from self.error

    def _run(self) -> None:
        try:
            self._write_loop()
        except BaseException as exc:
            self.error = exc
            logging.exception("Writer thread failed")

    def _write_loop(self) -> None:
        buffered = 0
        pending_done: List[str] = []
        last_flush = monotonic()

        with self.out_path.open("a", encoding="utf-8", buffering=1024 * 1024) as out_f, self.done_path.open(
            "a", encoding="utf-8", buffering=1024 * 1024
        ) as done_f:
            while True:
                timeout = max(0.1, WRITER_FLUSH_EVERY_SEC - (monotonic() - last_flush))
                try:
                    batch = self.q.get(timeout=timeout)
                except queue.Empty:
                    batch = []

                if batch is None:
                    break

                for result in batch:
                    should_write_output = (
                        (result.ok and (not self.nonzero_only or (result.balance_wei or 0) > 0))
                        or (not result.ok and self.write_errors and not self.nonzero_only)
                    )
                    if should_write_output:
                        out_f.write(json.dumps(result.dump(), ensure_ascii=False, separators=(",", ":")) + "\n")

                    # Mark success as done even when a zero balance is intentionally omitted.
                    # Output is flushed before the done index, so a crash cannot mark a record
                    # completed before its result is flushed (fsynced with --fsync).
                    if result.ok:
                        pending_done.append(result.address + "\n")
                    buffered += 1
                    if buffered >= WRITER_FLUSH_EVERY_LINES:
                        self._flush(out_f, done_f, pending_done)
                        buffered = 0
                        last_flush = monotonic()

                now = monotonic()
                if now - last_flush >= WRITER_FLUSH_EVERY_SEC:
                    if buffered:
                        self._flush(out_f, done_f, pending_done)
                        buffered = 0
                    last_flush = now

                if batch:
                    with self._lock:
                        self.written_records += len(batch)

            self._flush(out_f, done_f, pending_done)

    def _flush(self, out_f, done_f, pending_done: List[str]) -> None:
        out_f.flush()
        if self.fsync:
            os.fsync(out_f.fileno())
        # Do not even write the index until output has been flushed; the
        # index buffer could otherwise auto-flush independently.
        done_f.writelines(pending_done)
        done_f.flush()
        if self.fsync:
            os.fsync(done_f.fileno())
        pending_done.clear()


class Stats:
    def __init__(self, total: int):
        self.total = total
        self.ok = 0
        self.errors = 0
        self._lock = threading.Lock()
        self.started_at = monotonic()

    def add(self, results: Sequence[BalanceResult]) -> None:
        ok = sum(1 for result in results if result.ok)
        with self._lock:
            self.ok += ok
            self.errors += len(results) - ok

    def snapshot(self) -> Tuple[int, int, int, float, Optional[float]]:
        with self._lock:
            done = self.ok + self.errors
            elapsed = max(0.001, monotonic() - self.started_at)
            speed = done / elapsed
            eta = max(0, self.total - done) / speed if speed > 0 else None
            return done, self.ok, self.errors, speed, eta


_HEX_QUANTITY = re.compile(r"0x[0-9a-fA-F]{1,64}\Z")


def parse_rpc_item(item: object, address: str, node: Optional[str] = None) -> BalanceResult:
    if not isinstance(item, dict):
        return BalanceResult(address, None, None, "INVALID_RPC_ITEM", 0.0)

    if "jsonrpc" in item and item["jsonrpc"] != "2.0":
        return BalanceResult(address, None, None, "INVALID_RPC_VERSION", 0.0)
    if "error" in item:
        error = item.get("error")
        if isinstance(error, dict):
            raw_code = error.get("code")
            code = raw_code if type(raw_code) is int else None
            message = str(error.get("message", "RPC_ERROR"))
            message = (safe_rpc_error(message, node) if node else message)[:300]
            return BalanceResult(address, None, None, f"RPC_ERROR[{code}]: {message}", 0.0)
        message = safe_rpc_error(error, node) if node else str(error)
        return BalanceResult(address, None, None, f"RPC_ERROR: {message[:300]}", 0.0)

    raw = item.get("result")
    if not isinstance(raw, str) or not raw.startswith("0x"):
        return BalanceResult(address, None, None, "BAD_RPC_RESULT", 0.0)

    try:
        # eth_getBalance returns an unsigned 256-bit JSON-RPC quantity.
        if _HEX_QUANTITY.fullmatch(raw) is None:
            raise ValueError("invalid quantity")
        wei = int(raw, 16)
        if not 0 <= wei < 2**256:
            raise ValueError("out-of-range balance")
    except ValueError:
        detail = safe_rpc_error(raw, node) if node else raw
        return BalanceResult(address, None, None, f"BAD_HEX_BALANCE: {detail[:80]}", 0.0)

    # Decimal division uses the process-wide precision (28 digits by default),
    # which silently loses wei for large balances. Construct the exact value.
    whole, fraction = divmod(wei, WEI_PER_ETH)
    eth = Decimal(f"{whole}.{fraction:018d}")
    return BalanceResult(address, wei, eth, None, 0.0)


def _retry_after_seconds(response: requests.Response) -> Optional[float]:
    """Parse Retry-After in either delta-seconds or HTTP-date form."""
    value = response.headers.get("Retry-After")
    if not value:
        return None

    try:
        seconds = float(value)
        return max(0.0, seconds) if math.isfinite(seconds) else None
    except ValueError:
        pass

    try:
        when = parsedate_to_datetime(value)
        if when.tzinfo is None:
            when = when.replace(tzinfo=timezone.utc)
        return max(0.0, (when - datetime.now(timezone.utc)).total_seconds())
    except (TypeError, ValueError, OverflowError):
        return None


def _call_rpc_batch_once(
    node: str,
    addresses: Sequence[str],
    timeout: Tuple[float, float],
    user_agent: str,
    block_tag: str,
) -> List[BalanceResult]:
    payload = [
        {
            "jsonrpc": "2.0",
            "id": index,
            "method": "eth_getBalance",
            "params": [address, block_tag],
        }
        for index, address in enumerate(addresses)
    ]

    # A single request uses standard JSON-RPC object form. This also lets a
    # rejected batch recursively split down to providers without batch support.
    request_payload = payload[0] if len(payload) == 1 else payload
    response = get_session(user_agent).post(
        node, json=request_payload, timeout=timeout, allow_redirects=False
    )
    status = response.status_code
    if not 200 <= status < 300:
        snippet = safe_rpc_error(response.text.replace("\n", " "), node)[:240]
        raise BatchTransportError(
            f"HTTP_{status}: {snippet}",
            rate_limited=status == 429,
            server_error=500 <= status <= 599,
            retry_after=_retry_after_seconds(response),
        )

    try:
        data = response.json()
    except ValueError as exc:
        snippet = safe_rpc_error(response.text.replace("\n", " "), node)[:200]
        raise BatchTransportError(f"BAD_JSON: {snippet}") from exc

    retry_after = _retry_after_seconds(response)

    def parse_item(item: object, address: str) -> BalanceResult:
        result = parse_rpc_item(item, address, node)
        if result.error is not None:
            result.retry_after = retry_after
        return result

    if isinstance(data, dict):
        if len(addresses) == 1:
            # For an ordinary single JSON-RPC call, a per-request error is not
            # a batch-wide transport failure. Retry the item on another node.
            if type(data.get("id")) is int and data["id"] == 0:
                return [parse_item(data, addresses[0])]
            if "error" not in data:
                return [BalanceResult(addresses[0], None, None, "MISSING_RPC_RESPONSE", 0.0)]
            # An error with a null/missing ID applies to the request as a whole.
        error = data.get("error")
        if isinstance(error, dict):
            raw_code = error.get("code")
            code = raw_code if type(raw_code) is int else None
            message = safe_rpc_error(error.get("message", ""), node)[:200]
            raise BatchTransportError(
                f"RPC_BATCH_ERROR[{code}]: {message}",
                rate_limited=(is_rate_limit_error(code, message) and not (
                    len(addresses) > 1 and any(
                        marker in message.lower() for marker in _BATCH_REJECTION_MARKERS
                    ) and code != 429
                )),
                retry_after=_retry_after_seconds(response),
            )
        raise BatchTransportError("UNEXPECTED_JSON_OBJECT")
    if not isinstance(data, list):
        raise BatchTransportError("UNEXPECTED_JSON_TYPE")

    mapping: Dict[int, object] = {}
    duplicate_ids: Set[int] = set()
    for item in data:
        if not isinstance(item, dict):
            continue
        item_id = item.get("id")
        if type(item_id) is int and 0 <= item_id < len(addresses):
            if item_id in mapping:
                duplicate_ids.add(item_id)
            else:
                mapping[item_id] = item

    results: List[BalanceResult] = []
    for index, address in enumerate(addresses):
        if index in duplicate_ids:
            results.append(BalanceResult(address, None, None, "DUPLICATE_RPC_RESPONSE", 0.0))
        elif index in mapping:
            results.append(parse_item(mapping[index], address))
        else:
            results.append(BalanceResult(address, None, None, "MISSING_RPC_RESPONSE", 0.0))
    return results


_BATCH_REJECTION_MARKERS = (
    "http_413", "payload too large", "request entity too large", "batch limit",
    "too many requests in batch", "batch too large", "batch requests are not supported",
    "batch requests not supported", "batch is not supported", "maximum batch size",
    "batch not supported", "batching is not supported", "batch size limit",
)


def call_rpc_batch(
    node: str,
    addresses: Sequence[str],
    timeout: Tuple[float, float],
    user_agent: str,
    block_tag: str,
    *,
    batch_limit: Optional[int] = None,
    on_split: Optional[Callable[[int], None]] = None,
    stop_event: Optional[threading.Event] = None,
) -> List[BalanceResult]:
    if not addresses:
        return []
    if batch_limit is not None and batch_limit < 1:
        raise ValueError("batch_limit must be >= 1")
    limit = batch_limit or len(addresses)
    chunks = deque([(0, len(addresses))])
    results: List[BalanceResult] = []
    while chunks:
        if stop_event is not None and stop_event.is_set():
            break
        start, end = chunks.popleft()
        if end - start > limit:
            chunks.appendleft((start + limit, end))
            end = start + limit
        chunk = addresses[start:end]
        try:
            current = _call_rpc_batch_once(node, chunk, timeout, user_agent, block_tag)
            if len(current) != len(chunk) or any(
                result.address != address for result, address in zip(current, chunk)
            ):
                raise BatchTransportError("INVALID_BATCH_RESPONSE_MAPPING")
        except requests.RequestException as exc:
            response = exc.response
            status = response.status_code if response is not None else None
            error = BatchTransportError(
                f"HTTP_{status}" if status is not None else type(exc).__name__,
                rate_limited=status == 429,
                server_error=(isinstance(exc, (requests.Timeout, requests.ConnectionError))
                              or (status is not None and 500 <= status <= 599)),
                retry_after=_retry_after_seconds(response) if response is not None else None,
            )
            error.partial_results = results
            raise error from exc
        except BatchTransportError as exc:
            text = str(exc).lower()
            if (len(chunk) > 1 and not exc.rate_limited and not exc.server_error
                    and any(marker in text for marker in _BATCH_REJECTION_MARKERS)):
                if on_split is not None:
                    on_split(len(chunk))
                limit = min(limit, max(1, len(chunk) // 2))
                chunks.appendleft((start, end))
                continue
            exc.partial_results = results
            raise
        results.extend(current)
        if chunks and any(
            result.error is not None and is_rate_limit_error(None, result.error)
            for result in current
        ):
            error = BatchTransportError("RPC_ITEM_RATE_LIMIT", rate_limited=True)
            error.partial_results = results
            raise error
    return results


def fetch_batch(
    node_mgr: NodeManager,
    addresses: List[str],
    max_retries: int,
    timeout: Tuple[float, float],
    stop_event: threading.Event,
    user_agent: str,
    block_tag: str,
) -> List[BalanceResult]:
    pending = list(addresses)
    completed: Dict[str, BalanceResult] = {}
    last_errors: Dict[str, str] = {}
    tried_nodes: Set[str] = set()
    last_error = "UNKNOWN"

    for attempt in range(1, max_retries + 1):
        if not pending or stop_event.is_set():
            break
        if len(tried_nodes) >= len(node_mgr.nodes):
            tried_nodes.clear()

        try:
            node = node_mgr.acquire_node(tried_nodes, stop_event)
        except NodeUnavailable as exc:
            last_error = str(exc)
            break

        tried_nodes.add(node)
        started = monotonic()
        node_ok = False
        rate_limited = False
        server_error = False
        cooldown_hint: Optional[float] = None
        try:
            transport_error: Optional[BatchTransportError] = None
            try:
                results = call_rpc_batch(
                    node, pending, timeout, user_agent, block_tag,
                    batch_limit=node_mgr.batch_limit(node),
                    on_split=lambda size: node_mgr.note_batch_rejected(node, size),
                    stop_event=stop_event,
                )
            except BatchTransportError as exc:
                transport_error = exc
                results = exc.partial_results

            if len(results) > len(pending) or any(
                result.address != address for result, address in zip(results, pending)
            ) or (len(results) != len(pending) and transport_error is None
                  and not stop_event.is_set()):
                raise RuntimeError("INVALID_BATCH_RESPONSE_MAPPING")

            latency_ms = (monotonic() - started) * 1000.0
            masked_node = mask_url(node)
            retry_addresses: List[str] = []
            for result in results:
                result.latency_ms = latency_ms
                result.node = masked_node
                result.attempts = attempt
                if result.ok:
                    completed[result.address] = result
                    last_errors.pop(result.address, None)
                else:
                    retry_addresses.append(result.address)
                    last_error = result.error or "RPC_ITEM_ERROR"
                    last_errors[result.address] = last_error
                    rate_limited |= is_rate_limit_error(None, last_error)
                    if result.retry_after is not None:
                        cooldown_hint = max(cooldown_hint or 0.0, result.retry_after)

            unprocessed = pending[len(results):]
            if transport_error is not None:
                rate_limited |= transport_error.rate_limited
                server_error = transport_error.server_error
                if transport_error.retry_after is not None:
                    cooldown_hint = max(cooldown_hint or 0.0, transport_error.retry_after)
                last_error = str(transport_error)[:300]
                for address in unprocessed:
                    last_errors[address] = last_error

            node_ok = (transport_error is None and cooldown_hint is None
                       and len(retry_addresses) < len(results))
            pending = retry_addresses + unprocessed
        finally:
            latency_ms = (monotonic() - started) * 1000.0
            node_mgr.release_node(
                node,
                success=node_ok,
                latency_ms=latency_ms,
                rate_limited=rate_limited,
                server_error=server_error,
                cooldown_hint=cooldown_hint,
            )

        if pending and attempt < max_retries and not stop_event.is_set():
            stop_event.wait(min(3.0, 0.15 * (2 ** min(attempt - 1, 5)) + random.uniform(0.05, 0.35)))

    # On an intentional shutdown, leave unresolved addresses absent from the
    # result list. They remain unfinished and will be retried on the next run.
    # This avoids polluting JSONL with synthetic FAILED_AFTER_* records caused
    # solely by Ctrl+C / SIGTERM.
    if not stop_event.is_set():
        for address in pending:
            completed[address] = BalanceResult(
                address=address,
                balance_wei=None,
                balance_eth=None,
                error=f"FAILED_AFTER_{max_retries}_ATTEMPTS: {last_errors.get(address, last_error)}",
                latency_ms=0.0,
                node=None,
                attempts=max_retries,
            )

    # Preserve original input order. Missing addresses are intentionally
    # unfinished (possible only during shutdown).
    return [completed[address] for address in addresses if address in completed]


def iter_input_addresses(path: Path) -> Iterator[str]:
    with path.open("r", encoding="utf-8-sig", errors="replace") as handle:
        for line_number, line in enumerate(handle, start=1):
            raw = line.strip()
            if not raw or raw.startswith("#"):
                continue
            candidate = raw.split(",", 1)[0].split(";", 1)[0].strip()
            if not Web3.is_address(candidate):
                logging.debug("Skipping invalid address at line %d: %r", line_number, candidate)
                continue
            yield Web3.to_checksum_address(candidate)


def load_addresses(path: Path) -> List[str]:
    seen: Set[str] = set()
    addresses: List[str] = []
    for address in iter_input_addresses(path):
        if address not in seen:
            seen.add(address)
            addresses.append(address)
    return addresses


def repair_append_tail(path: Path, *, is_index: bool, fsync: bool) -> None:
    """Repair only an unterminated last record left by an interrupted append."""
    if not path.exists():
        return
    with path.open("r+b") as handle:
        end = handle.seek(0, os.SEEK_END)
        if not end:
            return
        handle.seek(-1, os.SEEK_END)
        if handle.read(1) == b"\n":
            return
        pos = end
        start = 0
        while pos:
            size = min(pos, 8192)
            pos -= size
            handle.seek(pos)
            chunk = handle.read(size)
            boundary = chunk.rfind(b"\n")
            if boundary >= 0:
                start = pos + boundary + 1
                break
        handle.seek(start)
        try:
            tail = handle.read().decode("utf-8")
            valid = (Web3.is_address(tail.strip()) if is_index
                     else isinstance(json.loads(tail), dict))
        except (ValueError, TypeError):
            valid = False
        if valid:
            handle.seek(end)
            handle.write(b"\n")
        else:
            handle.truncate(start)
        handle.flush()
        if fsync:
            os.fsync(handle.fileno())
        logging.warning("Repaired unterminated record in %s (%s)", path,
                        "added newline" if valid else "discarded incomplete tail")


def load_done(out_path: Path, done_path: Path) -> Set[str]:
    # Read both sources. If a crash happened after flushing JSONL but before
    # flushing the index, the JSONL record still prevents duplicate output.
    done: Set[str] = set()

    if done_path.exists():
        with done_path.open("r", encoding="utf-8", errors="replace") as handle:
            for line in handle:
                address = line.strip()
                if address and Web3.is_address(address):
                    done.add(Web3.to_checksum_address(address))

    if out_path.exists():
        with out_path.open("r", encoding="utf-8", errors="replace") as handle:
            for line in handle:
                try:
                    obj = json.loads(line)
                    if not isinstance(obj, dict):
                        continue
                    address = obj.get("address")
                    balance = obj.get("balance_wei")
                    if (
                        obj.get("error") is None
                        and type(balance) is int
                        and 0 <= balance < 2**256
                        and isinstance(address, str)
                        and Web3.is_address(address)
                    ):
                        done.add(Web3.to_checksum_address(address))
                except (ValueError, TypeError):
                    continue
    return done


def _fetch_chain_id(
    node: str,
    timeout: Tuple[float, float],
    user_agent: str,
) -> int:
    payload = {"jsonrpc": "2.0", "id": 1, "method": "eth_chainId", "params": []}
    response = get_session(user_agent).post(
        node, json=payload, timeout=timeout, allow_redirects=False
    )
    if not 200 <= response.status_code < 300:
        raise RuntimeError(f"HTTP_{response.status_code}")
    try:
        data = response.json()
    except ValueError as exc:
        raise RuntimeError("BAD_JSON") from exc
    if not isinstance(data, dict) or data.get("jsonrpc", "2.0") != "2.0":
        raise RuntimeError("BAD_CHAIN_ID_RESPONSE")
    if type(data.get("id")) is not int or data["id"] != 1:
        raise RuntimeError("BAD_CHAIN_ID_RESPONSE_ID")
    if "error" in data:
        err = data.get("error")
        if isinstance(err, dict):
            raise RuntimeError(
                f"RPC_ERROR[{err.get('code')}]: {safe_rpc_error(err.get('message', ''), node)[:160]}"
            )
        raise RuntimeError(f"RPC_ERROR: {safe_rpc_error(err, node)[:160]}")
    raw = data.get("result")
    if not isinstance(raw, str) or _HEX_QUANTITY.fullmatch(raw) is None:
        raise RuntimeError("BAD_CHAIN_ID_RESULT")
    try:
        chain_id = int(raw, 16)
        if chain_id <= 0:
            raise ValueError("chain ID must be positive")
        return chain_id
    except ValueError as exc:
        raise RuntimeError("BAD_CHAIN_ID_HEX") from exc


def preflight_nodes(
    nodes: Sequence[str],
    timeout: Tuple[float, float],
    user_agent: str,
    expected_chain_id: Optional[int],
) -> List[str]:
    """Keep only reachable RPC nodes on one verified chain.

    If --expected-chain-id is omitted, the chain used by the largest number of
    responsive nodes wins. This prevents a single accidentally configured RPC
    for another EVM network from returning perfectly valid but wrong balances.
    """
    if not nodes:
        return []

    results: Dict[str, int] = {}
    failures: Dict[str, str] = {}
    max_workers = min(16, len(nodes))
    with ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="preflight") as executor:
        future_to_node = {
            executor.submit(_fetch_chain_id, node, timeout, user_agent): node
            for node in nodes
        }
        for future, node in future_to_node.items():
            try:
                results[node] = future.result()
            except Exception as exc:
                failures[node] = f"{type(exc).__name__}: {safe_rpc_error(exc, node)[:180]}"

    if not results:
        details = "; ".join(f"{mask_url(node)}={reason}" for node, reason in failures.items())
        raise SystemExit(f"RPC preflight failed: no node returned eth_chainId. {details}")

    if expected_chain_id is None:
        counts: Dict[int, int] = {}
        for chain_id in results.values():
            counts[chain_id] = counts.get(chain_id, 0) + 1
        target_chain_id = max(counts, key=lambda cid: (counts[cid], -cid))
    else:
        if expected_chain_id <= 0:
            raise SystemExit("--expected-chain-id must be > 0")
        target_chain_id = expected_chain_id

    accepted = [node for node in nodes if results.get(node) == target_chain_id]

    for node, chain_id in results.items():
        if chain_id != target_chain_id:
            logging.warning(
                "Dropping RPC on wrong chain: %s | chain_id=%d | expected=%d",
                mask_url(node),
                chain_id,
                target_chain_id,
            )
    for node, reason in failures.items():
        logging.warning("Dropping RPC that failed preflight: %s | %s", mask_url(node), reason)

    if not accepted:
        seen = sorted(set(results.values()))
        raise SystemExit(
            f"RPC preflight found no node for chain_id={target_chain_id}; responsive chain IDs: {seen}"
        )

    logging.info(
        "RPC preflight: chain_id=%d | accepted=%d/%d",
        target_chain_id,
        len(accepted),
        len(nodes),
    )
    return accepted


def parse_nodes(raw: str) -> List[str]:
    nodes: List[str] = []
    for item in raw.replace("\n", ",").split(","):
        node = item.strip()
        if not node:
            continue
        try:
            parts = urlsplit(node)
            valid = (
                parts.scheme in {"http", "https"}
                and bool(parts.netloc and parts.hostname)
                and parts.port != 0
                and not parts.fragment
            )
        except ValueError:  # Invalid port or malformed IPv6 address.
            valid = False
        if not valid:
            raise ValueError(f"Invalid RPC URL: {mask_url(node)}")
        nodes.append(node)
    return list(dict.fromkeys(nodes))


def batched(items: Sequence[str], size: int) -> Iterator[List[str]]:
    for start in range(0, len(items), size):
        yield list(items[start : start + size])


def format_duration(seconds: Optional[float]) -> str:
    if seconds is None or not math.isfinite(seconds) or seconds < 0:
        return "?"
    seconds_i = int(seconds)
    hours, rem = divmod(seconds_i, 3600)
    minutes, secs = divmod(rem, 60)
    return f"{hours:d}:{minutes:02d}:{secs:02d}" if hours else f"{minutes:02d}:{secs:02d}"


def validate_args(args: argparse.Namespace, node_count: int) -> None:
    if args.workers < 1:
        raise SystemExit("--workers must be >= 1")
    if args.batch < 1:
        raise SystemExit("--batch must be >= 1")
    if args.max_inflight < 1:
        raise SystemExit("--max-inflight must be >= 1")
    if args.retries < 1:
        raise SystemExit("--retries must be >= 1")
    if args.node_concurrency < 1:
        raise SystemExit("--node-concurrency must be >= 1")
    if not (0 < args.connect_timeout < float("inf")) or not (0 < args.read_timeout < float("inf")):
        raise SystemExit("timeouts must be > 0")
    if args.expected_chain_id is not None and args.expected_chain_id <= 0:
        raise SystemExit("--expected-chain-id must be > 0")
    if args.skip_node_preflight and args.expected_chain_id is not None:
        raise SystemExit("--expected-chain-id requires RPC node preflight")
    if args.max_inflight < args.workers:
        logging.warning("--max-inflight is below --workers; effective parallelism will be limited")
    theoretical = node_count * args.node_concurrency
    if args.workers > theoretical:
        logging.warning(
            "workers=%d exceeds total per-node capacity=%d; extra threads may mostly wait",
            args.workers,
            theoretical,
        )


def run(
    *,
    nodes: List[str],
    addresses: List[str],
    workers: int,
    batch_size: int,
    max_inflight: int,
    max_retries: int,
    node_concurrency: int,
    out_path: Path,
    done_path: Path,
    timeout: Tuple[float, float],
    fsync: bool,
    write_errors: bool,
    nonzero_only: bool,
    user_agent: str,
    block_tag: str,
) -> int:
    stop_event = threading.Event()
    node_mgr = NodeManager(nodes, per_node_limit=node_concurrency)

    if not out_path.exists() and done_path.exists() and done_path.stat().st_size:
        raise ValueError("Resume index exists but output is missing; restore output or use a fresh index")
    repair_append_tail(out_path, is_index=False, fsync=fsync)
    repair_append_tail(done_path, is_index=True, fsync=fsync)
    already_done = load_done(out_path, done_path)
    remaining = [address for address in addresses if address not in already_done]
    total = len(remaining)
    del already_done
    stats = Stats(total)
    writer = Writer(
        out_path,
        done_path,
        queue_size=max(16, max_inflight * 2),
        fsync=fsync,
        write_errors=write_errors,
        nonzero_only=nonzero_only,
    )

    logging.info("RPC nodes: %d", len(nodes))
    logging.info(
        "Input unique wallets: %d | already done: %d | remaining: %d",
        len(addresses),
        len(addresses) - total,
        total,
    )
    logging.info(
        "Workers: %d | batch: %d | max_inflight: %d | per-node limit: %d",
        workers,
        batch_size,
        max_inflight,
        node_concurrency,
    )

    if total == 0:
        writer.stop()
        logging.info("Nothing to do")
        return 0

    shutdown_requested = False

    def request_stop(signum=None, frame=None) -> None:  # noqa: ARG001
        # Signal handlers must not acquire locks or perform logging.
        nonlocal shutdown_requested
        shutdown_requested = True

    def observe_stop() -> None:
        if shutdown_requested and not stop_event.is_set():
            logging.warning("Shutdown requested; no new batches will be submitted")
            stop_event.set()
            node_mgr.wake_all()

    install_signals = threading.current_thread() is threading.main_thread()
    if install_signals:
        previous_sigint = signal.signal(signal.SIGINT, request_stop)
        previous_sigterm = signal.signal(signal.SIGTERM, request_stop)

    batches = iter(batched(remaining, batch_size))
    futures: Set[Future[List[BalanceResult]]] = set()
    exhausted = False
    worker_failed = False
    last_progress = monotonic()
    executor = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="rpc")

    try:
        while (not exhausted and not stop_event.is_set()) or futures:
            observe_stop()
            while (not exhausted and not stop_event.is_set() and not shutdown_requested
                   and len(futures) < max_inflight):
                try:
                    batch = next(batches)
                except StopIteration:
                    exhausted = True
                    break
                futures.add(
                    executor.submit(
                        fetch_batch,
                        node_mgr,
                        batch,
                        max_retries,
                        timeout,
                        stop_event,
                        user_agent,
                        block_tag,
                    )
                )

            observe_stop()
            if not futures:
                break

            completed, futures = wait(futures, timeout=0.5, return_when=FIRST_COMPLETED)
            observe_stop()
            for future in completed:
                try:
                    results = future.result()
                except Exception:
                    logging.exception("Unexpected worker failure")
                    worker_failed = True
                    stop_event.set()
                    node_mgr.wake_all()
                    continue
                if results:
                    writer.push(results, stop_event)
                    stats.add(results)

            writer.raise_if_failed()
            now = monotonic()
            if now - last_progress >= PROGRESS_EVERY_SEC:
                done, ok, errors, speed, eta = stats.snapshot()
                logging.info(
                    "Progress: %d/%d | ok=%d | err=%d | %.1f wallets/s | ETA %s",
                    done,
                    total,
                    ok,
                    errors,
                    speed,
                    format_duration(eta),
                )
                logging.debug("Node stats: %s", json.dumps(node_mgr.snapshot(), ensure_ascii=False))
                last_progress = now

    finally:
        stop_event.set()
        node_mgr.wake_all()
        for future in futures:
            future.cancel()
        executor.shutdown(wait=True, cancel_futures=True)
        try:
            writer.stop()
        finally:
            if install_signals:
                signal.signal(signal.SIGINT, previous_sigint)
                signal.signal(signal.SIGTERM, previous_sigterm)

    done, ok, errors, speed, _ = stats.snapshot()
    logging.info(
        "Finished: %d/%d | ok=%d | err=%d | average %.1f wallets/s",
        done,
        total,
        ok,
        errors,
        speed,
    )
    logging.info("Node stats: %s", json.dumps(node_mgr.snapshot(), ensure_ascii=False))

    if worker_failed:
        logging.error("A worker crashed. Unfinished addresses can be retried on the next run.")
        return 1
    if done < total:
        logging.warning("Stopped early. Resume by running the same command again.")
        return 130
    return 1 if errors else 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Ethereum wallet balance checker with multi-RPC batching and durable resume",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("-i", "--input", default="wallets.txt", help="Input wallet file")
    parser.add_argument("-o", "--output", default="balances.jsonl", help="Output JSONL file")
    parser.add_argument(
        "-n",
        "--nodes",
        default=os.getenv("RPC_URLS", ""),
        help="Comma/newline-separated RPC URLs; defaults to RPC_URLS env var",
    )
    parser.add_argument("--workers", type=int, default=DEFAULT_WORKERS)
    parser.add_argument("--batch", type=int, default=DEFAULT_BATCH_SIZE)
    parser.add_argument("--max-inflight", type=int, default=DEFAULT_MAX_INFLIGHT)
    parser.add_argument("--retries", type=int, default=DEFAULT_MAX_RETRIES)
    parser.add_argument("--node-concurrency", type=int, default=DEFAULT_NODE_CONCURRENCY)
    parser.add_argument("--connect-timeout", type=float, default=DEFAULT_CONNECT_TIMEOUT)
    parser.add_argument("--read-timeout", type=float, default=DEFAULT_READ_TIMEOUT)
    parser.add_argument("--done-index", default=None, help="Resume index; default is OUTPUT.done")
    parser.add_argument("--fsync", action="store_true", help="fsync output/index after each writer flush")
    parser.add_argument("--no-error-output", action="store_true", help="Do not write failed records to JSONL")
    parser.add_argument("--nonzero-only", action="store_true", help="Write only successful non-zero balances (omit errors)")
    parser.add_argument(
        "--block-tag",
        default="latest",
        choices=["latest", "safe", "finalized", "pending"],
        help="Block tag used by eth_getBalance",
    )
    parser.add_argument("--user-agent", default="eth-balance-checker/4.1")
    parser.add_argument(
        "--expected-chain-id",
        type=int,
        default=None,
        help=(
            "Require this EVM chain ID during RPC preflight. If omitted, the "
            "majority chain among responsive RPC nodes is selected automatically"
        ),
    )
    parser.add_argument(
        "--skip-node-preflight",
        action="store_true",
        help="Skip eth_chainId verification of RPC nodes (less safe)",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
    )
    return parser


def main() -> int:
    args = build_parser().parse_args()
    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s | %(levelname)s | %(threadName)s | %(message)s",
    )

    try:
        nodes = parse_nodes(args.nodes)
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc
    if not nodes:
        raise SystemExit("No RPC nodes provided. Use --nodes or RPC_URLS.")

    timeout = (args.connect_timeout, args.read_timeout)
    validate_args(args, len(nodes))

    input_path = Path(args.input)
    output_path = Path(args.output)
    done_path = Path(args.done_index) if args.done_index else Path(f"{output_path}.done")

    if not input_path.is_file():
        raise SystemExit(f"Input file not found: {input_path}")
    resolved_input = input_path.resolve()
    resolved_output = output_path.resolve()
    resolved_done = done_path.resolve()
    if resolved_output == resolved_done:
        raise SystemExit("Output file and done index must be different files")
    if resolved_input in {resolved_output, resolved_done}:
        raise SystemExit("Input, output, and done index must be different files")
    # Path.resolve detects symlinks, but not distinct hard links to one inode.
    paths = (input_path, output_path, done_path)
    for index, left in enumerate(paths):
        for right in paths[index + 1:]:
            if left.exists() and right.exists() and left.samefile(right):
                raise SystemExit("Input, output, and done index must be different files")

    addresses = load_addresses(input_path)
    if not addresses:
        raise SystemExit("No valid Ethereum addresses found")

    if not output_path.exists() and done_path.exists() and done_path.stat().st_size:
        raise SystemExit("Resume index exists but output is missing; restore output or use a fresh index")

    # Validate local inputs before spending time on network preflight.
    if not args.skip_node_preflight:
        nodes = preflight_nodes(
            nodes,
            timeout=timeout,
            user_agent=args.user_agent,
            expected_chain_id=args.expected_chain_id,
        )
    return run(
        nodes=nodes,
        addresses=addresses,
        workers=args.workers,
        batch_size=args.batch,
        max_inflight=args.max_inflight,
        max_retries=args.retries,
        node_concurrency=args.node_concurrency,
        out_path=output_path,
        done_path=done_path,
        timeout=timeout,
        fsync=args.fsync,
        write_errors=not args.no_error_output,
        nonzero_only=args.nonzero_only,
        user_agent=args.user_agent,
        block_tag=args.block_tag,
    )


if __name__ == "__main__":
    raise SystemExit(main())
