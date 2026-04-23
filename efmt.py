"""Multi-threaded Cato eventsFeed client.

Fetches events from Cato Networks' eventsFeed GraphQL API and writes them
to a local file as JSON-per-line. See --help for command-line options.

Architecture

The eventsFeed API returns events in batches driven by an opaque cursor
called a "marker": each response carries a new marker which the client
sends with its next request. This dependency is serial, so a single chain
of requests is capped by the per-call round-trip time.

The API supports filtering on event_sub_type, and markers are maintained
per filter. This client exploits that by running three parallel fetch
chains partitioned on event_sub_type:

    ifw     event_sub_type IN ("Internet Firewall")
    wfw     event_sub_type IN ("WAN Firewall")
    other   event_sub_type NOT IN ("Internet Firewall", "WAN Firewall")

The filters are disjoint and exhaustive, so every event is collected
exactly once across the chains. Each chain maintains its own marker file,
its own pool of keep-alive HTTPS connections, and its own worker threads.

Within a chain, the main thread reads only enough of each HTTP response
to extract the next marker, then hands the open response to a worker
thread and fires the next request. Workers drain the body, parse the
JSON, and append records to a shared output file.

Execution

The script runs until the -r runtime limit or a fatal error. A chain
that receives an empty batch sleeps EMPTY_BATCH_SLEEP_S seconds before
fetching again; chains do not exit on empty batches because the "other"
chain sees them frequently and an exit would lose throughput from the
remaining chains for the rest of the run.

Logs go to stderr. -v prints per-chain iteration metrics (iteration
count, fetched per batch, calls/minute, in-flight worker count); -vv
prints debug-level detail.

Caveats

  * TLS certificate verification is disabled on the API connection.
    Users can re-enable this if they want to.

  * Markers are persisted to disk as soon as each response is received,
    before the corresponding batch has been written to the output file.
    If the process terminates abnormally, records in flight are not
    written and cannot be re-fetched — the marker has advanced past them.
    They remain visible in the Cato Management Application but are not 
    re-readable through this API. This trade-off is essential for throughput.

This script is supplied as a demonstration of how to access the Cato API 
with Python. It is not an official Cato release and is provided with no 
guarantees of support. Error handling is restricted to the bare minimum 
required for the script to work with the API, and may not be sufficient for 
production environments.
"""

from __future__ import annotations

import argparse
import collections
import dataclasses
import http.client
import json
import logging
import os
import queue
import ssl
import sys
import threading
import time
from http.client import HTTPResponse, HTTPSConnection


API_HOST = "api.catonetworks.com"
API_PATH = "/api/v1/graphql2"
PREAMBLE_BYTES = 256
MAX_RETRIES = 10
NETWORK_BACKOFF_S = 2
RATE_LIMIT_BACKOFF_S = 5
REQUEST_TIMEOUT_S = 30


# ---------------------------------------------------------------------------
# Chain definitions
# ---------------------------------------------------------------------------
#
# Each chain's filter_str is a GraphQL fragment interpolated into the
# eventsFeed query's filters list. The set of filters must be disjoint and
# exhaustive — an event matching zero chains is silently dropped; an event
# matching two is emitted twice.

@dataclasses.dataclass(frozen=True)
class ChainSpec:
    name: str
    filter_str: str


CHAINS: tuple[ChainSpec, ...] = (
    ChainSpec(
        name="ifw",
        filter_str='{fieldName:event_sub_type,operator:in,values:["Internet Firewall"]}',
    ),
    ChainSpec(
        name="wfw",
        filter_str='{fieldName:event_sub_type,operator:in,values:["WAN Firewall"]}',
    ),
    ChainSpec(
        name="other",
        filter_str='{fieldName:event_sub_type,operator:not_in,values:["Internet Firewall","WAN Firewall"]}',
    ),
)


@dataclasses.dataclass
class Config:
    api_key: str
    account_id: str
    marker: str | None
    marker_prefix: str  # per-chain files are {prefix}_{chain}.txt
    output_file: str
    runtime_limit_s: int
    worker_limit: int  # per chain


# When a chain fetches zero records, wait this long before fetching again.
# Chains run continuously; -r runtime limit or _fatal are the only stop
# conditions.
EMPTY_BATCH_SLEEP_S = 3


_output_lock = threading.Lock()
_fatal = threading.Event()
_ssl_ctx = ssl._create_unverified_context()
_out = None  # shared output file handle; set in run()


# ---------------------------------------------------------------------------
# Connection pool
# ---------------------------------------------------------------------------

class ConnectionPool:
    def __init__(self, size: int, host: str, ssl_ctx, timeout: float):
        self._size = size
        self._host = host
        self._ctx = ssl_ctx
        self._timeout = timeout
        self._free: queue.Queue = queue.Queue()
        for _ in range(size):
            self._free.put(None)

    def checkout(self) -> HTTPSConnection:
        conn = self._free.get()
        if conn is None:
            conn = http.client.HTTPSConnection(
                self._host, context=self._ctx, timeout=self._timeout,
            )
        return conn

    def checkin(self, conn: HTTPSConnection) -> None:
        self._free.put(conn)

    def discard(self, conn: HTTPSConnection) -> None:
        try:
            conn.close()
        except Exception:
            pass
        self._free.put(None)

    def in_use(self) -> int:
        # qsize() is approximate per stdlib docs but accurate enough for a wc log
        return self._size - self._free.qsize()

    def close_all(self) -> None:
        while True:
            try:
                conn = self._free.get_nowait()
            except queue.Empty:
                return
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass


# ---------------------------------------------------------------------------
# HTTP
# ---------------------------------------------------------------------------

def build_query(account_id: str, marker: str, filter_str: str) -> bytes:
    q = (
        '{eventsFeed(accountIDs:[' + account_id + '] marker:"' + marker + '"'
        ' filters:[' + filter_str + '])'
        '{marker fetchedCount accounts{id records{time fieldsMap}}}}'
    )
    return json.dumps({"query": q}).encode("ascii")


def post_query(conn: HTTPSConnection, body: bytes, api_key: str) -> HTTPResponse:
    conn.request(
        "POST", API_PATH, body=body,
        headers={"x-api-key": api_key, "Content-Type": "application/json"},
    )
    return conn.getresponse()


_CONN_DEAD = (
    ConnectionError,
    http.client.RemoteDisconnected,
    http.client.BadStatusLine,
    http.client.ResponseNotReady,
    TimeoutError,
    OSError,
)


def fetch_preamble(
    cfg: Config, marker: str, filter_str: str,
    pool: ConnectionPool, log: logging.Logger,
) -> tuple[HTTPSConnection, HTTPResponse, bytes]:
    body = build_query(cfg.account_id, marker, filter_str)
    for attempt in range(MAX_RETRIES + 1):
        conn = pool.checkout()
        try:
            response = post_query(conn, body, cfg.api_key)
            preamble = response.read(PREAMBLE_BYTES)
        except _CONN_DEAD as e:
            log.warning("http error (attempt %d): %s", attempt, e)
            pool.discard(conn)
            time.sleep(NETWORK_BACKOFF_S)
            continue

        if b"rate limit" in preamble:
            log.warning("rate limited; sleeping %ds", RATE_LIMIT_BACKOFF_S)
            try:
                response.read()
            except Exception:
                pool.discard(conn)
            else:
                pool.checkin(conn)
            time.sleep(RATE_LIMIT_BACKOFF_S)
            continue

        if preamble.startswith(b'{"errors":'):
            try:
                full = preamble + response.read()
            finally:
                pool.discard(conn)
            raise RuntimeError(f"api error: {full!r}")

        return conn, response, preamble

    raise RuntimeError("retry count exceeded")


# ---------------------------------------------------------------------------
# Preamble parsing — extract marker and fetchedCount without full JSON decode
# ---------------------------------------------------------------------------

_MARKER_KEY = b'"marker":"'
_COUNT_KEY = b'"fetchedCount":'


def parse_preamble(preamble: bytes) -> tuple[str, int]:
    m_start = preamble.find(_MARKER_KEY)
    if m_start < 0:
        raise ValueError(f"marker not in preamble: {preamble!r}")
    m_start += len(_MARKER_KEY)
    m_end = preamble.find(b'"', m_start)
    marker = preamble[m_start:m_end].decode("ascii")

    c_start = preamble.find(_COUNT_KEY)
    if c_start < 0:
        raise ValueError(f"fetchedCount not in preamble: {preamble!r}")
    c_start += len(_COUNT_KEY)
    c_end = preamble.find(b',', c_start)
    fetched = int(preamble[c_start:c_end])
    return marker, fetched


# ---------------------------------------------------------------------------
# Worker
# ---------------------------------------------------------------------------

def emit(record: dict) -> None:
    """Output sink. Must be called with `_output_lock` held."""
    try:
        line = json.dumps(record, ensure_ascii=False)
    except Exception:
        line = json.dumps(record)
    _out.write(line)
    _out.write("\n")


def process_batch(
    worker_id: int,
    preamble: bytes,
    response: HTTPResponse,
    conn: HTTPSConnection,
    pool: ConnectionPool,
    log: logging.Logger,
) -> None:
    conn_reusable = False
    try:
        try:
            rest = response.read()
            conn_reusable = True
        except Exception as e:
            log.error("worker %d: body read failed: %s", worker_id, e)
            _fatal.set()
            return
        finally:
            response.close()

        try:
            payload = json.loads((preamble + rest).decode("utf-8", "replace"))
            records = payload["data"]["eventsFeed"]["accounts"][0]["records"]
        except Exception as e:
            log.error("worker %d: parse failed: %s", worker_id, e)
            _fatal.set()
            return

        try:
            with _output_lock:
                for event in records:
                    ts = event["time"]
                    fields = event["fieldsMap"]
                    ordered = {"event_timestamp": ts}
                    for k, v in fields.items():
                        if k != "event_timestamp":
                            ordered[k] = v
                    emit(ordered)
        except Exception as e:
            log.error("worker %d: emit failed: %s", worker_id, e)
            _fatal.set()
            return
    finally:
        if conn_reusable:
            pool.checkin(conn)
        else:
            pool.discard(conn)


# ---------------------------------------------------------------------------
# Marker persistence
# ---------------------------------------------------------------------------

def load_marker(path: str) -> str:
    if not os.path.isfile(path):
        return ""
    with open(path) as f:
        return f.readline().strip()


def save_marker(path: str, marker: str) -> None:
    with open(path, "w") as f:
        f.write(marker)


# ---------------------------------------------------------------------------
# Fetch loop — one instance per chain, each in its own thread
# ---------------------------------------------------------------------------

class FetchLoop:
    def __init__(self, cfg: Config, spec: ChainSpec):
        self.cfg = cfg
        self.spec = spec
        self.marker_file = f"{cfg.marker_prefix}_{spec.name}.txt"
        self.log = logging.getLogger(f"efmt.{spec.name}")
        self.pool = ConnectionPool(cfg.worker_limit, API_HOST, _ssl_ctx, REQUEST_TIMEOUT_S)
        self.iterations = 0
        self.api_calls = 0
        self.total_events = 0
        self.elapsed = 0.0

    def run(self) -> None:
        marker = self.cfg.marker if self.cfg.marker is not None else load_marker(self.marker_file)
        self.log.info(
            "starting; marker=%r marker_file=%s worker_limit=%d",
            marker, self.marker_file, self.cfg.worker_limit,
        )

        start = time.monotonic()
        worker_id = 0
        recent_call_times: collections.deque[float] = collections.deque(maxlen=10)

        while True:
            if _fatal.is_set():
                self.log.error("fatal set elsewhere, stopping")
                break

            self.iterations += 1
            try:
                conn, response, preamble = fetch_preamble(
                    self.cfg, marker, self.spec.filter_str, self.pool, self.log,
                )
            except RuntimeError as e:
                self.log.error("fetch failed: %s", e)
                _fatal.set()
                break
            self.api_calls += 1
            recent_call_times.append(time.monotonic())

            try:
                marker, fetched = parse_preamble(preamble)
            except ValueError as e:
                self.log.error("%s", e)
                self.pool.discard(conn)
                response.close()
                _fatal.set()
                break

            threading.Thread(
                target=process_batch,
                args=(worker_id, preamble, response, conn, self.pool, self.log),
                name=f"{self.spec.name}-worker-{worker_id}",
            ).start()
            worker_id += 1

            save_marker(self.marker_file, marker)
            self.total_events += fetched

            elapsed = time.monotonic() - start
            self.elapsed = elapsed
            rate = self.total_events / elapsed if elapsed > 0 else 0
            cpm_total = self.api_calls / elapsed * 60 if elapsed > 0 else 0
            if len(recent_call_times) >= 2:
                window = recent_call_times[-1] - recent_call_times[0]
                cpm_last10 = (len(recent_call_times) - 1) / window * 60 if window > 0 else 0
            else:
                cpm_last10 = 0
            self.log.info(
                "iter=%d fetched=%d total=%d api_calls=%d elapsed=%.1fs "
                "rate=%.0f/s cpm=%.0f cpm10=%.0f wc=%d",
                self.iterations, fetched, self.total_events, self.api_calls, elapsed,
                rate, cpm_total, cpm_last10, self.pool.in_use(),
            )

            if elapsed > self.cfg.runtime_limit_s:
                self.log.info("runtime limit exceeded")
                break

            if fetched == 0:
                self.log.info("empty batch; sleeping %ds", EMPTY_BATCH_SLEEP_S)
                # _fatal.wait returns True immediately if another chain set
                # fatal during the sleep, so we exit the sleep early.
                if _fatal.wait(EMPTY_BATCH_SLEEP_S):
                    break

        # wait for this chain's workers to finish
        prefix = f"{self.spec.name}-worker-"
        for t in threading.enumerate():
            if t.name.startswith(prefix):
                t.join()
        self.pool.close_all()
        self.log.info(
            "done: %d events, %d api calls, %d iterations, %.1fs total",
            self.total_events, self.api_calls, self.iterations, time.monotonic() - start,
        )


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------

def run(cfg: Config) -> int:
    global _out
    _out = open(cfg.output_file, "a", encoding="utf-8")
    start = time.monotonic()

    loops = [FetchLoop(cfg, spec) for spec in CHAINS]
    threads = [
        threading.Thread(target=loop.run, name=f"{loop.spec.name}-fetch")
        for loop in loops
    ]

    logging.getLogger("efmt").info(
        "spawning %d fetch chains, worker_limit=%d per chain, output=%s",
        len(loops), cfg.worker_limit, cfg.output_file,
    )
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    _out.close()

    total_events = sum(l.total_events for l in loops)
    total_calls = sum(l.api_calls for l in loops)
    total_iters = sum(l.iterations for l in loops)
    elapsed = time.monotonic() - start
    combined_cpm = total_calls / elapsed * 60 if elapsed > 0 else 0
    logging.getLogger("efmt").info(
        "all chains done: %d events, %d api calls, %d iters, %.1fs, combined_cpm=%.0f",
        total_events, total_calls, total_iters, elapsed, combined_cpm,
    )
    for l in loops:
        logging.getLogger("efmt").info(
            "  %s: events=%d calls=%d iters=%d",
            l.spec.name, l.total_events, l.api_calls, l.iterations,
        )

    return 1 if _fatal.is_set() else 0


def parse_args() -> Config:
    p = argparse.ArgumentParser(description="Multi-threaded Cato eventsFeed client.")
    p.add_argument("-K", dest="api_key", required=True, help="API key")
    p.add_argument("-I", dest="account_id", required=True, help="Account ID")
    p.add_argument("-m", dest="marker", default=None,
                   help='Initial marker (use "" for start of queue; applied to all three chains). '
                        'Default: each chain loads its own marker file.')
    p.add_argument("-c", dest="marker_prefix", default="./config",
                   help='Marker file prefix. Each chain uses {prefix}_{chain}.txt '
                        '(chains: ifw, wfw, other).')
    p.add_argument("-o", dest="output_file", default="./events.jsonl",
                   help="Output file for events (JSON-per-line, appended; shared across chains)")
    p.add_argument("-r", dest="runtime_limit_s", type=int, default=sys.maxsize,
                   help="Stop after N seconds (only stop condition besides fatal errors)")
    p.add_argument("-T", dest="worker_limit", type=int, default=20,
                   help="Max concurrent workers per chain (total threads up to 3×T)")
    p.add_argument("-v", dest="verbose", action="count", default=0,
                   help="-v info, -vv debug")
    args = p.parse_args()

    level = [logging.WARNING, logging.INFO, logging.DEBUG][min(args.verbose, 2)]
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s %(name)s %(threadName)s %(message)s",
        stream=sys.stderr,
    )

    return Config(
        api_key=args.api_key,
        account_id=args.account_id,
        marker=args.marker,
        marker_prefix=args.marker_prefix,
        output_file=args.output_file,
        runtime_limit_s=args.runtime_limit_s,
        worker_limit=args.worker_limit,
    )


if __name__ == "__main__":
    sys.exit(run(parse_args()))
