#!/usr/bin/env python3
"""Local retry relay for Codex /responses.

Listens on http://127.0.0.1:<port> and forwards to
https://chatgpt.com/backend-api/codex, retrying when the upstream answers
with a server-overload ("Selected model is at capacity") response instead of
handing that failure straight to Codex.

Successful response bytes, request bodies and auth headers are forwarded
unchanged. A bounded decoded copy of SSE is inspected before commit; only
explicit refusals may be retried, never committed output. Diagnostic logs
contain response metadata and event types, not response text or credentials.
"""

import argparse
import gzip
import contextlib
from collections import deque
import email.utils
import errno
import hashlib
import hmac
import http.client
import io
import ssl
import json
import math
import os
import random
import re
import select
import socket
import socketserver
import sys
import threading
import time
import zlib
from urllib.parse import urlsplit, parse_qs
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HOP_BY_HOP = {
    "connection",
    "proxy-connection",
    "keep-alive",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "host",
    "content-length",
    "accept-encoding",
}

OVERLOAD_CODES = {
    "server_overloaded",      # response.failed / response.error
    "server_is_overloaded",
    "policy_capacity_unavailable",   # bare {"type":"error"} event (observed on real traffic)
    "service_unavailable_error",
    "flex_unavailable",
    "queue_full",
}


# Classifier and framing adapted from lighthouser-agent and ballardmandy69;
# non-streaming handling and output coverage inspired by yyx0506 (MIT).
def is_denied(err):
    if not isinstance(err, dict):
        return False
    text = " ".join(str(err.get(k) or "").lower() for k in ("code", "type", "message"))
    return any(word in text for word in ("quota", "billing", "insufficient", "authentication", "unauthorized", "invalid_api_key", "rate_limit", "rate limit", "usage_limit", "usage limit", "too_many_requests", "access_denied", "permission_denied", "forbidden", "account_deactivated", "account_suspended", "limit_reached", "usage cap", "policy_violation", "safety_violation"))


def is_overload(err):
    if not isinstance(err, dict) or is_denied(err):
        return False
    code, etype, msg = (str(err.get(k) or "").lower() for k in ("code", "type", "message"))
    return code in OVERLOAD_CODES or etype in OVERLOAD_CODES or "at capacity" in msg or "overloaded" in msg


class SSEFrames:
    """Frame SSE across chunks; skip oversized diagnostic events at real delimiters."""
    def __init__(self, max_bytes=None):
        self.max_bytes = max_bytes
        self.event_bytes = 0
        self.line_length = 0
        self.skipping = False
        self.skipped = 0
        self.line = bytearray()
        self.data = []
        self.after_cr = False
        self.first_line = True

    def feed(self, chunk):
        for char in chunk:
            if self.after_cr:
                self.after_cr = False
                if char == 10:
                    continue
            if char in (10, 13):
                line = bytes(self.line)
                self.line.clear()
                self.after_cr = char == 13
                empty = self.line_length == 0
                self.line_length = 0
                if self.first_line:
                    self.first_line = False
                    if line.startswith(b"\xef\xbb\xbf"):
                        line = line[3:]
                        empty = not line and not self.skipping
                if empty:
                    self.event_bytes = 0
                    self.skipping = False
                    if self.data:
                        payload = b"\n".join(self.data)
                        self.data.clear()
                        yield payload
                elif not self.skipping and line.startswith(b"data:"):
                    value = line[5:]
                    self.data.append(value[1:] if value.startswith(b" ") else value)
            else:
                self.line_length += 1
                self.event_bytes += 1
                if self.max_bytes is not None and self.event_bytes > self.max_bytes:
                    if not self.skipping:
                        self.skipped += 1
                    self.skipping = True
                    self.line.clear()
                    self.data.clear()
                if not self.skipping:
                    self.line.append(char)


class ResponseHeaders(dict):
    # Internal scheduling metadata, never emitted as an HTTP header.
    event_retry_after = 0.0


def retry_after(headers):
    normalized = {str(k).lower(): v for k, v in headers.items()}
    delays = [getattr(headers, 'event_retry_after', 0.0)]
    for key, divisor in (('retry-after', 1), ('retry-after-ms', 1000)):
        value = normalized.get(key, '')
        try:
            delay = float(value) / divisor
        except (ValueError, TypeError, OverflowError):
            try:
                delay = (email.utils.parsedate_to_datetime(value).timestamp() - time.time()
                         if divisor == 1 and isinstance(value, str) else 0.0)
            except (ValueError, TypeError, OverflowError):
                delay = 0.0
        if math.isfinite(delay):
            delays.append(max(0.0, min(delay, 86400.0)))
    return max(delays)


def event_details(payload):
    try:
        evt = json.loads(payload)
        if not isinstance(evt, dict):
            return None, {}
        response = evt.get('response')
        response = response if isinstance(response, dict) else {}
        error = response.get('error') or evt.get('error')
        return evt.get('type'), error if isinstance(error, dict) else evt
    except (ValueError, TypeError, RecursionError):
        return None, {}


def event_retry_delay(payload):
    _, error = event_details(payload)
    headers = error.get('headers')
    return retry_after(headers) if isinstance(headers, dict) else 0.0


class InterruptibleReader(io.RawIOBase):
    """Poll socket reads below BufferedReader, where timeouts remain resumable."""
    def __init__(self, sock, watch, idle_timeout):
        self.sock, self.watch, self.idle_timeout = sock, watch, idle_timeout
        self.reference = sock.makefile('rb', buffering=0)

    def readable(self):
        return True

    def readinto(self, buffer):
        deadline = time.monotonic() + (self.watch.stream_idle_timeout or self.idle_timeout)
        while True:
            if self.watch.reason:
                raise OSError(self.watch.reason)
            if time.monotonic() >= deadline:
                raise TimeoutError('upstream idle timeout')
            try:
                return self.sock.recv_into(buffer)
            except socket.timeout:
                continue

    def close(self):
        self.reference.close()
        super().close()


class WatchedSocket:
    def __init__(self, sock, watch, timeout):
        self.sock, self.watch, self.timeout = sock, watch, timeout
        sock.settimeout(min(0.2, timeout))

    def makefile(self, mode, buffering=None):
        return io.BufferedReader(InterruptibleReader(self.sock, self.watch, self.timeout))

    def __getattr__(self, name):
        return getattr(self.sock, name)


class ConnectionWatch:
    """Cancel blocked I/O without replaying an ambiguously accepted POST."""
    def __init__(self, conn, cancelled, deadline):
        self.conn, self.cancelled, self.deadline = conn, cancelled, deadline
        self.sock = None
        self.committed = False
        self.stream_idle_timeout = None
        self.reason = None
        self.lock = threading.Lock()
        self.done = threading.Event()
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()

    def run(self):
        while not self.done.wait(0.05):
            with self.lock:
                if self.cancelled():
                    self.reason = "client closed"
                elif not self.committed and time.monotonic() >= self.deadline:
                    self.reason = "deadline"
                if not self.reason:
                    continue
                sock = self.sock or self.conn.sock
                if sock:
                    with contextlib.suppress(OSError):
                        sock.shutdown(socket.SHUT_RDWR)
                    return

    def commit(self):
        with self.lock:
            if self.reason:
                raise OSError(self.reason)
            self.committed = True

    def close(self):
        self.done.set()
        self.thread.join(timeout=0.2)


LOG_LOCK = threading.Lock()
LOG_SIZE = [0]
LOG_MAX = 8 * 1024 * 1024


def log(msg):
    line = f"{time.strftime('%Y-%m-%d %H:%M:%S')} {msg}"
    with LOG_LOCK:
        print(line, flush=True)
        if ARGS is not None and ARGS.log:
            try:
                if LOG_SIZE[0] > LOG_MAX:
                    os.replace(ARGS.log, ARGS.log + ".1")
                    LOG_SIZE[0] = 0
                with open(ARGS.log, "a", encoding="utf-8") as f:
                    f.write(line + "\n")
                LOG_SIZE[0] += len(line) + 1
            except OSError:
                pass


ARGS = None


AUTO_PROXY_PORTS = (7890, 7897)
AUTO_PROBE_TIMEOUT = 15.0
AUTO_RECOVERY_WAIT = 30.0
AUTO_RECHECK = 3.0
AUTO_FAST_ROUTE_GRACE = 2.0
AUTO_LOCAL_RETRY_AFTER = '5'


class ProxyUnavailable(OSError):
    pass


class ProxyCancelled(OSError):
    pass


def make_proxy_connection(host, port, route, timeout):
    conn = http.client.HTTPSConnection(route[0], route[1], timeout=timeout)
    conn.set_tunnel(host, port)
    return conn


def probe_proxy(host, port, route, timeout):
    """Measure a verified TLS handshake, not an authenticated HTTP request."""
    conn = make_proxy_connection(host, port, route, timeout)
    started = time.monotonic()
    try:
        conn.connect()
        return time.monotonic() - started
    finally:
        conn.close()


def proxy_connect_failure(exc):
    """Only transport failures before sending an upstream request permit failover."""
    if isinstance(exc, ssl.SSLCertVerificationError):
        return False
    return (isinstance(exc, (ConnectionError, TimeoutError, ssl.SSLEOFError,
                             ssl.SSLZeroReturnError)) or
            isinstance(exc, OSError) and getattr(exc, 'errno', None) in
            (errno.ENETUNREACH, errno.EHOSTUNREACH, errno.ENETDOWN,
             errno.ETIMEDOUT, errno.ECONNREFUSED, errno.ECONNRESET))


class AutoProxyPool:
    """Single-flight TLS probes; no upstream API requests or credentials."""
    def __init__(self, host, port, probe=probe_proxy, ttl=45.0):
        self.host, self.port, self.probe = host, port, probe
        self.routes = tuple(('127.0.0.1', p) for p in AUTO_PROXY_PORTS)
        self.ttl = ttl
        self.lock = threading.Lock()
        self.changed = threading.Condition(self.lock)
        self.checked_at = None
        self.samples = {}
        self.failed_until = {}
        self.pending = {}
        self.selected = None
        self.failures = {}
        self.probe_started = None

    def _probe(self, route, timeout, token):
        latency, failure = None, 'invalid_latency'
        try:
            value = self.probe(self.host, self.port, route, timeout)
            if math.isfinite(value) and value >= 0:
                latency, failure = value, None
        except (OSError, http.client.HTTPException, ValueError, TypeError) as exc:
            failure = type(exc).__name__
        finally:
            with self.changed:
                current, valid = self.pending.get(route, (None, False))
                if current is token:
                    self.pending.pop(route, None)
                    if valid:
                        if latency is None:
                            self.samples.pop(route, None)
                            self.failures[route] = failure
                        else:
                            self.samples[route] = latency
                            self.failures.pop(route, None)
                if not self.pending:
                    self.checked_at = time.monotonic()
                    summary = ' '.join(f'{r[1]}={self.samples[r]:.3f}s' if r in self.samples
                                       else f'{r[1]}=unavailable({self.failures.get(r, "cooldown")})'
                                       for r in self.routes)
                    log(f'diagnostic: auto proxy health (verified TLS) {summary}')
                self.changed.notify_all()

    def _start_refresh(self, now):
        if self.pending:
            return
        self.samples.clear()
        self.probe_started = now
        self.checked_at = now
        for route in self.routes:
            if self.failed_until.get(route, 0) > now:
                continue
            token = object()
            self.pending[route] = (token, True)
            threading.Thread(target=self._probe, args=(route, AUTO_PROBE_TIMEOUT, token), daemon=True).start()

    def _usable(self, excluded):
        now = time.monotonic()
        return {r: t for r, t in self.samples.items()
                if r not in excluded and self.failed_until.get(r, 0) <= now}

    def choose(self, deadline, excluded=(), cancelled=lambda: False):
        """One shared health check, cancellable; callers may wait for recovery."""
        with self.changed:
            while True:
                if cancelled():
                    raise ProxyCancelled('client closed during proxy selection')
                now = time.monotonic()
                if now >= deadline:
                    raise ProxyUnavailable('proxy selection deadline reached')
                choices = self._usable(excluded)
                age = float('inf') if self.checked_at is None else now - self.checked_at
                if not self.pending and (age >= self.ttl or (not choices and age >= AUTO_RECHECK)):
                    self._start_refresh(now)
                    choices = self._usable(excluded)
                if choices and (not self.pending or
                                (self.probe_started is not None and now - self.probe_started >= AUTO_FAST_ROUTE_GRACE)):
                    best = min(choices, key=choices.get)
                    if self.selected in choices and choices[self.selected] <= choices[best] + max(0.2, choices[best] * 0.2):
                        best = self.selected
                    if best != self.selected:
                        previous = self.selected[1] if self.selected else 'none'
                        self.selected = best
                        log(f'diagnostic: auto proxy selected port={best[1]} previous={previous}')
                    return best
                if not self.pending:
                    raise ProxyUnavailable('no healthy configured local proxy (7890, 7897)')
                self.changed.wait(min(0.1, max(0.0, deadline - time.monotonic())))

    def mark_failed(self, route):
        with self.changed:
            self.samples.pop(route, None)
            self.failures[route] = 'connect_failure'
            self.failed_until[route] = time.monotonic() + AUTO_RECHECK
            if route in self.pending:
                token, _ = self.pending[route]
                self.pending[route] = (token, False)
            if not self.samples:
                self.checked_at = None
            log(f'diagnostic: auto proxy network failure port={route[1]}; cooldown={AUTO_RECHECK:g}s')
            self.changed.notify_all()


def wait_for_proxy(pool, deadline, cancelled, cport='?'):
    """Bounded, pre-send recovery wait. No model calls are made here."""
    reported = False
    while True:
        if cancelled():
            raise ProxyCancelled('client closed during proxy recovery')
        if time.monotonic() >= deadline:
            raise ProxyUnavailable('proxy recovery deadline reached')
        try:
            route = pool.choose(deadline, cancelled=cancelled)
            if reported:
                log(f'[{cport}] diagnostic: auto proxy recovered port={route[1]}')
            return route
        except ProxyUnavailable:
            if not reported:
                log(f'[{cport}] diagnostic: waiting for local proxy recovery')
                reported = True
            end = min(deadline, time.monotonic() + 0.5)
            while time.monotonic() < end:
                if cancelled():
                    raise ProxyCancelled('client closed during proxy recovery')
                time.sleep(min(0.1, max(0.0, end - time.monotonic())))



class FixedProxyHealth:
    """Single-port proxy health guard with shared probes and a short failure cooldown."""
    def __init__(self, proxy_host, proxy_port, upstream_host, upstream_port, ttl=5.0, timeout=10.0, cooldown=5.0):
        self.proxy_host, self.proxy_port = proxy_host, proxy_port
        self.upstream_host, self.upstream_port = upstream_host, upstream_port
        self.route = (proxy_host, proxy_port)
        self.ttl, self.timeout, self.cooldown = ttl, timeout, cooldown
        self.changed = threading.Condition()
        self.checked_at = 0.0
        self.healthy = False
        self.checking = False
        self.failed_until = 0.0
        self.failure = None

    def ensure(self, deadline, cancelled=lambda: False):
        while True:
            with self.changed:
                if cancelled():
                    raise ProxyCancelled("client closed during fixed-proxy health check")
                now = time.monotonic()
                if now >= deadline:
                    raise ProxyUnavailable("fixed proxy health-check deadline reached")
                if now < self.failed_until:
                    raise ProxyUnavailable("fixed proxy 127.0.0.1:%d unavailable (%s)" %
                                            (self.proxy_port, self.failure or "cooldown"))
                if self.healthy and now - self.checked_at < self.ttl:
                    return
                if self.checking:
                    self.changed.wait(min(0.1, max(0.0, deadline - now)))
                    continue
                self.checking = True
                break
        failure = None
        try:
            probe_proxy(self.upstream_host, self.upstream_port, self.route,
                        min(self.timeout, max(0.1, deadline - time.monotonic())))
        except Exception as exc:  # noqa: BLE001
            failure = type(exc).__name__
        with self.changed:
            self.checking = False
            self.checked_at = time.monotonic()
            self.healthy = failure is None
            self.failure = failure
            self.failed_until = self.checked_at + self.cooldown if failure else 0.0
            self.changed.notify_all()
        if failure:
            log("diagnostic: fixed proxy health failed port=%d error=%s cooldown=%gs" %
                (self.proxy_port, failure, self.cooldown))
            raise ProxyUnavailable("fixed proxy 127.0.0.1:%d unavailable (%s)" %
                                    (self.proxy_port, failure))
        log("diagnostic: fixed proxy health ok port=%d" % self.proxy_port)

    def mark_failed(self, reason):
        with self.changed:
            self.healthy = False
            self.failure = str(reason)[:80]
            self.checked_at = time.monotonic()
            self.failed_until = self.checked_at + self.cooldown
            self.changed.notify_all()
        log("diagnostic: fixed proxy network failure port=%d cooldown=%gs" %
            (self.proxy_port, self.cooldown))




class RequestTelemetry:
    """Observe duplicate request fingerprints and per-model concurrency without blocking traffic."""
    def __init__(self, duplicate_window=30.0, max_fingerprints=4096):
        self.duplicate_window = duplicate_window
        self.max_fingerprints = max_fingerprints
        self.lock = threading.Lock()
        self.recent = {}
        self.inflight = {}
        self.inflight_fingerprints = {}
        self.operations = 0

    def begin(self, model, body):
        now = time.monotonic()
        model_key = model if isinstance(model, str) and model else "__unknown__"
        fingerprint = hashlib.sha256(body).hexdigest()[:16]
        with self.lock:
            bucket = self.recent.setdefault(fingerprint, deque())
            while bucket and now - bucket[0] > self.duplicate_window:
                bucket.popleft()
            duplicate_count = len(bucket)
            duplicate_inflight = self.inflight_fingerprints.get(fingerprint, 0)
            bucket.append(now)
            self.inflight_fingerprints[fingerprint] = duplicate_inflight + 1
            self.operations += 1
            if self.operations % 128 == 0 or len(self.recent) > self.max_fingerprints:
                cutoff = now - self.duplicate_window
                for key in list(self.recent):
                    entries = self.recent[key]
                    while entries and entries[0] < cutoff:
                        entries.popleft()
                    if not entries:
                        self.recent.pop(key, None)
                while len(self.recent) > self.max_fingerprints:
                    self.recent.pop(next(iter(self.recent)))
            active = self.inflight.get(model_key, 0) + 1
            self.inflight[model_key] = active
        return {
            "model": model_key,
            "fingerprint": fingerprint,
            "duplicate_count": duplicate_count,
            "duplicate_inflight": duplicate_inflight,
            "model_inflight": active,
            "started": now,
        }

    def finish(self, token):
        if not token:
            return 0
        model_key = token["model"]
        with self.lock:
            active = max(0, self.inflight.get(model_key, 1) - 1)
            if active:
                self.inflight[model_key] = active
            else:
                self.inflight.pop(model_key, None)
            fingerprint = token["fingerprint"]
            fp_active = max(0, self.inflight_fingerprints.get(fingerprint, 1) - 1)
            if fp_active:
                self.inflight_fingerprints[fingerprint] = fp_active
            else:
                self.inflight_fingerprints.pop(fingerprint, None)
            return active

    def snapshot(self, model):
        key = model if isinstance(model, str) and model else "__unknown__"
        with self.lock:
            return self.inflight.get(key, 0)


class OverloadCircuitBreaker:
    """Per-model circuit breaker for explicit pre-output capacity refusals."""
    def __init__(self, default_cooldown=30.0):
        self.default_cooldown = default_cooldown
        self.lock = threading.Lock()
        self.states = {}
        self.recent = deque()

    @staticmethod
    def _key(model):
        return model if isinstance(model, str) and model else "__unknown__"

    def admit(self, model):
        key = self._key(model)
        if key == "__unknown__":
            return "closed", 0.0
        now = time.monotonic()
        with self.lock:
            state = self.states.get(key)
            if state is None:
                return "closed", 0.0
            remaining = state["until"] - now
            if remaining > 0:
                return "open", remaining
            if state["probe_in_flight"]:
                return "open", 1.0
            state["probe_in_flight"] = True
            return "half_open", 0.0

    def record_overload(self, model, retry_after_seconds):
        key = self._key(model)
        if key == "__unknown__":
            return False
        now = time.monotonic()
        delay = retry_after_seconds if retry_after_seconds > 0 else self.default_cooldown
        delay = min(max(delay, 1.0), 86400.0)
        with self.lock:
            self.states[key] = {
                "until": now + delay,
                "retry_after": retry_after_seconds,
                "probe_in_flight": False,
                "failures": self.states.get(key, {}).get("failures", 0) + 1,
            }
            self.recent.append((now, key))
            while self.recent and now - self.recent[0][0] > 60.0:
                self.recent.popleft()
            distinct = {model_name for _, model_name in self.recent}
            return len(distinct) >= 2

    def record_success(self, model):
        key = self._key(model)
        if key == "__unknown__":
            return
        with self.lock:
            self.states.pop(key, None)

    def release_probe(self, model):
        key = self._key(model)
        if key == "__unknown__":
            return
        with self.lock:
            state = self.states.get(key)
            if state is not None:
                state["probe_in_flight"] = False

    def retry_after_for(self, model):
        key = self._key(model)
        if key == "__unknown__":
            return 0.0
        with self.lock:
            state = self.states.get(key)
            return state.get("retry_after", 0.0) if state else 0.0

    def remaining_for(self, model):
        key = self._key(model)
        if key == "__unknown__":
            return 0.0
        with self.lock:
            state = self.states.get(key)
            return max(0.0, state["until"] - time.monotonic()) if state else 0.0


def request_model(handler, body):
    """Inspect only the model field, including supported compressed request bodies."""
    limit = 64 << 20
    if len(body) > limit:
        return "__unknown__"
    encoding = (handler.headers.get("Content-Encoding") or "identity").lower().strip()
    try:
        if encoding in ("", "identity"):
            raw = body
        elif encoding == "gzip":
            decoder = zlib.decompressobj(16 + zlib.MAX_WBITS)
            raw = decoder.decompress(body, limit + 1)
            if len(raw) > limit or decoder.unconsumed_tail or not decoder.eof:
                return "__unknown__"
            raw += decoder.flush(limit + 1 - len(raw))
        elif encoding == "deflate":
            decoder = zlib.decompressobj()
            raw = decoder.decompress(body, limit + 1)
            if len(raw) > limit or decoder.unconsumed_tail or not decoder.eof:
                return "__unknown__"
            raw += decoder.flush(limit + 1 - len(raw))
        elif encoding == "zstd":
            import zstandard
            raw = zstandard.ZstdDecompressor().decompress(body, max_output_size=limit)
        else:
            return "__unknown__"
        if len(raw) > limit:
            return "__unknown__"
        doc = json.loads(raw)
        model = doc.get("model") if isinstance(doc, dict) else None
        if not isinstance(model, str) or not model:
            return "__unknown__"
        return re.sub(r"[^A-Za-z0-9_.-]", "_", model)[:128] or "__unknown__"
    except Exception:  # noqa: BLE001
        return "__unknown__"

def upstream_connection(timeout, proxy_route=None):
    host = ARGS.upstream_host
    port = ARGS.upstream_port
    if getattr(ARGS, 'proxy_pool', None) is not None or ARGS.proxy == 'auto':
        if proxy_route is None:
            raise ProxyUnavailable('auto proxy route was not selected')
        return make_proxy_connection(host, port, proxy_route, timeout)
    if ARGS.proxy:
        return make_proxy_connection(host, port, ARGS.proxy, timeout)
    if ARGS.upstream_scheme == 'http':
        return http.client.HTTPConnection(host, port, timeout=timeout)
    return http.client.HTTPSConnection(host, port, timeout=timeout)


def read_request_body(handler):
    te = (handler.headers.get("Transfer-Encoding") or "").lower()
    if "chunked" in te:
        chunks = []
        while True:
            line = handler.rfile.readline(65536)
            if not line:
                break
            size = int(line.split(b";")[0].strip() or b"0", 16)
            if size == 0:
                handler.rfile.readline(65536)
                break
            chunks.append(handler.rfile.read(size))
            handler.rfile.readline(65536)
        return b"".join(chunks)
    length = int(handler.headers.get("Content-Length") or 0)
    return handler.rfile.read(length) if length else b""


def forward_headers(handler):
    out = {}
    for k, v in handler.headers.items():
        if k.lower() in HOP_BY_HOP:
            continue
        out[k] = v
    out["Host"] = ARGS.upstream_host
    out["Accept-Encoding"] = "identity"
    return out


# Codex 0.171.0 has separate sideband metadata event names. Do not
# generalize this allowlist to arbitrary codex.* events, tool items, or errors.
PASSIVE_HEADER_NAMES = {
    "openai-model", "x-openai-model", "x-models-etag", "x-request-id",
    "x-reasoning-included",
}


def passive_codex_metadata(evt):
    kind = evt.get("type")
    if kind == "codex.response.metadata":
        if not set(evt) <= {"type", "sequence_number", "response_id", "headers"}:
            return False
        headers = evt.get("headers")
        if not isinstance(headers, dict):
            return False
        # Only informational headers, not state, policy, or quota decisions.
        return all(k.lower() in PASSIVE_HEADER_NAMES and
                   (isinstance(v, str) or (isinstance(v, list) and
                    all(isinstance(x, str) for x in v)))
                   for k, v in headers.items())
    if kind == "codex.rate_limits":
        if not set(evt) <= {"type", "sequence_number", "plan_type", "rate_limits",
                            "credits", "metered_limit_name", "limit_name"}:
            return False
        # A rate snapshot is not an overload error. Buffer only clearly
        # non-exhausted informational snapshots; ambiguous/exhausted ones
        # must be sent to the client without relay replay.
        windows = evt.get("rate_limits")
        if not isinstance(windows, dict) or not set(windows) <= {"primary", "secondary"}:
            return False
        seen = False
        for window in windows.values():
            if window is None:
                continue
            if not isinstance(window, dict) or not set(window) <= {"used_percent", "window_minutes", "reset_at"}:
                return False
            used = window.get("used_percent")
            if type(used) not in (int, float) or not 0 <= used < 100:
                return False
            seen = True
        credits = evt.get("credits")
        if credits is not None:
            if (not isinstance(credits, dict) or
                    not set(credits) <= {"has_credits", "unlimited", "balance"} or
                    not (credits.get("has_credits") is True or credits.get("unlimited") is True)):
                return False
        return seen
    return False


def classify_event(payload):
    """Only known empty setup events may be buffered; unknown output commits."""
    try:
        evt = json.loads(payload)
    except (ValueError, TypeError):
        return "commit", "unknown event"
    if not isinstance(evt, dict):
        return "commit", "unknown event"
    kind = evt.get("type")
    response = evt.get("response")
    response = response if isinstance(response, dict) else {}
    err = response.get("error") or evt.get("error")
    if kind in ("error", "response.error", "response.failed"):
        err = err if isinstance(err, dict) else evt
        return ("retry", "overload") if is_overload(err) else ("commit", "error event")
    if passive_codex_metadata(evt):
        return None, "passive codex metadata"
    if kind in ("response.created", "response.in_progress", "response.queued", "response.metadata", "ping"):
        return ("commit", "lifecycle output") if response.get("output") else (None, None)
    item = evt.get("item")
    if (kind == "response.output_item.added" and isinstance(item, dict)
            and item.get("type") == "message" and item.get("role") == "assistant"
            and item.get("content") == []
            and set(item) <= {"id", "type", "role", "status", "content", "phase"}):
        return None, None
    return "commit", "output event"


def event_label(payload):
    """Diagnostic only: log short protocol identifiers, not arbitrary values."""
    try:
        obj = json.loads(payload)
    except (ValueError, TypeError):
        return "invalid-json"
    if not isinstance(obj, dict):
        return "non-object"
    kind = obj.get("type")
    if kind is None:
        return "missing-type"
    if isinstance(kind, str) and re.fullmatch(r"[A-Za-z][A-Za-z0-9_.-]{0,79}", kind):
        return kind
    return "unrecognized-type"


def event_shape(payload):
    """Bounded, content-free shape summary; never logs message bodies or credentials."""
    try:
        obj = json.loads(payload)
    except (ValueError, TypeError):
        return "shape=invalid-json"
    if not isinstance(obj, dict):
        return "shape=non-object"
    fields = ("response", "item", "delta", "error", "headers", "metadata",
              "rate_limits", "credits", "output", "usage", "status",
              "sequence_number", "response_id", "data")
    present = ",".join(key for key in fields if key in obj) or "none"
    response = obj.get("response")
    output = response.get("output") if isinstance(response, dict) else None
    output_shape = ("empty" if output == [] else "nonempty" if isinstance(output, list)
                    else "other" if output is not None else "absent")
    item = obj.get("item")
    item_type = item.get("type") if isinstance(item, dict) else None
    known_item_types = ("message", "reasoning", "function_call", "custom_tool_call",
                        "image_generation_call", "web_search_call", "computer_call")
    item_label = item_type if item_type in known_item_types else ("other" if item is not None else "absent")
    return (f"fields={present} response_output={output_shape} item_type={item_label}")


def error_category(error):
    """Classify without logging any error text or unrestricted upstream values."""
    if not isinstance(error, dict):
        return "unclassified"
    text = " ".join(str(error.get(k) or "").lower() for k in ("code", "type", "message"))
    if any(w in text for w in ("quota", "billing", "insufficient", "usage_limit",
                                "usage limit", "usage cap")):
        return "quota_or_usage"
    if any(w in text for w in ("rate_limit", "rate limit", "too_many_requests",
                                "limit_reached")):
        return "rate_limit"
    if is_denied(error):
        return "authentication_or_access"
    if is_overload(error):
        return "explicit_overload"
    return "unclassified"


def apply_retry_guard(args):
    """Reduce retry amplification even when an old launcher supplies larger values."""
    args.max_attempts = min(5, max(1, args.max_attempts))
    args.total_budget = min(120.0, max(1.0, args.total_budget))
    if getattr(args, "overload_mode", "retry") == "fast-fail":
        args.backoff_base = max(0.5, min(args.backoff_base, 1.0))
        args.backoff_max = max(args.backoff_base, min(args.backoff_max, 8.0))
    else:
        args.backoff_base = max(5.0, args.backoff_base)
        args.backoff_max = max(args.backoff_base, args.backoff_max, 30.0)
    args.commit_deadline = min(args.total_budget, max(1.0, args.commit_deadline))


# Inspect a separate, bounded decoded copy; never modify successful wire bytes.
INSPECT_LIMIT = 262144
DEFAULT_PRELUDE_LIMIT = 1048576


class InspectionLimit(Exception):
    pass


class _BoundedSink:
    def __init__(self):
        self.data = bytearray()
        self.limit = 0

    def reset(self, limit):
        self.data.clear()
        self.limit = limit

    def write(self, data):
        if len(self.data) + len(data) > self.limit:
            raise InspectionLimit("decoded inspection limit")
        self.data.extend(data)
        return len(data)

    def flush(self):
        pass


class InspectionDecoder:
    def __init__(self, encoding):
        self.encoding = encoding
        if encoding == "gzip":
            self.decoder = zlib.decompressobj(16 + zlib.MAX_WBITS)
        elif encoding == "deflate":
            self.decoder = zlib.decompressobj()
        elif encoding == "zstd":
            import zstandard
            self.sink = _BoundedSink()
            self.decoder = zstandard.ZstdDecompressor(max_window_size=65536).stream_writer(
                self.sink, write_size=16384, closefd=False)
        elif encoding not in ("", "identity"):
            raise ValueError("unsupported content encoding")

    def feed(self, data, limit):
        if limit <= 0:
            raise InspectionLimit("decoded inspection limit")
        if self.encoding in ("", "identity"):
            if len(data) > limit:
                raise InspectionLimit("decoded inspection limit")
            return data
        if self.encoding in ("gzip", "deflate"):
            out = self.decoder.decompress(data, limit + 1)
            if len(out) > limit or self.decoder.unconsumed_tail or self.decoder.unused_data:
                raise InspectionLimit("decoded inspection limit or multiple compressed members")
            return out
        self.sink.reset(limit)
        self.decoder.write(data)
        return bytes(self.sink.data)


def response_metadata(headers):
    values = {k.lower(): v for k, v in headers.items()}
    ctype = values.get("content-type", "").split(";", 1)[0].strip().lower()
    encoding = values.get("content-encoding", "identity").strip().lower()
    transfer = values.get("transfer-encoding", "").strip().lower()
    def safe(v):
        return (v or "absent") if re.fullmatch(r"[a-z0-9_./+, -]{0,100}", v) else "other"
    return ctype, encoding, f"content-type={safe(ctype)} content-encoding={safe(encoding)} transfer-encoding={safe(transfer)}"


# A missing Content-Type is not proof of SSE. Probe only a bounded prefix
# for standard SSE field syntax; never infer overload from raw text or JSON.
SNIFF_LIMIT = 8192
SSE_PREFIXES = (b"data:", b"event:", b"id:", b"retry:", b":")


def sniff_sse_prefix(data):
    """Return sse, pending or other; no response contents are logged."""
    head = bytes(data[:SNIFF_LIMIT])
    bom = b"\xef\xbb\xbf"
    if len(head) < len(bom) and bom.startswith(head):
        return "pending"
    if head.startswith(bom):
        head = head[len(bom):]
    head = head.lstrip(b"\r\n")
    if any(head.startswith(prefix) for prefix in SSE_PREFIXES):
        return "sse"
    if len(data) < SNIFF_LIMIT and any(prefix.startswith(head) for prefix in SSE_PREFIXES):
        return "pending"
    return "other"


def mark_sse(headers):
    result = ResponseHeaders({k: v for k, v in headers.items() if k.lower() != "content-type"},
                             **{"Content-Type": "text/event-stream"})
    result.event_retry_after = getattr(headers, 'event_retry_after', 0.0)
    return result


def decoded_error_headers(headers):
    # Only used for an explicit pre-commit error when retries are exhausted.
    # A truncated compressed prefix would not be a valid compressed response.
    removed = HOP_BY_HOP | {"content-encoding", "content-md5", "digest", "content-digest", "repr-digest", "etag", "content-range"}
    result = ResponseHeaders({k: v for k, v in headers.items() if k.lower() not in removed})
    result.event_retry_after = getattr(headers, 'event_retry_after', 0.0)
    return result


class StreamDiagnostic:
    def __init__(self, cport):
        self.cport = cport
        self.parser = SSEFrames(max_bytes=INSPECT_LIMIT)
        self.completed = False
        self.overload = False
        self.disabled = False
        self.terminal = 'none'
        self.error_code = 'none'
        self.retry_delay = 0.0

    def feed(self, chunk):
        if self.disabled:
            return
        for payload in self.parser.feed(chunk):
            kind, error = event_details(payload)
            if kind == 'response.completed':
                self.completed = True
                self.terminal = kind
                self.error_code = 'none'
                self.retry_delay = 0.0
            elif kind in ('error', 'response.error', 'response.failed', 'response.incomplete'):
                self.terminal = kind
                code = error.get('code')
                self.error_code = code if isinstance(code, str) and code in OVERLOAD_CODES else 'other'
                headers = error.get('headers')
                self.retry_delay = retry_after(headers) if isinstance(headers, dict) else 0.0
                if kind != 'response.incomplete' and is_overload(error):
                    self.overload = True
                    log(f'[{self.cport}] diagnostic: post-commit overload event={kind}; not replayed')
                else:
                    log(f'[{self.cport}] diagnostic: post-commit terminal/error event={kind}')


def attempt(path, headers, body, timeout, commit_by, cancelled=lambda: False, cport="?",
            stream_idle_timeout=None, proxy_route=None, network_deadline=None,
            model="unknown", request_fingerprint="unavailable"):
    """Preserve response bytes; retry explicit refusals or pre-send connect errors."""
    connect_by = min(commit_by, network_deadline) if network_deadline is not None else commit_by
    if network_deadline is not None and time.monotonic() >= network_deadline:
        return "passthrough", 503, {"Content-Type": "text/plain", "Retry-After": AUTO_LOCAL_RETRY_AFTER}, b"relay: local proxy recovery deadline reached\n", None, "proxy recovery deadline"
    connect_timeout = min(timeout, max(0.05, connect_by - time.monotonic()))
    conn = (upstream_connection(min(connect_timeout, AUTO_PROBE_TIMEOUT), proxy_route)
            if proxy_route is not None else upstream_connection(connect_timeout))
    watch = ConnectionWatch(conn, cancelled, commit_by)
    retained = False
    resp = None
    try:
        try:
            conn.connect()
        except ssl.SSLCertVerificationError:
            log(f"[{cport}] diagnostic: TLS certificate verification failed; not retried")
            return "passthrough", 502, {"Content-Type": "text/plain"}, b"relay: TLS certificate verification failed\n", None, "TLS certificate verification failed"
        except (OSError, http.client.HTTPException) as exc:
            if proxy_route is not None:
                if watch.reason or cancelled() or time.monotonic() >= commit_by:
                    return "passthrough", 504 if time.monotonic() >= commit_by else 502, {"Content-Type": "text/plain"}, b"relay: upstream connect cancelled or deadline reached\n", None, "connect cancelled or deadline"
                if proxy_connect_failure(exc):
                    return "proxy_retry", 0, {}, b"", None, "connect error: " + type(exc).__name__
                return "passthrough", 502, {"Content-Type": "text/plain"}, b"relay: proxy tunnel setup failed; not retried\n", None, "proxy tunnel setup failed"
            return "retry", 0, {}, b"", None, "connect error: " + type(exc).__name__
        watch.sock = conn.sock
        if proxy_route is not None:
            if watch.reason or cancelled() or time.monotonic() >= commit_by:
                raise OSError(watch.reason or "cancelled or deadline")
            if network_deadline is not None and time.monotonic() >= network_deadline:
                return "passthrough", 503, {"Content-Type": "text/plain", "Retry-After": AUTO_LOCAL_RETRY_AFTER}, b"relay: local proxy recovery deadline reached\n", None, "proxy recovery deadline"
            conn.sock.settimeout(min(timeout, max(0.05, commit_by - time.monotonic())))
        conn.request("POST", path, body=body, headers=headers)
        log(f"[{cport}] diagnostic: upstream POST sent model={model} request_fp={request_fingerprint}")
        conn.sock = WatchedSocket(conn.sock, watch, timeout)
        resp = conn.getresponse()
        response_headers = ResponseHeaders(resp.getheaders())
        if resp.status != 200:
            data = resp.read()
            _, encoding, _ = response_metadata(response_headers)
            try:
                raw_error = InspectionDecoder(encoding).feed(data, INSPECT_LIMIT) if data else b""
                doc = json.loads(raw_error)
                error = doc.get("error", doc) if isinstance(doc, dict) else {}
                category = error_category(error)
                response_headers.event_retry_after = event_retry_delay(raw_error)
            except Exception:
                category = "unclassified"
            # Never replay quota, authentication, policy, generic rate-limit,
            # or ambiguous HTTP errors. Only explicit transient overloads.
            mode = ("retry" if resp.status in (429, 500, 502, 503, 504)
                    and category == "explicit_overload" else "passthrough")
            wait = retry_after(response_headers)
            log(f"[{cport}] diagnostic: HTTP status={resp.status} category={category} retry_after_s={wait:.1f} action={mode}")
            return mode, resp.status, response_headers, data, None, f"http {resp.status} ({category})"
        watch.stream_idle_timeout = stream_idle_timeout
        ctype, encoding, meta = response_metadata(response_headers)
        log(f"[{cport}] diagnostic: response headers {meta}")
        sniffing = not ctype
        if ctype != "text/event-stream" and not sniffing:
            log(f"[{cport}] diagnostic: commit without SSE inspection (non-SSE content type)")
            watch.commit()
            conn._relay_watch = watch
            retained = True
            return "stream", 200, response_headers, b"", conn, resp
        try:
            decoder = InspectionDecoder(encoding)
        except Exception as exc:
            log(f"[{cport}] diagnostic: commit without SSE inspection (decoder unavailable: {type(exc).__name__})")
            watch.commit()
            conn._relay_watch = watch
            retained = True
            return "stream", 200, response_headers, b"", conn, resp
        if sniffing:
            log(f"[{cport}] diagnostic: missing content-type; probing bounded SSE prefix")
        else:
            log(f"[{cport}] diagnostic: SSE inspection active encoding={encoding or 'identity'}")
        prelude = bytearray()
        decoded = bytearray()
        prelude_limit = getattr(ARGS, "prelude_limit", DEFAULT_PRELUDE_LIMIT)
        parser = SSEFrames()
        while True:
            chunk = resp.read1(min(65536, prelude_limit - len(prelude)))
            if not chunk:
                # An undecided missing-type response is passed through unchanged.
                if sniffing:
                    log(f"[{cport}] diagnostic: missing content-type; EOF before SSE identification; not replayed")
                    return "passthrough", 200, response_headers, bytes(prelude), None, "unidentified response"
                # EOF alone does not prove rejection; never replay ambiguously.
                return "passthrough", 502, {"Content-Type": "text/plain"}, b"relay: upstream ended before output\n", None, "early EOF"
            prelude.extend(chunk)
            verdict = None
            cap_hit = False
            try:
                plain = decoder.feed(chunk, prelude_limit - len(decoded))
                decoded.extend(plain)
            except InspectionLimit:
                cap_hit = True
                verdict = "commit"
            except Exception as exc:
                log(f"[{cport}] diagnostic: commit inspection stopped ({type(exc).__name__}); original bytes preserved")
                verdict = "commit"
            if verdict != "commit" and sniffing:
                detected = sniff_sse_prefix(decoded)
                if detected == "sse":
                    sniffing = False
                    response_headers = mark_sse(response_headers)
                    # Refeed all decoded bytes buffered during prefix detection.
                    plain = bytes(decoded)
                    log(f"[{cport}] diagnostic: missing content-type; SSE detected from body prefix")
                    log(f"[{cport}] diagnostic: SSE inspection active encoding={encoding or 'identity'}")
                elif detected == "pending" and len(prelude) < prelude_limit and len(decoded) < prelude_limit:
                    continue
                else:
                    verdict = "commit"
                    cap_hit = detected == "pending"
                    log(f"[{cport}] diagnostic: missing content-type; SSE not established; forwarding without replay")
            if verdict != "commit":
                for payload in parser.feed(plain):
                    if not payload:
                        continue
                    verdict, info = classify_event(payload)
                    if verdict == "retry":
                        response_headers.event_retry_after = event_retry_delay(payload)
                        if encoding not in ("", "identity"):
                            return "retry", 200, decoded_error_headers(response_headers), bytes(decoded), None, info
                        return "retry", 200, response_headers, bytes(prelude), None, info
                    if verdict is None and info == "passive codex metadata":
                        log(f"[{cport}] diagnostic: buffered event={event_label(payload)} reason={info}")
                    if verdict == "commit":
                        log(f"[{cport}] diagnostic: commit event={event_label(payload)} reason={info} {event_shape(payload)}")
                        break
                else:
                    verdict = None
            if verdict == "commit" or len(prelude) >= prelude_limit or len(decoded) >= prelude_limit:
                if cap_hit or verdict != "commit":
                    log(f"[{cport}] prelude_cap_hit limit={prelude_limit}B; committing without replay")
                watch.commit()
                conn._relay_watch = watch
                retained = True
                return "stream", 200, response_headers, bytes(prelude), conn, resp
    except (OSError, ValueError, http.client.HTTPException) as exc:
        reason = watch.reason or ("upstream idle timeout" if isinstance(exc, TimeoutError) else "transport interrupted")
        status = 504 if reason in ("deadline", "upstream idle timeout") or time.monotonic() >= commit_by else 502
        return "passthrough", status, {"Content-Type": "text/plain"}, b"relay: upstream interrupted; request not replayed\n", None, reason
    finally:
        if not retained:
            watch.close()
            if resp is not None:
                resp.close()
            conn.close()


def analyze(handler, body):
    """One-line size breakdown of a /responses body. Sizes only, no content."""
    if len(body) > 64 << 20:
        return f" | analyze-skipped({len(body)}B too large)"
    enc = (handler.headers.get("Content-Encoding") or "").lower()
    try:
        if enc in ("", "identity"):
            raw = body
        elif enc == "gzip":
            raw = gzip.decompress(body)
        elif enc == "deflate":
            raw = zlib.decompress(body)
        elif enc == "zstd":
            try:
                from compression import zstd
                raw = zstd.decompress(body)
            except Exception:
                import zstandard
                raw = zstandard.ZstdDecompressor().decompress(body, max_output_size=64 << 20)
        else:
            return f" enc={enc} analysis-skipped"
        doc = json.loads(raw)
    except Exception as exc:  # noqa: BLE001
        return f" analyze-failed({exc.__class__.__name__})"

    parts = []
    if doc.get("model"):
        parts.append(f"model={doc['model']}")
    _r = doc.get("reasoning") or {}
    if isinstance(_r, dict) and _r.get("effort"):
        parts.append(f"effort={_r['effort']}")
    if doc.get("service_tier"):
        parts.append(f"tier={doc['service_tier']}")
    if isinstance(doc.get("instructions"), str):
        parts.append(f"instructions={len(doc['instructions'])}c")
    tools = doc.get("tools") or []
    if tools:
        tb = len(json.dumps(tools, ensure_ascii=False).encode())
        parts.append(f"tools={tb}B/{len(tools)}")
    items = doc.get("input") or []
    tool_output_bytes = 0
    if isinstance(items, list):
        by = {}
        for it in items:
            role = it.get("type") or "?"
            if role == "message":
                role = "msg:" + (it.get("role") or "?")
            b = len(json.dumps(it, ensure_ascii=False).encode())
            by[role] = by.get(role, 0) + b
            if role == "custom_tool_call_output":
                tool_output_bytes += b
        top = ",".join(f"{k}={v}" for k, v in sorted(by.items(), key=lambda kv: -kv[1])[:4])
        parts.append(f"input={len(json.dumps(items, ensure_ascii=False).encode())}B/{len(items)}it({top})")
        if tool_output_bytes >= getattr(ARGS, "warn_tool_output_bytes", 1 << 20):
            parts.append(f"size_warning=large_tool_output({tool_output_bytes}B)")
    tool_schema_bytes = len(json.dumps(tools, ensure_ascii=False).encode()) if tools else 0
    if tool_schema_bytes >= getattr(ARGS, "warn_tool_schema_bytes", 256 << 10):
        parts.append(f"size_warning=large_tool_schema({tool_schema_bytes}B)")
    if doc.get("prompt_cache_key"):
        parts.append("cache_key=yes")
    return " | " + (" ".join(parts) if parts else "empty")


class LocalRelayServer(ThreadingHTTPServer):
    def server_bind(self):
        # HTTPServer.server_bind performs reverse DNS before listen(). That can
        # block indefinitely on macOS even though this server is loopback-only.
        socketserver.TCPServer.server_bind(self)
        self.server_name, self.server_port = self.socket.getsockname()[:2]


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):  # silence default stderr logging
        pass

    def _proxy(self):
        # A nonce signed by the installer's local key proves a listener knows
        # that key without sending the key or any Codex credentials to it.
        parsed = urlsplit(self.path)
        if (self.command == "GET" and parsed.path.rstrip("/").endswith("/responses")
                and self.headers.get("Upgrade", "").lower() == "websocket"):
            # Built-in openai tries WebSocket first. Explicitly decline the
            # upgrade so Codex falls back to HTTP/SSE; never proxy credentials
            # or attempt to buffer a persistent WebSocket as an HTTP response.
            log(f"[{self.client_address[1]}] diagnostic: WebSocket declined (426)")
            self._send_simple(426, {"Content-Type": "text/plain"},
                              b"relay: WebSocket unavailable; use HTTP/SSE\n")
            return
        if self.command == "GET" and parsed.path == "/__codex_overload_health":
            nonce = parse_qs(parsed.query).get("nonce", [""])[0]
            if ARGS.identity_key and len(nonce) == 64 and all(c in "0123456789abcdef" for c in nonce):
                proof = nonce + ":" + ARGS.relay_digest
                signature = hmac.new(ARGS.identity_key, proof.encode("ascii"), hashlib.sha256).hexdigest()
                self._send_simple(200, {"Content-Type": "text/plain"}, (ARGS.relay_digest + ":" + signature).encode("ascii"))
            else:
                self._send_simple(404, {"Content-Type": "text/plain"}, b"not found\n")
            return
        path = self.path
        upstream_path = ARGS.upstream_prefix + path
        body = read_request_body(self)
        headers = forward_headers(self)

        is_responses = self.command == "POST" and path.split("?")[0].endswith("/responses")
        if not is_responses:
            self._passthrough(upstream_path, headers, body)
            return

        model = request_model(self, body)
        telemetry = getattr(ARGS, "request_telemetry", None)
        request_info = telemetry.begin(model, body) if telemetry is not None else None
        try:
            self._proxy_responses(path, upstream_path, headers, body, model, request_info)
        finally:
            if telemetry is not None and request_info is not None:
                active = telemetry.finish(request_info)
                log(f"[{self.client_address[1]}] diagnostic: request finished model={model} "
                    f"model_inflight_remaining={active} request_duration={time.monotonic() - request_info['started']:.1f}s")
        return

    def _proxy_responses(self, path, upstream_path, headers, body, model, request_info):
        cport = self.client_address[1]
        fp = request_info or {}
        log(f"[{cport}] {self.command} {path} ({len(body)}B){analyze(self, body)} "
            f"request_fp={fp.get('fingerprint', 'unavailable')} "
            f"duplicate_30s={fp.get('duplicate_count', 0)} "
            f"duplicate_inflight={fp.get('duplicate_inflight', 0)} "
            f"model_inflight={fp.get('model_inflight', 0)}")
        deadline = time.monotonic() + ARGS.total_budget
        breaker = getattr(ARGS, "overload_breaker", None)
        if breaker is not None:
            circuit, remaining = breaker.admit(model)
            if circuit == "open":
                log(f"[{cport}] diagnostic: local circuit reject model={model} upstream_post=0 "
                    f"cooldown_remaining={remaining:.1f}s")
                self._local_overload_failure(cport, model, breaker.retry_after_for(model),
                                              remaining, "model circuit open")
                return
        fixed_proxy_guard = getattr(ARGS, "fixed_proxy_guard", None)
        if fixed_proxy_guard is not None:
            try:
                fixed_proxy_guard.ensure(min(deadline, time.monotonic() + ARGS.timeout), self._client_gone)
            except ProxyCancelled:
                if breaker is not None:
                    breaker.release_probe(model)
                return
            except ProxyUnavailable as exc:
                if breaker is not None:
                    breaker.release_probe(model)
                self._local_proxy_failure(cport, exc)
                return
        attempt_no = 0
        last = None
        pool = getattr(ARGS, 'proxy_pool', None)
        proxy_route = None
        network_deadline = min(deadline, time.monotonic() + AUTO_RECOVERY_WAIT)
        sent_upstream = False
        while True:
            if self._client_gone():
                if breaker is not None:
                    breaker.release_probe(model)
                # Codex cancelled the turn or exited; stop burning upstream quota.
                log(f"[{cport}] abandoning retries after {attempt_no} attempts (client gone)")
                return
            if time.monotonic() >= deadline:
                if breaker is not None:
                    breaker.release_probe(model)
                log(f"[{cport}] giving up after {attempt_no} attempts reason=total-budget")
                if last:
                    self._retry_failure(*last)
                else:
                    self._send_simple(504, {"Content-Type": "text/plain"}, b"relay: retry deadline reached\n")
                return
            if pool is not None and proxy_route is None:
                try:
                    proxy_route = wait_for_proxy(pool, network_deadline, self._client_gone, cport)
                except ProxyCancelled:
                    if breaker is not None:
                        breaker.release_probe(model)
                    log(f"[{cport}] diagnostic: proxy recovery cancelled (client gone)")
                    return
                except ProxyUnavailable as exc:
                    if breaker is not None:
                        breaker.release_probe(model)
                    self._local_proxy_failure(cport, exc)
                    return
                if self._client_gone():
                    if breaker is not None:
                        breaker.release_probe(model)
                    return
                log(f"[{cport}] diagnostic: request proxy_port={proxy_route[1]}")
            attempt_no += 1
            mode, status, resp_headers, prelude, conn, resp = attempt(
                upstream_path, headers, body, ARGS.timeout,
                min(deadline, time.monotonic() + ARGS.commit_deadline), self._client_gone, cport,
                stream_idle_timeout=getattr(ARGS, "stream_idle_timeout", None),
                proxy_route=proxy_route,
                network_deadline=network_deadline if pool is not None and not sent_upstream else None,
                model=model, request_fingerprint=fp.get("fingerprint", "unavailable"),
            )
            if mode == "stream":
                if breaker is not None:
                    breaker.record_success(model)
                log(f"[{cport}] attempt {attempt_no}: ok, streaming")
                self._stream_back(resp_headers, prelude, conn, resp, model=model)
                return
            if mode == "passthrough":
                if breaker is not None:
                    breaker.release_probe(model)
                log(f"[{cport}] attempt {attempt_no}: upstream {status}, passthrough reason={resp}")
                self._send_simple(status, resp_headers, prelude)
                return
            last = (status, resp_headers, prelude)
            wait_hint = retry_after(resp_headers)
            is_explicit_overload = (status == 200 and resp == "overload") or (
                status in (429, 500, 502, 503, 504) and "explicit_overload" in str(resp))
            if mode == "retry" and status == 0 and fixed_proxy_guard is not None and str(resp).startswith("connect error:"):
                fixed_proxy_guard.mark_failed(resp)
                if breaker is not None:
                    breaker.release_probe(model)
                self._local_proxy_failure(cport, "fixed proxy connection failed: " + str(resp))
                return
            if is_explicit_overload:
                cross_model = breaker.record_overload(model, wait_hint) if breaker is not None else False
                if cross_model:
                    log(f"[{cport}] diagnostic: cross_model_overload within 60s; account_or_route_wide issue suspected, not confirmed")
                if getattr(ARGS, "overload_mode", "retry") == "fast-fail":
                    short_max = getattr(ARGS, "overload_short_retry_max", 15.0)
                    if wait_hint <= 0 or wait_hint > short_max or attempt_no >= 2:
                        remaining = breaker.remaining_for(model) if breaker is not None else wait_hint
                        self._local_overload_failure(cport, model, wait_hint, remaining,
                                                      "explicit overload before output")
                        return
            elif breaker is not None:
                breaker.release_probe(model)
            log(f"[{cport}] attempt {attempt_no}: retryable ({resp}) retry_after_s={wait_hint:.1f}")
            if status:
                sent_upstream = True
            if mode == "proxy_retry" and pool is not None:
                pool.mark_failed(proxy_route)
                if sent_upstream:
                    # Pin all attempts after a POST has reached upstream. Never
                    # rotate routes to change an overload or rate-limit outcome.
                    log(f"[{cport}] diagnostic: pinned proxy failed; not replayed via another proxy")
                    self._retry_failure(*last)
                    return
                proxy_route = None
                if attempt_no >= ARGS.max_attempts or time.monotonic() >= network_deadline:
                    self._local_proxy_failure(cport, "proxy recovery budget exhausted")
                    return
                # No POST has been sent: allow either port to recover after
                # the shared network cooldown. Keep the existing attempt cap.
                continue
            if attempt_no >= ARGS.max_attempts or time.monotonic() >= deadline:
                reason = "attempt-limit" if attempt_no >= ARGS.max_attempts else "total-budget"
                log(f"[{cport}] giving up after {attempt_no} attempts reason={reason}")
                self._retry_failure(*last)
                return
            delay = min(ARGS.backoff_max, ARGS.backoff_base * (1.6 ** (attempt_no - 1)))
            delay = max(delay * random.uniform(0.7, 1.3), ARGS.backoff_base, retry_after(resp_headers))
            if time.monotonic() + delay >= deadline:
                log(f"[{cport}] giving up after {attempt_no} attempts reason=insufficient-retry-budget")
                self._retry_failure(*last)
                return
            log(f"[{cport}] diagnostic: retry delay_s={delay:.1f}")
            end = time.monotonic() + delay
            while time.monotonic() < end:
                if self._client_gone():
                    log(f"[{cport}] abandoning retries after {attempt_no} attempts (client gone)")
                    return
                time.sleep(min(0.1, max(0, end - time.monotonic())))

    def _local_proxy_failure(self, cport, reason):
        log(f"[{cport}] diagnostic: {reason}; no direct fallback")
        if not self._client_gone():
            payload = json.dumps({"error": {
                "code": "relay_proxy_unavailable",
                "message": "The configured local proxy is unavailable. The relay did not use a direct connection or another proxy. Check the configured single proxy port and retry manually."
            }}).encode("utf-8")
            self._send_simple(503, {"Content-Type": "application/json", "Cache-Control": "no-store",
                                    "Retry-After": "1", "X-Codex-Relay-Reason": "proxy-unavailable"}, payload)

    def _local_overload_failure(self, cport, model, server_delay, remaining, reason):
        model_label = model if model != "__unknown__" else "unknown"
        message = ("The upstream explicitly rejected this request before response output. "
                   "V8 stopped locally instead of waiting for the server-directed delay; "
                   "no alternate account, model, or proxy was selected. "
                   "model=%s server_retry_after=%.1fs local_cooldown_remaining=%.1fs reason=%s. "
                   "The request was not replayed by the relay." %
                   (model_label, server_delay, remaining, reason))
        event = {"type": "error", "error": {
            "code": "server_is_overloaded",
            "message": message
        }}
        payload = b"data: " + json.dumps(event, separators=(",", ":")).encode("utf-8") + b"\n\n"
        log(f"[{cport}] local fast-fail: explicit upstream overload model={model_label} "
            f"server_retry_after={server_delay:.1f}s cooldown_remaining={remaining:.1f}s "
            f"reason={reason}; original Retry-After removed; no upstream replay")
        if not self._client_gone():
            # Keep the official overload error type but remove the server-directed delay.
            # Codex treats ServerOverloaded without Retry-After as terminal, so it fails fast.
            self._send_simple(200, {"Content-Type": "text/event-stream", "Cache-Control": "no-cache",
                                  "X-Codex-Relay-Reason": "upstream-overload-fast-fail"}, payload)

    def _retry_failure(self, status, headers, body):
        if status:
            self._send_simple(status, headers, body)
        else:
            self._send_simple(503, {"Content-Type": "text/plain"}, b"relay: upstream unavailable\n")

    def _client_gone(self):
        """True when the Codex side has closed its end of the socket."""
        try:
            readable, _, _ = select.select([self.connection], [], [], 0)
            if not readable:
                return False
            return self.connection.recv(1, socket.MSG_PEEK) == b""
        except (OSError, ValueError):
            return True

    def _passthrough(self, path, headers, body):
        started = time.time()
        conn = None
        try:
            pool = getattr(ARGS, 'proxy_pool', None)
            if pool is None:
                conn = upstream_connection(ARGS.timeout)
            else:
                deadline = time.monotonic() + min(ARGS.timeout, ARGS.total_budget, AUTO_RECOVERY_WAIT)
                connection_attempts = 0
                while True:
                    route = wait_for_proxy(pool, deadline, self._client_gone, self.client_address[1])
                    connection_attempts += 1
                    if self._client_gone():
                        return
                    conn = upstream_connection(min(AUTO_PROBE_TIMEOUT, max(0.05, deadline - time.monotonic())), route)
                    try:
                        conn.connect()
                    except (OSError, http.client.HTTPException) as exc:
                        conn.close()
                        conn = None
                        if self._client_gone():
                            return
                        if not proxy_connect_failure(exc):
                            raise
                        pool.mark_failed(route)
                        if connection_attempts >= ARGS.max_attempts or time.monotonic() >= deadline:
                            raise ProxyUnavailable('proxy recovery budget exhausted') from exc
                        continue
                    if self._client_gone():
                        return
                    if time.monotonic() >= deadline:
                        raise ProxyUnavailable('proxy recovery deadline reached')
                    conn.sock.settimeout(ARGS.timeout)
                    log(f"[{self.client_address[1]}] diagnostic: request proxy_port={route[1]}")
                    break
            # No failover after any request bytes have been sent.
            conn.request(self.command, path, body=body or None, headers=headers)
            resp = conn.getresponse()
            data = resp.read()
            self._send_simple(resp.status, dict(resp.getheaders()), data)
            log(f"[{self.client_address[1]}] {self.command} {path} -> {resp.status} "
                f"{len(data)}B in {time.time() - started:.1f}s")
        except ProxyCancelled:
            log(f"[{self.client_address[1]}] diagnostic: proxy recovery cancelled (client gone)")
        except ProxyUnavailable as exc:
            self._local_proxy_failure(self.client_address[1], exc)
        except Exception as exc:  # noqa: BLE001
            log(f"[{self.client_address[1]}] {self.command} {path} -> error {exc!r}")
            self._send_simple(502, {"Content-Type": "text/plain"}, f"relay: {exc}\n".encode())
        finally:
            if conn is not None:
                conn.close()

    def _stream_back(self, resp_headers, prelude, conn, resp, model="__unknown__"):
        # Once committed, preserve all bytes and close even if header delivery fails.
        cport = getattr(self, "client_address", (None, "?"))[1]
        ctype_diag, encoding_diag, _ = response_metadata(resp_headers)
        diag = None
        decoder_diag = None
        started = time.monotonic()
        forwarded = 0
        outcome = "eof"
        if ctype_diag == "text/event-stream":
            try:
                decoder_diag = InspectionDecoder(encoding_diag)
                diag = StreamDiagnostic(cport)
            except Exception as exc:
                log(f"[{cport}] diagnostic: post-commit inspection unavailable ({type(exc).__name__})")

        def inspect(chunk):
            if not chunk or diag is None or diag.disabled:
                return
            try:
                if encoding_diag in ("", "identity"):
                    diag.feed(chunk)
                else:
                    for pos in range(0, len(chunk), 65536):
                        diag.feed(decoder_diag.feed(chunk[pos:pos+65536], DEFAULT_PRELUDE_LIMIT))
            except Exception as exc:
                diag.disabled = True
                log(f"[{cport}] diagnostic: post-commit inspection stopped ({type(exc).__name__})")

        try:
            self.send_response(200)
            ctype = next((v for k, v in resp_headers.items() if k.lower() == "content-type"), None)
            if ctype:
                self.send_header("Content-Type", ctype)
            for key, value in resp_headers.items():
                if key.lower() not in HOP_BY_HOP | {"content-type", "cache-control"}:
                    self.send_header(key, value)
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "close")
            self.end_headers()
            self.close_connection = True
            inspect(prelude)
            forwarded += len(prelude)
            self.wfile.write(prelude)
            self.wfile.flush()
            while True:
                chunk = resp.read1(65536) if hasattr(resp, "read1") else resp.read(65536)
                if not chunk:
                    break
                inspect(chunk)
                forwarded += len(chunk)
                self.wfile.write(chunk)
                self.wfile.flush()
            if diag:
                log(f"[{cport}] diagnostic: stream EOF completed={diag.completed} overload={diag.overload} inspection_limited={diag.disabled}")
        except (BrokenPipeError, ConnectionResetError, OSError, http.client.HTTPException) as exc:
            outcome = "upstream idle timeout" if isinstance(exc, TimeoutError) else "transport interrupted"
            watch = getattr(conn, "_relay_watch", None)
            reason = (watch.reason if watch else None) or "transport or write error"
            completed = diag.completed if diag and not diag.disabled else "unknown"
            log(f"[{cport}] diagnostic: stream interrupted {type(exc).__name__} reason={reason} completed={completed}")
        finally:
            watch = getattr(conn, "_relay_watch", None)
            if watch and watch.reason:
                outcome = watch.reason
            terminal = diag.terminal if diag else "none"
            error_code = diag.error_code if diag else "none"
            retry_delay = diag.retry_delay if diag else 0.0
            skipped = diag.parser.skipped if diag else 0
            log(f"[{cport}] stream ended: {outcome}; terminal={terminal}; "
                f"forwarded={forwarded}B; elapsed={time.monotonic() - started:.1f}s; "
                f"code={error_code}; retry_after={retry_delay:g}s; skipped_events={skipped}; not replayed")
            if diag and diag.overload:
                breaker = getattr(ARGS, "overload_breaker", None)
                if breaker is not None:
                    cross_model = breaker.record_overload(model, retry_delay)
                    if cross_model:
                        log(f"[{cport}] diagnostic: cross_model_overload within 60s; account_or_route_wide issue suspected, not confirmed")
            if watch:
                watch.close()
            if hasattr(resp, 'close'):
                resp.close()
            conn.close()

    def _send_simple(self, status, headers, data):
        self.send_response(status)
        for k, v in headers.items():
            if k.lower() in HOP_BY_HOP:
                continue
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.close_connection = True
        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass

    do_GET = _proxy
    do_POST = _proxy
    do_PUT = _proxy
    do_DELETE = _proxy
    do_PATCH = _proxy


def parse_upstream(value):
    scheme = "https"
    if value.startswith("http://"):
        scheme, value = "http", value[len("http://"):]
    elif value.startswith("https://"):
        value = value[len("https://"):]
    hostport, _, path = value.partition("/")
    host, _, port = hostport.partition(":")
    port = int(port) if port else (80 if scheme == "http" else 443)
    prefix = "/" + path.strip("/") if path.strip("/") else ""
    return scheme, host, port, prefix


def positive_seconds(value):
    seconds = float(value)
    if not math.isfinite(seconds) or seconds <= 0:
        raise argparse.ArgumentTypeError("must be a finite positive number of seconds")
    return seconds


def main():
    global ARGS
    p = argparse.ArgumentParser()
    p.add_argument("--port", type=int, default=8787)
    p.add_argument("--upstream", default="chatgpt.com/backend-api/codex")
    p.add_argument("--proxy", default="", help="one explicit HTTP proxy, e.g. http://127.0.0.1:7890; V8 does not rotate proxies")
    p.add_argument("--max-attempts", type=int, default=5)
    p.add_argument("--total-budget", type=float, default=120.0)
    p.add_argument("--backoff-base", type=float, default=0.5)
    p.add_argument("--backoff-max", type=float, default=8.0)
    p.add_argument("--commit-deadline", type=float, default=120.0,
                   help="max seconds to hold the stream head while deciding to retry")
    p.add_argument("--prelude-limit", type=int, default=DEFAULT_PRELUDE_LIMIT,
                   help="maximum raw and decoded SSE prelude bytes (default: 1 MiB)")
    p.add_argument("--timeout", type=float, default=600.0)
    p.add_argument("--stream-idle-timeout", type=positive_seconds, default=None,
                   help="max seconds without upstream bytes in an SSE response (default: --timeout); "
                        "closes stalled streams without replaying the POST")
    p.add_argument("--log", default="")
    p.add_argument("--identity-file", default="", help="local key for installer readiness verification")
    p.add_argument("--overload-mode", choices=("fast-fail", "retry"), default="fast-fail",
                   help="fast-fail long server-directed capacity waits; retry preserves V7 behavior")
    p.add_argument("--overload-short-retry-max", type=positive_seconds, default=15.0)
    p.add_argument("--overload-circuit-default", type=positive_seconds, default=30.0)
    p.add_argument("--request-duplicate-window", type=positive_seconds, default=30.0,
                   help="observation window for identical request-body fingerprints; never blocks duplicates")
    p.add_argument("--proxy-health-ttl", type=positive_seconds, default=5.0)
    p.add_argument("--proxy-health-timeout", type=positive_seconds, default=10.0)
    p.add_argument("--proxy-health-cooldown", type=positive_seconds, default=5.0)
    p.add_argument("--warn-tool-output-bytes", type=int, default=1048576)
    p.add_argument("--warn-tool-schema-bytes", type=int, default=262144)
    ARGS = p.parse_args()
    if not all(math.isfinite(v) for v in (ARGS.total_budget, ARGS.backoff_base,
                                        ARGS.backoff_max, ARGS.commit_deadline, ARGS.timeout)):
        p.error("timeout and retry parameters must be finite")
    if not 1 <= ARGS.prelude_limit <= 16 * 1024 * 1024:
        p.error("--prelude-limit must be between 1 and 16777216 bytes")
    if ARGS.warn_tool_output_bytes < 1 or ARGS.warn_tool_schema_bytes < 1:
        p.error("request-size warning thresholds must be positive")
    apply_retry_guard(ARGS)
    ARGS.identity_key = b""
    with open(__file__, "rb") as f:
        ARGS.relay_digest = hashlib.sha256(f.read()).hexdigest()
    if ARGS.identity_file:
        with open(ARGS.identity_file, "rb") as f:
            ARGS.identity_key = f.read()
        if len(ARGS.identity_key) != 32:
            p.error("invalid relay identity key")

    if ARGS.log and os.path.exists(ARGS.log):
        try:
            LOG_SIZE[0] = os.path.getsize(ARGS.log)
        except OSError:
            LOG_SIZE[0] = 0
    ARGS.upstream_scheme, ARGS.upstream_host, ARGS.upstream_port, ARGS.upstream_prefix = (
        parse_upstream(ARGS.upstream)
    )
    ARGS.proxy_pool = None
    if ARGS.proxy.lower() == 'auto':
        p.error('--proxy auto is disabled in V8; configure one explicit proxy such as http://127.0.0.1:7890')
    elif ARGS.proxy:
        host, _, port = ARGS.proxy.replace("http://", "").partition(":")
        ARGS.proxy = (host, int(port or 80))
        if host in ("127.0.0.1", "localhost"):
            ARGS.fixed_proxy_guard = FixedProxyHealth(
                host, ARGS.proxy[1], ARGS.upstream_host, ARGS.upstream_port,
                ARGS.proxy_health_ttl, ARGS.proxy_health_timeout, ARGS.proxy_health_cooldown)
    ARGS.overload_breaker = OverloadCircuitBreaker(ARGS.overload_circuit_default)
    ARGS.request_telemetry = RequestTelemetry(ARGS.request_duplicate_window)

    srv = LocalRelayServer(("127.0.0.1", ARGS.port), Handler)
    log("diagnostic: response-compat v8 (per-model overload circuit; fast-fail long server waits; fixed-proxy health guard; size-only telemetry)")
    log(f"diagnostic: overload_mode={ARGS.overload_mode} short_retry_max={ARGS.overload_short_retry_max:g}s circuit_default={ARGS.overload_circuit_default:g}s")
    log(f"diagnostic: request_telemetry duplicate_window={ARGS.request_duplicate_window:g}s action=observe-only; no request deduplication or suppression")
    log(f"diagnostic: fixed_proxy_health={'enabled' if getattr(ARGS, 'fixed_proxy_guard', None) else 'disabled'}; no direct fallback")
    log(f"diagnostic: effective retry policy max_attempts={ARGS.max_attempts} total_budget={ARGS.total_budget:g}s backoff_base={ARGS.backoff_base:g}s backoff_max={ARGS.backoff_max:g}s")
    log(f"relay listening on 127.0.0.1:{ARGS.port} -> {ARGS.upstream_scheme}://{ARGS.upstream} via {ARGS.proxy}")
    srv.daemon_threads = True
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    sys.exit(main())
