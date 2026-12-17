#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
================================================================================
 loadtest.py — Professional async HTTP/2 load / stress / capacity tester
--------------------------------------------------------------------------------
 A single-file, dependency-light benchmarking tool for measuring YOUR OWN
 (or explicitly authorized) web services under sustained load.

 LEGAL / ETHICAL USE ONLY:
   This is an authorized performance & resilience (capacity) testing tool.
   Run it only against infrastructure you own or have written permission to
   test. Built-in guardrails (authorization gate, rate caps, circuit breaker,
   graceful shutdown) exist so an authorized test never becomes an accidental
   outage. The author assumes no liability for misuse.

 Quick start:
   pip install -r requirements.txt
   python loadtest.py --self-test
   python loadtest.py --url https://api.yoursite.com/health --duration 60 \
       --concurrency 200 --rate 500 --html report.html --csv ts.csv --json

   python loadtest.py --config scenario.json --ramp-up 30 --duration 120 \
       --concurrency 150 --sla-p99 500 --html report.html
================================================================================
"""

from __future__ import annotations

import argparse
import asyncio
import html as ihtml
import json
import math
import os
import random
import re
import signal
import string
import statistics
import sys
import time
from collections import Counter, deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Optional

try:
    import httpx
except ImportError:  # pragma: no cover
    sys.stderr.write("ERROR: httpx[http2] required.  pip install 'httpx[http2]'\n")
    raise SystemExit(2)

VERSION = "2.0.0"

# ---------------------------------------------------------------------------
# Realistic traffic pools (defeat CDN caching on YOUR OWN authorized test)
# ---------------------------------------------------------------------------
USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.2 Safari/605.1.15",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64; rv:121.0) Gecko/20100101 Firefox/121.0",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:121.0) Gecko/20100101 Firefox/121.0",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 Safari/537.36 Edg/119.0.0.0",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_2 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.2 Mobile/15E148 Safari/604.1",
    "Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36",
]
ACCEPT_LANGUAGES = ["en-US,en;q=0.9", "en-GB,en;q=0.9", "fa-IR,fa;q=0.9,en;q=0.8",
                    "de-DE,de;q=0.9,en;q=0.8", "fr-FR,fr;q=0.9,en;q=0.8", "ja-JP,ja;q=0.9,en;q=0.8"]
REFERERS = ["https://www.google.com/", "https://duckduckgo.com/", "https://t.co/",
            "https://www.bing.com/", "https://news.ycombinator.com/"]
ACCEPTS = ["text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,*/*;q=0.8",
           "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"]


def _rand_hex(n: int) -> str:
    return "".join(random.choices("0123456789abcdef", k=n))


def _rand_ip() -> str:
    return f"{random.randint(1,223)}.{random.randint(0,255)}.{random.randint(0,255)}.{random.randint(1,254)}"


# ---------------------------------------------------------------------------
# Bounded-memory latency histogram (1ms resolution, HDR-style)
# ---------------------------------------------------------------------------
class LatencyHistogram:
    def __init__(self, resolution_ms: float = 1.0, max_ms: float = 300_000.0):
        self.res = resolution_ms
        self.nbuckets = int(max_ms / resolution_ms) + 1
        self.buckets = [0] * self.nbuckets
        self.count = 0
        self.sum_ms = 0.0
        self.min_ms = float("inf")
        self.max_ms = 0.0
        self.overflow = 0

    def add(self, seconds: float) -> None:
        ms = seconds * 1000.0
        self.count += 1
        self.sum_ms += ms
        if ms < self.min_ms:
            self.min_ms = ms
        if ms > self.max_ms:
            self.max_ms = ms
        idx = int(ms / self.res)
        if idx >= self.nbuckets:
            self.overflow += 1
            idx = self.nbuckets - 1
        self.buckets[idx] += 1

    def percentile(self, p: float) -> float:
        if self.count == 0:
            return 0.0
        target = math.ceil(self.count * p)
        acc = 0
        for i, c in enumerate(self.buckets):
            acc += c
            if acc >= target:
                return (i + 1) * self.res
        return self.max_ms

    @property
    def mean(self) -> float:
        return self.sum_ms / self.count if self.count else 0.0

    def stats(self) -> dict:
        if self.count == 0:
            return {"mean": 0, "min": 0, "p50": 0, "p75": 0, "p90": 0,
                    "p95": 0, "p99": 0, "max": 0, "stdev": 0}
        return {
            "mean": round(self.mean, 2),
            "min": round(self.min_ms, 2),
            "p50": round(self.percentile(0.50), 2),
            "p75": round(self.percentile(0.75), 2),
            "p90": round(self.percentile(0.90), 2),
            "p95": round(self.percentile(0.95), 2),
            "p99": round(self.percentile(0.99), 2),
            "max": round(self.max_ms, 2),
        }


# ---------------------------------------------------------------------------
# Result-as-value
# ---------------------------------------------------------------------------
@dataclass
class StepResult:
    ok: bool
    status: Optional[int]
    latency: float
    http_version: Optional[str]
    error: Optional[str]          # transport exception class
    assert_ok: bool = True
    assert_msg: Optional[str] = None
    step: str = ""
    url: str = ""
    nbytes: int = 0


@dataclass
class Stats:
    total: int = 0
    success: int = 0
    failed: int = 0
    assert_failures: int = 0
    warmup_total: int = 0
    retries: int = 0
    hist: LatencyHistogram = field(default_factory=LatencyHistogram)
    versions: Counter = field(default_factory=Counter)
    status_counts: Counter = field(default_factory=Counter)
    http_errors: Counter = field(default_factory=Counter)
    transport_errors: Counter = field(default_factory=Counter)
    assert_errors: Counter = field(default_factory=Counter)
    per_step: dict = field(default_factory=dict)
    ts: dict = field(default_factory=dict)     # second -> {n, err, sum, max}
    bytes_downloaded: int = 0

    def record(self, r: StepResult, measured: bool = True) -> None:
        if not measured:
            self.warmup_total += 1
            return
        self.total += 1
        self.hist.add(r.latency)
        if r.http_version:
            self.versions[r.http_version] += 1
        self.bytes_downloaded += r.nbytes
        if r.ok:
            self.success += 1
        else:
            self.failed += 1
        if r.status is not None:
            self.status_counts[r.status] += 1
            if r.status >= 400:
                self.http_errors[r.status] += 1
        if r.error:
            self.transport_errors[r.error] += 1
        if not r.assert_ok:
            self.assert_failures += 1
            self.assert_errors[r.assert_msg or "assertion"] += 1
        ps = self.per_step.setdefault(r.step or "-", {"n": 0, "err": 0, "hist": LatencyHistogram()})
        ps["n"] += 1
        ps["hist"].add(r.latency)
        if not r.ok:
            ps["err"] += 1
        sec = int(time.monotonic() - _RUN_T0) if _RUN_T0 else 0
        b = self.ts.setdefault(sec, {"n": 0, "err": 0, "sum": 0.0, "max": 0.0})
        b["n"] += 1
        if not r.ok:
            b["err"] += 1
        ms = r.latency * 1000.0
        b["sum"] += ms
        if ms > b["max"]:
            b["max"] = ms


_RUN_T0 = 0.0


# ---------------------------------------------------------------------------
# Token bucket + Circuit breaker
# ---------------------------------------------------------------------------
class TokenBucket:
    def __init__(self, rate: float, burst: Optional[float] = None):
        self.rate = float(rate)
        self.capacity = float(burst) if burst else max(1.0, self.rate)
        self.tokens = self.capacity
        self.ts = time.monotonic()
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        while True:
            async with self._lock:
                now = time.monotonic()
                self.tokens = min(self.capacity, self.tokens + (now - self.ts) * self.rate)
                self.ts = now
                if self.tokens >= 1.0:
                    self.tokens -= 1.0
                    return
                wait = (1.0 - self.tokens) / self.rate
            await asyncio.sleep(wait)


class CircuitBreaker:
    def __init__(self, max_error_pct: float, window: float = 10.0, min_samples: int = 50):
        self.threshold = max_error_pct / 100.0
        self.window = window
        self.min_samples = min_samples
        self.samples: deque = deque()
        self.tripped = False
        self._lock = asyncio.Lock()

    async def observe(self, is_error: bool) -> bool:
        async with self._lock:
            now = time.monotonic()
            self.samples.append((now, is_error))
            cutoff = now - self.window
            while self.samples and self.samples[0][0] < cutoff:
                self.samples.popleft()
            if len(self.samples) >= self.min_samples:
                errors = sum(1 for _, e in self.samples if e)
                if errors / len(self.samples) >= self.threshold:
                    self.tripped = True
                    return True
        return False


# ---------------------------------------------------------------------------
# Templating: {{uuid}} {{timestamp}} {{random_int:a:b}} {{random_str:n}} {{var}}
# ---------------------------------------------------------------------------
_TPL_RE = re.compile(r"\{\{\s*([^}]+?)\s*\}\}")


def render(template: str, ctx: dict) -> str:
    if not isinstance(template, str) or "{{" not in template:
        return template

    def repl(m):
        expr = m.group(1).strip()
        if expr == "uuid":
            import uuid as _u
            return str(_u.uuid4())
        if expr == "timestamp":
            return str(int(time.time()))
        if expr.startswith("random_int:"):
            try:
                a, b = expr.split(":", 1)[1].split(":")
                return str(random.randint(int(a), int(b)))
            except Exception:
                return m.group(0)
        if expr.startswith("random_str:"):
            n = int(expr.split(":", 1)[1])
            return "".join(random.choices(string.ascii_letters + string.digits, k=n))
        if expr in ctx:
            return str(ctx[expr])
        return m.group(0)

    return _TPL_RE.sub(repl, template)


# ---------------------------------------------------------------------------
# Scenario model
# ---------------------------------------------------------------------------
@dataclass
class Step:
    name: str
    method: str = "GET"
    url: str = ""
    headers: dict = field(default_factory=dict)
    body: Optional[str] = None
    extract: dict = field(default_factory=dict)
    assert_spec: dict = field(default_factory=dict)


@dataclass
class Scenario:
    name: str
    steps: list


def load_scenario(path: str) -> Scenario:
    with open(path, "r", encoding="utf-8") as fh:
        data = json.load(fh)
    steps = []
    for s in data.get("steps", []):
        steps.append(Step(
            name=s.get("name", s.get("url", "step")),
            method=s.get("method", "GET").upper(),
            url=s.get("url", ""),
            headers=s.get("headers", {}) or {},
            body=s.get("body"),
            extract=s.get("extract", {}) or {},
            assert_spec=s.get("assert", {}) or {},
        ))
    if not steps:
        raise ValueError("scenario has no steps")
    return Scenario(name=data.get("name", os.path.basename(path)), steps=steps)


def default_scenario(args) -> Scenario:
    urls = []
    if args.url:
        urls.append(args.url.strip())
    if args.urls_file:
        with open(args.urls_file, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if line and not line.startswith("#"):
                    urls.append(line)
    if not urls:
        raise SystemExit("ERROR: provide --url, --urls-file, or --config")
    body = None
    if args.body_file:
        with open(args.body_file, "r", encoding="utf-8") as fh:
            body = fh.read()
    steps = [Step(name=f"url{i}", method=args.method, url=u,
                  headers={}, body=body) for i, u in enumerate(urls)]
    return Scenario(name="default", steps=steps)


# ---------------------------------------------------------------------------
# HTTP version normalization
# ---------------------------------------------------------------------------
def _norm_version(v: Optional[str]) -> Optional[str]:
    if not v:
        return None
    s = v.lower().replace(" ", "")
    if s in ("http/2", "http/2.0", "h2"):
        return "h2"
    if s in ("http/1.1", "http/1", "h1"):
        return "http/1.1"
    return v


# ---------------------------------------------------------------------------
# Engine
# ---------------------------------------------------------------------------
class LoadEngine:
    def __init__(self, args):
        self.args = args
        self.stats = Stats()
        self.stop = asyncio.Event()
        self.stop_reason = "completed"
        self._sem: Optional[asyncio.Semaphore] = None
        self._bucket: Optional[TokenBucket] = None
        self._breaker: Optional[CircuitBreaker] = None
        self._client: Optional[httpx.AsyncClient] = None
        self.scenario: Scenario = None
        self._static_headers: dict = {}

    # -- setup --
    def _build_client(self) -> httpx.AsyncClient:
        a = self.args
        limits = httpx.Limits(max_connections=a.concurrency,
                              max_keepalive_connections=(0 if a.no_keepalive else a.concurrency))
        timeout = httpx.Timeout(a.timeout, connect=a.timeout, read=a.timeout,
                                write=a.timeout, pool=a.timeout)
        h = {}
        for kv in (a.header or []):
            if ":" in kv:
                k, v = kv.split(":", 1)
                h[k.strip()] = v.strip()
        if a.bearer:
            h["Authorization"] = f"Bearer {a.bearer}"
        if a.basic:
            import base64
            h["Authorization"] = "Basic " + base64.b64encode(a.basic.encode()).decode()
        self._static_headers = h
        return httpx.AsyncClient(http2=True, verify=(not a.insecure),
                                 follow_redirects=a.follow, limits=limits, timeout=timeout)

    def _make_headers(self, step_headers: dict) -> dict:
        h = dict(self._static_headers)
        a = self.args
        h["User-Agent"] = random.choice(USER_AGENTS)
        h["Accept-Language"] = random.choice(ACCEPT_LANGUAGES)
        h["Accept"] = random.choice(ACCEPTS)
        if a.random_referer:
            h["Referer"] = random.choice(REFERERS)
        if a.cache_bust:
            h["Cache-Control"] = "no-cache, no-store, must-revalidate"
            h["Pragma"] = "no-cache"
        if a.no_keepalive:
            h["Connection"] = "close"
        if a.rotate_xff:
            h["X-Forwarded-For"] = _rand_ip()
        for k, v in (step_headers or {}).items():
            h[k] = v
        return h

    # -- one request with retries --
    async def _exec_step(self, step: Step, ctx: dict, measured: bool) -> StepResult:
        a = self.args
        url = render(step.url, ctx)
        if a.cache_bust:
            sep = "&" if "?" in url else "?"
            url = f"{url}{sep}_={int(time.time()*1000)}{_rand_hex(4)}"
        headers = self._make_headers(step.headers)
        headers = {k: render(v, ctx) for k, v in headers.items()}
        body = None
        if step.body is not None:
            body = render(step.body, ctx).encode()
        last: StepResult = None
        attempts = 1 + (a.retries or 0)
        for attempt in range(attempts):
            res = await self._do_request(a.method if not step.method else step.method,
                                         url, headers, body, a.timeout)
            res.step = step.name
            res.url = url
            if attempt > 0 and not res.error:
                break
            if attempt > 0 and res.error:
                self.stats.retries += 1
            last = res
            if not res.error:
                break
            await asyncio.sleep(min(2.0, 0.2 * (attempt + 1)))
        res = last
        # assertions
        ao, am = self._check_assert(step.assert_spec, res)
        res.assert_ok = ao
        res.assert_msg = am
        if not ao:
            res.ok = False
        # extraction
        if res.ok and step.extract:
            await self._extract(step.extract, res, ctx)
        return res

    async def _do_request(self, method, url, headers, body, timeout) -> StepResult:
        t0 = time.perf_counter()
        try:
            resp = await self._client.request(method, url, headers=headers,
                                              content=body, timeout=timeout)
            lat = time.perf_counter() - t0
            try:
                text = resp.text
            except Exception:
                text = ""
            nbytes = len(resp.content) if resp.content else 0
            status = resp.status_code
            ok = status < 400
            err = None if ok else f"HTTP_{status}"
            r = StepResult(ok, status, lat, _norm_version(resp.http_version), err)
            r._text = text       # stash for assertions (not serialized)
            r._headers = resp.headers
            r.nbytes = nbytes
            return r
        except httpx.TimeoutException as e:
            return StepResult(False, None, time.perf_counter() - t0, None, type(e).__name__)
        except Exception as e:
            return StepResult(False, None, time.perf_counter() - t0, None, type(e).__name__)

    def _check_assert(self, spec: dict, res: StepResult) -> tuple[bool, Optional[str]]:
        if not spec or res.status is None:
            return True, None
        text = getattr(res, "_text", "")
        if "status" in spec:
            allowed = spec["status"]
            if isinstance(allowed, int):
                allowed = [allowed]
            if res.status not in allowed:
                return False, f"status {res.status} not in {allowed}"
        if "body_contains" in spec and spec["body_contains"] not in text:
            return False, f"body missing substring {spec['body_contains']!r}"
        if "body_regex" in spec and not re.search(spec["body_regex"], text, re.S):
            return False, f"body !~ {spec['body_regex']!r}"
        if "max_ms" in spec and res.latency * 1000 > spec["max_ms"]:
            return False, f"latency > {spec['max_ms']}ms"
        return True, None

    async def _extract(self, spec: dict, res: StepResult, ctx: dict) -> None:
        text = getattr(res, "_text", "")
        jdata = None
        for key, rule in spec.items():
            try:
                if rule.startswith("json:"):
                    if jdata is None:
                        jdata = json.loads(text)
                    node = jdata
                    for part in rule[5:].split("."):
                        node = node[part]
                    ctx[key] = node
                elif rule.startswith("regex:"):
                    m = re.search(rule[6:], text, re.S)
                    if m:
                        ctx[key] = m.group(1) if m.groups() else m.group(0)
                elif rule.startswith("header:"):
                    hdrs = getattr(res, "_headers", {}) or {}
                    ctx[key] = hdrs.get(rule[7:])
                else:
                    ctx[key] = rule
            except Exception:
                pass

    # -- worker --
    async def _worker(self, index: int) -> None:
        a = self.args
        if a.ramp_up and a.ramp_up > 0:
            await asyncio.sleep(a.ramp_up * (index / max(1, a.concurrency)))
        ctx: dict = {}
        nsteps = len(self.scenario.steps)
        while not self.stop.is_set():
            if a.total and self.stats.total >= a.total:
                self._set_stop("total reached")
                break
            if self._bucket:
                await self._bucket.acquire()
            if self.stop.is_set():
                break
            async with self._sem:
                measured = self.stats.warmup_total + self.stats.total >= a.warmup
                # pick step(s): default scenario picks one random url; multi-step runs all
                if nsteps == 1 or a.iterate_steps:
                    step = random.choice(self.scenario.steps) if nsteps > 1 else self.scenario.steps[0]
                    res = await self._exec_step(step, ctx, measured)
                    self.stats.record(res, measured)
                    is_err = not res.ok
                else:
                    is_err = False
                    for step in self.scenario.steps:
                        res = await self._exec_step(step, ctx, measured)
                        self.stats.record(res, measured)
                        if not res.ok:
                            is_err = True
                            break
            if measured and self._breaker and await self._breaker.observe(is_err):
                self._set_stop(f"circuit breaker tripped (error rate >= {a.max_errors}%)")
                break
            if a.think_max and a.think_max > 0:
                await asyncio.sleep(random.uniform(a.think_min, a.think_max))

    def _set_stop(self, reason: str) -> None:
        if not self.stop.is_set():
            self.stop_reason = reason
            self.stop.set()

    async def _watchdog(self) -> None:
        a = self.args
        if a.duration:
            try:
                await asyncio.wait_for(self.stop.wait(), timeout=a.duration)
            except asyncio.TimeoutError:
                self._set_stop("duration elapsed")

    async def _dashboard(self) -> None:
        if not (self.args.live and sys.stdout.isatty()):
            return
        prev = 0
        t0 = time.perf_counter()
        try:
            while not self.stop.is_set():
                await asyncio.sleep(1.0)
                el = time.perf_counter() - t0
                rps = self.stats.total - prev
                prev = self.stats.total
                errpct = (self.stats.failed / self.stats.total * 100) if self.stats.total else 0
                p95 = self.stats.hist.percentile(0.95)
                spark = self._sparkline()
                out = (f"\r\033[2K[{el:5.0f}s] RPS={rps:<5} tot={self.stats.total:<7} "
                       f"err={errpct:4.1f}% p95={p95:6.1f}ms {spark}")
                sys.stdout.write(out)
                sys.stdout.flush()
            sys.stdout.write("\n")
        except asyncio.CancelledError:
            raise

    def _sparkline(self) -> str:
        blocks = "▁▂▃▄▅▆▇█"
        secs = sorted(self.stats.ts.keys())[-12:]
        vals = [self.stats.ts[s]["n"] for s in secs]
        if not vals or max(vals) == 0:
            return ""
        mx = max(vals)
        return "|" + "".join(blocks[min(7, int(v / mx * 7))] for v in vals)

    def _install_signals(self, loop) -> None:
        def handler(sig, *_):
            self._set_stop(f"signal {signal.Signals(sig).name}")
        for s in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(s, handler, s)
            except (NotImplementedError, RuntimeError):
                try:
                    signal.signal(s, lambda sl, fr: handler(sl))
                except Exception:
                    pass

    async def run(self) -> dict:
        global _RUN_T0
        a = self.args
        self.scenario = load_scenario(a.config) if a.config else default_scenario(a)
        self._sem = asyncio.Semaphore(a.concurrency)
        if a.rate and a.rate > 0:
            self._bucket = TokenBucket(a.rate, burst=a.rate)
        if a.max_errors and a.max_errors > 0:
            self._breaker = CircuitBreaker(a.max_errors, a.cb_window, a.cb_min_samples)
        self._client = self._build_client()

        print(f"loadtest.py v{VERSION}  —  scenario '{self.scenario.name}' "
              f"({len(self.scenario.steps)} step)")
        print(f"concurrency={a.concurrency} rate={a.rate or '∞'}/s duration={a.duration or '—'}s "
              f"total={a.total or '—'} ramp={a.ramp_up or 0}s keepalive={'off' if a.no_keepalive else 'on'}")
        print("Ctrl-C → graceful stop + summary\n")

        loop = asyncio.get_running_loop()
        self._install_signals(loop)
        _RUN_T0 = time.monotonic()
        t0 = time.perf_counter()
        dash = None
        try:
            async with asyncio.TaskGroup() as tg:
                for i in range(a.concurrency):
                    tg.create_task(self._worker(i))
                tg.create_task(self._watchdog())
                dash = tg.create_task(self._dashboard())
        finally:
            if dash:
                dash.cancel()
            await self._client.aclose()

        elapsed = time.perf_counter() - t0
        return self._summarize(elapsed)

    def _summarize(self, elapsed: float) -> dict:
        s = self.stats
        rps = s.total / elapsed if elapsed > 0 else 0.0
        p99 = s.hist.percentile(0.99)
        err_rate = (s.failed / s.total * 100) if s.total else 0.0
        sla_ok = True
        if self.args.sla_p99 and p99 > self.args.sla_p99:
            sla_ok = False
        if self.args.fail_on_error_rate and err_rate > self.args.fail_on_error_rate:
            sla_ok = False
        sm = {
            "tool": "loadtest.py", "version": VERSION,
            "generated": datetime.now(timezone.utc).isoformat(),
            "stop_reason": self.stop_reason, "scenario": self.scenario.name,
            "duration_seconds": round(elapsed, 3),
            "concurrency": self.args.concurrency, "rate_cap_rps": self.args.rate or None,
            "requests_total": s.total, "requests_success": s.success, "requests_failed": s.failed,
            "assert_failures": s.assert_failures, "retries": s.retries,
            "error_rate_pct": round(err_rate, 2),
            "throughput_rps": round(rps, 2),
            "bytes_downloaded": s.bytes_downloaded,
            "throughput_Bps": round(s.bytes_downloaded / elapsed, 1) if elapsed else 0,
            "latency_ms": s.hist.stats(),
            "http_versions": dict(s.versions),
            "status_codes": {str(k): v for k, v in sorted(s.status_counts.items())},
            "http_errors": {str(k): v for k, v in sorted(s.http_errors.items())},
            "transport_errors": dict(s.transport_errors.most_common()),
            "assert_errors": dict(s.assert_errors.most_common()),
            "per_step": {k: {"n": v["n"], "err": v["err"], "p95_ms": round(v["hist"].percentile(0.95), 2)}
                         for k, v in s.per_step.items()},
            "sla_ok": sla_ok,
            "timeseries": [{"t": k, "rps": v["n"], "err": v["err"],
                            "avg_ms": round(v["sum"] / v["n"], 1) if v["n"] else 0,
                            "max_ms": round(v["max"], 1)}
                           for k, v in sorted(s.ts.items())],
        }
        return sm


# ---------------------------------------------------------------------------
# Reporting
# ---------------------------------------------------------------------------
def print_human(sm: dict) -> None:
    b = "=" * 64
    print("\n" + b + "\n LOAD TEST SUMMARY\n" + b)
    print(f"  Stop reason      : {sm['stop_reason']}")
    print(f"  Duration         : {sm['duration_seconds']} s")
    print(f"  Requests         : {sm['requests_total']}  (ok={sm['requests_success']} "
          f"fail={sm['requests_failed']} assert_fail={sm['assert_failures']})")
    print(f"  Error rate       : {sm['error_rate_pct']}%")
    print(f"  Throughput       : {sm['throughput_rps']} req/s | {sm['throughput_Bps']} B/s")
    print(f"  Retries          : {sm['retries']}")
    lm = sm["latency_ms"]
    print(f"  Latency ms       : mean={lm['mean']} p50={lm['p50']} p90={lm['p90']} "
          f"p95={lm['p95']} p99={lm['p99']} max={lm['max']}")
    print("  Protocol         : " + (", ".join(f"{k}={v}" for k, v in sm["http_versions"].items()) or "n/a"))
    if sm["status_codes"]:
        print("  Status codes     : " + ", ".join(f"{k}:{v}" for k, v in sm["status_codes"].items()))
    if sm["transport_errors"]:
        print("  Transport errors : " + ", ".join(f"{k}:{v}" for k, v in sm["transport_errors"].items()))
    if sm["assert_errors"]:
        print("  Assertion fails  : " + ", ".join(f"{k}:{v}" for k, v in sm["assert_errors"].items()))
    if len(sm["per_step"]) > 1:
        print("  Per step         :")
        for k, v in sm["per_step"].items():
            print(f"      {k:18s} n={v['n']:<7} err={v['err']:<5} p95={v['p95_ms']}ms")
    print(f"  SLA gate         : {'PASS' if sm['sla_ok'] else 'BREACH'}")
    print(b)


def _svg_line(series: list, color: str, w=760, h=180, pad=34, label="") -> str:
    if not series:
        return f"<svg width='{w}' height='{h}'></svg>"
    ys = [p[1] for p in series]
    ymax = max(ys) or 1
    xs = [p[0] for p in series]
    xmin, xmax = min(xs), max(xs) or 1
    span = (xmax - xmin) or 1
    pts = []
    for x, y in series:
        px = pad + (x - xmin) / span * (w - 2 * pad)
        py = h - pad - (y / ymax) * (h - 2 * pad)
        pts.append(f"{px:.1f},{py:.1f}")
    poly = " ".join(pts)
    return (f"<svg width='{w}' height='{h}' viewBox='0 0 {w} {h}' class='chart'>"
            f"<rect width='{w}' height='{h}' fill='#0f1419'/>"
            f"<polyline fill='none' stroke='{color}' stroke-width='2' points='{poly}'/>"
            f"<text x='{pad}' y='18' fill='#8b98a5' font-size='12'>{ihtml.escape(label)} "
            f"(peak {ymax:.1f})</text></svg>")


def write_html(sm: dict, path: str) -> None:
    ts = sm["timeseries"]
    rps_series = [(r["t"], r["rps"]) for r in ts]
    lat_series = [(r["t"], r["avg_ms"]) for r in ts]
    err_series = [(r["t"], (r["err"] / r["rps"] * 100) if r["rps"] else 0) for r in ts]
    lm = sm["latency_ms"]
    rows_status = "".join(f"<tr><td>{k}</td><td>{v}</td></tr>" for k, v in sm["status_codes"].items())
    rows_step = "".join(
        f"<tr><td>{ihtml.escape(k)}</td><td>{v['n']}</td><td>{v['err']}</td><td>{v['p95_ms']}</td></tr>"
        for k, v in sm["per_step"].items())
    rows_ver = "".join(f"<tr><td>{k}</td><td>{v}</td></tr>" for k, v in sm["http_versions"].items())
    doc = f"""<!doctype html><html><head><meta charset='utf-8'>
<title>loadtest report — {ihtml.escape(sm['scenario'])}</title>
<style>
body{{background:#0b0f14;color:#d6e2ee;font-family:ui-monospace,Consolas,monospace;margin:24px}}
h1{{font-size:20px}} h2{{font-size:15px;color:#8b98a5;margin-top:26px}}
.grid{{display:flex;flex-wrap:wrap;gap:12px;margin:12px 0}}
.card{{background:#121923;border:1px solid #1f2b3a;border-radius:8px;padding:12px 16px;min-width:120px}}
.card .v{{font-size:22px;color:#4ea1ff}} .card .l{{font-size:11px;color:#8b98a5}}
table{{border-collapse:collapse;font-size:13px}} td,th{{border:1px solid #1f2b3a;padding:4px 10px}}
.chart{{border:1px solid #1f2b3a;border-radius:8px;margin:6px 0}}
.ok{{color:#3fb950}} .bad{{color:#f85149}}
</style></head><body>
<h1>🐇 loadtest.py v{VERSION} — {ihtml.escape(sm['scenario'])}</h1>
<div class='muted'>{sm['generated']} · stop: {ihtml.escape(str(sm['stop_reason']))} · {sm['duration_seconds']}s</div>
<div class='grid'>
 <div class='card'><div class='v'>{sm['requests_total']}</div><div class='l'>requests</div></div>
 <div class='card'><div class='v'>{sm['throughput_rps']}</div><div class='l'>req/s</div></div>
 <div class='card'><div class='v'>{sm['error_rate_pct']}%</div><div class='l'>error rate</div></div>
 <div class='card'><div class='v'>{lm['p50']}</div><div class='l'>p50 ms</div></div>
 <div class='card'><div class='v'>{lm['p95']}</div><div class='l'>p95 ms</div></div>
 <div class='card'><div class='v'>{lm['p99']}</div><div class='l'>p99 ms</div></div>
 <div class='card'><div class='v {'ok' if sm['sla_ok'] else 'bad'}'>{'PASS' if sm['sla_ok'] else 'BREACH'}</div><div class='l'>SLA</div></div>
</div>
<h2>Throughput (req/s over time)</h2>{_svg_line(rps_series, '#4ea1ff', label='req/s')}
<h2>Avg latency (ms over time)</h2>{_svg_line(lat_series, '#d29922', label='ms')}
<h2>Error rate (% over time)</h2>{_svg_line(err_series, '#f85149', label='% errors')}
<h2>Protocols</h2><table><tr><th>version</th><th>count</th></tr>{rows_ver}</table>
<h2>Status codes</h2><table><tr><th>code</th><th>count</th></tr>{rows_status}</table>
<h2>Per step</h2><table><tr><th>step</th><th>req</th><th>err</th><th>p95 ms</th></tr>{rows_step}</table>
</body></html>"""
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(doc)


def write_csv(sm: dict, path: str) -> None:
    import csv as _csv
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = _csv.writer(fh)
        w.writerow(["t_seconds", "rps", "errors", "avg_ms", "max_ms"])
        for r in sm["timeseries"]:
            w.writerow([r["t"], r["rps"], r["err"], r["avg_ms"], r["max_ms"]])


# ---------------------------------------------------------------------------
# Self-test: local server + built-in scenario (so buyers can validate instantly)
# ---------------------------------------------------------------------------
def _self_test_server():
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    import threading

    class H(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *a):
            pass

        def _send(self, code, body=b"ok", ctype="application/json"):
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path.startswith("/health"):
                self._send(200, b'{"status":"up","token":"tkn-' + _rand_hex(6).encode() + b'"}')
            elif self.path.startswith("/slow"):
                time.sleep(0.05)
                self._send(200, b'{"slow":true}')
            else:
                self._send(200, b'{"root":true}')

        def do_POST(self):
            ln = int(self.headers.get("Content-Length", "0"))
            self.rfile.read(ln)
            self._send(201, b'{"created":true,"access_token":"AT-123"}')

    srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, f"http://127.0.0.1:{srv.server_address[1]}"


def run_self_test(args) -> int:
    srv, base = _self_test_server()
    scen_path = os.path.join(os.environ.get("TEMP", "/tmp"), "lt_self_scenario.json")
    scenario = {
        "name": "self-test",
        "steps": [
            {"name": "health", "method": "GET", "url": base + "/health",
             "extract": {"tkn": "json:token"},
             "assert": {"status": 200, "body_contains": "up"}},
            {"name": "create", "method": "POST", "url": base + "/api?u={{random_int:1:9999}}&t={{tkn}}",
             "body": "{\"id\":\"{{uuid}}\"}", "headers": {"Content-Type": "application/json"},
             "assert": {"status": [200, 201], "body_contains": "created"}},
            {"name": "slow", "method": "GET", "url": base + "/slow", "assert": {"max_ms": 500}},
        ],
    }
    with open(scen_path, "w", encoding="utf-8") as fh:
        json.dump(scenario, fh)
    args.config = scen_path
    args.duration = args.duration or 4
    if args.concurrency == 100:      # keep the local demo light & meaningful
        args.concurrency = 8
    args.rate = args.rate or 0
    args.i_have_authorization = True
    try:
        sm = _run_engine(args)
        print_human(sm)
        html_path = os.path.join(os.environ.get("TEMP", "/tmp"), "lt_self_report.html")
        write_html(sm, html_path)
        print(f"\nHTML report (sample): {html_path}")
        print("SELF-TEST:", "PASS" if sm["requests_failed"] == 0 and sm["assert_failures"] == 0 else "REVIEW")
        return 0 if sm["requests_failed"] == 0 else 1
    finally:
        srv.shutdown()
        try:
            os.unlink(scen_path)
        except Exception:
            pass


def _run_engine(args) -> dict:
    eng = LoadEngine(args)
    return asyncio.run(eng.run())


# ---------------------------------------------------------------------------
# Authorization gate
# ---------------------------------------------------------------------------
def authorize(args) -> bool:
    if args.self_test:
        return True
    if args.i_have_authorization:
        return True
    interactive = bool(sys.stdin) and sys.stdin.isatty()
    if not interactive:
        sys.stderr.write(
            "\nThis tool must only be run against systems you OWN or have WRITTEN\n"
            "AUTHORIZATION to test. If that is true, re-run with --i-have-authorization.\n")
        return False
    print("\n⚠  Authorized-use gate")
    print("   Confirm you own or have written permission to load-test this target.")
    print(f"   Target(s): {args.url or args.urls_file or args.config}")
    try:
        ans = input("   Type 'yes' to proceed: ").strip().lower()
    except (EOFError, KeyboardInterrupt):
        print("\n   (no confirmation — aborting)")
        return False
    return ans == "yes"


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def parse_args(argv=None):
    p = argparse.ArgumentParser(prog="loadtest.py",
                                description="Professional async HTTP/2 load / capacity tester (authorized use).",
                                formatter_class=argparse.ArgumentDefaultsHelpFormatter)
    g = p.add_argument_group("target")
    g.add_argument("--url"); g.add_argument("--urls-file")
    g.add_argument("--method", default="GET", choices=["GET", "POST", "PUT", "DELETE", "PATCH"])
    g.add_argument("--body-file"); g.add_argument("--header", action="append", default=[], metavar="K:V")
    g.add_argument("--bearer"); g.add_argument("--basic", metavar="user:pass")
    g.add_argument("--follow", action="store_true"); g.add_argument("--insecure", action="store_true")
    g.add_argument("--config", help="Scenario JSON file (multi-step, extract + assert).")

    l = p.add_argument_group("load shape")
    l.add_argument("--concurrency", type=int, default=100)
    l.add_argument("--duration", type=float, default=0)
    l.add_argument("--total", type=int, default=0)
    l.add_argument("--rate", type=float, default=0, help="req/s token bucket (0=∞)")
    l.add_argument("--ramp-up", type=float, default=0, help="Linearly ramp concurrency over N seconds")
    l.add_argument("--think-min", type=float, default=0.0, help="Min think-time between iterations (s, realism)")
    l.add_argument("--think-max", type=float, default=0.0, help="Max think-time between iterations (s, realism)")
    l.add_argument("--timeout", type=float, default=10.0)
    l.add_argument("--retries", type=int, default=0)
    l.add_argument("--warmup", type=int, default=0, help="Requests excluded from stats")
    l.add_argument("--iterate-steps", action="store_true", help="Multi-step: random single step per iter (else run all steps)")
    l.add_argument("--no-keepalive", action="store_true")
    l.add_argument("--cache-bust", action="store_true")
    l.add_argument("--random-referer", action="store_true")
    l.add_argument("--rotate-xff", action="store_true")
    l.add_argument("--seed", type=int, default=0)

    s = p.add_argument_group("safety / SLA / output")
    s.add_argument("--max-errors", type=float, default=0, help="Circuit breaker error-rate %% threshold")
    s.add_argument("--cb-window", type=float, default=10.0)
    s.add_argument("--cb-min-samples", type=int, default=50)
    s.add_argument("--sla-p99", type=float, default=0, help="Fail (exit 3) if p99 ms exceeds this")
    s.add_argument("--fail-on-error-rate", type=float, default=0, help="Fail (exit 3) if error %% exceeds this")
    s.add_argument("--live", action="store_true", help="Live terminal dashboard (TTY)")
    s.add_argument("--json", action="store_true")
    s.add_argument("--out", help="Write JSON summary to file")
    s.add_argument("--html", help="Write self-contained HTML report")
    s.add_argument("--csv", help="Write per-second time-series CSV")
    s.add_argument("--i-have-authorization", action="store_true")
    s.add_argument("--self-test", action="store_true", help="Run against a local demo server")
    s.add_argument("--version", action="version", version=f"loadtest.py {VERSION}")
    return p.parse_args(argv)


# ---------------------------------------------------------------------------
# Interactive wizard (runs when launched with no CLI arguments)
# ---------------------------------------------------------------------------
_C = {"reset": "\033[0m", "b": "\033[1m", "dim": "\033[2m",
      "cy": "\033[36m", "gr": "\033[32m", "ye": "\033[33m", "rd": "\033[31m", "bl": "\033[34m"}


def _c(text, *styles):
    if not sys.stdout.isatty():
        return text
    return "".join(_C[s] for s in styles) + text + _C["reset"]


def _ask(text, default=None, cast=str, choices=None):
    while True:
        d = "" if default is None else f"  {_c(f'(default: {default})', 'dim')}"
        raw = input(f"  {_c('›', 'cy')} {text}{d}\n    ").strip()
        if raw == "":
            if default is None:
                print(_c("    (required)", "rd")); continue
            raw = str(default)
        if cast is not str:
            try:
                val = cast(raw)
            except Exception:
                print(_c(f"    (must be a {cast.__name__})", "rd")); continue
        else:
            val = raw
        if choices is not None and str(val) not in [str(c) for c in choices]:
            print(_c(f"    pick one of: {choices}", "rd")); continue
        return val


def _ask_yn(text, default=False):
    d = "Y/n" if default else "y/N"
    raw = _ask(f"{text} ({d})", default=("y" if default else "n")).strip().lower()
    return raw in ("y", "yes", "1", "true")


PRESETS = {
    "gentle":   dict(concurrency=20,  rate=20,   ramp_up=10, duration=30, think_max=0.3),
    "balanced": dict(concurrency=100, rate=200,  ramp_up=20, duration=60, think_max=0.0),
    "burst":    dict(concurrency=300, rate=1000, ramp_up=10, duration=30, think_max=0.0),
    "sweep":    dict(concurrency=400, rate=0,    ramp_up=60, duration=180, think_max=0.0),
}


def interactive_wizard():
    print(_c("\n  ╔══════════════════════════════════════════════════╗", "cy"))
    print(_c("  ║     loadtest.py v" + VERSION + "  —  interactive setup     ║", "cy"))
    print(_c("  ╚══════════════════════════════════════════════════╝\n", "cy"))
    print(_c("  Authorized use only: run against systems you own or have\n  written permission to test.\n", "rd"))

    args = parse_args([])

    print(_c("── Target ──", "b"))
    args.url = _ask("Target URL", cast=str)
    if not args.url.startswith("http"):
        args.url = "https://" + args.url
    args.method = _ask("HTTP method", default="GET", choices=["GET", "POST", "PUT", "DELETE", "PATCH"])
    if args.method != "GET":
        bf = _ask("Body file path (Enter to skip)", default="", cast=str)
        if bf:
            args.body_file = bf
    if _ask_yn("Use a multi-step scenario JSON instead? (--config)", default=False):
        args.config = _ask("Scenario JSON path", cast=str)

    print("\n" + _c("── Load profile ──", "b"))
    prof = _ask("Preset (gentle/balanced/burst/sweep/custom)", default="balanced",
                choices=["gentle", "balanced", "burst", "sweep", "custom"])
    if prof != "custom":
        for k, v in PRESETS[prof].items():
            setattr(args, k, v)
    args.concurrency = _ask("Concurrency", default=args.concurrency, cast=int)
    args.duration = _ask("Duration (seconds)", default=args.duration or 60, cast=float)
    args.rate = _ask("Rate cap req/s (0 = unlimited)", default=args.rate, cast=float)
    args.ramp_up = _ask("Ramp-up seconds (0 = instant)", default=args.ramp_up, cast=float)
    args.total = _ask("Max total requests (0 = use duration)", default=0, cast=int)

    print("\n" + _c("── Realism / anti-self-block (authorized origin testing) ──", "b"))
    args.cache_bust = _ask_yn("Cache-bust (force origin, bypass CDN cache)", default=True)
    args.random_referer = _ask_yn("Randomize Referer", default=True)
    args.rotate_xff = _ask_yn("Rotate X-Forwarded-For (avoid single-IP throttle)", default=False)
    args.think_max = _ask("Max think-time between iterations, seconds (0 = none)",
                          default=args.think_max, cast=float)
    if args.think_max and args.think_max > 0:
        args.think_min = _ask("Min think-time", default=round(args.think_max / 3, 2), cast=float)

    print("\n" + _c("── Connection / TLS ──", "b"))
    args.no_keepalive = _ask_yn("Fresh connection per request (no keep-alive)?", default=False)
    args.timeout = _ask("Per-request timeout (s)", default=args.timeout, cast=float)
    args.retries = _ask("Retries on transport error", default=args.retries, cast=int)
    args.warmup = _ask("Warmup requests (excluded from stats)", default=args.warmup, cast=int)
    args.insecure = _ask_yn("Skip TLS verification (for self-signed/broken certs)", default=False)
    args.follow = _ask_yn("Follow redirects", default=False)

    print("\n" + _c("── Safety / SLA ──", "b"))
    args.max_errors = _ask("Circuit breaker: stop if error %% exceeds (0 = off)", default=args.max_errors, cast=float)
    if args.max_errors:
        args.cb_window = _ask("  breaker window (s)", default=args.cb_window, cast=float)
    args.sla_p99 = _ask("SLA: fail if p99 ms exceeds (0 = off)", default=args.sla_p99, cast=float)
    args.fail_on_error_rate = _ask("SLA: fail if error %% exceeds (0 = off)", default=args.fail_on_error_rate, cast=float)

    print("\n" + _c("── Output ──", "b"))
    if _ask_yn("Write HTML report?", default=True):
        args.html = _ask("  HTML path", default="report.html")
    if _ask_yn("Write CSV time-series?", default=False):
        args.csv = _ask("  CSV path", default="ts.csv")
    if _ask_yn("Write JSON summary?", default=False):
        args.out = _ask("  JSON path", default="summary.json")
    args.live = True

    # confirmation
    print("\n" + _c("── Confirm ──", "b"))
    print(f"  target     : {args.url}" + (f"  (scenario: {args.config})" if args.config else ""))
    print(f"  load       : conc={args.concurrency} rate={args.rate or '∞'}/s dur={args.duration}s ramp={args.ramp_up}s")
    print(f"  realism    : cache_bust={args.cache_bust} referer={args.random_referer} xff={args.rotate_xff} think≤{args.think_max}s")
    print(f"  safety     : breaker={args.max_errors or 'off'}% sla_p99={args.sla_p99 or 'off'}ms")
    print(f"  tls        : verify={'off' if args.insecure else 'on'} keepalive={'off' if args.no_keepalive else 'on'}")
    if not _ask_yn("I own or have written authorization to test this target — proceed?", default=False):
        print(_c("\nAborted (authorization not confirmed).", "rd"))
        sys.exit(2)
    args.i_have_authorization = True
    print(_c("\n▶ Starting load test… (Ctrl-C = graceful stop + summary)\n", "gr"))
    return args


def main():
    if len(sys.argv) == 1:
        try:
            args = interactive_wizard()
        except (EOFError, KeyboardInterrupt):
            print("\n(aborted)")
            sys.exit(130)
    else:
        args = parse_args()
    if args.seed:
        random.seed(args.seed)
    if args.self_test:
        sys.exit(run_self_test(args))
    if not authorize(args):
        sys.exit(2)
    if not (args.duration or args.total):
        sys.stderr.write("ERROR: set --duration or --total\n")
        sys.exit(2)
    sm = _run_engine(args)
    if not args.json:
        print_human(sm)
    if args.json:
        print(json.dumps(sm, ensure_ascii=False, indent=2))
    if args.out:
        with open(args.out, "w", encoding="utf-8") as fh:
            json.dump(sm, fh, ensure_ascii=False, indent=2)
        print(f"JSON → {args.out}")
    if args.html:
        write_html(sm, args.html)
        print(f"HTML → {args.html}")
    if args.csv:
        write_csv(sm, args.csv)
        print(f"CSV  → {args.csv}")
    if not sm["sla_ok"]:
        sys.exit(3)
    sys.exit(0 if sm["requests_failed"] == 0 else 1)


if __name__ == "__main__":
    main()
