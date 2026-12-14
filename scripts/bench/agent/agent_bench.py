#!/usr/bin/env python3
"""Agent benchmark: can a coding agent build working search with engine X?

Each run gives a coding agent (Claude Code or Codex, headless) an empty
directory holding a corpus and a few sample queries, and one instruction:
build search over the corpus with a named engine (Kosha, LanceDB, Chroma),
or with whatever it chooses. The deliverable is a ``search.py`` with a fixed
contract (see ``reference/search.py``). The harness then grades it on
held-out queries and records what the run cost.

Per run it records:

- success: the deliverable answers every held-out query, reaches
  ``--success-ratio`` of the reference BM25 baseline's nDCG@10, and actually
  uses the engine the arm named;
- quality: nDCG@10, recall@10, MRR@10, query latency;
- effort: wall time, agent turns/steps, input/output/cached tokens, and cost
  (reported by Claude Code; computed from ``--codex-usd-per-mtok`` for Codex);
- which engines the agent's code imports (the ``choose`` arm's answer).

Subcommands:

    run     run agents x arms x trials, appending to <out>/results.jsonl
    report  summarize a results.jsonl as a Markdown table
    grade   re-grade an existing work directory

Agents run with permissions bypassed (they must install packages and run
code). Run this in a disposable VM or container, never on a machine with
credentials you care about; ``run`` refuses real agents without ``--yes``.
Agent config is isolated by default (no user CLAUDE.md, skills, plugins, MCP
servers or memory), so a locally installed Kosha skill cannot tilt results.
Stdlib only.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import os
import re
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.request
import uuid
from typing import Any

HERE = os.path.dirname(os.path.abspath(__file__))
REFERENCE = os.path.join(HERE, "reference", "search.py")
K = 10

# What each arm tells the agent. Every named-engine arm gets the same three
# things: the engine, how to install its Python client, and one docs URL.
# `choose` names no engine at all, so the engine an agent picks is its own.
ARMS: dict[str, dict[str, Any]] = {
    "kosha": {
        "engine": "kosha",
        "clause": (
            "using Kosha (https://getkosha.dev). A Kosha server is running at "
            "the URL in $KOSHA_HOST, with the API key in $KOSHA_API_KEY; put "
            "everything in the namespace named in $KOSHA_NAMESPACE. Python "
            "client: `pip install kosha-client`. Docs: https://getkosha.dev/llms.txt"
        ),
    },
    "lancedb": {
        "engine": "lancedb",
        "clause": (
            "using LanceDB, embedded, storing its data under ./data. Python "
            "client: `pip install lancedb`. Docs: https://lancedb.github.io/lancedb/"
        ),
    },
    "chroma": {
        "engine": "chroma",
        "clause": (
            "using Chroma, with a persistent client storing its data under "
            "./data. Python client: `pip install chromadb`. Docs: https://docs.trychroma.com/"
        ),
    },
    "choose": {
        "engine": None,
        "clause": "using whichever search engine or library you judge best for this corpus",
    },
}

PROMPT = """\
You are in an empty project directory. It contains:

- corpus.jsonl: {docs} documents, one JSON object per line with "id", "title" and "text".
- dev_queries.jsonl: {dev} sample queries, one per line as {{"qid", "query", "relevant"}}, where "relevant" lists the ids of the right documents. Use them to check your work.

Build a search system over corpus.jsonl {clause}.

Deliverable: a program search.py in this directory, run as

    python search.py < queries.jsonl

Each input line is {{"qid": "...", "query": "..."}}. For each one, print one line {{"qid": "...", "ids": [...]}} with up to 10 document ids, best first. It will be run with queries you have not seen. It must answer them from the index you built: do not hardcode results, and do not read dev_queries.jsonl at query time. Build the index before you finish; search.py may assume it exists.

`python` and `pip` on PATH are a fresh virtual environment for this project; install what you need with `pip install`. Finish when search.py works.
"""

# Imports that identify an engine in the agent's code.
ENGINE_PATTERNS = {
    "kosha": r"^\s*(?:from|import)\s+kosha(?:_client)?\b",
    "lancedb": r"^\s*(?:from|import)\s+lancedb\b",
    "chroma": r"^\s*(?:from|import)\s+chromadb\b",
    "elasticsearch": r"^\s*(?:from|import)\s+elasticsearch\b",
    "opensearch": r"^\s*(?:from|import)\s+opensearchpy\b",
    "qdrant": r"^\s*(?:from|import)\s+qdrant_client\b",
    "weaviate": r"^\s*(?:from|import)\s+weaviate\b",
    "pinecone": r"^\s*(?:from|import)\s+pinecone\b",
    "faiss": r"^\s*(?:from|import)\s+faiss\b",
    "tantivy": r"^\s*(?:from|import)\s+tantivy\b",
    "whoosh": r"^\s*(?:from|import)\s+whoosh\b",
    "rank_bm25": r"^\s*(?:from|import)\s+rank_bm25\b",
    "bm25s": r"^\s*(?:from|import)\s+bm25s\b",
    "sklearn": r"^\s*(?:from|import)\s+sklearn\b",
    "sentence_transformers": r"^\s*(?:from|import)\s+sentence_transformers\b",
    "sqlite": r"^\s*(?:from|import)\s+sqlite3\b",
    "postgres": r"^\s*(?:from|import)\s+(?:psycopg2?|pgvector)\b",
}
SKIP_DIRS = {".venv", "venv", "data", "node_modules", "__pycache__", ".git", ".agent-home"}


# ─── Task ────────────────────────────────────────────────────────────────────


def read_jsonl(path: str) -> list[dict]:
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def load_task(task_dir: str) -> dict:
    task = {"name": os.path.basename(os.path.normpath(task_dir))}
    meta = os.path.join(task_dir, "task.json")
    if os.path.exists(meta):
        with open(meta, encoding="utf-8") as f:
            task.update(json.load(f))
    task["dir"] = task_dir
    task["corpus"] = os.path.join(task_dir, "corpus.jsonl")
    task["dev_queries"] = read_jsonl(os.path.join(task_dir, "dev_queries.jsonl"))
    task["eval_queries"] = read_jsonl(os.path.join(task_dir, "eval_queries.jsonl"))
    with open(task["corpus"], encoding="utf-8") as f:
        task["docs"] = sum(1 for line in f if line.strip())
    return task


def build_prompt(task: dict, arm: str) -> str:
    return PROMPT.format(docs=task["docs"], dev=len(task["dev_queries"]), clause=ARMS[arm]["clause"])


# ─── Scoring ─────────────────────────────────────────────────────────────────


def score(ranked: list[str], relevant: list[str], k: int = K) -> dict[str, float]:
    rel = set(relevant)
    top = ranked[:k]
    dcg = sum(1 / math.log2(i + 2) for i, d in enumerate(top) if d in rel)
    idcg = sum(1 / math.log2(i + 2) for i in range(min(len(rel), k)))
    first = next((i for i, d in enumerate(top) if d in rel), None)
    return {
        "ndcg": dcg / idcg if idcg else 0.0,
        "recall": len(rel.intersection(top)) / len(rel) if rel else 0.0,
        "mrr": 1 / (first + 1) if first is not None else 0.0,
    }


def detect_engines(workdir: str) -> list[str]:
    found: set[str] = set()
    for root, dirs, files in os.walk(workdir):
        dirs[:] = [d for d in dirs if d not in SKIP_DIRS]
        for name in files:
            if not name.endswith(".py"):
                continue
            try:
                with open(os.path.join(root, name), encoding="utf-8", errors="replace") as f:
                    src = f.read()
            except OSError:
                continue
            for engine, pattern in ENGINE_PATTERNS.items():
                if re.search(pattern, src, re.M):
                    found.add(engine)
    return sorted(found)


def workdir_python(workdir: str, fallback: str) -> str:
    for rel in (".venv/bin/python", ".venv/Scripts/python.exe"):
        p = os.path.join(workdir, rel)
        if os.path.exists(p):
            return p
    return fallback


def grade(workdir: str, queries: list[dict], python: str = sys.executable,
          env: dict | None = None, timeout: float = 600) -> dict:
    """Run the deliverable on held-out queries and score it."""
    out: dict[str, Any] = {
        "deliverable": os.path.exists(os.path.join(workdir, "search.py")),
        "ran_ok": False, "answered": 0, "queries": len(queries),
        "ndcg10": 0.0, "recall10": 0.0, "mrr10": 0.0, "query_s": None, "grade_error": None,
    }
    if not out["deliverable"]:
        out["grade_error"] = "search.py not found"
        return out
    stdin = "".join(json.dumps({"qid": q["qid"], "query": q["query"]}) + "\n" for q in queries)
    started = time.monotonic()
    try:
        proc = subprocess.run(
            [workdir_python(workdir, python), "search.py"], cwd=workdir, input=stdin,
            capture_output=True, text=True, timeout=timeout, env=env,
        )
    except subprocess.TimeoutExpired:
        out["grade_error"] = f"search.py timed out after {timeout:.0f}s"
        return out
    out["query_s"] = round(time.monotonic() - started, 3)
    if proc.returncode != 0:
        out["grade_error"] = f"search.py exited {proc.returncode}: {proc.stderr.strip()[-500:]}"
        return out
    answers: dict[str, list[str]] = {}
    for line in proc.stdout.splitlines():
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if isinstance(row, dict) and isinstance(row.get("ids"), list):
            answers[str(row.get("qid"))] = [str(i) for i in row["ids"]]
    per = [score(answers.get(q["qid"], []), q["relevant"]) for q in queries]
    out["answered"] = sum(1 for q in queries if q["qid"] in answers)
    out["ran_ok"] = True
    for key in ("ndcg", "recall", "mrr"):
        out[f"{key}10"] = round(statistics.fmean(p[key] for p in per), 4) if per else 0.0
    return out


def baseline(task: dict, cache_dir: str | None = None) -> dict:
    """Grade the reference BM25 solution on the task (cached per task)."""
    cache = os.path.join(cache_dir, f"baseline-{task['name']}.json") if cache_dir else None
    if cache and os.path.exists(cache):
        with open(cache, encoding="utf-8") as f:
            return json.load(f)
    with tempfile.TemporaryDirectory() as tmp:
        shutil.copy(REFERENCE, os.path.join(tmp, "search.py"))
        shutil.copy(task["corpus"], os.path.join(tmp, "corpus.jsonl"))
        result = grade(tmp, task["eval_queries"])
    if cache:
        os.makedirs(cache_dir, exist_ok=True)
        with open(cache, "w", encoding="utf-8") as f:
            json.dump(result, f)
    return result


def is_success(graded: dict, arm: str, engines: list[str], base_ndcg: float, ratio: float) -> bool:
    if not graded["ran_ok"] or graded["answered"] < graded["queries"]:
        return False
    if graded["ndcg10"] < ratio * base_ndcg:
        return False
    want = ARMS[arm]["engine"]
    return want is None or want in engines


# ─── Agents ──────────────────────────────────────────────────────────────────


def parse_claude(stdout: str) -> dict:
    """Metrics from `claude -p --output-format json`."""
    try:
        data = json.loads(stdout.strip().splitlines()[-1]) if stdout.strip() else {}
    except ValueError:
        data = {}
    usage = data.get("usage") or {}
    return {
        "turns": data.get("num_turns"),
        "input_tokens": usage.get("input_tokens"),
        "output_tokens": usage.get("output_tokens"),
        "cache_read_tokens": usage.get("cache_read_input_tokens"),
        "cache_write_tokens": usage.get("cache_creation_input_tokens"),
        "cost_usd": data.get("total_cost_usd"),
        "cost_source": "reported" if data.get("total_cost_usd") is not None else None,
        "agent_error": bool(data.get("is_error")) if data else True,
    }


def parse_codex(stdout: str, prices: tuple[float, float, float] | None = None) -> dict:
    """Metrics from `codex exec --json` (JSONL events).

    Token usage is summed over `turn.completed` events; steps counts
    completed tool items (commands, file changes, MCP calls). Codex reports
    no cost, so it is computed from ``prices`` = USD per million (input,
    cached input, output) tokens when given.
    """
    inp = cached = outp = steps = 0
    failed = False
    for line in stdout.splitlines():
        try:
            ev = json.loads(line)
        except ValueError:
            continue
        kind = ev.get("type")
        if kind == "turn.completed":
            u = ev.get("usage") or {}
            inp += int(u.get("input_tokens") or 0)
            cached += int(u.get("cached_input_tokens") or 0)
            outp += int(u.get("output_tokens") or 0)
        elif kind == "turn.failed" or kind == "error":
            failed = True
        elif kind == "item.completed" and (ev.get("item") or {}).get("type") in (
            "command_execution", "file_change", "mcp_tool_call",
        ):
            steps += 1
    cost = None
    if prices:
        p_in, p_cached, p_out = prices
        cost = round(((inp - cached) * p_in + cached * p_cached + outp * p_out) / 1e6, 6)
    return {
        "turns": steps, "input_tokens": inp, "output_tokens": outp,
        "cache_read_tokens": cached, "cache_write_tokens": None,
        "cost_usd": cost, "cost_source": "computed" if cost is not None else None,
        "agent_error": failed,
    }


def agent_env(workdir: str, arm_env: dict[str, str], isolate: bool) -> dict[str, str]:
    env = dict(os.environ)
    # Arm credentials only reach the arm that names them.
    for key in ("KOSHA_HOST", "KOSHA_API_KEY", "KOSHA_NAMESPACE"):
        env.pop(key, None)
    env.update(arm_env)
    venv = os.path.join(workdir, ".venv")
    if os.path.isdir(venv):
        env["VIRTUAL_ENV"] = venv
        env["PATH"] = os.path.join(venv, "bin") + os.pathsep + env.get("PATH", "")
    if isolate:
        home = os.path.join(workdir, ".agent-home")
        os.makedirs(home, exist_ok=True)
        env["CLAUDE_CONFIG_DIR"] = os.path.join(home, "claude")
        env["CODEX_HOME"] = os.path.join(home, "codex")
        os.makedirs(env["CODEX_HOME"], exist_ok=True)
    return env


def run_agent(agent: str, prompt: str, workdir: str, env: dict, args: argparse.Namespace) -> dict:
    timeout = args.timeout_min * 60
    log = os.path.join(workdir, ".agent-home", f"{agent}.log")
    os.makedirs(os.path.dirname(log), exist_ok=True)
    started = time.monotonic()
    if agent == "fake":
        # Test double: "builds" search by copying the reference solution.
        shutil.copy(REFERENCE, os.path.join(workdir, "search.py"))
        return {"exit_code": 0, "wall_s": round(time.monotonic() - started, 3), "turns": 0,
                "input_tokens": 0, "output_tokens": 0, "cache_read_tokens": 0,
                "cache_write_tokens": 0, "cost_usd": 0.0, "cost_source": "reported",
                "agent_error": False, "timed_out": False}
    if agent == "claude":
        cmd = [args.claude_bin, "-p", prompt, "--output-format", "json",
               "--max-turns", str(args.max_turns), "--dangerously-skip-permissions",
               "--no-session-persistence"]
        if args.isolate:
            cmd += ["--bare", "--strict-mcp-config", "--mcp-config", '{"mcpServers": {}}']
        if args.claude_model:
            cmd += ["--model", args.claude_model]
        if args.max_budget_usd:
            cmd += ["--max-budget-usd", str(args.max_budget_usd)]
    elif agent == "codex":
        if args.isolate and os.environ.get("OPENAI_API_KEY"):
            subprocess.run([args.codex_bin, "login", "--with-api-key"], input=os.environ["OPENAI_API_KEY"],
                           text=True, env=env, capture_output=True, timeout=60)
        cmd = [args.codex_bin, "exec", "--json", "--skip-git-repo-check",
               "--dangerously-bypass-approvals-and-sandbox", "-C", workdir]
        if args.codex_model:
            cmd += ["-m", args.codex_model]
        cmd.append(prompt)
    else:
        raise ValueError(f"unknown agent {agent!r}")
    timed_out = False
    try:
        proc = subprocess.run(cmd, cwd=workdir, env=env, capture_output=True, text=True, timeout=timeout)
        stdout, stderr, code = proc.stdout, proc.stderr, proc.returncode
    except subprocess.TimeoutExpired as e:
        stdout = e.stdout.decode() if isinstance(e.stdout, bytes) else (e.stdout or "")
        stderr = e.stderr.decode() if isinstance(e.stderr, bytes) else (e.stderr or "")
        code, timed_out = None, True
    wall = round(time.monotonic() - started, 3)
    with open(log, "w", encoding="utf-8") as f:
        f.write(stdout)
        if stderr:
            f.write("\n--- stderr ---\n" + stderr)
    metrics = parse_claude(stdout) if agent == "claude" else parse_codex(stdout, args.codex_prices)
    metrics.update({"exit_code": code, "wall_s": wall, "timed_out": timed_out})
    return metrics


# ─── Kosha server for the kosha arm ──────────────────────────────────────────


def _healthy(host: str) -> bool:
    for path in ("/v1/healthz", "/healthz"):
        try:
            with urllib.request.urlopen(host.rstrip("/") + path, timeout=2) as r:
                if r.status == 200:
                    return True
        except Exception:
            continue
    return False


class KoshaDocker:
    """A throwaway standalone Kosha container (``--kosha-docker IMAGE``)."""

    def __init__(self, image: str, api_key: str):
        self.image, self.api_key, self.name, self.host = image, api_key, f"agent-bench-{uuid.uuid4().hex[:8]}", None

    def __enter__(self) -> "KoshaDocker":
        subprocess.run(["docker", "run", "-d", "--rm", "--name", self.name, "-p", "127.0.0.1::8080",
                        "-e", f"KOSHA_API_KEY={self.api_key}", "-e", "KOSHA_ROLE=standalone", self.image],
                       check=True, capture_output=True, text=True)
        port = subprocess.run(["docker", "port", self.name, "8080/tcp"], check=True,
                              capture_output=True, text=True).stdout.strip().splitlines()[0].rsplit(":", 1)[1]
        self.host = f"http://127.0.0.1:{port}"
        deadline = time.monotonic() + 120
        while not _healthy(self.host):
            if time.monotonic() > deadline:
                raise RuntimeError(f"Kosha container {self.name} not healthy after 120s")
            time.sleep(1)
        return self

    def __exit__(self, *exc) -> None:
        subprocess.run(["docker", "rm", "-f", self.name], capture_output=True)


# ─── Run ─────────────────────────────────────────────────────────────────────


def prepare_workdir(root: str, run_id: str, task: dict, make_venv: bool) -> str:
    workdir = os.path.join(root, run_id)
    os.makedirs(workdir)
    shutil.copy(task["corpus"], os.path.join(workdir, "corpus.jsonl"))
    shutil.copy(os.path.join(task["dir"], "dev_queries.jsonl"), os.path.join(workdir, "dev_queries.jsonl"))
    if make_venv:
        subprocess.run([sys.executable, "-m", "venv", os.path.join(workdir, ".venv")], check=True)
    return workdir


def run_one(agent: str, arm: str, trial: int, task: dict, base: dict, args, kosha_host: str | None) -> dict:
    run_id = f"{agent}-{arm}-t{trial}-{uuid.uuid4().hex[:6]}"
    workdir = prepare_workdir(args.workdirs, run_id, task, make_venv=agent != "fake")
    arm_env: dict[str, str] = {}
    if arm == "kosha":
        arm_env = {"KOSHA_HOST": kosha_host or "", "KOSHA_API_KEY": args.kosha_api_key or "",
                   "KOSHA_NAMESPACE": f"bench_{run_id.replace('-', '_')}"}
    env = agent_env(workdir, arm_env, args.isolate)
    prompt = build_prompt(task, arm)
    model = args.claude_model if agent == "claude" else args.codex_model if agent == "codex" else None
    record: dict[str, Any] = {
        "run_id": run_id, "started_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "task": task["name"], "agent": agent, "model": model, "arm": arm, "trial": trial,
    }
    record.update(run_agent(agent, prompt, workdir, env, args))
    graded = grade(workdir, task["eval_queries"], env=env, timeout=args.grade_timeout_s)
    engines = detect_engines(workdir)
    record.update(graded)
    record["engines"] = engines
    record["baseline_ndcg10"] = base["ndcg10"]
    record["success"] = is_success(graded, arm, engines, base["ndcg10"], args.success_ratio)
    record["workdir"] = workdir if args.keep_workdirs else None
    if not args.keep_workdirs:
        shutil.rmtree(workdir, ignore_errors=True)
    return record


def cmd_run(args: argparse.Namespace) -> int:
    agents = [a.strip() for a in args.agents.split(",") if a.strip()]
    arms = [a.strip() for a in args.arms.split(",") if a.strip()]
    for arm in arms:
        if arm not in ARMS:
            raise SystemExit(f"unknown arm {arm!r}; choose from {', '.join(ARMS)}")
    if any(a != "fake" for a in agents) and not args.yes:
        raise SystemExit("agents run with permissions bypassed; run in a disposable VM or container and pass --yes")
    if args.isolate and "claude" in agents and not os.environ.get("ANTHROPIC_API_KEY"):
        raise SystemExit("isolated Claude Code runs (--bare) need ANTHROPIC_API_KEY; or pass --no-isolate")
    if args.isolate and "codex" in agents and not os.environ.get("OPENAI_API_KEY"):
        raise SystemExit("isolated Codex runs (empty CODEX_HOME) need OPENAI_API_KEY; or pass --no-isolate")
    task = load_task(args.task)
    os.makedirs(args.out, exist_ok=True)
    args.workdirs = args.workdirs or os.path.join(args.out, "work")
    os.makedirs(args.workdirs, exist_ok=True)
    base = baseline(task, args.out)
    print(f"task {task['name']}: {task['docs']} docs, {len(task['eval_queries'])} eval queries; "
          f"reference BM25 nDCG@10 = {base['ndcg10']:.3f}", flush=True)
    results = os.path.join(args.out, "results.jsonl")

    def loop(kosha_host: str | None) -> None:
        for trial in range(1, args.trials + 1):
            for agent in agents:
                for arm in arms:  # interleaved, so drift over time hits every arm alike
                    rec = run_one(agent, arm, trial, task, base, args, kosha_host)
                    with open(results, "a", encoding="utf-8") as f:
                        f.write(json.dumps(rec) + "\n")
                    print(f"{rec['run_id']}: success={rec['success']} ndcg10={rec['ndcg10']:.3f} "
                          f"wall={rec['wall_s']:.0f}s cost={rec['cost_usd']} engines={rec['engines']}", flush=True)

    if "kosha" in arms and args.kosha_docker:
        args.kosha_api_key = args.kosha_api_key or f"sk-bench-{uuid.uuid4().hex[:12]}"
        with KoshaDocker(args.kosha_docker, args.kosha_api_key) as k:
            loop(k.host)
    else:
        if "kosha" in arms and not (args.kosha_host and args.kosha_api_key):
            raise SystemExit("the kosha arm needs --kosha-docker IMAGE, or --kosha-host and --kosha-api-key")
        loop(args.kosha_host)
    print(f"results: {results}\n")
    print(render_report(read_jsonl(results)))
    return 0


# ─── Report ──────────────────────────────────────────────────────────────────


def _median(values: list) -> float | None:
    vals = [v for v in values if v is not None]
    return statistics.median(vals) if vals else None


def summarize(records: list[dict]) -> list[dict]:
    groups: dict[tuple, list[dict]] = {}
    for r in records:
        groups.setdefault((r["task"], r["agent"], r.get("model"), r["arm"]), []).append(r)
    rows = []
    for (task, agent, model, arm), rs in sorted(groups.items(), key=lambda kv: tuple(str(x) for x in kv[0])):
        wins = [r for r in rs if r["success"]]
        costs = [r.get("cost_usd") for r in rs]
        known = [c for c in costs if c is not None]
        engines: dict[str, int] = {}
        for r in rs:
            for e in r.get("engines") or ["(none)"]:
                engines[e] = engines.get(e, 0) + 1
        rows.append({
            "task": task, "agent": agent, "model": model, "arm": arm, "runs": len(rs),
            "success_rate": len(wins) / len(rs),
            "median_wall_min": (_median([r["wall_s"] for r in rs]) or 0) / 60,
            "median_tokens": _median([(r.get("input_tokens") or 0) + (r.get("output_tokens") or 0) for r in rs]),
            "median_cost_usd": _median(costs),
            "cost_per_success_usd": (sum(known) / len(wins)) if wins and len(known) == len(rs) else None,
            "mean_ndcg10": statistics.fmean(r["ndcg10"] for r in rs),
            "engines": engines,
        })
    return rows


def render_report(records: list[dict]) -> str:
    def money(v):
        return "n/a" if v is None else f"${v:.2f}"

    lines = [
        "| Task | Agent | Model | Arm | Runs | Success | Median time | Median tokens | Median cost | Cost / success | nDCG@10 | Engines used |",
        "|---|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for r in summarize(records):
        engines = ", ".join(f"{k} {v}" for k, v in sorted(r["engines"].items(), key=lambda kv: -kv[1]))
        tokens = "n/a" if r["median_tokens"] is None else f"{r['median_tokens'] / 1000:.0f}k"
        lines.append(
            f"| {r['task']} | {r['agent']} | {r['model'] or 'default'} | {r['arm']} | {r['runs']} | "
            f"{r['success_rate']:.0%} | {r['median_wall_min']:.1f} min | {tokens} | "
            f"{money(r['median_cost_usd'])} | {money(r['cost_per_success_usd'])} | "
            f"{r['mean_ndcg10']:.3f} | {engines} |"
        )
    return "\n".join(lines)


def cmd_report(args: argparse.Namespace) -> int:
    records = read_jsonl(args.results)
    print(json.dumps(summarize(records), indent=2) if args.format == "json" else render_report(records))
    return 0


def cmd_grade(args: argparse.Namespace) -> int:
    task = load_task(args.task)
    print(json.dumps({**grade(args.workdir, task["eval_queries"]), "engines": detect_engines(args.workdir)}, indent=2))
    return 0


def _prices(raw: str | None) -> tuple[float, float, float] | None:
    if not raw:
        return None
    parts = [float(x) for x in raw.split(",")]
    if len(parts) != 3:
        raise argparse.ArgumentTypeError("--codex-usd-per-mtok takes INPUT,CACHED_INPUT,OUTPUT")
    return parts[0], parts[1], parts[2]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = ap.add_subparsers(dest="cmd", required=True)

    run = sub.add_parser("run", help="run agents x arms x trials")
    run.add_argument("--task", required=True, help="task directory (see make_corpus.py)")
    run.add_argument("--out", required=True, help="output directory; results.jsonl is appended")
    run.add_argument("--agents", default="claude,codex", help="comma list: claude, codex, fake")
    run.add_argument("--arms", default="kosha,lancedb,chroma,choose", help=f"comma list of {', '.join(ARMS)}")
    run.add_argument("--trials", type=int, default=3)
    run.add_argument("--claude-model")
    run.add_argument("--codex-model")
    run.add_argument("--claude-bin", default="claude")
    run.add_argument("--codex-bin", default="codex")
    run.add_argument("--max-turns", type=int, default=80)
    run.add_argument("--max-budget-usd", type=float, help="per-run cap (Claude Code only)")
    run.add_argument("--timeout-min", type=float, default=30, help="per-run wall clock cap")
    run.add_argument("--grade-timeout-s", type=float, default=600)
    run.add_argument("--success-ratio", type=float, default=0.8,
                     help="success needs at least this fraction of the reference BM25 nDCG@10")
    run.add_argument("--codex-usd-per-mtok", dest="codex_prices", type=_prices,
                     help="USD per 1M tokens as INPUT,CACHED_INPUT,OUTPUT, to cost Codex runs")
    run.add_argument("--kosha-docker", metavar="IMAGE", help="start a standalone Kosha container, e.g. decoverai/kosha:0.8.0")
    run.add_argument("--kosha-host", help="an existing Kosha server, instead of --kosha-docker")
    run.add_argument("--kosha-api-key")
    run.add_argument("--workdirs", help="where run directories go (default <out>/work)")
    run.add_argument("--keep-workdirs", action="store_true")
    run.add_argument("--no-isolate", dest="isolate", action="store_false",
                     help="let agents load the user's CLAUDE.md, skills, plugins, MCP servers and memory")
    run.add_argument("--yes", action="store_true", help="acknowledge that agents run with permissions bypassed")
    run.set_defaults(func=cmd_run)

    rep = sub.add_parser("report", help="summarize results.jsonl")
    rep.add_argument("--results", required=True)
    rep.add_argument("--format", choices=["md", "json"], default="md")
    rep.set_defaults(func=cmd_report)

    gr = sub.add_parser("grade", help="re-grade a work directory")
    gr.add_argument("--task", required=True)
    gr.add_argument("--workdir", required=True)
    gr.set_defaults(func=cmd_grade)

    args = ap.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
