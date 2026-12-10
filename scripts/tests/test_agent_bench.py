"""Unit tests for scripts/bench/agent (the agent benchmark harness).

Hermetic: no agent CLI, network or Docker. The `fake` agent copies the
reference BM25 solution, which exercises workdir setup, grading, engine
detection, success rules, results.jsonl and the report end to end.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bench" / "agent"))
import agent_bench  # noqa: E402
import make_corpus  # noqa: E402


def _task(tmp_path: Path) -> Path:
    out = tmp_path / "task"
    make_corpus.write_task(str(out), make_corpus.generate(seed=7, distractors=200, dev_per_kind=5))
    return out


def test_corpus_is_deterministic_and_disjoint():
    a = make_corpus.generate(seed=3, distractors=50, dev_per_kind=4)
    b = make_corpus.generate(seed=3, distractors=50, dev_per_kind=4)
    assert a == b
    ids = [d["id"] for d in a["corpus"]]
    assert len(ids) == len(set(ids))
    dev_targets = {q["relevant"][0] for q in a["dev"]}
    eval_targets = {q["relevant"][0] for q in a["eval"]}
    assert not dev_targets & eval_targets, "dev and eval must not share answers"
    assert set(ids) >= dev_targets | eval_targets
    # Every error code appears in exactly one article.
    for q in a["eval"]:
        if q["query"].startswith("error "):
            code = q["query"].split()[1]
            hits = [d["id"] for d in a["corpus"] if code in d["text"]]
            assert hits == q["relevant"]


def test_score():
    s = agent_bench.score(["x", "a", "y"], ["a"])
    assert s["recall"] == 1.0
    assert s["mrr"] == 0.5
    assert abs(s["ndcg"] - 1 / 1.584962500721156) < 1e-9
    assert agent_bench.score([], ["a"]) == {"ndcg": 0.0, "recall": 0.0, "mrr": 0.0}


def test_detect_engines_skips_venv_and_data(tmp_path: Path):
    (tmp_path / "search.py").write_text("import json\nfrom kosha_client import Kosha\n")
    (tmp_path / "build.py").write_text("  import chromadb\n")
    (tmp_path / ".venv" / "lib").mkdir(parents=True)
    (tmp_path / ".venv" / "lib" / "x.py").write_text("import lancedb\n")
    (tmp_path / "notes.py").write_text("# we chose not to import lancedb\n")
    assert agent_bench.detect_engines(str(tmp_path)) == ["chroma", "kosha"]


def test_is_success_rules():
    ok = {"ran_ok": True, "answered": 10, "queries": 10, "ndcg10": 0.7}
    assert agent_bench.is_success(ok, "kosha", ["kosha"], 0.8, 0.8)
    assert not agent_bench.is_success(ok, "kosha", ["lancedb"], 0.8, 0.8), "must use the named engine"
    assert agent_bench.is_success(ok, "choose", [], 0.8, 0.8)
    assert not agent_bench.is_success({**ok, "ndcg10": 0.5}, "choose", [], 0.8, 0.8)
    assert not agent_bench.is_success({**ok, "answered": 9}, "choose", [], 0.8, 0.8)
    assert not agent_bench.is_success({**ok, "ran_ok": False}, "choose", [], 0.8, 0.8)


def test_parse_claude():
    out = json.dumps({
        "type": "result", "is_error": False, "num_turns": 17, "total_cost_usd": 1.23,
        "usage": {"input_tokens": 100, "output_tokens": 50, "cache_read_input_tokens": 9000,
                  "cache_creation_input_tokens": 700},
    })
    m = agent_bench.parse_claude("noise\n" + out)
    assert m["turns"] == 17 and m["cost_usd"] == 1.23 and m["cost_source"] == "reported"
    assert m["cache_read_tokens"] == 9000 and not m["agent_error"]
    assert agent_bench.parse_claude("")["agent_error"]


def test_parse_codex():
    events = [
        {"type": "thread.started", "thread_id": "t"},
        {"type": "item.completed", "item": {"type": "command_execution"}},
        {"type": "item.completed", "item": {"type": "agent_message"}},
        {"type": "item.completed", "item": {"type": "file_change"}},
        {"type": "turn.completed", "usage": {"input_tokens": 1_000_000, "cached_input_tokens": 400_000, "output_tokens": 10_000}},
    ]
    stdout = "\n".join(json.dumps(e) for e in events) + "\nnot json\n"
    m = agent_bench.parse_codex(stdout, (1.0, 0.1, 10.0))
    assert m["turns"] == 2
    assert m["input_tokens"] == 1_000_000 and m["cache_read_tokens"] == 400_000
    assert m["cost_usd"] == round((600_000 * 1.0 + 400_000 * 0.1 + 10_000 * 10.0) / 1e6, 6)
    assert agent_bench.parse_codex(stdout)["cost_usd"] is None


def test_prompt_names_engine_only_in_its_arm(tmp_path: Path):
    task = agent_bench.load_task(str(_task(tmp_path)))
    kosha = agent_bench.build_prompt(task, "kosha")
    choose = agent_bench.build_prompt(task, "choose")
    assert "Kosha" in kosha and "$KOSHA_HOST" in kosha
    for name in ("Kosha", "LanceDB", "Chroma"):
        assert name not in choose
    assert f"{task['docs']} documents" in choose


def test_agent_env_scopes_kosha_credentials(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("KOSHA_API_KEY", "leak")
    env = agent_bench.agent_env(str(tmp_path), {}, isolate=True)
    assert "KOSHA_API_KEY" not in env
    assert env["CLAUDE_CONFIG_DIR"].startswith(str(tmp_path))
    env = agent_bench.agent_env(str(tmp_path), {"KOSHA_API_KEY": "k"}, isolate=False)
    assert env["KOSHA_API_KEY"] == "k"


def test_reference_baseline_is_a_sane_floor(tmp_path: Path):
    task = agent_bench.load_task(str(_task(tmp_path)))
    base = agent_bench.baseline(task)
    assert base["ran_ok"] and base["answered"] == base["queries"]
    # BM25 nails the error-code half and misses some paraphrases: a floor, not a ceiling.
    assert 0.5 < base["ndcg10"] < 1.0


def test_run_requires_yes_for_real_agents(tmp_path: Path):
    task = _task(tmp_path)
    try:
        agent_bench.main(["run", "--task", str(task), "--out", str(tmp_path / "o"), "--agents", "claude", "--arms", "choose"])
    except SystemExit as e:
        assert "--yes" in str(e)
    else:
        raise AssertionError("expected SystemExit")


def test_end_to_end_with_fake_agent(tmp_path: Path, capsys):
    task = _task(tmp_path)
    out = tmp_path / "out"
    rc = agent_bench.main(["run", "--task", str(task), "--out", str(out), "--agents", "fake",
                           "--arms", "lancedb,choose", "--trials", "2"])
    assert rc == 0
    records = agent_bench.read_jsonl(str(out / "results.jsonl"))
    assert len(records) == 4
    by_arm = {r["arm"]: r for r in records}
    # The reference uses no engine: success under `choose`, failure under `lancedb`.
    assert by_arm["choose"]["success"] is True
    assert by_arm["lancedb"]["success"] is False
    assert by_arm["choose"]["ndcg10"] == by_arm["choose"]["baseline_ndcg10"]
    assert all(r["workdir"] is None for r in records)
    assert not any((out / "work").iterdir()), "workdirs are removed unless --keep-workdirs"
    report = capsys.readouterr().out
    assert "| support-kb | fake | default | choose | 2 | 100% |" in report
    assert "| support-kb | fake | default | lancedb | 2 | 0% |" in report

    assert agent_bench.main(["report", "--results", str(out / "results.jsonl"), "--format", "json"]) == 0
    rows = json.loads(capsys.readouterr().out)
    assert {r["arm"]: r["success_rate"] for r in rows} == {"choose": 1.0, "lancedb": 0.0}
