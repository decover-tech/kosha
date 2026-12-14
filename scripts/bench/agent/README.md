# Agent benchmark

Can a coding agent build working search over a corpus with a given engine,
and what does it cost? This harness asks Claude Code or Codex, headless, to do
it with Kosha, LanceDB or Chroma (or an engine of its own choosing), grades the
result on held-out queries, and records success, time, tokens and cost.

It measures the whole loop an agent goes through: find the docs, install the
client, stand up an index, load the data, write the query path, and check the
results. Raw engine speed is covered by the other benchmarks in `scripts/bench`.

## Quick start

```bash
# 1. Make the task (deterministic; ~960 docs, 30 dev / 90 held-out queries)
python3 scripts/bench/agent/make_corpus.py --out /tmp/agent-bench/support-kb

# 2. Check the harness end to end, with no agent and no cost
python3 scripts/bench/agent/agent_bench.py run \
  --task /tmp/agent-bench/support-kb --out /tmp/agent-bench/dry \
  --agents fake --arms choose --trials 1

# 3. The real thing, in a disposable VM or container (see Safety)
export ANTHROPIC_API_KEY=... OPENAI_API_KEY=...
python3 scripts/bench/agent/agent_bench.py run --yes \
  --task /tmp/agent-bench/support-kb --out /tmp/agent-bench/run1 \
  --agents claude,codex --arms kosha,lancedb,chroma,choose --trials 5 \
  --kosha-docker decoverai/kosha:0.8.0 \
  --claude-model claude-sonnet-5-5 --max-budget-usd 5 \
  --codex-usd-per-mtok IN,CACHED_IN,OUT   # USD per 1M tokens, current list price

# Summarize (Markdown table, or --format json)
python3 scripts/bench/agent/agent_bench.py report --results /tmp/agent-bench/run1/results.jsonl
```

`run` appends to `<out>/results.jsonl`, so trials can be added in later
sessions and reported together. Each record holds the configuration (task,
agent, model, arm, trial), the agent's numbers (wall time, turns, input,
output and cached tokens, cost), the grade (nDCG@10, recall@10, MRR@10, query
time, errors), and the engines found in the agent's code.

## What a run is

1. A fresh directory gets `corpus.jsonl`, `dev_queries.jsonl` (with answers,
   for the agent to check itself against) and an empty `.venv`.
2. The agent gets one prompt (`PROMPT` and `ARMS` in `agent_bench.py`). Each
   named-engine arm says the same three things: the engine, its `pip` package,
   and one docs URL. The `choose` arm names no engine.
3. The agent must leave `search.py`: JSONL queries on stdin, JSONL top-10 ids
   on stdout. `reference/search.py` shows the contract.
4. The harness runs `search.py` on the held-out `eval_queries.jsonl`, which the
   agent never sees.

A run is a **success** when `search.py` answers every held-out query, reaches
`--success-ratio` (default 0.8) of the reference BM25 nDCG@10, and imports the
engine its arm named. The last rule stops an agent that gives up on the engine
and writes plain Python from scoring as a success for that engine.

Trials are interleaved (trial 1 of every arm, then trial 2, ...), so drift in
API latency or model behaviour over time affects every arm the same way.

## The task

`make_corpus.py` writes `support-kb`. It is a support knowledge base for 12
fictional products: 360 articles and 600 distractors such as release notes and
announcements, which reuse the same vocabulary. Half the queries are error
codes, where exact keyword matching wins. The other half describe a symptom
in words the article does not use. The paraphrases in the held-out set differ
from the dev ones, so tuning on the dev queries does not give away the answers.

The reference BM25 scores nDCG@10 1.00 on the error codes and 0.50 on the
paraphrases (0.75 overall), so the success bar is 0.60. An agent that adds
vectors or hybrid ranking can beat the reference.

Any directory with `corpus.jsonl`, `dev_queries.jsonl` and
`eval_queries.jsonl` in the same shape is a task, so you can bring your own
corpus. `task.json` is optional.

## Engines

| Arm | What the agent is given |
|---|---|
| `kosha` | `$KOSHA_HOST`, `$KOSHA_API_KEY`, `$KOSHA_NAMESPACE` (one namespace per run), `pip install kosha-client`, getkosha.dev/llms.txt |
| `lancedb` | embedded, data under `./data`, `pip install lancedb`, LanceDB docs |
| `chroma` | persistent client under `./data`, `pip install chromadb`, Chroma docs |
| `choose` | nothing: the engine the agent picks is the result |

For the `kosha` arm, `--kosha-docker IMAGE` starts one standalone container
for the session and removes it afterwards. `--kosha-host` and
`--kosha-api-key` point at an existing server instead. The other arms run
embedded, so no arm has to provision infrastructure. That matches how an agent
would start with each engine. Kosha credentials are removed from the
environment of every other arm.

## Cost and tokens

Claude Code reports `total_cost_usd` and token usage in its `--output-format
json` result. Codex reports tokens (`turn.completed` events in `--json`) but
not cost, so pass `--codex-usd-per-mtok INPUT,CACHED_INPUT,OUTPUT` at the
model's current list price to get one (`cost_source` is then `computed`).
`Cost / success` in the report is total spend divided by successful runs: the
price of one working search system.

## Fairness

- **Isolated config.** By default each run has its own `CLAUDE_CONFIG_DIR`
  and `CODEX_HOME`, and Claude runs with `--bare --strict-mcp-config`: no user
  CLAUDE.md, skills, plugins, hooks, memory or MCP servers. A Kosha MCP server
  or skill installed on the benchmark machine cannot help the Kosha arm.
  Isolation needs `ANTHROPIC_API_KEY` and `OPENAI_API_KEY`. `--no-isolate`
  turns it off, for example to measure the effect of a Kosha skill on purpose.
- **Same budget.** Every arm gets the same `--max-turns`, `--timeout-min` and
  `--max-budget-usd`.
- **Pinned versions.** Record the CLI versions (`claude --version`,
  `codex --version`), the model ids and the Kosha image tag with a published
  result. The agent installs the latest LanceDB and Chroma from PyPI at run
  time, so note the date too.
- **Variance.** Agents are not deterministic. Use at least 5 trials per cell
  before quoting a success rate, and report the run count next to it.

## Safety

Agents run with permissions bypassed (`--dangerously-skip-permissions`,
`--dangerously-bypass-approvals-and-sandbox`) because they have to install
packages and run code. Run the benchmark in a disposable VM or container with
no credentials other than the API keys it needs. `run` refuses real agents
without `--yes`. Work directories are deleted after grading unless you pass
`--keep-workdirs`. The agent's transcript is in `.agent-home/<agent>.log`
inside each kept directory.

## Tests

`scripts/tests/test_agent_bench.py` runs in CI. It covers the corpus,
scoring, output parsing for both CLIs, engine detection, the success rules
and a full `run` and `report` with the `fake` agent. It needs no agent,
network or Docker.
