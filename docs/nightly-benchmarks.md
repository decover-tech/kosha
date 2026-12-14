# Nightly benchmarks and Slack reporting

`nightly-benchmark.yml` runs daily at **00:00 PST (08:00 UTC)**, with no
interactive inputs. This is fixed Pacific Standard Time: it runs at 01:00 local
time when Pacific Daylight Time is in effect. GitHub may delay a scheduled run
when Actions is busy. The workflow runs on the default branch and benchmarks
the commit captured by that scheduled event.

The nightly entrypoint calls the existing `benchmark.yml`, using its existing
AWS benchmark VMs and shared `bench-vm` concurrency lock. Manual and nightly
benchmarks cannot operate on that stack simultaneously. No additional
self-hosted Actions runner is required; GitHub-hosted runners orchestrate the
benchmark on the existing AWS infrastructure.

Fixed nightly settings:

- Both BM25 and vector suites, snapshot restore mode, 10M BM25 documents.
- 8 target QPS, 300-second measured phases, query-driven warming, IDs-only hits.
- Vector recall check enabled; the other settings use the existing manual
  workflow defaults, which are checked against the reusable interface in CI.
- Existing benchmark gate and teardown policy: destroy after successful
  execution; failures before teardown can retain the VM for diagnosis. A gate
  failure can happen after teardown. Check the run logs before assuming the VM
  is still running. Persistent corpus/snapshot caches remain available.

The existing AWS and infra-repository credentials are reused. The nightly
workflow has no environment approval or input prompts. A failed run is reported,
not paused for an answer. Manual reruns are available through Actions if needed.

## One-time Slack setup

1. At https://api.slack.com/apps, create a **Kosha Benchmarks** app in the
   workspace containing `#kosha`, or use an approved existing bot.
2. Add the **`chat:write`** bot scope under OAuth & Permissions, then install
   the app to the workspace (reinstall if adding scopes to an existing app).
3. Invite the bot to `#kosha`: `/invite @Kosha Benchmarks`.
4. In the repository's **Settings → Secrets and variables → Actions**, add
   repository secret **`SLACK_BOT_TOKEN`** with the bot's `xoxb-` token.
   Do not commit it or paste it into chat. Workspace approval may be required
   to install a new Slack app.
5. Merge the workflows to the default branch. No daily user action is required.

The channel ID `C0CJ2BB735H` is configured in
`nightly-benchmark-report.yml`; it is not a secret. The reporter needs only the
Slack bot token, and the benchmark itself never receives it. The GitHub token
used to retrieve results has read-only contents/actions permissions.

A separate `workflow_run` completion workflow posts success, failure, timeout,
and cancellation outcomes, including when the benchmark never uploaded results.
It reports commit/run links, per-phase p50/p90/p99, requests/errors, and vector
recall. Missing or malformed results are called out; artifacts are parsed as
JSON data, never executed. The reporter checks out trusted default-branch code
and only reports runs from this repository's default branch. Logs and raw
results are linked in the message. Slack failures fail the reporting job visibly
rather than pretending delivery succeeded. Without the token, benchmarks can
run but Slack delivery fails with an explicit configuration error.

## Validation

```sh
python3 -m pip install PyYAML==6.0.2
python3 scripts/ci/test_nightly_benchmark_report.py
python3 scripts/ci/test_nightly_benchmark_workflows.py
actionlint -shellcheck= .github/workflows/benchmark.yml .github/workflows/nightly-benchmark*.yml
```

For a local message preview, use `nightly_benchmark_report.py --dry-run --event
<workflow-run-event.json> --results <downloaded-results-directory>`. Previewing
never posts to Slack. After setup, use **Run workflow** on `nightly-benchmark`
for an end-to-end test; it takes no inputs and provisions the normal benchmark
stack. Notifications follow completion, not the midnight start time.
