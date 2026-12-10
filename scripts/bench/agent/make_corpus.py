#!/usr/bin/env python3
"""Generate the built-in ``support-kb`` task for the agent benchmark.

A deterministic (seeded) support knowledge base for a family of fictional
products, with two kinds of queries whose answers are known exactly:

- keyword: an error code, which appears in exactly one article;
- paraphrase: a product name plus a symptom described in different words
  than the article uses, so pure keyword matching is not enough.

Output (a task directory, the format ``agent_bench.py`` reads):

    corpus.jsonl        {"id", "title", "text"}, one per line
    dev_queries.jsonl   {"qid", "query", "relevant": [ids]}; given to the agent
    eval_queries.jsonl  same shape; held out, used only for grading
    task.json           {"name", "description", "docs", "dev", "eval"}

Dev and eval queries never share a paraphrase, and the eval set uses
paraphrases the dev set does not, so tuning to the dev queries does not
leak the answers. Stdlib only.
"""

from __future__ import annotations

import argparse
import json
import os
import random

PRODUCTS = [
    "Atlas Sync", "Beacon Mail", "Cinder Notes", "Delta Drive", "Ember Chat",
    "Fjord Calendar", "Garnet Pay", "Harbor VPN", "Iris Photos", "Juniper CRM",
    "Kestrel Docs", "Lumen Board",
]

# (canonical phrasing used in the article, paraphrase for dev, paraphrase for eval)
SYMPTOMS = [
    ("the application hangs during export", "app freezes when exporting", "stuck forever while saving an export"),
    ("sign-in fails with an expired session", "cannot log in, session expired", "login rejected because my session timed out"),
    ("notifications are not delivered on mobile", "no push alerts on my phone", "phone never shows any alerts"),
    ("attachments larger than 25 MB are rejected", "big files won't attach", "upload refuses large attachments"),
    ("search returns stale results after an edit", "search shows old content after changes", "edited items still appear outdated in search"),
    ("the desktop client crashes on startup", "app closes immediately when launched", "program dies as soon as I open it"),
    ("two-factor codes are rejected as invalid", "2FA code not accepted", "authenticator code keeps failing"),
    ("sync stops when the laptop wakes from sleep", "syncing halts after resume from sleep", "after my computer sleeps nothing syncs"),
    ("dark mode resets to light after an update", "theme goes back to light after upgrading", "lost my dark theme after the new version"),
    ("calendar invites show the wrong time zone", "meeting times shifted by hours", "event times off because of timezone"),
    ("exported CSV files have garbled characters", "CSV export has broken accents", "weird symbols in the exported spreadsheet"),
    ("the browser extension cannot connect to the account", "extension won't link to my account", "add-on fails to reach my account"),
    ("payments are declined for international cards", "foreign credit card refused", "card from abroad gets declined"),
    ("shared links open a permission error", "people get access denied on my share link", "shared URL says not allowed"),
    ("the mobile app drains the battery quickly", "app eats my phone battery", "battery empties fast with the app installed"),
    ("deleted items reappear after a sync", "trash comes back after syncing", "things I removed keep coming back"),
    ("keyboard shortcuts stop working in full screen", "hotkeys dead in fullscreen mode", "shortcuts ignored when maximized"),
    ("images fail to load behind a corporate proxy", "pictures blank on office network proxy", "photos won't show through company proxy"),
    ("the free plan storage limit is reached early", "storage full sooner than the quota", "out of space before hitting the plan limit"),
    ("audio is out of sync with video in recordings", "sound lags behind the picture in recordings", "recording voice and video not lined up"),
    ("printing produces blank pages", "printer outputs empty sheets", "prints come out with nothing on them"),
    ("the account cannot be deleted from settings", "no way to remove my account", "delete account option does nothing"),
    ("webhooks are delivered twice", "duplicate webhook calls", "receiving every webhook event two times"),
    ("password reset emails never arrive", "reset password mail not received", "no email when I ask to reset my password"),
    ("the API returns rate limit errors under light load", "too many requests error with low traffic", "throttled by the API even at low volume"),
    ("offline edits are lost when reconnecting", "changes made offline disappear when back online", "work done without internet vanished"),
    ("screen reader skips the main menu", "accessibility reader ignores the menu", "VoiceOver does not read the navigation"),
    ("large imports time out after ten minutes", "big import fails with timeout", "importing lots of data stops after a while"),
    ("team members cannot see shared folders", "colleagues don't see the shared folder", "shared directory invisible to my team"),
    ("the installer fails on Apple silicon Macs", "can't install on M-series Mac", "setup errors out on ARM Mac"),
]

COMPONENTS = ["desktop client", "web app", "mobile app", "admin console", "sync service", "billing service"]
STEPS = [
    "clear the local cache from Settings and restart",
    "update to the latest release from the downloads page",
    "sign out on every device and sign back in",
    "disable conflicting browser extensions and retry",
    "re-authorize the integration from the admin console",
    "check the network allowlist for our service domains",
    "rebuild the search index from Settings > Advanced",
    "contact support with the diagnostic bundle attached",
]


def _article(rng: random.Random, doc_id: str, product: str, symptom: str, code: str) -> dict:
    component = rng.choice(COMPONENTS)
    steps = rng.sample(STEPS, 3)
    text = (
        f"Applies to {product} ({component}). Symptom: {symptom}. "
        f"The {component} logs error {code} when this happens. "
        f"Cause: a known issue in recent builds of {product}. "
        f"Resolution: {steps[0]}; if that does not help, {steps[1]}; "
        f"as a last resort, {steps[2]}."
    )
    return {"id": doc_id, "title": f"{product}: {symptom}", "text": text}


def _distractor(rng: random.Random, doc_id: str) -> dict:
    product = rng.choice(PRODUCTS)
    kind = rng.choice(["Release notes", "How-to", "Announcement"])
    feature = rng.choice(["export", "sign-in", "sync", "notifications", "search", "storage", "payments", "sharing"])
    text = (
        f"{kind} for {product}. This update improves {feature} reliability and "
        f"performance in the {rng.choice(COMPONENTS)}. {rng.choice(STEPS).capitalize()} "
        f"if you notice anything unusual after upgrading."
    )
    return {"id": doc_id, "title": f"{product} {kind.lower()}: {feature}", "text": text}


def generate(seed: int = 7, distractors: int = 600, dev_per_kind: int = 15) -> dict:
    """Return {"corpus", "dev", "eval", "task"} for the support-kb task."""
    rng = random.Random(seed)
    corpus: list[dict] = []
    articles: list[tuple[str, int, int, str]] = []  # (id, product_idx, symptom_idx, code)
    used_codes: set[str] = set()
    n = 0
    for p, product in enumerate(PRODUCTS):
        for s, (canonical, _, _) in enumerate(SYMPTOMS):
            n += 1
            code = f"E{rng.randrange(1000, 9999)}"
            while code in used_codes:
                code = f"E{rng.randrange(1000, 9999)}"
            used_codes.add(code)
            doc_id = f"kb-{n:04d}"
            corpus.append(_article(rng, doc_id, product, canonical, code))
            articles.append((doc_id, p, s, code))
    for _ in range(distractors):
        n += 1
        corpus.append(_distractor(rng, f"kb-{n:04d}"))
    rng.shuffle(corpus)

    picks = rng.sample(articles, 4 * dev_per_kind + 4 * dev_per_kind)
    dev_picks, eval_picks = picks[: 2 * dev_per_kind], picks[2 * dev_per_kind :]

    def queries(picked, which: int, prefix: str) -> list[dict]:
        out = []
        half = len(picked) // 2
        for i, (doc_id, p, s, code) in enumerate(picked):
            if i < half:
                q = f"error {code}"
            else:
                q = f"{PRODUCTS[p]} {SYMPTOMS[s][which]}"
            out.append({"qid": f"{prefix}{i + 1:03d}", "query": q, "relevant": [doc_id]})
        return out

    dev = queries(dev_picks, 1, "d")
    ev = queries(eval_picks, 2, "q")
    task = {
        "name": "support-kb",
        "description": "Support knowledge base: error-code lookups and paraphrased symptom queries.",
        "seed": seed,
        "docs": len(corpus),
        "dev": len(dev),
        "eval": len(ev),
    }
    return {"corpus": corpus, "dev": dev, "eval": ev, "task": task}


def write_task(out_dir: str, data: dict) -> None:
    os.makedirs(out_dir, exist_ok=True)
    for name, rows in (("corpus.jsonl", data["corpus"]), ("dev_queries.jsonl", data["dev"]), ("eval_queries.jsonl", data["eval"])):
        with open(os.path.join(out_dir, name), "w", encoding="utf-8") as f:
            for row in rows:
                f.write(json.dumps(row, ensure_ascii=False) + "\n")
    with open(os.path.join(out_dir, "task.json"), "w", encoding="utf-8") as f:
        json.dump(data["task"], f, indent=2)
        f.write("\n")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", required=True, help="task directory to write")
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--distractors", type=int, default=600)
    args = ap.parse_args(argv)
    data = generate(args.seed, args.distractors)
    write_task(args.out, data)
    t = data["task"]
    print(f"wrote {args.out}: {t['docs']} docs, {t['dev']} dev / {t['eval']} eval queries")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
