#!/usr/bin/env python3
"""Interactive look-ahead / search-as-you-type demo app backed by Kosha (#945).

Zero third-party dependencies (Python 3 standard library only). Spawns a local
`kosha-server` (or connects to an existing one), seeds a realistic restaurant
& menu catalog with both standard and `edge_ngram` analyzers, and serves a
live search-as-you-type web UI that exercises:

  * `POST /v1/namespaces/{ns}/search` with `match_bool_prefix` (exact & fuzzy,
    `max_expansions`, `prefix_expansions_truncated` badge)
  * `POST /v1/namespaces/{ns}/search` with `edge_ngram` index-time field
  * `POST /v1/namespaces/{ns}/search` with `match_phrase` (`last_as_prefix: true`)
  * `POST /v1/namespaces/{ns}/complete` (top-N weighted autocomplete dropdown)
  * `POST /opensearch/{idx}/_search` (OpenSearch-compatible `match_bool_prefix`)
  * Live unindexed-tail add (strong consistency without flushing)

Usage:
  python3 examples/typeahead-demo/app.py --spawn target/release/kosha-server
  python3 examples/typeahead-demo/app.py --host http://127.0.0.1:8080 --api-key sk-kosha-dev
  python3 examples/typeahead-demo/app.py --spawn target/release/kosha-server --self-test
"""

from __future__ import annotations

import argparse
import http.server
import json
import os
import random
import shutil
import socketserver
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Optional, Tuple


# ── Synthetic DineTap-style catalog ─────────────────────────────────────────

CURATED_ITEMS: List[Tuple[str, str, str, str, float, float]] = [
    ("Spicy Tonkotsu Ramen", "Rich 18-hour pork bone broth with chili oil, chashu, ajitama egg, and scallions", "japanese", "SoHo", 19.5, 98.0),
    ("Spicy Miso Ramen", "Fermented red miso broth, crispy ground pork, sweet corn, and garlic chili crisp", "japanese", "East Village", 18.5, 92.0),
    ("Black Garlic Tonkotsu Ramen", "Charred black garlic mayu oil over silky pork broth and wavy noodles", "japanese", "Midtown", 20.0, 88.0),
    ("Yuzu Shio Ramen", "Light chicken and dashi clear broth brightened with fresh yuzu peel", "japanese", "West Village", 18.0, 84.0),
    ("Crispy Pork Katsu Curry", "Panko-crusted Berkshire pork cutlet over Japanese curry and steamed rice", "japanese", "Midtown", 21.0, 91.0),
    ("Salmon Aburi Oshi Sushi", "Flame-seared pressed salmon sushi with jalapeno slice and yuzu kosho", "japanese", "SoHo", 17.5, 89.0),
    ("Truffle Mushroom Risotto", "Carnaroli rice slowly simmered with porcini, parmigiano, and shaved black truffle", "italian", "West Village", 28.0, 96.0),
    ("Spicy Vodka Rigatoni", "Calabrian chili tomato cream sauce with basil, shallots, and aged pecorino", "italian", "SoHo", 24.0, 97.0),
    ("Cacio e Pepe Tonnarelli", "Fresh thick-cut pasta tossed with toasted Tellicherry black pepper and pecorino", "italian", "West Village", 23.0, 94.0),
    ("Burrata Margherita Pizza", "Wood-fired sourdough crust, San Marzano tomatoes, creamy burrata, and basil", "italian", "Brooklyn", 22.0, 95.0),
    ("Café Crème Brûlée", "Espresso-infused Madagascar vanilla custard under caramelized raw sugar crust", "french", "SoHo", 13.0, 93.0),
    ("Crêpe Suzette Flambée", "Delicate butter crepes glazed in Grand Marnier orange caramel", "french", "Upper East Side", 15.0, 82.0),
    ("Steak Frites Béarnaise", "Chargrilled hanger steak with hand-cut twice-fried pommes frites and tarragon sauce", "french", "West Village", 34.0, 90.0),
    ("Duck Confit Cassoulet", "Slow-braised duck leg baked with Tarbais white beans and garlic breadcrumbs", "french", "Brooklyn", 31.0, 81.0),
    ("Smoky Al Pastor Tacos", "Spit-roasted pork with charred pineapple, cilantro, and salsa verde on heirloom corn", "mexican", "Lower East Side", 15.0, 95.5),
    ("Jalapeño Queso Fundido", "Bubbling Oaxaca cheese baked with roasted jalapenos, chorizo, and warm tortillas", "mexican", "East Village", 14.0, 86.0),
    ("Birria Consommé Quesatacos", "Slow-braised beef birria folded in crispy dipped tortillas with rich dipping broth", "mexican", "Brooklyn", 17.0, 94.5),
    ("Pad See Ew Beef", "Wok-charred wide rice noodles with Chinese broccoli, sweet soy, and tender beef", "thai", "Hell's Kitchen", 18.0, 91.5),
    ("Crispy Basil Pad Kra Pao", "Spicy wok-fried minced chicken with holy basil, Thai chilies, and fried duck egg", "thai", "East Village", 19.0, 93.5),
    ("Khao Soi Chiang Mai", "Northern Thai coconut curry noodle soup topped with crispy egg noodles and pickled mustard", "thai", "Queens", 18.5, 92.5),
    ("Butter Chicken Masala", "Tandoori chicken simmered in velvety fenugreek tomato cream with garlic naan", "indian", "Murray Hill", 22.0, 96.5),
    ("Lamb Rogan Josh", "Kashmiri braised lamb shoulder with cardamom, fennel, and saffron basmati rice", "indian", "Midtown", 25.0, 87.0),
    ("Crispy Masala Dosa", "Fermented rice-lentil crepe stuffed with spiced potatoes, sambar, and coconut chutney", "indian", "Queens", 14.5, 90.5),
    ("Kimchi Pork Belly Fried Rice", "Caramelized aged kimchi, crispy pork belly, gochujang butter, and runny fried egg", "korean", "Koreatown", 19.0, 94.0),
    ("Spicy Tteokbokki Rose", "Chewy rice cakes in creamy gochujang tomato sauce with fish cakes and mozzarella", "korean", "Koreatown", 16.5, 89.5),
    ("Double Smash Cheeseburger", "Lacy-edged dry-aged beef patties, American cheese, house pickles, and caramelized onions", "american", "West Village", 18.0, 97.5),
    ("Hot Honey Fried Chicken Sandwich", "Buttermilk fried thigh glazed with habanero honey and dill pickle slaw on brioche", "american", "Brooklyn", 17.0, 95.0),
    ("Pistachio Baklava Croissant", "Twice-baked laminated croissant filled with roasted pistachio frangipane and orange blossom", "bakery", "SoHo", 8.5, 96.0),
    ("Matcha Basque Cheesecake", "Caramelized Uji matcha burnt cheesecake with molten creamy center", "bakery", "East Village", 11.0, 93.0),
    ("Cardamom Morning Bun", "Flaky laminated brioche swirled with freshly ground green cardamom and demerara sugar", "bakery", "Brooklyn", 7.0, 91.0),
]

ADJECTIVES = [
    "Spicy", "Crispy", "Smoky", "Roasted", "Grilled", "Braised", "Truffle", "Garlic",
    "Sesame", "Ginger", "Honey", "Savory", "Creamy", "Charred", "Golden", "Wild",
    "House", "Sweet", "Tangy", "Seared", "Herbed", "Caramelized", "Black Pepper", "Yuzu",
]
PROTEINS = [
    "Chicken", "Pork Belly", "Salmon", "Tofu", "Short Rib", "Shrimp", "Lamb", "Duck",
    "Mushroom", "Brisket", "Tuna", "Cauliflower", "Eggplant", "Scallop", "Crab", "Wagyu",
]
DISHES = [
    "Ramen", "Risotto", "Ravioli", "Tacos", "Curry", "Sushi Roll", "Udon", "Soba",
    "Dumplings", "Gyoza", "Pizza", "Pasta", "Noodles", "Salad", "Sandwich", "Rice Bowl",
    "Katsu", "Biryani", "Pho", "Tartine", "Croissant", "Cheesecake", "Skewers", "Stew",
]
CUISINES = [
    "japanese", "italian", "french", "mexican", "thai", "indian", "korean", "american", "bakery",
]
NEIGHBORHOODS = [
    "SoHo", "East Village", "West Village", "Midtown", "Brooklyn",
    "Lower East Side", "Koreatown", "Queens", "Hell's Kitchen", "Upper East Side",
]
NOTES = [
    "finished with toasted sesame and scallion oil",
    "served piping hot with house chili crisp",
    "slow-simmered for deep umami richness",
    "prepared over hardwood charcoal flame",
    "paired with pickled seasonal market vegetables",
    "drizzled with cold-pressed olive oil and sea salt",
    "topped with crispy shallots and fresh herbs",
    "made fresh to order with organic local ingredients",
]


def build_catalog(total_docs: int) -> List[Dict[str, Any]]:
    docs: List[Dict[str, Any]] = []
    for idx, (name, desc, cuisine, hood, price, pop) in enumerate(CURATED_ITEMS):
        docs.append(_make_doc(f"curated-{idx + 1}", name, desc, cuisine, hood, price, pop))

    rng = random.Random(945)
    remaining = max(0, total_docs - len(docs))
    for i in range(remaining):
        adj = rng.choice(ADJECTIVES)
        prot = rng.choice(PROTEINS)
        dish = rng.choice(DISHES)
        cuisine = rng.choice(CUISINES)
        hood = rng.choice(NEIGHBORHOODS)
        note = rng.choice(NOTES)
        name = f"{adj} {prot} {dish}"
        desc = f"{name} ({cuisine} kitchen, {hood}) — {note}."
        price = round(rng.uniform(8.0, 38.0), 2)
        pop = round(10.0 + 75.0 * (rng.random() ** 2), 1)
        docs.append(_make_doc(f"item-{i + 1}", name, desc, cuisine, hood, price, pop))
    return docs


def _make_doc(
    doc_id: str,
    name: str,
    desc: str,
    cuisine: str,
    neighborhood: str,
    price: float,
    popularity: float,
) -> Dict[str, Any]:
    return {
        "id": doc_id,
        "fields": [
            {"name": "title", "field_type": "Text", "value": name},
            {"name": "title_edge", "field_type": "Text", "value": name},
            {"name": "description", "field_type": "Text", "value": desc},
            {"name": "suggest", "field_type": "Keyword", "value": name},
            {"name": "cuisine", "field_type": "Keyword", "value": cuisine},
            {"name": "neighborhood", "field_type": "Keyword", "value": neighborhood},
            {"name": "price", "field_type": "Float", "value": str(price)},
            {"name": "popularity", "field_type": "Float", "value": str(popularity)},
        ],
    }


# ── Kosha HTTP client (stdlib only) ─────────────────────────────────────────


class KoshaHTTP:
    def __init__(self, host: str, api_key: str, namespace: str):
        self.host = host.rstrip("/")
        self.api_key = api_key
        self.ns = namespace

    def call(
        self, method: str, path: str, body: Optional[Dict[str, Any]] = None, timeout: float = 30.0
    ) -> Tuple[int, Any, float]:
        data = json.dumps(body).encode("utf-8") if body is not None else None
        req = urllib.request.Request(self.host + path, data=data, method=method)
        if self.api_key:
            req.add_header("Authorization", f"Bearer {self.api_key}")
        req.add_header("Content-Type", "application/json")
        t0 = time.perf_counter()
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                raw = resp.read()
                return resp.status, json.loads(raw or b"null"), elapsed_ms
        except urllib.error.HTTPError as e:
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            raw = e.read()
            try:
                return e.code, json.loads(raw), elapsed_ms
            except ValueError:
                return e.code, {"error": raw.decode("utf-8", errors="replace")}, elapsed_ms

    def wait_ready(self, timeout: float = 30.0) -> None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                with urllib.request.urlopen(self.host + "/v1/readyz", timeout=2) as r:
                    if r.status == 200:
                        return
            except Exception:
                pass
            time.sleep(0.15)
        raise RuntimeError(f"kosha-server at {self.host} did not become ready within {timeout}s")

    def seed(self, total_docs: int) -> Dict[str, Any]:
        t0 = time.perf_counter()
        # Recreate clean namespace if it already exists.
        self.call("DELETE", f"/v1/namespaces/{self.ns}")
        st, out, _ = self.call(
            "POST",
            "/v1/namespaces",
            {
                "namespace": self.ns,
                "schema": {
                    "fields": {
                        "title": {"analyzer": ["standard@2", "asciifolding"]},
                        "title_edge": {
                            "analyzer": ["standard@2", "asciifolding", "edge_ngram:1:15"]
                        },
                        "description": {"analyzer": ["standard@2", "asciifolding"]},
                    },
                    "default_analyzer": ["standard@2", "asciifolding"],
                },
            },
        )
        if st not in (200, 201):
            raise RuntimeError(f"create namespace failed ({st}): {out}")

        docs = build_catalog(total_docs)
        for i in range(0, len(docs), 500):
            st, out, _ = self.call(
                "POST", f"/v1/namespaces/{self.ns}/documents", {"documents": docs[i : i + 500]}
            )
            if st != 200:
                raise RuntimeError(f"index batch failed ({st}): {out}")

        st, out, _ = self.call("POST", f"/v1/namespaces/{self.ns}/flush", {})
        if st != 200:
            raise RuntimeError(f"flush failed ({st}): {out}")

        elapsed = time.perf_counter() - t0
        return {"docs": len(docs), "elapsed_s": round(elapsed, 2)}


class SpawnedKosha:
    def __init__(self, binary: str, port: int, api_key: str):
        self.binary = os.path.abspath(binary)
        self.port = port
        self.api_key = api_key
        self.tmpdir = tempfile.mkdtemp(prefix="kosha-typeahead-demo-")
        self.proc: Optional[subprocess.Popen] = None
        self.log_file = None

    def start(self) -> None:
        env = os.environ.copy()
        env.update(
            {
                "KOSHA_DATA_DIR": os.path.join(self.tmpdir, "data"),
                "KOSHA_HTTP_PORT": str(self.port),
                "KOSHA_API_KEY": self.api_key,
                "KOSHA_ADMIN_API_KEY": "sk-demo-admin",
                "KOSHA_FILTERS_WRITE_VERSION": "2",
                "KOSHA_FLUSH_THRESHOLD": "1000000",
                "KOSHA_FLUSH_MAX_AGE_MS": "0",
                "KOSHA_COMPACTION_INTERVAL_MS": "0",
                "RUST_LOG": "warn",
            }
        )
        self.log_file = open(os.path.join(self.tmpdir, "kosha-server.log"), "ab")
        self.proc = subprocess.Popen(
            [self.binary],
            env=env,
            cwd=self.tmpdir,
            stdout=self.log_file,
            stderr=subprocess.STDOUT,
        )

    def stop(self) -> None:
        if self.proc is not None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
            self.proc = None
        if self.log_file is not None:
            self.log_file.close()
            self.log_file = None
        shutil.rmtree(self.tmpdir, ignore_errors=True)


# ── Single-page HTML UI ─────────────────────────────────────────────────────

HTML_PAGE = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>Kosha Type-Ahead Demo (#945)</title>
<style>
  :root {
    --bg: #0d1117; --surface: #161b22; --surface2: #1f2630; --border: #30363d;
    --text: #e6edf3; --muted: #8b949e; --accent: #58a6ff; --green: #3fb950;
    --amber: #d29922; --red: #f85149; --purple: #bc8cff;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
    background: var(--bg); color: var(--text); line-height: 1.45;
  }
  .wrap { max-width: 1080px; margin: 0 auto; padding: 28px 20px 60px; }
  header { display: flex; justify-content: space-between; align-items: baseline; flex-wrap: wrap; gap: 12px; margin-bottom: 20px; }
  h1 { margin: 0; font-size: 22px; font-weight: 650; letter-spacing: -0.02em; }
  .subtitle { color: var(--muted); font-size: 13px; }
  .badge {
    display: inline-flex; align-items: center; gap: 6px; padding: 3px 9px;
    border-radius: 999px; font-size: 12px; font-weight: 550; border: 1px solid var(--border);
    background: var(--surface); color: var(--muted);
  }
  .badge.ok { color: var(--green); border-color: rgba(63,185,80,.35); background: rgba(63,185,80,.08); }
  .badge.warn { color: var(--amber); border-color: rgba(210,153,34,.45); background: rgba(210,153,34,.12); }
  .badge.accent { color: var(--accent); border-color: rgba(88,166,255,.35); background: rgba(88,166,255,.1); }

  .search-shell { position: relative; margin-bottom: 14px; }
  .search-input {
    width: 100%; padding: 14px 18px; font-size: 17px; border-radius: 10px;
    border: 1px solid var(--border); background: var(--surface); color: var(--text);
    outline: none; transition: border-color .15s, box-shadow .15s;
  }
  .search-input:focus { border-color: var(--accent); box-shadow: 0 0 0 3px rgba(88,166,255,.16); }

  .dropdown {
    position: absolute; top: calc(100% + 6px); left: 0; right: 0; z-index: 20;
    background: var(--surface); border: 1px solid var(--border); border-radius: 10px;
    box-shadow: 0 14px 38px rgba(0,0,0,.55); overflow: hidden; display: none;
  }
  .dropdown.open { display: block; }
  .dropdown-head {
    display: flex; justify-content: space-between; align-items: center;
    padding: 7px 14px; font-size: 11px; text-transform: uppercase; letter-spacing: .05em;
    color: var(--muted); border-bottom: 1px solid var(--border); background: var(--surface2);
  }
  .dropdown-item {
    display: flex; justify-content: space-between; align-items: center;
    padding: 9px 14px; cursor: pointer; font-size: 14px; border-bottom: 1px solid rgba(48,54,61,.45);
  }
  .dropdown-item:last-child { border-bottom: none; }
  .dropdown-item:hover, .dropdown-item.active { background: rgba(88,166,255,.12); }
  .dropdown-meta { font-size: 12px; color: var(--muted); font-variant-numeric: tabular-nums; }

  .controls {
    display: flex; flex-wrap: wrap; gap: 10px; align-items: center;
    padding: 12px 14px; border-radius: 10px; background: var(--surface);
    border: 1px solid var(--border); margin-bottom: 16px; font-size: 13px;
  }
  .tabs { display: inline-flex; background: var(--bg); padding: 3px; border-radius: 8px; border: 1px solid var(--border); }
  .tab {
    border: none; background: transparent; color: var(--muted); padding: 6px 11px;
    border-radius: 6px; cursor: pointer; font-size: 12.5px; font-weight: 550;
  }
  .tab.active { background: var(--accent); color: #061320; }
  label.ctrl { display: inline-flex; align-items: center; gap: 6px; color: var(--muted); }
  select, input[type=number] {
    background: var(--bg); color: var(--text); border: 1px solid var(--border);
    border-radius: 6px; padding: 5px 8px; font-size: 12.5px;
  }
  .chips { display: flex; flex-wrap: wrap; gap: 6px; margin-bottom: 16px; }
  .chip {
    border: 1px solid var(--border); background: var(--surface); color: var(--muted);
    border-radius: 999px; padding: 4px 11px; font-size: 12px; cursor: pointer;
  }
  .chip.active { background: rgba(88,166,255,.16); border-color: var(--accent); color: var(--accent); }

  .status-bar {
    display: flex; flex-wrap: wrap; gap: 10px; align-items: center; justify-content: space-between;
    margin-bottom: 14px; font-size: 13px; color: var(--muted);
  }
  .status-metrics { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; }

  .grid { display: grid; grid-template-columns: 1.55fr 1fr; gap: 16px; align-items: start; }
  @media (max-width: 820px) { .grid { grid-template-columns: 1fr; } }

  .panel {
    background: var(--surface); border: 1px solid var(--border); border-radius: 10px;
    overflow: hidden;
  }
  .panel-head {
    padding: 10px 14px; border-bottom: 1px solid var(--border); font-size: 12.5px;
    font-weight: 600; color: var(--muted); display: flex; justify-content: space-between; align-items: center;
    background: var(--surface2);
  }
  .hit { padding: 12px 14px; border-bottom: 1px solid rgba(48,54,61,.55); }
  .hit:last-child { border-bottom: none; }
  .hit-top { display: flex; justify-content: space-between; gap: 10px; align-items: baseline; }
  .hit-title { font-weight: 600; font-size: 15px; color: var(--text); }
  .hit-title mark { background: rgba(88,166,255,.25); color: #a5d6ff; border-radius: 3px; padding: 0 2px; }
  .hit-score { font-size: 12px; color: var(--accent); font-variant-numeric: tabular-nums; white-space: nowrap; }
  .hit-desc { font-size: 13px; color: var(--muted); margin: 4px 0 6px; }
  .hit-tags { display: flex; gap: 6px; flex-wrap: wrap; font-size: 11.5px; color: var(--muted); }
  .tag { background: var(--bg); border: 1px solid var(--border); border-radius: 5px; padding: 1px 7px; }
  .empty { padding: 32px 18px; text-align: center; color: var(--muted); font-size: 14px; }

  pre.json {
    margin: 0; padding: 12px 14px; font-size: 12px; overflow-x: auto;
    color: #c9d1d9; background: #0b0f14; max-height: 290px; overflow-y: auto;
  }
  .tail-form { padding: 12px 14px; display: flex; flex-direction: column; gap: 8px; }
  .tail-form input {
    width: 100%; background: var(--bg); color: var(--text); border: 1px solid var(--border);
    border-radius: 6px; padding: 7px 10px; font-size: 13px;
  }
  .btn {
    border: 1px solid var(--accent); background: rgba(88,166,255,.15); color: var(--accent);
    border-radius: 7px; padding: 7px 12px; font-size: 13px; font-weight: 600; cursor: pointer;
  }
  .btn:hover { background: rgba(88,166,255,.25); }
  .try-links { display: flex; flex-wrap: wrap; gap: 6px; margin-bottom: 12px; font-size: 12px; color: var(--muted); align-items: center; }
  .try-link {
    background: none; border: 1px dashed var(--border); color: var(--accent); border-radius: 6px;
    padding: 2px 8px; cursor: pointer; font-size: 12px;
  }
  .try-link:hover { border-color: var(--accent); }
</style>
</head>
<body>
<div class="wrap">
  <header>
    <div>
      <h1>Kosha Look-Ahead Demo</h1>
      <div class="subtitle">Live search-as-you-type exercising #945: <code>match_bool_prefix</code>, <code>edge_ngram</code>, <code>match_phrase(last_as_prefix)</code>, <code>/complete</code> &amp; <code>/opensearch</code></div>
    </div>
    <span class="badge ok" id="catalog-badge">Loading…</span>
  </header>

  <div class="try-links">
    <span>Try typing:</span>
    <button class="try-link" data-q="spicy ram">spicy ram</button>
    <button class="try-link" data-q="spicy rmen">spicy rmen (typo + fuzzy)</button>
    <button class="try-link" data-q="caf">caf (asciifolding)</button>
    <button class="try-link" data-q="truffle mush">truffle mush</button>
    <button class="try-link" data-q="s">s (1-char cap test)</button>
    <button class="try-link" data-q="pad see">pad see (phrase prefix)</button>
  </div>

  <div class="search-shell">
    <input id="q" class="search-input" type="text" autocomplete="off" spellcheck="false"
           placeholder="Start typing a dish… (e.g. spicy ram, caf, truffle, s)" />
    <div id="dropdown" class="dropdown">
      <div class="dropdown-head">
        <span>/v1/namespaces/demo/complete</span>
        <span id="complete-meta"></span>
      </div>
      <div id="dropdown-list"></div>
    </div>
  </div>

  <div class="controls">
    <div class="tabs" id="mode-tabs">
      <button class="tab active" data-mode="bool_prefix">match_bool_prefix</button>
      <button class="tab" data-mode="edge_ngram">edge_ngram</button>
      <button class="tab" data-mode="phrase_prefix">match_phrase_prefix</button>
      <button class="tab" data-mode="opensearch">/opensearch DSL</button>
    </div>

    <label class="ctrl">Operator
      <select id="operator">
        <option value="and" selected>AND</option>
        <option value="or">OR</option>
      </select>
    </label>

    <label class="ctrl">Fuzziness
      <select id="fuzziness">
        <option value="off" selected>off</option>
        <option value="AUTO">AUTO</option>
        <option value="1">1 edit</option>
        <option value="2">2 edits</option>
      </select>
    </label>

    <label class="ctrl">max_expansions
      <input id="max-expansions" type="number" min="1" max="1024" value="50" style="width:74px" />
    </label>

    <label class="ctrl">Complete rank
      <select id="complete-rank">
        <option value="popularity" selected>popularity (max)</option>
        <option value="doc_count">doc_count</option>
      </select>
    </label>
  </div>

  <div class="chips" id="cuisine-chips">
    <button class="chip active" data-cuisine="">All cuisines</button>
    <button class="chip" data-cuisine="japanese">Japanese</button>
    <button class="chip" data-cuisine="italian">Italian</button>
    <button class="chip" data-cuisine="french">French</button>
    <button class="chip" data-cuisine="mexican">Mexican</button>
    <button class="chip" data-cuisine="thai">Thai</button>
    <button class="chip" data-cuisine="indian">Indian</button>
    <button class="chip" data-cuisine="korean">Korean</button>
    <button class="chip" data-cuisine="american">American</button>
    <button class="chip" data-cuisine="bakery">Bakery</button>
  </div>

  <div class="status-bar">
    <div class="status-metrics">
      <span class="badge accent" id="metric-hits">0 hits</span>
      <span class="badge ok" id="metric-latency">search: — ms</span>
      <span class="badge ok" id="metric-complete-latency">complete: — ms</span>
      <span class="badge warn" id="metric-truncated" style="display:none">prefix_expansions_truncated: true</span>
    </div>
    <span id="endpoint-label" style="font-family:monospace;font-size:12px"></span>
  </div>

  <div class="grid">
    <div class="panel">
      <div class="panel-head">
        <span>Search Results</span>
        <span id="results-subtitle">type to search</span>
      </div>
      <div id="results"><div class="empty">Start typing above to see instant scored prefix matches.</div></div>
    </div>

    <div style="display:flex;flex-direction:column;gap:16px">
      <div class="panel">
        <div class="panel-head"><span>Add Live Unflushed Item (Strong Tail)</span></div>
        <form class="tail-form" id="tail-form">
          <input id="tail-title" placeholder="Dish name (e.g. Spicy Yuzu Lobster Roll)" required />
          <input id="tail-desc" placeholder="Short description" value="Fresh live tail item indexed without flushing" />
          <div style="display:flex;gap:8px">
            <select id="tail-cuisine" style="flex:1">
              <option value="japanese">japanese</option>
              <option value="italian">italian</option>
              <option value="french">french</option>
              <option value="mexican">mexican</option>
              <option value="thai">thai</option>
            </select>
            <input id="tail-pop" type="number" value="99.9" step="0.1" style="width:90px" title="Popularity weight" />
          </div>
          <button class="btn" type="submit">Index without flush &amp; test immediately</button>
          <div id="tail-status" style="font-size:12px;color:var(--green)"></div>
        </form>
      </div>

      <div class="panel">
        <div class="panel-head"><span>Request Payload Sent to Kosha</span></div>
        <pre class="json" id="payload-view">{}</pre>
      </div>
    </div>
  </div>
</div>

<script>
const state = {
  mode: "bool_prefix",
  cuisine: "",
  seq: 0,
  activeDrop: -1,
  completions: [],
};

const $ = (id) => document.getElementById(id);

function escapeHtml(s) {
  return String(s).replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
}

function highlightPrefix(text, query) {
  const safe = escapeHtml(text);
  const terms = query.trim().split(/\s+/).filter(Boolean);
  if (!terms.length) return safe;
  const escaped = terms.map((t) => t.replace(/[.*+?^${}()|[\]\\]/g, "\\$&"));
  const re = new RegExp("(" + escaped.join("|") + ")", "gi");
  return safe.replace(re, "<mark>$1</mark>");
}

async function fetchMeta() {
  const r = await fetch("/api/meta");
  const d = await r.json();
  $("catalog-badge").textContent = `${d.docs.toLocaleString()} docs · ns=${d.namespace}`;
}

async function runLookahead() {
  const q = $("q").value;
  const seq = ++state.seq;
  if (!q.trim()) {
    $("dropdown").classList.remove("open");
    $("results").innerHTML = '<div class="empty">Start typing above to see instant scored prefix matches.</div>';
    $("metric-hits").textContent = "0 hits";
    $("metric-truncated").style.display = "none";
    $("payload-view").textContent = "{}";
    return;
  }

  const params = new URLSearchParams({
    q,
    mode: state.mode,
    operator: $("operator").value,
    fuzziness: $("fuzziness").value,
    max_expansions: $("max-expansions").value || "50",
    cuisine: state.cuisine,
    complete_rank: $("complete-rank").value,
  });

  const [sRes, cRes] = await Promise.all([
    fetch("/api/search?" + params).then((r) => r.json()),
    fetch("/api/complete?" + params).then((r) => r.json()),
  ]);
  if (seq !== state.seq) return; // stale response

  renderCompletions(cRes, q);
  renderSearch(sRes, q);
}

function renderCompletions(data, q) {
  $("metric-complete-latency").textContent = `complete: ${data.elapsed_ms.toFixed(1)} ms`;
  const items = data.completions || [];
  state.completions = items;
  state.activeDrop = -1;
  $("complete-meta").textContent = `${items.length} suggestions · ${data.elapsed_ms.toFixed(1)} ms`;
  if (!items.length || document.activeElement !== $("q")) {
    $("dropdown").classList.remove("open");
    return;
  }
  $("dropdown-list").innerHTML = items.map((c, idx) => `
    <div class="dropdown-item" data-idx="${idx}">
      <span>${highlightPrefix(c.value, q)}</span>
      <span class="dropdown-meta">w=${Number(c.weight).toFixed(1)} · docs=${c.doc_count}</span>
    </div>
  `).join("");
  $("dropdown").classList.add("open");
  $("dropdown-list").querySelectorAll(".dropdown-item").forEach((el) => {
    el.addEventListener("mousedown", (ev) => {
      ev.preventDefault();
      const item = state.completions[Number(el.dataset.idx)];
      $("q").value = item.value;
      $("dropdown").classList.remove("open");
      runLookahead();
    });
  });
}

function renderSearch(data, q) {
  $("metric-hits").textContent = `${(data.total_hits || 0).toLocaleString()} hits`;
  $("metric-latency").textContent = `search: ${data.elapsed_ms.toFixed(1)} ms`;
  $("metric-truncated").style.display = data.truncated ? "inline-flex" : "none";
  $("endpoint-label").textContent = data.endpoint || "";
  $("results-subtitle").textContent = `showing ${(data.hits || []).length} of ${data.total_hits || 0}`;
  $("payload-view").textContent = JSON.stringify(data.request, null, 2);

  const hits = data.hits || [];
  if (!hits.length) {
    $("results").innerHTML = `<div class="empty">No matches for <b>${escapeHtml(q)}</b>. Try turning on <b>Fuzziness: 1 edit</b> or switching to <b>OR</b>.</div>`;
    return;
  }
  $("results").innerHTML = hits.map((h) => `
    <div class="hit">
      <div class="hit-top">
        <div class="hit-title">${highlightPrefix(h.title || h.id, q)}</div>
        <div class="hit-score">score ${Number(h.score).toFixed(2)}</div>
      </div>
      <div class="hit-desc">${escapeHtml(h.description || "")}</div>
      <div class="hit-tags">
        <span class="tag">${escapeHtml(h.cuisine || "")}</span>
        <span class="tag">${escapeHtml(h.neighborhood || "")}</span>
        <span class="tag">$${Number(h.price || 0).toFixed(2)}</span>
        <span class="tag">pop ${Number(h.popularity || 0).toFixed(1)}</span>
        <span class="tag" style="opacity:.7">${escapeHtml(h.id)}</span>
      </div>
    </div>
  `).join("");
}

$("q").addEventListener("input", runLookahead);
$("q").addEventListener("blur", () => setTimeout(() => $("dropdown").classList.remove("open"), 120));
$("q").addEventListener("keydown", (e) => {
  if (!$("dropdown").classList.contains("open")) return;
  if (e.key === "ArrowDown") {
    e.preventDefault();
    state.activeDrop = Math.min(state.completions.length - 1, state.activeDrop + 1);
    updateActiveDrop();
  } else if (e.key === "ArrowUp") {
    e.preventDefault();
    state.activeDrop = Math.max(-1, state.activeDrop - 1);
    updateActiveDrop();
  } else if (e.key === "Enter" && state.activeDrop >= 0) {
    e.preventDefault();
    $("q").value = state.completions[state.activeDrop].value;
    $("dropdown").classList.remove("open");
    runLookahead();
  } else if (e.key === "Escape") {
    $("dropdown").classList.remove("open");
  }
});

function updateActiveDrop() {
  $("dropdown-list").querySelectorAll(".dropdown-item").forEach((el, i) => {
    el.classList.toggle("active", i === state.activeDrop);
  });
}

$("mode-tabs").querySelectorAll(".tab").forEach((btn) => {
  btn.addEventListener("click", () => {
    $("mode-tabs").querySelectorAll(".tab").forEach((b) => b.classList.remove("active"));
    btn.classList.add("active");
    state.mode = btn.dataset.mode;
    runLookahead();
  });
});

$("cuisine-chips").querySelectorAll(".chip").forEach((btn) => {
  btn.addEventListener("click", () => {
    $("cuisine-chips").querySelectorAll(".chip").forEach((b) => b.classList.remove("active"));
    btn.classList.add("active");
    state.cuisine = btn.dataset.cuisine;
    runLookahead();
  });
});

["operator", "fuzziness", "max-expansions", "complete-rank"].forEach((id) => {
  $(id).addEventListener("change", runLookahead);
});

document.querySelectorAll(".try-link").forEach((btn) => {
  btn.addEventListener("click", () => {
    const q = btn.dataset.q;
    if (q === "spicy rmen") $("fuzziness").value = "1";
    if (q === "s") $("max-expansions").value = "3";
    if (q === "pad see") {
      $("mode-tabs").querySelectorAll(".tab").forEach((b) => b.classList.toggle("active", b.dataset.mode === "phrase_prefix"));
      state.mode = "phrase_prefix";
    }
    $("q").value = q;
    $("q").focus();
    runLookahead();
  });
});

$("tail-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  const res = await fetch("/api/add", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      title: $("tail-title").value,
      description: $("tail-desc").value,
      cuisine: $("tail-cuisine").value,
      popularity: Number($("tail-pop").value || 99.9),
    }),
  }).then((r) => r.json());
  $("tail-status").textContent = `Indexed "${res.title}" (unflushed tail) in ${res.elapsed_ms.toFixed(1)} ms — searchable right now!`;
  $("q").value = res.title.slice(0, Math.max(4, Math.min(res.title.length, 10)));
  $("q").focus();
  runLookahead();
});

fetchMeta();
</script>
</body>
</html>
"""


# ── Backend request translation for the demo server ─────────────────────────


def fields_to_dict(fields: List[Dict[str, Any]]) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    for f in fields:
        out[f["name"]] = f["value"]
    return out


def execute_search(kosha: KoshaHTTP, params: Dict[str, str]) -> Dict[str, Any]:
    q = params.get("q", "").strip()
    mode = params.get("mode", "bool_prefix")
    operator = params.get("operator", "and")
    fuzziness = params.get("fuzziness", "off")
    cuisine = params.get("cuisine", "").strip()
    try:
        max_exp = max(1, min(1024, int(params.get("max_expansions", "50"))))
    except ValueError:
        max_exp = 50

    flt = {"term": {"cuisine": cuisine}} if cuisine else None

    if mode == "opensearch":
        mbp: Dict[str, Any] = {"query": q, "operator": operator, "max_expansions": max_exp}
        if fuzziness != "off":
            mbp["fuzziness"] = fuzziness if fuzziness == "AUTO" else int(fuzziness)
            mbp["prefix_length"] = 1
        os_query: Dict[str, Any] = {"match_bool_prefix": {"title": mbp}}
        if cuisine:
            os_query = {"bool": {"must": [os_query], "filter": [{"term": {"cuisine": cuisine}}]}}
        body: Dict[str, Any] = {"size": 15, "query": os_query}
        endpoint = f"POST /opensearch/{kosha.ns}/_search"
        st, out, elapsed_ms = kosha.call("POST", f"/opensearch/{kosha.ns}/_search", body)
        if st != 200:
            return {"error": out, "elapsed_ms": elapsed_ms, "request": body, "endpoint": endpoint}
        hits = []
        for h in out.get("hits", {}).get("hits", []):
            src = h.get("_source", {})
            hits.append(
                {
                    "id": h.get("_id"),
                    "score": h.get("_score", 0.0),
                    "title": src.get("title"),
                    "description": src.get("description"),
                    "cuisine": src.get("cuisine"),
                    "neighborhood": src.get("neighborhood"),
                    "price": src.get("price"),
                    "popularity": src.get("popularity"),
                }
            )
        total = out.get("hits", {}).get("total", {})
        total_hits = total.get("value", len(hits)) if isinstance(total, dict) else int(total or 0)
        truncated = bool((out.get("kosha") or {}).get("prefix_expansions_truncated"))
        return {
            "hits": hits,
            "total_hits": total_hits,
            "truncated": truncated,
            "elapsed_ms": elapsed_ms,
            "request": body,
            "endpoint": endpoint,
        }

    endpoint = f"POST /v1/namespaces/{kosha.ns}/search"
    if mode == "edge_ngram":
        body = {
            "query_text": q,
            "fields": ["title_edge^2", "description"],
            "operator": operator,
            "max_results": 15,
            "no_cache": True,
        }
    elif mode == "phrase_prefix":
        body = {
            "query_text": "",
            "match_phrase": {
                "field": "title",
                "phrase": q,
                "slop": 1,
                "last_as_prefix": True,
                "max_expansions": max_exp,
            },
            "max_results": 15,
            "no_cache": True,
        }
    else:  # bool_prefix
        mbp_native: Dict[str, Any] = {
            "fields": ["title^3", "description"],
            "query": q,
            "operator": operator,
            "max_expansions": max_exp,
        }
        if fuzziness != "off":
            mbp_native["fuzziness"] = fuzziness if fuzziness == "AUTO" else int(fuzziness)
            mbp_native["prefix_length"] = 1
        body = {
            "query_text": "",
            "match_bool_prefix": mbp_native,
            "max_results": 15,
            "no_cache": True,
        }

    if flt is not None:
        body["filter"] = flt

    st, out, elapsed_ms = kosha.call("POST", f"/v1/namespaces/{kosha.ns}/search", body)
    if st != 200:
        return {"error": out, "elapsed_ms": elapsed_ms, "request": body, "endpoint": endpoint}

    hits = []
    for h in out.get("results", []):
        fm = fields_to_dict(h.get("fields", []))
        hits.append(
            {
                "id": h.get("doc_id"),
                "score": h.get("score", 0.0),
                "title": fm.get("title"),
                "description": fm.get("description"),
                "cuisine": fm.get("cuisine"),
                "neighborhood": fm.get("neighborhood"),
                "price": fm.get("price"),
                "popularity": fm.get("popularity"),
            }
        )
    return {
        "hits": hits,
        "total_hits": out.get("total_hits", len(hits)),
        "truncated": bool(out.get("prefix_expansions_truncated")),
        "elapsed_ms": elapsed_ms,
        "request": body,
        "endpoint": endpoint,
    }


def execute_complete(kosha: KoshaHTTP, params: Dict[str, str]) -> Dict[str, Any]:
    q = params.get("q", "").strip()
    cuisine = params.get("cuisine", "").strip()
    rank = params.get("complete_rank", "popularity")
    body: Dict[str, Any] = {"field": "suggest", "prefix": q, "size": 8}
    if rank == "popularity":
        body["weight_field"] = "popularity"
        body["weight_agg"] = "max"
    if cuisine:
        body["filter"] = {"term": {"cuisine": cuisine}}
    st, out, elapsed_ms = kosha.call("POST", f"/v1/namespaces/{kosha.ns}/complete", body)
    if st != 200:
        return {"error": out, "completions": [], "elapsed_ms": elapsed_ms, "request": body}
    return {
        "completions": out.get("completions", []),
        "truncated": bool(out.get("truncated")),
        "elapsed_ms": elapsed_ms,
        "request": body,
    }


def make_handler(kosha: KoshaHTTP, meta: Dict[str, Any]):
    tail_counter = [0]

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, fmt: str, *args: Any) -> None:
            pass

        def _send_json(self, code: int, payload: Any) -> None:
            raw = json.dumps(payload).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            parsed = urllib.parse.urlparse(self.path)
            if parsed.path == "/":
                raw = HTML_PAGE.encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
                return
            qs = {k: v[0] for k, v in urllib.parse.parse_qs(parsed.query).items()}
            if parsed.path == "/api/meta":
                self._send_json(200, meta)
            elif parsed.path == "/api/search":
                self._send_json(200, execute_search(kosha, qs))
            elif parsed.path == "/api/complete":
                self._send_json(200, execute_complete(kosha, qs))
            else:
                self._send_json(404, {"error": "not found"})

        def do_POST(self) -> None:
            if self.path != "/api/add":
                self._send_json(404, {"error": "not found"})
                return
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length) or b"{}")
            tail_counter[0] += 1
            title = str(body.get("title", "")).strip()
            desc = str(body.get("description", "Live unflushed tail document")).strip()
            cuisine = str(body.get("cuisine", "japanese")).strip()
            pop = float(body.get("popularity", 99.9))
            doc = _make_doc(f"tail-{tail_counter[0]}", title, desc, cuisine, "Live Tail", 21.0, pop)
            st, out, elapsed_ms = kosha.call(
                "POST", f"/v1/namespaces/{kosha.ns}/documents", {"documents": [doc]}
            )
            if st != 200:
                self._send_json(st, {"error": out})
                return
            meta["docs"] += 1
            self._send_json(200, {"id": doc["id"], "title": title, "elapsed_ms": elapsed_ms})

    return Handler


def run_self_test(kosha: KoshaHTTP) -> None:
    """Exercise every look-ahead mode end-to-end through the demo handlers."""
    # 1. match_bool_prefix
    r = execute_search(kosha, {"q": "spicy ram", "mode": "bool_prefix", "operator": "and"})
    assert r["hits"] and "Ramen" in r["hits"][0]["title"], f"bool_prefix failed: {r}"
    print(f"  [PASS] match_bool_prefix ('spicy ram'): {r['total_hits']} hits, top='{r['hits'][0]['title']}' ({r['elapsed_ms']:.1f} ms)")

    # 2. fuzzy last term recovers typo
    r = execute_search(
        kosha, {"q": "spicy rmen", "mode": "bool_prefix", "operator": "and", "fuzziness": "1"}
    )
    assert r["hits"] and "Ramen" in r["hits"][0]["title"], f"fuzzy prefix failed: {r}"
    print(f"  [PASS] fuzzy match_bool_prefix ('spicy rmen'): top='{r['hits'][0]['title']}' ({r['elapsed_ms']:.1f} ms)")

    # 3. 1-char cap reporting
    r = execute_search(kosha, {"q": "s", "mode": "bool_prefix", "max_expansions": "2"})
    assert r["truncated"] is True, f"expected truncated=True: {r}"
    print(f"  [PASS] expansion cap ('s', max_expansions=2): truncated=True, {r['total_hits']} hits ({r['elapsed_ms']:.1f} ms)")

    # 4. edge_ngram + asciifolding
    r = execute_search(kosha, {"q": "caf", "mode": "edge_ngram"})
    assert r["hits"] and "Café" in r["hits"][0]["title"], f"edge_ngram failed: {r}"
    print(f"  [PASS] edge_ngram + asciifolding ('caf'): top='{r['hits'][0]['title']}' ({r['elapsed_ms']:.1f} ms)")

    # 5. match_phrase with last_as_prefix
    r = execute_search(kosha, {"q": "pad see", "mode": "phrase_prefix"})
    assert r["hits"] and "Pad See Ew" in r["hits"][0]["title"], f"phrase_prefix failed: {r}"
    print(f"  [PASS] match_phrase_prefix ('pad see'): top='{r['hits'][0]['title']}' ({r['elapsed_ms']:.1f} ms)")

    # 6. /complete weighted dropdown
    c = execute_complete(kosha, {"q": "spicy", "complete_rank": "popularity"})
    assert c["completions"] and c["completions"][0]["value"] == "Spicy Tonkotsu Ramen", f"complete failed: {c}"
    print(f"  [PASS] /complete ('spicy', weighted): #1='{c['completions'][0]['value']}' w={c['completions'][0]['weight']} ({c['elapsed_ms']:.1f} ms)")

    # 7. OpenSearch /opensearch/{ns}/_search route
    r = execute_search(kosha, {"q": "truffle mush", "mode": "opensearch", "operator": "and"})
    assert r["hits"] and "Truffle Mushroom Risotto" in r["hits"][0]["title"], f"opensearch failed: {r}"
    print(f"  [PASS] /opensearch match_bool_prefix ('truffle mush'): top='{r['hits'][0]['title']}' ({r['elapsed_ms']:.1f} ms)")

    # 8. Live unflushed tail doc visible immediately in both search and /complete
    tail_doc = _make_doc(
        "tail-self-test",
        "Zesty Dragonfruit Sorbet",
        "Bright seasonal sorbet",
        "bakery",
        "SoHo",
        9.5,
        99.9,
    )
    st, out, _ = kosha.call("POST", f"/v1/namespaces/{kosha.ns}/documents", {"documents": [tail_doc]})
    assert st == 200, f"tail index failed: {out}"
    r = execute_search(kosha, {"q": "zesty drag", "mode": "bool_prefix", "operator": "and"})
    assert r["hits"] and r["hits"][0]["id"] == "tail-self-test", f"tail search failed: {r}"
    c = execute_complete(kosha, {"q": "zesty d", "complete_rank": "popularity"})
    assert c["completions"] and c["completions"][0]["value"] == "Zesty Dragonfruit Sorbet", f"tail complete failed: {c}"
    print(f"  [PASS] unflushed tail visibility ('zesty drag' + /complete): instant strong-consistency hit")


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    target = p.add_mutually_exclusive_group(required=True)
    target.add_argument("--spawn", metavar="BINARY", help="start a local kosha-server binary")
    target.add_argument("--host", help="URL of an already-running kosha-server")
    p.add_argument("--api-key", default=os.environ.get("KOSHA_API_KEY", "sk-typeahead-demo"))
    p.add_argument("--namespace", default="demo")
    p.add_argument("--docs", type=int, default=2000, help="number of catalog documents to seed")
    p.add_argument("--kosha-port", type=int, default=18088, help="port for spawned kosha-server")
    p.add_argument("--port", type=int, default=8787, help="web UI port")
    p.add_argument("--self-test", action="store_true", help="run automated look-ahead checks and exit")
    args = p.parse_args()

    spawned = None
    if args.spawn:
        spawned = SpawnedKosha(args.spawn, args.kosha_port, args.api_key)
        spawned.start()
        host = f"http://127.0.0.1:{args.kosha_port}"
    else:
        host = args.host

    kosha = KoshaHTTP(host, args.api_key, args.namespace)
    try:
        kosha.wait_ready()
        seed_info = kosha.seed(args.docs)
        print(
            f"Seeded {seed_info['docs']} documents into namespace '{args.namespace}' in {seed_info['elapsed_s']}s"
        )
        if args.self_test:
            run_self_test(kosha)
            print("All look-ahead demo self-tests passed.")
            return 0

        meta = {"docs": seed_info["docs"], "namespace": args.namespace, "host": host}
        socketserver.TCPServer.allow_reuse_address = True
        with socketserver.TCPServer(("127.0.0.1", args.port), make_handler(kosha, meta)) as httpd:
            print(f"Look-ahead demo running at http://127.0.0.1:{args.port} (Ctrl+C to stop)")
            httpd.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down…")
    finally:
        if spawned is not None:
            spawned.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
