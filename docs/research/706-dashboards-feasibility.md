# OpenSearch Dashboards / Kibana Discover Compatibility Feasibility (#706)

**Status:** Decision documented — **Grafana (Explore / Logs / Time-Series)** is the primary log-analytics UI for Kosha; **OpenSearch Dashboards (OSD) / Kibana Discover** is **deferred (No-Go for Phase S)** pending an explicit future product requirement.

---

## 1. Executive Summary

Pointing **Grafana's built-in Elasticsearch / OpenSearch datasource** at Kosha requires a compact, stateless, read-focused subset of the OpenSearch REST API (`GET /`, `_mapping`, `_field_caps`, `_cat/indices`, `_search`, `_msearch`, plus `query_string`, `epoch_millis` ranges, `date_histogram`, nested buckets, `stats`/`extended_stats`, `percentiles`, `cardinality`, `filters`, and `top_hits`). All of these align naturally with Kosha's stateless segment-backed search engine and are implemented in PR #706 and PR #707.

By contrast, booting **OpenSearch Dashboards 2.x** or **Kibana 8.x** against Kosha requires far more than search/aggregation compatibility: OSD and Kibana treat the backing search cluster as their **primary transactional metadata database** (`.kibana` / `.kibana_1` system indices with optimistic concurrency control, index aliases, mappings updates, script fields, cluster settings, node/cluster info, and plugin bootstrapping). Supporting OSD cleanly would require emulating a large surface of Elasticsearch cluster internals that carry ongoing maintenance and security burden without delivering capabilities Grafana does not already cover.

---

## 2. Minimum Endpoint Surface Comparison

### 2.1 Grafana Elasticsearch / OpenSearch Datasource (Supported in Phase S)

| Phase | Request | Purpose | Kosha Status |
|---|---|---|---|
| Health / Version | `GET /` | Version & distribution check (`version.number`) | Supported (`#705`) |
| Discovery | `GET /_mapping`, `GET /{index}/_mapping`, `GET /{index}/_mappings` | Time field (`@timestamp`) & schema discovery | Supported (`#706`, schema + footer/tail inference) |
| Field Autocomplete | `GET\|POST /_field_caps`, `GET\|POST /{index}/_field_caps` | Searchable / aggregatable field types | Supported (`#706`) |
| Index Listing | `GET /_cat/indices?format=json` | Index picker / verification | Supported (`#706`) |
| Logs & Time-Series | `POST /_msearch`, `POST /{index}/_search` | Panel queries (Explore, Logs, Logs Volume, Time-Series) | Supported (`#706` + `#707` index patterns) |
| Query DSL | `range` (`epoch_millis`, IANA `time_zone`), `query_string` / `simple_query_string`, `bool` (`adjust_pure_negative`), `match_none` | Time picker + Lucene search bar | Supported (`#706`) |
| Aggregations | `date_histogram` (incl. legacy `interval`), nested buckets (`date_histogram` → `terms`), `stats`, `extended_stats`, `percentiles`, `cardinality` (HLL++), `filters`, `top_hits`, `terms` (`order`, `min_doc_count`, `missing`) | Charts, histograms, top-N, percentiles, unique counts | Supported (`#706`) |

### 2.2 OpenSearch Dashboards 2.x / Kibana 8.x Startup + Discover (Not Implemented)

Even before a user opens Discover, **OSD 2.x boot fails** unless the backing cluster implements all of the following:

| Category | Required Endpoints / Semantics | Gap in Kosha |
|---|---|---|
| **Version & Distribution Gate** | `GET /`, `GET /_nodes?filter_path=...`, `GET /_nodes/_local` with exact `version.distribution: "opensearch"`, `build_flavor`, `build_type`, node roles, transport info | Partial (`GET /` exists; `_nodes` absent; OSD checks exact minor version parity) |
| **Cluster & Index Metadata** | `GET /_cluster/settings`, `GET /_cluster/state/metadata`, `GET /_alias`, `GET /_aliases`, `POST /_aliases` (atomic alias swap on `.kibana` migrations) | `_aliases` added in `#707`, but `_cluster/settings` & `_cluster/state` absent |
| **`.kibana` Saved Objects Store** | Creating & migrating `.kibana_1`, `.kibana_2`, ... system indices with strict `PUT /{index}/_mapping`, `POST /_reindex`, `PUT /{index}/_settings`, `POST /{index}/_doc/{id}?refresh=wait_for&if_seq_no=N&if_primary_term=M` | **Blocking gap:** Kosha explicitly refuses `if_seq_no` / `if_primary_term` optimistic concurrency (`opensearch_routes.rs`) and treats `PUT _mapping` as a no-op (`acknowledged: false`). OSD saved-object migrations abort immediately on `acknowledged: false` or `400` from `if_seq_no`. |
| **Migration Locking & Point-in-Time** | `PUT /.kibana_1/_create/migration:lock`, `POST /_bulk` with `if_seq_no` / `if_primary_term`, `POST /_reindex` | `_reindex` and OCC version vectors absent |
| **Discover Runtime Queries** | `POST /_msearch` / `POST /{pattern}/_search` with `docvalue_fields`, `script_fields` (Painless), `stored_fields`, `highlight` (`pre_tags`/`post_tags`, `fragment_size`, `require_field_match`), `track_total_hits`, `fields` parameter (`format: "date_time"`), `runtime_mappings` | `script_fields` / `runtime_mappings` / formatted `fields` response projection absent |
| **Security & Multi-Tenancy** | OSD expects either no security plugin or OpenSearch Security (`/_plugins/_security/authinfo`, tenant headers `securitytenant`) | Kosha isolates tenants via API keys; mapping OSD's single `.kibana` system index safely across multi-tenant Kosha keys would require per-tenant virtual `.kibana` rewriting |

---

## 3. Effort Estimate for Full OSD 2.x Discover Support

| Workstream | Estimated Engineering Effort | Risk / Maintenance Notes |
|---|---|---|
| Virtual `.kibana` saved-object backend (backed by Postgres / `ControlStore` with OCC `_seq_no`/`_primary_term` emulation, scoped per tenant) | **3–4 weeks** | High: must survive OSD minor version upgrades and saved-object schema migrations (`_reindex`, alias swaps, strict mapping checks) |
| Cluster/node emulation (`_nodes`, `_cluster/settings`, `_cluster/state/metadata`, `_plugins/_security` stubs) | **1–2 weeks** | Medium: brittle against OSD plugin startup probes (`alerting`, `ism`, `ml-commons`, `security-dashboards` all probe endpoints unless explicitly disabled in `opensearch_dashboards.yml`) |
| Discover DSL extensions (`fields` response formatting, `script_fields` / `runtime_mappings`, `highlight` options) | **1–2 weeks** | Medium: `kosha-core` already has a sandboxed Painless evaluator, so basic `script_fields` is tractable, but runtime mappings add query-path complexity |
| CI & regression testing (running real OSD container in integration tests) | **1 week** | High CI runtime cost (~1.5 GB container + slow Node.js boot) |
| **Total** | **6–9 engineering weeks** | Ongoing break/fix tax on every OSD release |

---

## 4. Recommendation: Go / No-Go Decision

- **GO — Grafana (Primary Log Analytics UI):**
  - Grafana's built-in **Elasticsearch** and **OpenSearch** datasources work cleanly against Kosha with zero hidden cluster-state side effects, zero `.kibana` system-index mutations, and clean per-tenant API-key isolation (`Authorization: Bearer` / `ApiKey` / `Basic`).
  - Grafana Explore provides Logs view, Logs Volume stacked histogram (`date_histogram` → `terms`), live tailing, Lucene query bar (`query_string`), field filtering, and full Time-Series / Stat / Table / Bar Gauge dashboards (`stats`, `extended_stats`, `percentiles`, `cardinality`, `filters`, `top_hits`).
  - Adding a lightweight Grafana provisioning snippet (`datasources.yaml`) gives users a working log-analytics UI in under 2 minutes.

- **NO-GO (Deferred) — OpenSearch Dashboards / Kibana Discover:**
  - Not worth 6–9 weeks of stateful `.kibana` emulation and ongoing OSD version churn in Phase S.
  - **Revisit trigger:** Only revisit if multiple enterprise design partners require existing `.ndjson` Kibana/OSD saved-object imports and cannot use Grafana. If revisited, the cleanest architecture is a **dedicated stateless OSD adapter sidecar** backed by Postgres for `.kibana*` saved objects that proxies only data queries (`_search`, `_msearch`, `_field_caps`, `_mapping`, `_aliases`) to Kosha — keeping Kosha's core engine completely free of `.kibana` emulation.
