#!/usr/bin/env python3
from __future__ import annotations

import html
import json
import os
import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
SITE = ROOT / "docs/site"
META_PATH = SITE / "_meta/site-meta.json"
MANIFEST = SITE / "_meta/example-manifest.yaml"
CONTRACT = SITE / "_meta/api-contract.yaml"
PERF = SITE / "_meta/perf-results.yaml"
EX_SRC = SITE / "examples/src"

NAV = [
    ("index.html", "Home", "home"),
    ("why.html", "Why", "why"),
    ("architecture.html", "Architecture", "architecture"),
    ("concepts.html", "Concepts", "concepts"),
    ("get-started.html", "Get started", "get-started"),
    ("examples/index.html", "Examples", "examples"),
    ("performance.html", "Performance", "performance"),
    ("api/index.html", "Reference", "api"),
    ("support.html", "Support", "support"),
]

DOC_PATHS = {
    "api008": "docs/helix/02-design/contracts/API-008-data-plane-dsl.md",
    "api009": "docs/helix/02-design/contracts/API-009-umf-space-documents.md",
    "api010": "docs/helix/02-design/contracts/API-010-umf-actions-qualification.md",
    "adr027": "docs/helix/02-design/adr/ADR-027-data-plane-interface-is-the-implementation-boundary.md",
    "adr028": "docs/helix/02-design/adr/ADR-028-umf-native-actions-dsl.md",
    "arch": "docs/helix/02-design/architecture.md",
    "arch_model": "docs/helix/02-design/architecture-model.toml",
    "data_design": "docs/helix/02-design/data-design.md",
    "pg_exec": "docs/helix/02-design/postgres-executor.md",
    "spike002": "docs/helix/02-design/spikes/SPIKE-002-postgres-space-layout.md",
    "consumer_mappings": "docs/helix/02-design/consumer-mappings.md",
    "cases": "crates/fireweed-conformance/src/cases.rs",
    "security": "SECURITY.md",
    "support": "SUPPORT.md",
    "contributing": "CONTRIBUTING.md",
    "license_mit": "LICENSE-MIT",
    "license_apache": "LICENSE-APACHE",
}

SYNCED_FILES = {
    "assets/diagrams/fireweed-overview.svg": ROOT / "docs/helix/02-design/diagrams/fireweed-overview.svg",
    "assets/diagrams/fireweed-internals.svg": ROOT / "docs/helix/02-design/diagrams/fireweed-internals.svg",
    "api/schemas/fireweed-space-0.1.0.package.json": ROOT / "crates/fireweed-umf/schemas/fireweed-space-0.1.0.package.json",
    "api/schemas/fireweed-actions-0.1.0.package.json": ROOT / "crates/fireweed-umf/schemas/fireweed-actions-0.1.0.package.json",
}


def load_meta() -> dict:
    return json.loads(META_PATH.read_text(encoding="utf-8"))


def load_manifest() -> dict:
    return yaml.safe_load(MANIFEST.read_text(encoding="utf-8"))


def load_contract() -> dict:
    return yaml.safe_load(CONTRACT.read_text(encoding="utf-8"))


def load_perf() -> dict:
    return yaml.safe_load(PERF.read_text(encoding="utf-8"))


def gh(meta: dict, key: str) -> str:
    return f"{meta['repository']}/blob/main/{DOC_PATHS[key]}"


def rel_to(page: str, target: str) -> str:
    return os.path.relpath(
        str(Path("docs/site") / target),
        str(Path("docs/site") / Path(page).parent),
    ).replace("\\", "/")


def asset(page: str, name: str) -> str:
    return rel_to(page, f"assets/{name}")


def inline(text: str) -> str:
    escaped = html.escape(" ".join(text.split()))
    return re.sub(r"`([^`]+)`", r"<code>\1</code>", escaped)


def nav_html(page: str, active: str) -> str:
    items = []
    for target, label, key in NAV:
        current = ' aria-current="page"' if key == active else ""
        items.append(f'<a href="{rel_to(page, target)}"{current}>{html.escape(label)}</a>')
    return "\n        ".join(items)


def wrap_tables(body: str) -> str:
    return re.sub(
        r"(<table class=\"data\">.*?</table>)",
        r'<div class="table-wrap">\1</div>',
        body,
        flags=re.S,
    )


def layout(
    *,
    page: str,
    active: str,
    title: str,
    body: str,
    meta: dict,
    description: str | None = None,
) -> str:
    desc = description or meta["descriptor"]
    repo = meta["repository"]
    return f"""<!doctype html>
<html lang="en">
  <head>
    <meta charset="utf-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1" />
    <meta name="description" content="{html.escape(desc)}" />
    <title>{html.escape(title)}</title>
    <link rel="stylesheet" href="{asset(page, "site.css")}" />
  </head>
  <body>
    <div class="shell">
      <header class="site-header">
        <a class="brand" href="{rel_to(page, "index.html")}">
          <svg class="brand-mark" viewBox="0 0 80 80" role="img" aria-label="Fireweed branch signal mark">
            <path d="M40 70V10M40 25 18 38m22 4 22-13M40 51 13 66m27-6 27-16" fill="none" stroke="currentColor" stroke-width="5" stroke-linecap="square"/>
            <circle cx="40" cy="10" r="8" fill="#c13d74"/>
            <circle cx="18" cy="38" r="5" fill="#0f766e"/>
            <circle cx="62" cy="29" r="5" fill="#92ad61"/>
          </svg>
          <h1>{html.escape(meta["product"])}</h1>
          <span>{html.escape(meta["badge"])}</span>
        </a>
        <nav class="site-nav" aria-label="Primary">
        {nav_html(page, active)}
        </nav>
      </header>
      <main>
{wrap_tables(body)}
      </main>
      <footer class="site-footer">
        <p>
          {html.escape(meta["product"])} · {html.escape(meta["status"])} ·
          issues welcome · code contributions not accepted ·
          {html.escape(meta["license"])}.
        </p>
        <p>
          Source and documents:
          <a href="{html.escape(repo)}">{html.escape(repo.removeprefix("https://"))}</a>.
          Full DSL reference: <a href="{gh(meta, "api008")}">API-008</a>.
          Voice and style: <a href="{rel_to(page, "DESIGN.md")}">DESIGN.md</a>.
          See <a href="{rel_to(page, "contribute.html")}">contribute</a> and
          <a href="{rel_to(page, "support.html")}">support</a>.
        </p>
      </footer>
    </div>
    <script src="{asset(page, "site.js")}"></script>
  </body>
</html>
"""


def code_block(label: str, code: str, lang: str) -> str:
    return f"""<div class="code-block">
  <div class="label"><span>{html.escape(label)}</span><span>{html.escape(lang)}</span></div>
  <pre><code>{html.escape(code.rstrip())}</code></pre>
</div>"""


def source(rel: str) -> str:
    return (EX_SRC / rel).read_text(encoding="utf-8")


HOME_EXAMPLES = 6


def page_home(meta: dict, examples: list[dict]) -> str:
    cards = "".join(
        f"""
          <article class="card card-body">
            <h3>{html.escape(ex["title"])}</h3>
            <p>{inline(ex["summary"])}</p>
            <p><a href="examples/{html.escape(ex["slug"])}.html">Read the example →</a></p>
          </article>"""
        for ex in examples[:HOME_EXAMPLES]
    )
    body = f"""
        <section class="hero hero-home">
          <div class="hero-copy">
          <div class="badge-row">
            <span class="badge warn">data-plane DSL</span>
            <span class="badge neutral">PostgreSQL 18</span>
            <span class="badge neutral">Turso + S3</span>
            <span class="badge neutral">{html.escape(meta["status"])}</span>
          </div>
          <h2>{html.escape(meta["descriptor"])}</h2>
          <p class="lede">
            Declare a space's queues, tables and reads in a schema document.
            Change them with programs: lists of typed statements, such as claim,
            settle, update and select, that run in order as one transaction.
            Two executors run the same programs with the same results:
            PostgreSQL 18, and Turso with its log shipped to S3. Each turns
            every statement into indexed SQL and keeps no rows in the process
            between calls.
          </p>
          <div class="hero-actions">
            <a class="btn" href="get-started.html">Get started</a>
            <a class="btn secondary" href="architecture.html">Architecture</a>
            <a class="btn secondary" href="examples/index.html">Browse examples</a>
            <a class="btn secondary" href="performance.html">Performance</a>
            <a class="btn secondary" href="api/index.html">DSL reference</a>
          </div>
          </div>
          <aside class="signal-panel" aria-label="From documents to SQL">
            <span class="signal-label">Documents to SQL</span>
            <svg class="signal-mark" viewBox="0 0 360 360" role="img" aria-label="Branch Signal mark">
              <path d="M180 322V38M180 108 74 170m106 8 106-62M180 228 49 303m131-35 131-76" fill="none" stroke="#f8f5eb" stroke-width="5" stroke-linecap="square"/>
              <circle cx="180" cy="38" r="28" fill="#c13d74" stroke="#17211d" stroke-width="3"/>
              <circle cx="74" cy="170" r="17" fill="#0f766e" stroke="#17211d" stroke-width="3"/>
              <circle cx="286" cy="116" r="17" fill="#92ad61" stroke="#17211d" stroke-width="3"/>
              <circle cx="49" cy="303" r="12" fill="#d87950" stroke="#17211d" stroke-width="3"/>
              <circle cx="311" cy="192" r="12" fill="#f5c85b" stroke="#17211d" stroke-width="3"/>
            </svg>
            <div class="signal-states"><span>schema</span><span>program</span><span>check</span><span>SQL</span></div>
          </aside>
        </section>

        <div class="section-title"><h2>Two documents</h2></div>
        <div class="grid-3">
          <article class="card card-body">
            <h3>Schema</h3>
            <p>
              Queues, tables and sequenced tables with typed fields, indexes,
              merge rules, retention and named, versioned reads. Each object
              becomes a real table. Changes only add.
            </p>
          </article>
          <article class="card card-body">
            <h3>Program</h3>
            <p>
              <code>insert</code>, <code>claim</code>, <code>settle</code>,
              <code>renew</code>, <code>update</code>, <code>delete</code>,
              <code>assert</code>, <code>select</code>, <code>read</code>,
              <code>pause</code> and <code>resume</code>. Predicates and
              assignments are typed data, never SQL text.
            </p>
          </article>
          <article class="card card-body">
            <h3>Checked, then lowered</h3>
            <p>
              A program is checked against the schema: names resolve, types match
              with no implicit casts, and every selection uses an index. Then the
              executor turns each statement into SQL with bound parameters.
            </p>
          </article>
        </div>

        <div class="section-title"><h2>The database does the work</h2></div>
        <div class="grid-3">
          <article class="card card-body">
            <h3>Indexes choose rows</h3>
            <p>
              A <code>where</code> must test an indexed column. A claim reads the
              <code>(due_at, priority, id)</code> claim index, so it reads about
              <code>limit</code> entries however many items are sleeping.
            </p>
          </article>
          <article class="card card-body">
            <h3>Writers are ordered</h3>
            <p>
              A claim never leases an item twice, and a counted row can't change
              before the program commits. PostgreSQL does it with row locks;
              Turso runs one writer per space.
            </p>
          </article>
          <article class="card card-body">
            <h3>Its clock decides what is due</h3>
            <p>
              Due items, lapsed leases and retention are conditions on stored
              times, read against one clock per space. No caller drives a tick.
            </p>
          </article>
        </div>

        <div class="callout">
          <p>
            <code>fireweed-dsl</code> is the language. Two executors run it and
            pass the same conformance suite: <code>fireweed-postgres</code> for
            PostgreSQL 18 and <code>fireweed-turso</code> for Turso with its log
            in S3. All are on crates.io. See <a href="support.html">support</a>.
          </p>
        </div>

        <div class="section-title"><h2>Examples</h2></div>
        <div class="grid-3">{cards}
        </div>
        <p><a href="examples/index.html">All {len(examples)} examples →</a></p>
"""
    return layout(
        page="index.html",
        active="home",
        title="Fireweed — data-plane DSL for queues and tables",
        body=body,
        meta=meta,
    )


def page_why(meta: dict) -> str:
    body = f"""
        <div class="page-intro">
          <h2>Why Fireweed</h2>
          <p>
            Fireweed is the data plane for Snorri and Cayce. It holds the durable
            workflow data that is high in volume or rate of change: work items,
            workflow state, per-recipient state, admission chunk state, operational
            events and timelines. Each kind gets a declared shape and a real table,
            so a consumer doesn't keep it in process memory or rewrite one large
            JSON document on every change.
          </p>
        </div>
        <table class="data">
          <thead>
            <tr><th>Need</th><th>In Fireweed</th></tr>
          </thead>
          <tbody>
            <tr>
              <td>Work that becomes due, is leased and finishes</td>
              <td>A queue. <code>claim</code> leases due items in <code>(due_at, priority, id)</code> order; <code>settle</code> ends a lease as <code>complete</code>, <code>fail</code>, <code>retry</code> or <code>release</code>.</td>
            </tr>
            <tr>
              <td>Keyed state that must not go backwards</td>
              <td>A table with merge rules: <code>add_only</code> sets and <code>non_decreasing</code> numbers and times.</td>
            </tr>
            <tr>
              <td>History in commit order</td>
              <td>A sequenced table: ids are gapless and in commit order, and rows are never updated.</td>
            </tr>
            <tr>
              <td>A change across several objects</td>
              <td>One program. Its statements run in order in one transaction; a rejection rolls all of them back.</td>
            </tr>
            <tr>
              <td>Compare-and-set and guards</td>
              <td><code>update</code> with <code>expect</code>, and <code>assert</code>, which counts rows and writes nothing.</td>
            </tr>
            <tr>
              <td>Retrying a write whose outcome is unknown</td>
              <td>A request id. A replay returns the recorded response; the same id with a different program fails with <code>request_id_conflict</code>.</td>
            </tr>
            <tr>
              <td>Counts and lists for a UI</td>
              <td><code>select</code> with <code>aggregate</code> over an index, and declared reads.</td>
            </tr>
          </tbody>
        </table>
        <div class="prose">
          <h2>A space is the unit of atomic change</h2>
          <p>
            A space is one atomic domain owned by one tenant, never wider than one
            workflow or one campaign. A program runs in one space. Snorri uses one
            space per workflow, holding all its runs; a run is an indexed
            <code>run</code> field on its items and rows.
          </p>
          <h2>Outside Fireweed</h2>
          <ul>
            <li>The control plane: tenants, campaign definitions and configuration, in its own PostgreSQL.</li>
            <li>Exhaust: logs, traces, full history and analytics across data sets go to Niflheim.</li>
            <li>State a tenant shares across all its spaces, such as send caps and rate windows.</li>
            <li>Large payloads: a field holds a reference.</li>
            <li>SQL from consumers, and joins. A lookup inside a <code>where</code> tests existence only.</li>
          </ul>
          <p>
            The decisions behind this boundary are in
            <a href="{gh(meta, "adr027")}">ADR-027</a>.
          </p>
        </div>
"""
    return layout(
        page="why.html",
        active="why",
        title="Why Fireweed",
        body=body,
        meta=meta,
        description="What Fireweed holds for its consumers, and what stays outside it.",
    )


def page_architecture(meta: dict) -> str:
    body = f"""
        <div class="page-intro">
          <h2>Architecture &amp; physical data design</h2>
          <p>
            Fireweed separates consumer workflow logic from storage behind a
            zero-I/O typed DSL (<code>fireweed-dsl</code>), a config-driven host
            facade (<code>fireweed</code>), a UMF schema and action bridge
            (<code>fireweed-umf</code>), and two conformance-qualified SQL
            executors: PostgreSQL 18 and local NVMe Turso MVCC with S3 log
            shipping. Canonical sources:
            <a href="{gh(meta, "arch")}">architecture.md</a>,
            <a href="{gh(meta, "arch_model")}">architecture-model.toml</a>, and
            <a href="{gh(meta, "data_design")}">data-design.md</a>.
          </p>
        </div>

        <nav class="api-jump" aria-label="Architecture sections">
          <a href="#architecture">System &amp; Boundary</a>
          <a href="#executors">Dual Executors</a>
          <a href="#data-design">Physical Data Design</a>
          <a href="#durability-horizons">Durability &amp; Horizons</a>
          <a href="api/index.html#api-008">DSL &amp; UMF Contracts →</a>
        </nav>

        <section class="api-section" id="architecture">
          <h2>System &amp; consumer boundary architecture</h2>
          <div class="prose">
            <p>
              Application crates (Snorri and Cayce) depend solely on
              <code>fireweed-dsl</code> and execute programs over an
              <code>Arc&lt;dyn Executor&gt;</code>. They never issue raw SQL,
              open database drivers, or hold tenant-wide counters inside a
              Fireweed space.
            </p>
          </div>
          <div class="grid-3">
            <article class="card card-body">
              <h3><code>fireweed</code> host facade</h3>
              <p>
                Parses one YAML/JSON <code>Config</code> (<code>backend: postgres | turso</code>)
                via <code>fireweed::open</code> or
                <code>fireweed::open_with_clock</code> (injectable
                <code>fireweed::Clock</code>). Configures PostgreSQL TLS
                (<code>PostgresTlsConfig</code> / <code>PostgresTlsMode</code>:
                <code>disable</code>, <code>require</code>, <code>verify</code>
                with <code>rustls</code> and optional PEM <code>ca_cert</code>),
                forwards the opt-in <code>telemetry</code> feature, and exposes
                per-space ownership grants via
                <code>Backend::acquire</code>, <code>Backend::release</code>,
                and <code>Backend::close</code>.
              </p>
            </article>
            <article class="card card-body">
              <h3><code>fireweed-dsl</code> boundary</h3>
              <p>
                Zero-I/O, <code>#![forbid(unsafe_code)]</code> crate with no
                database drivers or async runtime. Defines <code>Schema</code>,
                <code>Program</code>, 11 statements, typed
                <code>StatementResult</code>, the static index/type/limit
                checker (<code>check::resolve</code>), canonical SHA-256 request
                fingerprinting, and the five-method <code>Executor</code> trait.
              </p>
            </article>
            <article class="card card-body">
              <h3><code>fireweed-umf</code> bridge</h3>
              <p>
                Registers <code>fireweed.space</code> (<code>0.1.0</code>,
                <a href="api/index.html#api-009">API-009</a>) and
                <code>fireweed.actions</code> (<code>0.1.0</code>,
                <a href="api/index.html#api-010">API-010</a>) on UMF 0.10.18.
                Compiles canonical <code>umf.tables</code> space schemas and
                lowers all seven portable <code>umf.actions.*</code> profiles
                plus <code>FireweedActionProgram</code> directly via typed Rust
                IR with zero UTF-16 value trees on the hot path.
              </p>
            </article>
          </div>
          <div class="callout">
            <p>
              <strong>Excluded external planes (ADR-027):</strong> Control Plane
              PostgreSQL (tenants, suppression masters, Turso placement epochs),
              Dragonfly (tenant-wide send caps and rate windows), and Niflheim
              (entity resolution, profiles, large payloads, and full historical
              exhaust) remain strictly outside Fireweed.
            </p>
          </div>

          <div class="arch-diagram-card" data-tabgroup>
            <div class="arch-diagram-head">
              <h3>Architecture views (<code>umf.visual</code> 1.5.0)</h3>
              <div class="arch-diagram-links">
                <a href="assets/diagrams/fireweed-overview.svg">Open overview SVG</a>
                <a href="assets/diagrams/fireweed-internals.svg">Open internals SVG</a>
                <a href="{gh(meta, "arch_model")}">Model TOML</a>
              </div>
            </div>
            <div class="api-tabs" role="tablist" aria-label="Architecture diagrams">
              <button class="api-tab" type="button" role="tab" aria-selected="true" aria-controls="diag-overview">System &amp; Consumer Boundary</button>
              <button class="api-tab" type="button" role="tab" aria-selected="false" aria-controls="diag-internals">Queue, Lease Fencing &amp; UMF Internals</button>
            </div>
            <div class="api-panel" id="diag-overview" role="tabpanel">
              <div class="arch-diagram-frame">
                <img src="assets/diagrams/fireweed-overview.svg" alt="Fireweed System and Consumer Boundary Architecture diagram showing Snorri, Cayce, UMF/CLI, DSL and facade boundary, PostgreSQL 18 and Turso plus S3 executors, and excluded external planes" loading="lazy" />
              </div>
              <p class="arch-diagram-caption">
                System context generated from <code>docs/helix/02-design/architecture-model.toml</code>:
                consumers call Fireweed exclusively through typed DSL programs or UMF actions over
                <code>Arc&lt;dyn Executor&gt;</code>, never raw SQL or tenant-wide counters.
              </p>
            </div>
            <div class="api-panel" id="diag-internals" role="tabpanel">
              <div class="arch-diagram-frame">
                <img src="assets/diagrams/fireweed-internals.svg" alt="Fireweed Durable Queue, Lease Fencing and UMF Action Internals diagram showing UMF lowering, static checker, open_space replay gate, partial indexes, SKIP LOCKED claimer, token fencer, settle, Turso S3 shipper, sweep and opt-in telemetry" loading="lazy" />
              </div>
              <p class="arch-diagram-caption">
                Single-transaction execution path: UMF lowering and static checking feed
                <code>open_space</code> replay and savepoint guards, index-bounded SQL,
                token/version-fenced leases, bounded sweeps, S3 conditional-put shipping, and
                opt-in <code>fireweed::runtime</code> telemetry.
              </p>
            </div>
          </div>
        </section>

        <section class="api-section" id="executors">
          <h2>Dual executors: <code>PgExecutor</code> vs <code>TursoExecutor</code></h2>
          <div class="prose">
            <p>
              Both executors implement <code>fireweed_dsl::Executor</code> and
              pass the shared conformance suite
              (<code>crates/fireweed-conformance</code>) and all seven UMF
              <code>actions-tx</code> fixtures. Choose an executor at host
              startup based on operational footprint; see
              <a href="{gh(meta, "pg_exec")}">postgres-executor.md</a> and
              <a href="api/rust.html">Rust crates</a>.
            </p>
          </div>
          <table class="data">
            <thead>
              <tr>
                <th>Dimension</th>
                <th><code>PgExecutor</code> (PostgreSQL 18)</th>
                <th><code>TursoExecutor</code> (Turso MVCC + S3)</th>
              </tr>
            </thead>
            <tbody>
              <tr>
                <td>Concurrency &amp; isolation</td>
                <td>Connection pool; <code>READ COMMITTED</code>; <code>FOR UPDATE SKIP LOCKED</code> claims, <code>FOR UPDATE</code> mutations, <code>FOR SHARE</code> guards; retries SQLSTATE <code>40001</code>/<code>40P01</code> up to 5 times before <code>Error::Contention</code>.</td>
                <td>One local MVCC database and single-writer file lock per space (<code>Serializable</code> within a space, <code>Predicate</code> phantom protection); distinct spaces run in parallel.</td>
              </tr>
              <tr>
                <td>Authoritative clock</td>
                <td><code>fireweed.now()</code> defaults to transaction start time; <code>open_with_clock</code> samples once per attempt and applies <code>SET LOCAL fireweed.now</code>.</td>
                <td>Nondecreasing per-space microsecond clock floor by default; <code>open_with_clock</code> samples the injected <code>Clock</code> once per transaction with no floor.</td>
              </tr>
              <tr>
                <td>In-process state</td>
                <td>Zero cached rows, schemas, or prepared statements between calls; unprepared text-bound SQL.</td>
                <td>Open file locks, shipping state, and a per-space schema cache (<code>OpenSpace.schema</code>) verified against <code>fw_space.version</code> and cleared on schema apply or close.</td>
              </tr>
              <tr>
                <td>Scan &amp; timeout guards</td>
                <td><code>SET LOCAL enable_seqscan = off</code>, <code>statement_timeout = 5s</code> on execute/batch/sweep/apply, and <code>lock_timeout = 4s</code> on <code>apply_schema</code>.</td>
                <td>Index-backed SQL verified by test <code>ScanProbe</code>; 5 s statement timeout per space lane.</td>
              </tr>
              <tr>
                <td>Durability &amp; log shipping</td>
                <td>Replicated PostgreSQL commit (<code>tracked</code> and <code>durable</code> both commit normally and report <code>durable</code>); <code>fire_and_forget</code> sets <code>synchronous_commit = off</code>; <code>durable</code> reads flush WAL via <code>pg_logical_emit_message</code>.</td>
                <td>Local NVMe fsync for <code>tracked</code>; optional S3 conditional-put log shipping (<code>&lt;prefix&gt;/&lt;tenant hex&gt;/&lt;space hex&gt;/log/&lt;seq&gt;</code> with <code>If-None-Match: *</code> and checkpoint images under <code>img/</code>) for <code>durable</code>.</td>
              </tr>
              <tr>
                <td>Checkpoints, backpressure &amp; fencing</td>
                <td>Standard PostgreSQL WAL and autovacuum; queue tables use <code>fillfactor = 80</code> for HOT lease-omitted renews.</td>
                <td>Auto-checkpoints disabled (<code>-1</code>); background <code>Passive</code> checkpoints every <code>4 MiB</code> (<code>PASSIVE_CHECKPOINT_BYTES</code>); shipped <code>BaseRef</code>/<code>DeltaRef</code> image generation at <code>16 MiB</code> (<code>checkpoint_bytes</code>); non-shipping post-reply <code>Truncate</code> at <code>32 MiB</code> (<code>LOCAL_TRUNCATE_BYTES</code>); <code>64 MiB</code> <code>max_unshipped_bytes</code> backpressure (<code>RetryLater</code>); higher-epoch S3 conflict fences writer permanently with <code>NotOwner</code>.</td>
              </tr>
              <tr>
                <td>Runtime telemetry</td>
                <td>Default-off <code>telemetry</code> feature emits anonymous <code>fireweed::runtime</code> events (<code>execute_finished</code>, <code>execute_batch_finished</code>, <code>contention_retry</code>, <code>statement_canceled</code>, <code>sweep_finished</code>).</td>
                <td>Default-off <code>telemetry</code> feature emits anonymous <code>fireweed::runtime</code> events (<code>execute_finished</code>, <code>execute_batch_finished</code>, <code>sweep_finished</code>, <code>shipping_backlog</code>, <code>checkpoint_finished</code>, <code>ownership_fenced</code>).</td>
              </tr>
            </tbody>
          </table>
        </section>

        <section class="api-section" id="data-design">
          <h2>Physical data design &amp; operational envelope</h2>
          <div class="prose">
            <p>
              Each Fireweed space owns at most one Snorri workflow or one Cayce
              campaign (all its runs live in that space, indexed by a
              <code>run</code> field). Logical API-008 schemas compile to
              equivalent physical structures on both backends
              (<a href="{gh(meta, "data_design")}">data-design.md</a>).
            </p>
          </div>
          <div class="grid-2">
            <article class="card card-body">
              <h3>PostgreSQL 18: Layout A (<code>fws_&lt;id&gt;</code>)</h3>
              <p>
                Shared catalog <code>fireweed.spaces</code> maps
                <code>(tenant, space)</code> to schema <code>fws_&lt;id&gt;</code>,
                stored <code>schema_doc</code>, and monotonic
                <code>horizon</code>. Each space schema holds <code>q_&lt;name&gt;</code>
                (<code>fillfactor = 80</code>), <code>t_&lt;name&gt;</code>,
                <code>fw_requests</code>, <code>fw_queue_state</code>,
                <code>fw_sequences</code>, and sequence <code>fw_versions</code>
                (~43 relations per workflow space in SPIKE-002's Snorri/Cayce schema).
              </p>
              <p>
                Queues get a unique <code>key</code> index, partial claim index
                <code>(due_at, priority [DESC], id) WHERE state IN ('pending', 'leased')</code>,
                partial <code>finished_at</code> retention index,
                <code>(state, due_at, attempts)</code> sweep index, scalar
                <code>(f_&lt;field&gt;, id)</code> btrees, and GIN indexes on
                <code>text_set</code>. Text uses <code>COLLATE "C"</code> to
                match UMF <code>umf.tables</code> DDL parity.
              </p>
            </article>
            <article class="card card-body">
              <h3>Turso MVCC: per-space database</h3>
              <p>
                Each space has its own SQLite/Turso MVCC database holding
                <code>fw_space</code>, <code>fw_requests</code>,
                <code>fw_queue_state</code>, <code>fw_sequences</code>, and
                <code>fw_counters</code> (IDs and statement-level versions),
                alongside <code>q_&lt;name&gt;</code> and <code>t_&lt;name&gt;</code>.
                Timestamps are 64-bit Unix microseconds (<code>INTEGER</code>).
              </p>
              <p>
                Queues use the partial <code>q_&lt;name&gt;_due</code> claim
                index on <code>(due_at, priority [DESC], id) WHERE state IN ('pending', 'leased')</code>
                and partial <code>q_&lt;name&gt;_done</code> on non-null
                <code>finished_at</code> (no active <code>claim_at</code> column;
                <code>layout_upgrade</code> migrates legacy spaces). Indexed
                <code>text_set</code> fields use companion <code>(value, id)</code>
                side tables named <code>x_q_&lt;name&gt;_&lt;field&gt;</code> and
                <code>x_t_&lt;name&gt;_&lt;field&gt;</code>.
              </p>
            </article>
          </div>

          <div class="prose">
            <h3>PostgreSQL catalog scaling envelope (<code>SPIKE-002</code> &amp; ADR-027 Q31)</h3>
            <p>
              <a href="{gh(meta, "spike002")}">SPIKE-002</a> measured PostgreSQL
              18.7 comparing implemented Layout A (schema-per-space) against
              Layout B (shared tables leading with <code>space_id</code>) at
              1,024 and 4,096 spaces, plus <code>LIST</code> partitioning vs
              stepped <code>DELETE</code> for run retirement:
            </p>
          </div>
          <table class="data">
            <thead>
              <tr>
                <th>Measured scenario (PG 18.7)</th>
                <th>Catalog &amp; memory</th>
                <th>Operational impact</th>
              </tr>
            </thead>
            <tbody>
              <tr>
                <td>Layout A at 1,024 spaces (~43 relations/space)</td>
                <td><code>44,453</code> <code>pg_class</code> rows (<code>207 MiB</code> catalog); backend RSS <code>179–522 MiB</code></td>
                <td><code>13,437</code> autovacuum + <code>24,113</code> autoanalyze jobs; <code>26</code> ten-second stall windows with commit latency <code>&gt;5 s</code>.</td>
              </tr>
              <tr>
                <td>Layout A at 4,096 spaces</td>
                <td><code>176,549</code> <code>pg_class</code> rows (<code>757 MiB</code> catalog); backend RSS <code>686 MiB</code> unprepared / <code>1,721 MiB</code> prepared</td>
                <td>Severe catalog pressure; Layout B (<code>2–3 MiB</code> backend RSS) beat Layout A on every steady-state metric at 1,024+ spaces.</td>
              </tr>
              <tr>
                <td><code>LIST</code> partitioning by <code>run</code> vs unpartitioned stepped <code>DELETE</code></td>
                <td>80–500 partitions vs single table</td>
                <td>80 partitions cut claim rate <code>3.5×</code> (<code>1,000 → 286–289 batches/s</code>; <code>24/s</code> at 500); unpartitioned stepped <code>DELETE</code> retired <code>15k–50k</code>-row runs in <code>0.36–1.3 s</code> without degrading claim p99.</td>
              </tr>
            </tbody>
          </table>
          <div class="callout warn">
            <p>
              <strong>Operational guidance (ADR-027 Q31 remains open):</strong>
              Counts below 1,024 spaces were not directly measured in SPIKE-002;
              its few-hundred-space range for Layout A is an extrapolation
              requiring space-affinity connection pooling and raised
              autovacuum/analyze thresholds for small tables. Clusters exceeding
              a few hundred active spaces should route to Turso + S3 or await an
              adopted Layout B decision.
            </p>
          </div>
        </section>

        <section class="api-section" id="durability-horizons">
          <h2>Durability, request-ID horizons &amp; stepped run retirement</h2>
          <div class="prose">
            <p>
              Fireweed guarantees exact replay and bounded maintenance without
              unbounded request-log growth or full-table cleanup stalls.
            </p>
          </div>
          <table class="data">
            <thead>
              <tr>
                <th>Mechanism</th>
                <th>Invariant &amp; implementation</th>
              </tr>
            </thead>
            <tbody>
              <tr>
                <td><code>fw_requests</code> SHA-256 receipt &amp; skew guard</td>
                <td>Recorded programs carry <code>request_id</code> and RFC 3339 <code>issued_at</code>. The checker computes a canonical SHA-256 fingerprint; resending the same <code>request_id</code> with a different program fails with <code>RequestIdConflict</code>. <code>issued_at</code> more than <code>+5 m</code> (<code>300,000 ms</code>) ahead of the authoritative clock fails with <code>Invalid</code>.</td>
              </tr>
              <tr>
                <td>Monotonic <code>horizon</code> &amp; rejection replay</td>
                <td>Rejections roll back writes to <code>SAVEPOINT program</code> while persisting the rejection receipt in <code>fw_requests</code>. <code>sweep</code> advances <code>horizon = greatest(horizon, now - request_retention)</code> monotonically before pruning old receipts, so any request with <code>issued_at &lt; horizon</code> fails with <code>RequestExpired</code> even after receipt deletion or clock rewind.</td>
              </tr>
              <tr>
                <td>D72 unrecorded hot-path writes</td>
                <td>Read-only programs and programs whose every write is a <code>claim</code>, standalone <code>settle</code>, or lease-only <code>renew</code> (without <code>set</code> or <code>body</code>) may omit <code>request_id</code>, avoiding <code>fw_requests</code> write amplification on high-rate worker loops.</td>
              </tr>
              <tr>
                <td>Durability tiers &amp; replay recheck</td>
                <td><code>fire_and_forget &lt; tracked &lt; durable</code> (default <code>durable</code> for writes; unrecorded reads wait for nothing unless naming <code>durable</code>). Resending an identical recorded program whose response was lost or returned <code>tracked</code> applies nothing and waits until the log as of replay is durable.</td>
              </tr>
              <tr>
                <td>Stepped run retirement (ADR-027 Q42 open)</td>
                <td><code>sweep</code> removes only finished queue items past <code>retention</code> and table rows past <code>expire_after_write</code>. Non-expiring tables keyed by <code>[run, …]</code> (such as admission chunks or per-run re-entry state) remain until the caller retires them with bounded stepped <code>delete</code> (<code>on_limit: step</code>, <code>step_by: key</code> returning <code>last_key</code>, or <code>step_by: id</code> with <code>leased: skip</code> on queues). Dedicated <code>retire(tenant, space, run, batch)</code> remains an unadopted draft under ADR-027 Q42.</td>
              </tr>
            </tbody>
          </table>
          <div class="prose">
            <p>
              See <a href="performance.html">Performance</a> for measured NVMe
              vs S3 throughput across durability tiers, and
              <a href="api/index.html#claim-renew-settle">DSL reference</a> for
              the full statement and UMF action contracts.
            </p>
          </div>
        </section>
"""
    return layout(
        page="architecture.html",
        active="architecture",
        title="Architecture & Data Design — Fireweed",
        body=body,
        meta=meta,
        description="Fireweed host facade, dual PostgreSQL 18 and Turso+S3 executors, umf.visual architecture diagrams, physical data design, SPIKE-002 scaling envelope, and durability horizons.",
    )


def page_concepts(meta: dict) -> str:
    body = f"""
        <div class="page-intro">
          <h2>Concepts</h2>
          <p>
            Spaces, shapes, programs, time and request ids. The
            <a href="api/index.html">reference</a> lists every key and statement;
            <a href="{gh(meta, "api008")}">API-008</a> is the full specification.
          </p>
        </div>
        <div class="prose">
          <h2>Shapes</h2>
        </div>
        <table class="data">
          <thead><tr><th>Shape</th><th>Columns</th><th>Holds</th></tr></thead>
          <tbody>
            <tr><td>Queue</td><td><code>id</code>, <code>key</code>, <code>state</code>, <code>priority</code>, <code>due_at</code>, <code>attempts</code>, <code>version</code>, <code>lease_owner</code>, timestamps and a JSON <code>body</code>, then the declared fields</td><td>Work items: sends, workflow instance heads, effects, external events deduplicated by key</td></tr>
            <tr><td>Table</td><td><code>id</code>, <code>version</code>, <code>created_at</code>, <code>updated_at</code>, <code>expires_at</code> with <code>expire_after_write</code>, then the declared fields; the <code>key</code> fields get a unique index</td><td>Keyed state, idempotency records, admission chunks, suppression flags, counters</td></tr>
            <tr><td>Sequenced table</td><td>A table without <code>key</code>, whose <code>id</code> comes from a counter row in the same transaction</td><td>Timelines and transition history</td></tr>
          </tbody>
        </table>
        <div class="prose">
          <p>
            Field types are <code>text</code>, <code>int</code>, <code>float</code>,
            <code>bool</code>, <code>timestamp</code>, <code>json</code> and
            <code>text_set</code>. Every declared field may be null.
            <code>index: true</code> creates an index on a field, a GIN index for a
            <code>text_set</code>. A table field may declare a merge rule:
            <code>add_only</code> for a set, <code>non_decreasing</code> for a number
            or time. An update that breaks it rejects the program unless it sets
            <code>override_merge: true</code>.
          </p>
          <p>
            Schema changes only add: queues and tables with any indexes, unindexed
            fields on existing objects, and reads or read versions. They can also
            raise <code>request_retention</code> and a queue's <code>retention</code>.
            A field added to a live object can't be indexed, because building the
            index would block the object's writes.
          </p>

          <h2>Queue items</h2>
          <p>
            An item is <code>pending</code>, <code>leased</code>, <code>complete</code>
            or <code>failed</code>. <code>due_at</code> is when it next needs
            attention: when a pending item becomes claimable, or when a lease
            expires. A claim leases due items in <code>(due_at, priority, id)</code>
            order, so priority breaks ties among items due at the same instant.
          </p>
          <ul>
            <li>Each claim charges an attempt and returns a random lease token and the item's current <code>version</code>.</li>
            <li><code>settle</code> and <code>renew</code> address up to 1,000 items by <code>id</code> and <code>token</code>, with an optional expected <code>version</code> and per-item <code>params</code> for values that differ across items. A wrong token, version mismatch or lapsed lease reports <code>stale</code> and leaves the item alone (or rejects the program with <code>stale_lease</code> when <code>require_all: true</code>).</li>
            <li>Unified <code>renew</code> takes any combination of <code>lease</code> (extending <code>due_at</code>), <code>set</code> and <code>body</code>, keeping <code>state</code>, <code>lease_owner</code>, <code>lease_token</code> and <code>attempts</code> intact, advancing <code>version</code> once, and returning each applied item's new <code>version</code>. Omitting <code>lease</code> leaves <code>due_at</code> untouched and avoids rewriting the claim index.</li>
            <li>A lapsed lease makes the item claimable again if it has attempts left; otherwise it counts as <code>failed</code>. <code>max_attempts: unlimited</code> turns the bound off.</li>
            <li><code>release</code> gives the claim's attempt back, so a timer that charges nothing is a <code>release</code> settle with <code>after</code>.</li>
            <li>Every change gives the item a new <code>version</code> from a sequence per space, so a key's versions never repeat, even after a delete and a reinsert.</li>
          </ul>

          <h2>Every selection uses an index</h2>
          <p>
            A <code>where</code> in <code>select</code>, <code>update</code>,
            <code>delete</code> and <code>assert</code> needs an access term: an
            <code>eq</code>, <code>in</code> or <code>contains</code> between an
            indexed column and a value. Ranges narrow an access term but aren't
            one. Selecting by <code>ids</code> or <code>keys</code> needs no
            <code>where</code>, and an aggregate whose columns one btree index holds
            reads that index. Every statement has a limit, and every transaction
            runs under a 5 s statement timeout.
          </p>

          <h2>One clock per space</h2>
          <p>
            Every statement reads the request time from one clock. On PostgreSQL
            it is <code>fireweed.now()</code>, the transaction's start time; tests
            set the session setting <code>fireweed.now</code> to fix an instant.
            On Turso it is the engine's clock, which never goes back within a
            space. Time-driven changes are
            conditions on stored times: a pending item is claimable once
            <code>due_at &lt;= now</code>, and every statement that reads
            <code>state</code> sees the effective state. <code>sweep</code> writes
            effective states back and deletes finished items past retention,
            expired table rows and old request records. Results don't depend on
            when it runs.
          </p>

          <h2>One program, one transaction</h2>
          <p>
            Statements run in order, and each sees the effects of those before it.
            A statement can reject the program: <code>key_conflict</code>,
            <code>stale_lease</code>, <code>limit_exceeded</code>,
            <code>expect_unmet</code> or <code>merge_violation</code>. Then every
            statement rolls back and the response names the statement and reason.
            On PostgreSQL, programs run at <code>READ COMMITTED</code> and guards
            lock the rows they count. On Turso, one writer per space runs its
            programs one at a time.
          </p>
          <p>
            A program carrying a <code>request_id</code> and the
            <code>issued_at</code> time the caller created it is safe to resend:
            a replay returns the recorded response, rejections included, without
            re-applying writes. A request issued before
            <code>now - request_retention</code> fails with
            <code>request_expired</code> and has no effect. To keep hot-path
            writes free of <code>fw_requests</code> overhead, read-only programs
            and programs whose every write is a <code>claim</code>, a
            <code>settle</code> or a lease-only <code>renew</code> (without
            <code>set</code> or <code>body</code>) may omit
            <code>request_id</code>; every other write requires one.
          </p>

          <h2>Durability (NVMe vs. S3)</h2>
          <p>
            Every writing program asks for one of three levels, ordered
            <code>fire_and_forget &lt; tracked &lt; durable</code> (default
            <code>durable</code>):
          </p>
          <ul>
            <li><code>fire_and_forget</code>: visible locally without fsync or WAL flush; may be lost on crash.</li>
            <li><code>tracked</code>: survives local storage reopen (fsync on NVMe); streamed asynchronously in batched frames to S3. Ideal for high-throughput, lease-recoverable work (<code>claim</code>, heartbeats, intermediate retries).</li>
            <li><code>durable</code>: survives loss of local storage (replicated PostgreSQL commit, or log frame and all prior frames stored in S3). Use at irreversible boundaries (external ingress <code>insert</code>, at-most-once dispatch intent, terminal completion).</li>
          </ul>
          <p>
            Unrecorded read-only programs wait for nothing by default (no fsync,
            checkpoint or S3 wait) and return no <code>durability</code>; naming
            <code>durable</code> on a read waits until every commit it could have
            read is durable. In Rust, check
            <code>response.committed_at_least(Durability::Durable)</code>.
            Commit durability is separate from per-item success: under
            <code>require_all: false</code>, a durable batch can still contain
            <code>Stale</code> items alongside <code>Applied</code> ones. See
            <a href="performance.html">Performance</a> for measured throughput
            and latency across tiers.
          </p>

          <h2>Executors</h2>
          <p>
            Every executor implements <code>fireweed_dsl::Executor</code>:
            <code>apply_schema</code>, <code>get_schema</code>,
            <code>execute</code>, <code>execute_batch</code> and
            <code>sweep</code>. Application code holds an
            <code>Arc&lt;dyn Executor&gt;</code>; only the host that starts it
            chooses <code>fireweed_postgres::PgExecutor</code> or
            <code>fireweed_turso::TursoExecutor</code>. Only Turso returns
            <code>not_owner</code> (another engine holds the space) and
            <code>retry_later</code> (its log is behind), but callers handle
            every error on either.
          </p>
        </div>
"""
    return layout(
        page="concepts.html",
        active="concepts",
        title="Concepts — Fireweed",
        body=body,
        meta=meta,
    )


def page_get_started(meta: dict, manifest: dict) -> str:
    clone = """git clone https://github.com/7thsense/fireweed.git
cd fireweed
# The Turso tests need nothing else. For the PostgreSQL tests, start a
# PostgreSQL 18 server; any reachable one works.
docker run --rm -d --name fireweed-pg -e POSTGRES_PASSWORD=fireweed \\
  -p 127.0.0.1:5432:5432 postgres:18
FIREWEED_PG_TEST_URL=postgres://postgres:fireweed@127.0.0.1:5432/postgres \\
  cargo test --workspace"""
    deps = """[dependencies]
fireweed = "0.46"      # config-driven facade (PostgreSQL 18 + Turso; feature "s3" for S3 log shipping)
fireweed-dsl = "0.46"  # Schema, Program, Response, Executor trait (no I/O)
serde_json = "1"
tokio = { version = "1", features = ["rt-multi-thread", "macros"] }"""
    cli_usage = """# Build the CLI runner (reads JSON-lines requests on stdin, writes responses on stdout)
cargo build --release -p fireweed-cli
cat <<'EOF' | ./target/release/fireweed --config scripts/perf/configs/turso.yaml
{"id": 1, "op": "apply_schema", "tenant": "acme", "space": "demo", "schema": {"version": 1, "queues": {"work": {}}}}
{"id": 2, "op": "execute", "tenant": "acme", "space": "demo", "program": {"statements": [{"select": {"from": "work", "aggregate": {"n": "count"}, "group_by": ["state"], "limit": 4}}]}}
EOF"""
    snippet = manifest["snippets"][0]
    schema = manifest["schema"]
    body = f"""
        <div class="page-intro">
          <h2>Get started</h2>
          <p>
            Clone the repository and run the executors' tests, then run your own
            schema and programs from Rust on PostgreSQL 18 or Turso.
          </p>
        </div>
        <div class="callout warn">
          <p>
            Prerequisites: Git and <a href="https://rustup.rs/">rustup</a> (the
            repository selects Rust 1.99.0 in <code>rust-toolchain.toml</code>).
            For PostgreSQL, a PostgreSQL 18 server; without
            <code>FIREWEED_PG_TEST_URL</code> its tests skip. Turso needs only a
            directory.
          </p>
        </div>
        <div class="section-title"><h2>1. Run the tests</h2></div>
        {code_block("clone and test", clone, "sh")}
        <div class="prose">
          <p>
            The conformance suite in
            <a href="{gh(meta, "cases")}"><code>crates/fireweed-conformance/src/cases.rs</code></a>
            runs the same schema and program documents on PostgreSQL 18, Turso,
            and Turso with its log shipped, and checks the responses and the rows
            left behind. Each case uses its own space. The documents on the
            <a href="examples/index.html">examples</a> pages are among them.
          </p>
        </div>
        <div class="section-title"><h2>2. Run a program from Rust</h2></div>
        <div class="prose">
          <p>
            Application code depends only on <code>fireweed-dsl</code> and holds
            an <code>Arc&lt;dyn Executor&gt;</code>; the host binary uses the
            <code>fireweed</code> facade (or constructs <code>PgExecutor</code> /
            <code>TursoExecutor</code> directly) from YAML config.
          </p>
        </div>
        {code_block("Cargo.toml", deps, "toml")}
        {code_block(f"docs/site/examples/src/{snippet}", source(snippet), "rust")}
        <div class="prose">
          <p>
            With <code>DATABASE_URL</code> set, the program runs on PostgreSQL;
            without it, on Turso in <code>./fireweed-data</code>. For
            <code>schema.yaml</code>, use the examples'
            <a href="examples/src/{html.escape(schema)}">shared schema</a>; for
            <code>program.yaml</code>, any program from the
            <a href="examples/index.html">examples</a>, starting with
            <a href="examples/create-queue.html">Create a queue</a> or
            <a href="examples/batch-dispatch.html">At-most-once batch dispatch</a>.
            Set <code>issued_at</code> to the current UTC RFC 3339 time whenever
            <code>request_id</code> is present: a request older than
            <code>request_retention</code> (default one day) fails with
            <code>request_expired</code>, and one more than 5 minutes ahead of the
            executor's clock is <code>invalid</code>. Standalone
            <code>claim</code>, <code>settle</code>, lease-only <code>renew</code>
            and read-only programs can omit <code>request_id</code>.
          </p>
          <p>
            Run <code>engine.sweep(tenant, space, 1000)</code> periodically in a
            background task to materialize lapsed leases and delete items past
            <code>retention</code> or <code>expire_after_write</code>.
          </p>
        </div>
        <div class="section-title"><h2>3. Script or benchmark with the CLI</h2></div>
        <div class="prose">
          <p>
            <code>fireweed-cli</code> exposes the same <code>Executor</code>
            over newline-delimited JSON on stdin/stdout (used by
            <code>scripts/perf/run.sh</code> and <code>scripts/perf/dsl_patterns.py</code>).
          </p>
        </div>
        {code_block("fireweed CLI", cli_usage, "sh")}
        <div class="prose">
          <h2>Next</h2>
          <ul>
            <li><a href="examples/batch-dispatch.html">At-most-once batch dispatch</a>: NVMe + S3 durability, unified <code>renew</code>, and stepped <code>delete</code></li>
            <li><a href="performance.html">Performance</a>: measured throughput and latency for every pattern</li>
            <li><a href="concepts.html">Concepts</a>: shapes, leases, durability tiers and request ids</li>
            <li><a href="api/index.html">Reference</a>: interactive contract explorer for every statement and limit</li>
            <li><a href="api/rust.html">Rust crates</a>: the <code>Executor</code> trait and typed results</li>
          </ul>
        </div>
"""
    return layout(
        page="get-started.html",
        active="get-started",
        title="Get started — Fireweed",
        body=body,
        meta=meta,
    )


def page_support(meta: dict) -> str:
    body = f"""
        <div class="page-intro">
          <h2>Status and support</h2>
          <p>
            Fireweed is five published crates in one repository (plus the
            <code>fireweed-cli</code> binary): the config facade, the DSL, two
            executors, the UMF schema mapping, and qualified UMF transactional
            actions. All share one version.
          </p>
        </div>
        <table class="data">
          <thead><tr><th>Component</th><th>Status</th><th>Notes</th></tr></thead>
          <tbody>
            <tr><td><code>fireweed</code></td><td><span class="badge ok">on crates.io</span></td><td>Host facade: opens <code>PgExecutor</code> (with optional <code>rustls</code> <code>PostgresTlsConfig</code>) or <code>TursoExecutor</code> from one YAML config (<code>Config</code>, <code>Backend</code>, <code>open</code>, <code>open_with_clock</code>, <code>Clock</code>, <code>acquire</code>/<code>release</code>/<code>close</code>, opt-in <code>telemetry</code>).</td></tr>
            <tr><td><code>fireweed-dsl</code></td><td><span class="badge ok">on crates.io</span></td><td>The language: schema and program types, YAML and JSON reading, the checker, typed results (<code>StatementResult</code>), and the <code>Executor</code> trait. Zero I/O, <code>#![forbid(unsafe_code)]</code>.</td></tr>
            <tr><td><code>fireweed-postgres</code></td><td><span class="badge ok">on crates.io</span></td><td>The executor for PostgreSQL 18: DDL from a schema, one SQL statement per DSL statement, amortized batch execution, opt-in <code>telemetry</code>. <code>PgExecutor</code> runs over a pool of connections.</td></tr>
            <tr><td><code>fireweed-turso</code></td><td><span class="badge ok">on crates.io</span></td><td>The executor for Turso MVCC: one database per space on local NVMe, one writer per space, 5 s statement timeout, log shipping to S3 with feature <code>s3</code>, opt-in <code>telemetry</code>. <code>TursoExecutor</code>.</td></tr>
            <tr><td><code>fireweed-umf</code></td><td><span class="badge ok">on crates.io</span></td><td>Space schemas as UMF core 0.10 documents with <code>fireweed.space</code> (<a href="api/index.html#api-009">API-009</a>), plus qualified UMF transactional actions and <code>FireweedActionProgram</code> (<a href="api/index.html#api-010">API-010</a>, ADR-028).</td></tr>
          </tbody>
        </table>
        <div class="prose">
          <h2>What the conformance suite covers</h2>
          <p>
            Every case runs on PostgreSQL 18, Turso, and Turso with its log
            shipped, through the <code>Executor</code> trait, and must give the
            same results on each.
          </p>
          <ul>
            <li>The DDL and indexes each schema creates, and additive changes.</li>
            <li>Every statement, rejections rolling back while keeping the request record, replay and fingerprint conflicts.</li>
            <li>Unified <code>renew</code> (optional <code>lease</code>, <code>set</code>, <code>body</code>, returning new <code>version</code>), <code>version</code> checks and per-item <code>params</code> across every field type and JSON null.</li>
            <li>Optional <code>request_id</code> for <code>claim</code>, <code>settle</code> and lease-only <code>renew</code>, and lost-response replay on recorded body appends.</li>
            <li>Durability tiers (<code>fire_and_forget</code>, <code>tracked</code>, <code>durable</code>), zero-wait unrecorded reads, durable batches with <code>Stale</code> items, and <code>Response::statement_result</code>.</li>
            <li>Concurrent claims from several tasks never leasing an item twice.</li>
            <li>Lease expiry, reclaim and attempt exhaustion under a fixed request time.</li>
            <li>Merge rules, expectations, stepped updates and stepped deletes with <code>leased: skip</code>.</li>
            <li>That claims, indexed selects, keyed updates, grouped counts and sweeps over 5,000 items never read a whole table.</li>
            <li>That requests issued before the space's horizon are refused, also after their records are swept.</li>
            <li>That programs in a batch commit, reject or fail independently.</li>
            <li>Every document on the <a href="examples/index.html">examples</a> pages, with the results its page describes.</li>
          </ul>
          <h2>Not in v1</h2>
          <ul>
            <li>Cohorts, group keys and per-group ordering.</li>
            <li>Dynamic gates and metadata blockers.</li>
            <li>Recurrence beyond <code>release</code> with <code>after</code>.</li>
            <li>Joins.</li>
          </ul>
          <h2>Support</h2>
          <p>
            Support is best-effort through public issues, with no service-level
            agreement. See <a href="{gh(meta, "support")}">SUPPORT.md</a> and
            <a href="contribute.html">contribute</a>.
          </p>
        </div>
"""
    return layout(
        page="support.html",
        active="support",
        title="Support — Fireweed",
        body=body,
        meta=meta,
    )


def page_contribute(meta: dict) -> str:
    body = f"""
        <div class="page-intro">
          <h2>Contribute</h2>
          <p>
            Fireweed is a maintainer-developed open-source project. Collaboration
            happens through issues, not code pull requests.
          </p>
        </div>
        <div class="grid-2">
          <article class="card card-body">
            <h3>Issues are welcome</h3>
            <p>
              Bugs, feature requests, documentation problems and usage questions.
              Include the schema and program documents, the executor (and the
              PostgreSQL version), the expected and actual response, and a minimal
              reproduction.
            </p>
            <p><a href="{html.escape(meta["repository"])}/issues">Open an issue →</a></p>
          </article>
          <article class="card card-body">
            <h3>Code contributions are not accepted</h3>
            <p>
              Pull requests, patches and other code contributions are not accepted.
              Small reproduction snippets in issues are offered under
              {html.escape(meta["license"])}.
            </p>
          </article>
        </div>
        <div class="prose">
          <h2>Security</h2>
          <p>
            Do not disclose vulnerabilities in public issues. Use GitHub private
            vulnerability reporting on the repository's Security tab. See
            <a href="{gh(meta, "security")}">SECURITY.md</a>.
          </p>
          <h2>Policies</h2>
          <p>
            <a href="{gh(meta, "contributing")}">CONTRIBUTING.md</a> ·
            <a href="{gh(meta, "support")}">SUPPORT.md</a> ·
            dual-licensed {html.escape(meta["license"])}:
            <a href="{gh(meta, "license_mit")}">LICENSE-MIT</a>,
            <a href="{gh(meta, "license_apache")}">LICENSE-APACHE</a>.
          </p>
        </div>
"""
    return layout(
        page="contribute.html",
        active="home",
        title="Contribute — Fireweed",
        body=body,
        meta=meta,
    )


def page_examples_index(meta: dict, manifest: dict) -> str:
    cards = []
    for ex in manifest["examples"]:
        tags = "".join(f'<span class="tag">{html.escape(t)}</span>' for t in ex.get("tags", []))
        cards.append(
            f"""
          <article class="card card-body">
            <h3><a href="{html.escape(ex["slug"])}.html">{html.escape(ex["title"])}</a></h3>
            <p>{inline(ex["summary"])}</p>
            <div class="tag-list">{tags}</div>
          </article>"""
        )
    schema = manifest["schema"]
    body = f"""
        <div class="page-intro">
          <h2>Examples</h2>
          <p>
            Worked examples of the DSL, in order: create a queue, then enqueue,
            claim, settle and operate it. Every example runs in its own space,
            declared by the shared schema below. Each document is a file under
            <code>docs/site/examples/src/</code>, shown unchanged. The site gate
            checks it against the schema and API-008's grammar, and the
            conformance suite runs it on PostgreSQL 18 and Turso and checks the
            results each page describes.
          </p>
        </div>
        <div class="grid-3">
          {"".join(cards)}
        </div>
        <div class="section-title"><h2>Shared schema</h2></div>
        {code_block(f"docs/site/examples/src/{schema}", source(schema), "yaml")}
"""
    return layout(
        page="examples/index.html",
        active="examples",
        title="Examples — Fireweed",
        body=body,
        meta=meta,
    )


def page_example(meta: dict, example: dict, manifest: dict) -> str:
    examples = manifest["examples"]
    slug = example["slug"]
    idx = next(i for i, e in enumerate(examples) if e["slug"] == slug)
    nxt = examples[(idx + 1) % len(examples)]
    tags = "".join(f'<span class="tag">{html.escape(t)}</span>' for t in example.get("tags", []))
    steps = []
    for doc in example["documents"]:
        path = doc["path"]
        kind = doc.get("kind", "program")
        steps.append(
            f"""
        {code_block(f"docs/site/examples/src/{path}", source(path), f"yaml · {kind}")}
        <div class="prose">
          <p>{inline(doc["note"])}</p>
        </div>"""
        )
    schema = manifest["schema"]
    perf = example.get("perf")
    perf_html = ""
    if perf:
        perf_html = f"""
        <div class="callout" style="margin-bottom:20px">
          <p><strong>Performance profile</strong> (<a href="../performance.html">full benchmarks</a>)</p>
          <p>
            <strong>Index path:</strong> <code>{html.escape(perf["index"])}</code> ·
            <strong>Durability:</strong> {inline(perf["durability"])}
          </p>
          <p>{inline(perf["measured"])}</p>
        </div>"""
    body = f"""
        <div class="page-intro">
          <h2>{html.escape(example["title"])}</h2>
          <p>{inline(example["summary"])}</p>
        </div>
        <div class="example-meta">
          <span class="badge neutral">{html.escape(example.get("category", "example"))}</span>
          <span>Schema: <a href="src/{html.escape(schema)}"><code>{html.escape(schema)}</code></a></span>
        </div>
        <div class="tag-list" style="margin-bottom:16px">{tags}</div>
        {perf_html}
        {"".join(steps)}
        <div class="prose">
          <p>
            Programs that write carry a fixed <code>issued_at</code> here. Set it
            to the time you create the request id, and resend it unchanged on
            every retry. Ids and tokens come from earlier responses and are passed
            as <code>params</code>. The conformance suite runs this page's
            documents on PostgreSQL 18 and Turso and checks the results above
            (<a href="{gh(meta, "cases")}"><code>site_*</code> cases</a>).
          </p>
          <p>
            <a href="index.html">All examples</a> ·
            Next: <a href="{html.escape(nxt["slug"])}.html">{html.escape(nxt["title"])}</a>
          </p>
        </div>
"""
    return layout(
        page=f"examples/{slug}.html",
        active="examples",
        title=f"{example['title']} — Fireweed",
        body=body,
        meta=meta,
        description=" ".join(example["summary"].split()),
    )


def render_lifecycle_svg() -> str:
    return """
        <div class="lifecycle-wrap">
          <div class="diagram">
            <svg class="lifecycle-svg" viewBox="0 0 880 225" role="img" aria-label="Queue item lifecycle: pending, leased, complete, and failed states with clickable statement transitions">
              <defs>
                <marker id="fw-arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
                  <path d="M 0 1 L 10 5 L 0 9 z" fill="#161616"/>
                </marker>
                <marker id="fw-arrow-teal" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
                  <path d="M 0 1 L 10 5 L 0 9 z" fill="#0f766e"/>
                </marker>
              </defs>
              <!-- Nodes -->
              <rect x="20" y="74" width="140" height="58" rx="6" fill="#fffffb" stroke="#161616" stroke-width="1.5"/>
              <text x="90" y="99" text-anchor="middle">pending</text>
              <text x="90" y="117" text-anchor="middle" class="thin" font-size="11">due_at ≤ now</text>

              <rect x="330" y="74" width="160" height="58" rx="6" fill="#fff0d8" stroke="#b45309" stroke-width="1.5"/>
              <text x="410" y="99" text-anchor="middle">leased</text>
              <text x="410" y="117" text-anchor="middle" class="thin" font-size="11">token + due_at</text>

              <rect x="690" y="24" width="165" height="56" rx="6" fill="#dcefe4" stroke="#146c43" stroke-width="1.5"/>
              <text x="772" y="49" text-anchor="middle">complete</text>
              <text x="772" y="67" text-anchor="middle" class="thin" font-size="11">retained → swept</text>

              <rect x="690" y="132" width="165" height="56" rx="6" fill="#fde2e2" stroke="#b91c1c" stroke-width="1.5"/>
              <text x="772" y="157" text-anchor="middle">failed</text>
              <text x="772" y="175" text-anchor="middle" class="thin" font-size="11">retained → swept</text>

              <!-- pending -> leased (claim) -->
              <line x1="160" y1="94" x2="326" y2="94" stroke="#0f766e" stroke-width="2" marker-end="url(#fw-arrow-teal)"/>
              <a class="node-link" href="#stmt-claim">
                <rect x="204" y="62" width="82" height="24" rx="4" fill="#fffffb" stroke="#c9c4b7"/>
                <text x="245" y="78" text-anchor="middle" font-size="12">claim</text>
              </a>

              <!-- leased -> leased (renew) -->
              <path d="M 380 74 C 380 28, 440 28, 440 74" fill="none" stroke="#0f766e" stroke-width="1.8" marker-end="url(#fw-arrow-teal)"/>
              <a class="node-link" href="#stmt-renew">
                <rect x="336" y="12" width="148" height="24" rx="4" fill="#fffffb" stroke="#c9c4b7"/>
                <text x="410" y="28" text-anchor="middle" font-size="12">renew (lease/set/body)</text>
              </a>

              <!-- leased -> pending (settle retry/release or expiry) -->
              <line x1="330" y1="116" x2="164" y2="116" stroke="#161616" stroke-width="1.5" stroke-dasharray="5 3" marker-end="url(#fw-arrow)"/>
              <a class="node-link" href="#stmt-settle">
                <rect x="178" y="128" width="134" height="24" rx="4" fill="#fffffb" stroke="#c9c4b7"/>
                <text x="245" y="144" text-anchor="middle" font-size="11.5">retry / release / expiry</text>
              </a>

              <!-- leased -> complete -->
              <path d="M 490 92 L 686 54" fill="none" stroke="#146c43" stroke-width="1.8" marker-end="url(#fw-arrow)"/>
              <a class="node-link" href="#stmt-settle">
                <rect x="536" y="46" width="114" height="24" rx="4" fill="#fffffb" stroke="#c9c4b7"/>
                <text x="593" y="62" text-anchor="middle" font-size="12">settle complete</text>
              </a>

              <!-- leased -> failed -->
              <path d="M 490 116 L 686 156" fill="none" stroke="#b91c1c" stroke-width="1.8" marker-end="url(#fw-arrow)"/>
              <a class="node-link" href="#stmt-settle">
                <rect x="524" y="146" width="136" height="24" rx="4" fill="#fffffb" stroke="#c9c4b7"/>
                <text x="592" y="162" text-anchor="middle" font-size="11.5">fail / max_attempts</text>
              </a>

              <!-- insert entry & update bulk -->
              <a class="node-link" href="#stmt-insert">
                <rect x="34" y="12" width="112" height="24" rx="4" fill="#fffffb" stroke="#c9c4b7"/>
                <text x="90" y="28" text-anchor="middle" font-size="12">insert (new)</text>
              </a>
              <line x1="90" y1="36" x2="90" y2="70" stroke="#0f766e" stroke-width="1.8" marker-end="url(#fw-arrow-teal)"/>

              <a class="node-link" href="#stmt-update">
                <rect x="20" y="176" width="230" height="24" rx="4" fill="#fffffb" stroke="#c9c4b7"/>
                <text x="135" y="192" text-anchor="middle" font-size="11.5">update (reschedule / cancel / break)</text>
              </a>
            </svg>
          </div>
          <p class="caption">
            Click any transition label to jump to its statement card. Lease expiry and
            attempt exhaustion are evaluated lazily from stored times; <code>sweep</code>
            only materializes state and removes expired rows.
          </p>
        </div>
"""


def render_statement_card(st: dict) -> str:
    name = st["name"]
    cats = ",".join(st["categories"])
    write_badge = (
        '<span class="badge warn">write</span>'
        if st["writes"]
        else '<span class="badge ok">read-only</span>'
    )
    cat_tags = "".join(f'<span class="tag">{html.escape(c)}</span>' for c in st["categories"])
    search_blob = " ".join(
        [
            name,
            st["summary"],
            st["signature"],
            " ".join(st["categories"]),
            " ".join(st.get("tags", [])),
            " ".join(f["name"] + " " + f["desc"] for f in st["fields"]),
            " ".join(st.get("rejections", [])),
            st["result_wire"],
            st["result_rust"],
        ]
    )

    field_rows = "".join(
        f"<tr><td><code>{html.escape(f['name'])}</code></td>"
        f"<td><code>{html.escape(f['type'])}</code></td>"
        f"<td><code>{html.escape(str(f['req']))}</code></td>"
        f"<td>{inline(f['desc'])}</td></tr>"
        for f in st["fields"]
    )
    rules_li = "".join(f"<li>{inline(r)}</li>" for r in st["rules"])
    rejs = (
        ", ".join(f"<code>{html.escape(r)}</code>" for r in st["rejections"])
        if st["rejections"]
        else "None (schema/check failures return <code>invalid</code> error)"
    )

    p_yaml = f"panel-{name}-yaml"
    p_fields = f"panel-{name}-fields"
    p_rules = f"panel-{name}-rules"

    return f"""
          <article class="stmt-card" id="stmt-{html.escape(name)}" data-cats="{html.escape(cats)}" data-search="{html.escape(search_blob)}" data-tabgroup>
            <div class="stmt-head">
              <div class="stmt-title">
                <h3>{html.escape(name)}</h3>
                <span class="stmt-sig">{html.escape(st["signature"])}</span>
              </div>
              <div class="stmt-badges">
                {write_badge}
                {cat_tags}
              </div>
            </div>
            <p class="stmt-summary">{inline(st["summary"])}</p>
            <div class="api-tabs" role="tablist" aria-label="{html.escape(name)} details">
              <button class="api-tab" type="button" role="tab" aria-selected="true" aria-controls="{p_yaml}">Syntax (YAML)</button>
              <button class="api-tab" type="button" role="tab" aria-selected="false" aria-controls="{p_fields}">Fields ({len(st["fields"])})</button>
              <button class="api-tab" type="button" role="tab" aria-selected="false" aria-controls="{p_rules}">Result &amp; rules</button>
            </div>
            <div class="api-panel" id="{p_yaml}" role="tabpanel">
              <div class="code-block">
                <div class="label"><span>{html.escape(name)} statement</span></div>
                <pre>{html.escape(st["yaml"].rstrip())}</pre>
              </div>
              <div class="stmt-result-grid">
                <div class="stmt-meta-box">
                  <strong>Wire result</strong>
                  <code>{html.escape(st["result_wire"])}</code>
                </div>
                <div class="stmt-meta-box">
                  <strong>Rust <code>StatementResult</code></strong>
                  <code>{html.escape(st["result_rust"])}</code>
                </div>
              </div>
            </div>
            <div class="api-panel" id="{p_fields}" role="tabpanel">
              <table class="data">
                <thead><tr><th>Field</th><th>Type</th><th>Required / default</th><th>Meaning</th></tr></thead>
                <tbody>{field_rows}</tbody>
              </table>
            </div>
            <div class="api-panel" id="{p_rules}" role="tabpanel">
              <ul class="stmt-rules">{rules_li}</ul>
              <div class="stmt-result-grid">
                <div class="stmt-meta-box">
                  <strong>Result shape</strong>
                  <code>{html.escape(st["result_wire"])}</code>
                </div>
                <div class="stmt-meta-box">
                  <strong>Possible rejections</strong>
                  <span>{rejs}</span>
                </div>
              </div>
            </div>
            <div class="stmt-foot">
              <span>Worked example: <a href="../examples/{html.escape(st['example_slug'])}.html">{html.escape(st['example_title'])}</a></span>
              <a href="rust.html">Rust types →</a>
            </div>
          </article>
"""


def render_schema_defs_table(pkg: dict) -> str:
    defs = pkg.get("schema", {}).get("$defs", {})
    rows = []
    for name, spec in defs.items():
        req = ", ".join(f"<code>{html.escape(k)}</code>" for k in spec.get("required", [])) or "—"
        props = list(spec.get("properties", {}).keys())
        if props:
            shape = ", ".join(f"<code>{html.escape(p)}</code>" for p in props)
        elif "oneOf" in spec:
            shape = "oneOf (" + ", ".join(
                html.escape(str(o.get("type", o.get("$ref", "variant"))))
                for o in spec["oneOf"]
            ) + ")"
        elif "pattern" in spec:
            shape = f"<code>{html.escape(spec['pattern'])}</code>"
        else:
            shape = f"<code>{html.escape(str(spec.get('type', 'object')))}</code>"
        notes = []
        if "anyOf" in spec:
            opts = [",".join(a.get("required", [])) for a in spec["anyOf"]]
            notes.append("at least one of: " + " | ".join(opts))
        if "properties" in spec and "limit" in spec["properties"]:
            lim = spec["properties"]["limit"]
            if "minimum" in lim and "maximum" in lim:
                notes.append(f"limit: {lim['minimum']}..={lim['maximum']}")
        if "properties" in spec and "items" in spec["properties"]:
            it = spec["properties"]["items"]
            if "minItems" in it and "maxItems" in it:
                notes.append(f"items: {it['minItems']}..={it['maxItems']}")
        if "properties" in spec and "outcome" in spec["properties"]:
            notes.append("outcomes: " + " | ".join(spec["properties"]["outcome"].get("enum", [])))
        if "properties" in spec and "durability" in spec["properties"]:
            notes.append("durability: " + " | ".join(spec["properties"]["durability"].get("enum", [])))
        if "properties" in spec and "leased" in spec["properties"]:
            notes.append("leased: " + " | ".join(spec["properties"]["leased"].get("enum", [])))
        if "properties" in spec and "step_by" in spec["properties"]:
            notes.append("step_by: " + " | ".join(spec["properties"]["step_by"].get("enum", [])))
        note_text = "; ".join(notes) if notes else str(spec.get("description", "—"))
        rows.append(
            f"<tr><td><code>{html.escape(name)}</code></td>"
            f"<td>{req}</td><td>{shape}</td><td>{html.escape(note_text)}</td></tr>"
        )
    return (
        '<table class="data"><thead><tr>'
        "<th><code>$defs</code> entry</th><th>Required</th><th>Properties / pattern</th><th>Constraints</th>"
        f"</tr></thead><tbody>{''.join(rows)}</tbody></table>"
    )


def page_api_index(meta: dict, contract: dict) -> str:
    api008 = gh(meta, "api008")
    api009 = gh(meta, "api009")
    api010 = gh(meta, "api010")
    adr028 = gh(meta, "adr028")
    space_raw = SYNCED_FILES["api/schemas/fireweed-space-0.1.0.package.json"].read_text(encoding="utf-8")
    actions_raw = SYNCED_FILES["api/schemas/fireweed-actions-0.1.0.package.json"].read_text(encoding="utf-8")
    space_pkg = json.loads(space_raw)
    actions_pkg = json.loads(actions_raw)

    type_rows = "".join(
        f"<tr><td><code>{html.escape(t['name'])}</code></td>"
        f"<td>{'Yes' if t['indexable'] else 'No'}</td>"
        f"<td>{inline(t['semantics'])}</td></tr>"
        for t in contract["types"]
    )
    schema_rows = "".join(
        f"<tr><td><code>{html.escape(k['key'])}</code></td>"
        f"<td><code>{html.escape(str(k['default']))}</code></td>"
        f"<td>{inline(k['meaning'])}</td></tr>"
        for k in contract["schema_keys"]
    )
    qcol_rows = "".join(
        f"<tr><td><code>{html.escape(c['name'])}</code></td>"
        f"<td><code>{html.escape(c['type'])}</code></td>"
        f"<td><code>{html.escape(c['writable'])}</code></td>"
        f"<td>{inline(c['meaning'])}</td></tr>"
        for c in contract["queue_columns"]
    )
    prog_rows = "".join(
        f"<tr><td><code>{html.escape(k['key'])}</code></td>"
        f"<td><code>{html.escape(str(k['default']))}</code></td>"
        f"<td>{inline(k['meaning'])}</td></tr>"
        for k in contract["program_keys"]
    )
    dur_rows = "".join(
        f"<tr><td><code>{html.escape(d['level'])}</code></td>"
        f"<td>{inline(d['latency'])}</td>"
        f"<td>{inline(d['guarantee'])}</td>"
        f"<td>{inline(d['use'])}</td></tr>"
        for d in contract["durability_tiers"]
    )
    adv_pills = "".join(
        f'<button type="button" class="filter-btn" data-advisor-btn aria-pressed="{"true" if i == 0 else "false"}" '
        f'data-dur="{html.escape(a["durability"])}" '
        f'data-rid="{html.escape(a["request_id"])}" '
        f'data-batch="{html.escape(a["batching"])}" '
        f'data-why="{html.escape(a["why"])}">{html.escape(a["label"])}</button>'
        for i, a in enumerate(contract["durability_advisor"])
    )
    first_adv = contract["durability_advisor"][0]

    stmt_cards = "".join(render_statement_card(st) for st in contract["statements"])

    def expr_table(rows: list[dict]) -> str:
        trs = "".join(
            f"<tr><td><code>{html.escape(r['form'])}</code></td><td>{inline(r['meaning'])}</td></tr>"
            for r in rows
        )
        return f'<table class="data"><thead><tr><th>Form</th><th>Meaning</th></tr></thead><tbody>{trs}</tbody></table>'

    rej_rows = "".join(
        f"<tr><td><code>{html.escape(r['code'])}</code></td><td>{inline(r['cause'])}</td></tr>"
        for r in contract["rejections"]
    )
    err_rows = "".join(
        f"<tr><td><code>{html.escape(e['code'])}</code></td>"
        f"<td>{html.escape(e['retryable'])}</td>"
        f"<td><code>{html.escape(e['classifier'])}</code></td>"
        f"<td>{inline(e['meaning'])}</td></tr>"
        for e in contract["errors"]
    )
    lim_rows = "".join(
        f"<tr><td>{inline(l['name'])}</td><td><code>{html.escape(str(l['value']))}</code></td></tr>"
        for l in contract["limits"]
    )

    telemetry_rows = "".join(
        f"<tr><td><code>{html.escape(e['name'])}</code></td>"
        f"<td>{html.escape(e['level'])}</td><td>{html.escape(e['backend'])}</td>"
        f"<td><code>{html.escape(e['fields'])}</code></td>"
        f"<td>{html.escape(e['boundary'])}</td></tr>"
        for e in contract["telemetry"]["events"]
    )
    umf_profile_rows = "".join(
        f"<tr><td><code>{html.escape(p['profile'])}</code></td>"
        f"<td><code>{html.escape(p['contract'])}</code></td>"
        f"<td>{inline(p['mechanism'])}</td></tr>"
        for p in contract["umf_profiles"]
    )
    umf_cap_rows = "".join(
        f"<tr><td><code>{html.escape(c['capability'])}</code></td>"
        f"<td>{inline(c['postgres'])}</td>"
        f"<td>{inline(c['turso'])}</td></tr>"
        for c in contract["umf_capabilities"]
    )
    umf_fn_rows = "".join(
        f"<tr><td><code>{html.escape(f['fn'])}</code></td>"
        f"<td>{inline(f['desc'])}</td></tr>"
        for f in contract["umf_functions"]
    )

    body = f"""
        <div class="page-intro" id="api-008">
          <h2>Interactive DSL &amp; UMF contracts</h2>
          <p>
            Backend-agnostic reference for Fireweed schemas, programs, statements,
            lease fencing, merge rules, durability tiers, runtime telemetry, and
            UMF contracts (<a href="{api008}">API-008 {html.escape(contract['version'])}</a>,
            <a href="{api009}">API-009</a>, <a href="{api010}">API-010</a>,
            <a href="{adr028}">ADR-028</a>). For the Rust <code>Executor</code>
            trait, host facade, and <code>fireweed-umf</code> APIs, see
            <a href="rust.html">Rust crates</a>; for physical layouts and scaling
            envelopes, see <a href="../architecture.html">Architecture</a>.
          </p>
        </div>

        <div class="callout">
          <p><strong>Contract revision ({html.escape(contract['revision_date'])}):</strong> {inline(contract['pending_note'])}</p>
        </div>

        <nav class="api-jump" aria-label="Contract sections">
          <a href="#api-008">API-008</a>
          <a href="#claim-renew-settle">Claim / Renew / Settle</a>
          <a href="#statements">Statements ({len(contract['statements'])})</a>
          <a href="#merge-rules">Merge Rules</a>
          <a href="#durability">Durability</a>
          <a href="#expressions">Expressions</a>
          <a href="#schema">Schema &amp; Types</a>
          <a href="#program">Program</a>
          <a href="#errors">Errors</a>
          <a href="#telemetry">Telemetry</a>
          <a href="#limits">Limits</a>
          <a href="#api-009">API-009</a>
          <a href="#api-010">API-010</a>
          <a href="#umf-actions">UMF Schemas</a>
        </nav>

        <section class="api-section" id="claim-renew-settle">
          <h2>Lease &amp; dispatch contract (<code>claim</code>, <code>renew</code>, <code>settle</code>)</h2>
          <div class="prose">
            <p>
              Queue items are leased with token and version fencing rather than
              wall-clock ordering. Every <code>claim</code> returns a fresh
              random <code>token</code> and bumped <code>version</code>; only
              <code>claim</code>, <code>renew</code>, and <code>settle</code>
              modify lease columns.
            </p>
          </div>
          <div id="lifecycle">{render_lifecycle_svg()}</div>
          <div class="grid-3">
            <article class="card card-body">
              <h3><code>claim</code> (<code>SKIP LOCKED</code>)</h3>
              <p>
                Leases up to <code>1,000</code> due items in
                <code>(due_at, priority, id)</code> order from the partial claim
                index, skipping locked rows without waiting and paused queues
                via <code>fw_queue_state</code>. Supports <code>eligible_at</code>
                and pure <code>not exists</code> suppression/dedupe exclusions.
                May omit <code>request_id</code> at <code>tracked</code>.
              </p>
            </article>
            <article class="card card-body">
              <h3>Unified <code>renew</code> (D71)</h3>
              <p>
                Fences up to <code>1,000</code> items by <code>(id, token)</code>
                and optional <code>version</code>, with per-item
                <code>params</code>. Omitting <code>lease</code> preserves
                <code>due_at</code> and avoids claim-index rewrites (PG HOT
                update via <code>fillfactor = 80</code>). Returns each applied
                item's new <code>version</code>. Requires <code>request_id</code>
                when setting fields or patching <code>body</code>.
              </p>
            </article>
            <article class="card card-body">
              <h3><code>settle</code> &amp; at-most-once</h3>
              <p>
                Ends up to <code>1,000</code> leases as <code>complete</code>,
                <code>fail</code>, <code>retry</code> (charges attempt; fails at
                <code>max_attempts</code>), or <code>release</code> (refunds
                attempt with optional <code>after</code>). Before side effects,
                confirm all three: item is <code>Applied</code>,
                <code>committed_at_least(Durability::Durable)</code> is true,
                and the lease is still active (or set <code>require_all: true</code>).
              </p>
            </article>
          </div>
        </section>

        <section class="api-section" id="statements" data-stmt-explorer>
          <h2>Statements</h2>
          <div class="api-controls">
            <input class="api-search" type="search" data-stmt-search placeholder="Filter statements, fields, rejections (e.g. renew, version, stale_lease, step)…" aria-label="Filter statements" />
            <div class="filter-group" role="group" aria-label="Filter by category">
              <button type="button" class="filter-btn" data-stmt-filter="all" aria-pressed="true">All</button>
              <button type="button" class="filter-btn" data-stmt-filter="queue" aria-pressed="false">Queue</button>
              <button type="button" class="filter-btn" data-stmt-filter="table" aria-pressed="false">Table</button>
              <button type="button" class="filter-btn" data-stmt-filter="read" aria-pressed="false">Reads</button>
              <button type="button" class="filter-btn" data-stmt-filter="guard" aria-pressed="false">Guards</button>
              <button type="button" class="filter-btn" data-stmt-filter="control" aria-pressed="false">Control</button>
            </div>
            <span class="api-count" data-stmt-count>{len(contract['statements'])} of {len(contract['statements'])} statements</span>
          </div>
          <div class="stmt-list">{stmt_cards}
          </div>
          <p class="api-empty" data-stmt-empty hidden>No statements match that filter.</p>
        </section>

        <section class="api-section" id="merge-rules">
          <h2>Monotonic merge rules &amp; conflict convergence</h2>
          <div class="prose">
            <p>
              Keyed table fields may declare monotonic merge rules so replicated
              or out-of-order state (such as Cayce D54 suppression mirrors) never
              regresses. Both executors register <code>CAP_MERGE_RULES</code>
              (<code>"merge_rules"</code>) for <code>umf.actions.merge/1</code>
              (<code>CONTRACT-917</code>).
            </p>
          </div>
          <table class="data">
            <thead>
              <tr><th>Construct</th><th>Applies to</th><th>Semantics</th></tr>
            </thead>
            <tbody>
              <tr>
                <td><code>merge: add_only</code></td>
                <td>Table <code>text_set</code> fields</td>
                <td>Existing elements cannot be removed; conflicting merges compute set union in code-point order.</td>
              </tr>
              <tr>
                <td><code>merge: non_decreasing</code></td>
                <td>Table <code>int</code>, <code>float</code>, <code>timestamp</code> fields</td>
                <td>Values may stay equal or increase; conflicting merges compute <code>greatest(existing, incoming)</code>.</td>
              </tr>
              <tr>
                <td><code>insert ... on_conflict: merge</code></td>
                <td>Keyed tables (up to 1,000 rows/stmt)</td>
                <td>Merges conflicting live rows monotonically (<code>add_only</code> union, <code>non_decreasing</code> max, plain fields updated only when monotonic rules hold) without raising <code>merge_violation</code>.</td>
              </tr>
              <tr>
                <td><code>update</code> / <code>on_conflict: update</code></td>
                <td>Keyed tables</td>
                <td>Enforces declared merge rules strictly, rejecting the transaction with <code>merge_violation</code> unless <code>override_merge: true</code> is explicitly set (for example, lifting a suppression).</td>
              </tr>
            </tbody>
          </table>
        </section>

        <section class="api-section" id="durability">
          <h2>Durability &amp; throughput (NVMe vs. S3)</h2>
          <div class="prose">
            <p>
              Fireweed's local storage model pairs <strong>local NVMe</strong> (high throughput,
              low latency, low cost, occasional local-disk loss) with <strong>S3</strong>
              (high throughput, high durability, low cost, higher per-PUT latency amortized
              across batches). Pick the lowest durability level an operation requires, omit
              <code>request_id</code> on claims, settles and heartbeats that don't need
              their first response back, and batch at the statement level whenever possible.
            </p>
          </div>
          <div class="advisor" data-advisor>
            <p class="advisor-label">Workload advisor — select an operation to see recommended settings</p>
            <div class="advisor-pills" role="group" aria-label="Workload presets">
              {adv_pills}
            </div>
            <div class="advisor-out">
              <div class="stmt-meta-box">
                <strong>Durability</strong>
                <span data-advisor-dur>{html.escape(first_adv['durability'])}</span>
              </div>
              <div class="stmt-meta-box">
                <strong><code>request_id</code></strong>
                <span data-advisor-rid>{html.escape(first_adv['request_id'])}</span>
              </div>
              <div class="stmt-meta-box">
                <strong>Batching</strong>
                <span data-advisor-batch>{html.escape(first_adv['batching'])}</span>
              </div>
            </div>
            <p class="advisor-why" data-advisor-why>{html.escape(first_adv['why'])}</p>
          </div>
          <table class="data">
            <thead><tr><th>Level</th><th>Latency</th><th>Guarantee</th><th>Typical use</th></tr></thead>
            <tbody>{dur_rows}</tbody>
          </table>
          <div class="prose">
            <p>
              Levels are ordered <code>fire_and_forget &lt; tracked &lt; durable</code>.
              In Rust, check <code>Response::committed_at_least(Durability::Durable)</code>.
              <strong>Commit durability is separate from per-item success:</strong> a
              durable <code>renew</code> or <code>settle</code> batch with
              <code>require_all: false</code> can still contain <code>Stale</code> items —
              confirm <code>Applied</code>, <code>committed_at_least</code> and an active
              lease before invoking external handlers, or set <code>require_all: true</code>.
              A read-only program waits for nothing and reports no level, unless it names
              <code>durable</code>: then it waits until every commit it could have read is
              durable. When a write's response is lost or reports <code>tracked</code>,
              resend the identical program with the same <code>request_id</code> and
              <code>issued_at</code>. The replay applies nothing and waits for the log as it
              stood when the replay ran, which includes the original commit.
            </p>
          </div>
        </section>

        <section class="api-section" id="expressions">
          <h2>Operands, predicates, assignments &amp; body patches</h2>
          <div class="stmt-card" data-tabgroup>
            <div class="api-tabs" role="tablist" aria-label="Expression grammar">
              <button class="api-tab" type="button" role="tab" aria-selected="true" aria-controls="expr-operands">Operands</button>
              <button class="api-tab" type="button" role="tab" aria-selected="false" aria-controls="expr-predicates">Predicates (<code>where</code>)</button>
              <button class="api-tab" type="button" role="tab" aria-selected="false" aria-controls="expr-assignments">Assignments (<code>set</code>)</button>
              <button class="api-tab" type="button" role="tab" aria-selected="false" aria-controls="expr-patches">Body patches (<code>body</code>)</button>
            </div>
            <div class="api-panel" id="expr-operands" role="tabpanel">{expr_table(contract['expressions']['operands'])}</div>
            <div class="api-panel" id="expr-predicates" role="tabpanel">{expr_table(contract['expressions']['predicates'])}</div>
            <div class="api-panel" id="expr-assignments" role="tabpanel">{expr_table(contract['expressions']['assignments'])}</div>
            <div class="api-panel" id="expr-patches" role="tabpanel">{expr_table(contract['expressions']['patches'])}</div>
          </div>
          <div class="prose" style="margin-top:12px">
            <p>
              <strong>Index rule:</strong> every <code>where</code> in <code>select</code>,
              <code>update</code>, <code>delete</code>, <code>assert</code> and <code>claim</code>
              must include a top-level <code>eq</code>, <code>in</code> or <code>contains</code> on
              an indexed column (or select by <code>ids</code>/<code>keys</code>, use pure
              <code>not exists</code> exclusions on <code>claim</code>, or run an index-covered
              <code>aggregate</code>). Ranges and <code>due_at</code> alone are refused.
            </p>
          </div>
        </section>

        <section class="api-section" id="schema">
          <h2>Schema document &amp; types</h2>
          <div class="prose">
            <p>
              Both documents are YAML or JSON; unknown keys are refused. Names match
              <code>[a-z][a-z0-9_]{{0,47}}</code>. Durations are <code>250ms</code>,
              <code>30s</code>, <code>5m</code>, <code>2h</code>, <code>7d</code> or integer
              milliseconds. Schema changes are additive-only.
            </p>
          </div>
          <table class="data">
            <thead><tr><th>Key</th><th>Default</th><th>Meaning</th></tr></thead>
            <tbody>{schema_rows}</tbody>
          </table>
          <div class="prose"><h3>Field types</h3></div>
          <table class="data">
            <thead><tr><th>Type</th><th>Indexable</th><th>Semantics</th></tr></thead>
            <tbody>{type_rows}</tbody>
          </table>
          <div class="prose"><h3>Queue system columns</h3></div>
          <table class="data">
            <thead><tr><th>Column</th><th>Type</th><th>Written by</th><th>Meaning</th></tr></thead>
            <tbody>{qcol_rows}</tbody>
          </table>
        </section>

        <section class="api-section" id="program">
          <h2>Program document</h2>
          <table class="data">
            <thead><tr><th>Key</th><th>Default</th><th>Meaning</th></tr></thead>
            <tbody>{prog_rows}</tbody>
          </table>
        </section>

        <section class="api-section" id="errors">
          <h2>Rejections &amp; errors</h2>
          <div class="prose">
            <p>
              <strong>Rejections</strong> roll back every write in the program; when
              <code>request_id</code> is set, the rejection is recorded and replayed.
            </p>
          </div>
          <table class="data">
            <thead><tr><th>Rejection</th><th>When</th></tr></thead>
            <tbody>{rej_rows}</tbody>
          </table>
          <div class="prose">
            <p><strong>Errors</strong> change nothing and are never recorded.</p>
          </div>
          <table class="data">
            <thead><tr><th>Error</th><th>Retryable</th><th>Rust classifier</th><th>Meaning</th></tr></thead>
            <tbody>{err_rows}</tbody>
          </table>
        </section>

        <section class="api-section" id="telemetry">
          <h2>Runtime telemetry</h2>
          <div class="prose"><p>Opt in to events on target <code>{html.escape(contract['telemetry']['target'])}</code>.
            Every event has a <code>backend: &amp;str</code> field (<code>postgres</code> or <code>turso</code>);
            other string fields are fixed labels. Events omit identifiers, data, SQL, error text and paths.
            See <a href="rust.html#telemetry">Rust setup</a>.</p></div>
          <table class="data"><thead><tr><th>Event</th><th>Level</th><th>Backend</th><th>Additional fields</th><th>Boundary</th></tr></thead>
            <tbody>{telemetry_rows}</tbody></table>
        </section>

        <section class="api-section" id="limits">
          <h2>Limits</h2>
          <table class="data">
            <thead><tr><th>Limit</th><th>Value</th></tr></thead>
            <tbody>{lim_rows}</tbody>
          </table>
        </section>

        <section class="api-section" id="api-009">
          <h2>API-009: UMF space documents (<code>fireweed.space</code>)</h2>
          <div class="prose">
            <p>
              <a href="{api009}">API-009</a> represents a Fireweed space schema
              as a canonical UMF core 0.10.0 document pairing
              <code>umf.tables</code> (profile <code>postgresql18/0.1</code>)
              with the Fireweed-owned <code>fireweed.space</code>
              (<code>0.1.0</code>) host extension. Both
              <code>fireweed-postgres</code> and UMF's DDL compiler emit
              identical columns (<code>COLLATE "C"</code>), partial predicates,
              and <code>fillfactor = 80</code> storage parameters.
            </p>
          </div>
          <table class="data">
            <thead><tr><th><code>fireweed_umf</code> item</th><th>Contract role</th></tr></thead>
            <tbody>
              <tr><td><code>resources()</code></td><td>Registers both <code>fireweed.space</code> (<code>0.1.0</code>) and <code>fireweed.actions</code> (<code>0.1.0</code>) on UMF 0.10.18 release resources (JSON-LD/RDF adapters disabled).</td></tr>
              <tr><td><code>export(schema, names)</code></td><td>Exports an API-008 <code>Schema</code> to its canonical UMF document; keyed tables declaring user field <code>id</code> map internal row identity to <code>&lt;object&gt;.fw_id</code> (SQL <code>id</code>) and user <code>id</code> to SQL <code>f_id</code>.</td></tr>
              <tr><td><code>load(resources, text)</code></td><td>Validates with <code>Semantics</code>, runs <code>fireweed_dsl::check::schema</code>, and refuses non-canonical physical overrides with <code>FIREWEED_NOT_CANONICAL</code>.</td></tr>
              <tr><td><code>derive(document)</code></td><td>Derives an API-008 <code>Schema</code> from a UMF document without full canonicality checks.</td></tr>
              <tr><td><code>deployment(resources, loaded, config)</code></td><td>Emits UMF's PostgreSQL 18 deployment bundle with <code>independentExtensions: [fireweed.space 0.1.0]</code>, domain checks, and batch-role RLS.</td></tr>
            </tbody>
          </table>
        </section>

        <section class="api-section" id="api-010">
          <h2>API-010: UMF transactional actions qualification (<code>umf.actions.*</code>)</h2>
          <div class="prose">
            <p>
              Under <a href="{adr028}">ADR-028</a> and
              <a href="{api010}">API-010</a>, <code>fireweed_umf::actions</code>
              deserializes UMF core action payloads directly into typed Rust IR
              (<code>umf_codegen::actions::ir</code>) with zero UTF-16
              <code>Value</code> traversal on the hot path, lowering all seven
              portable profiles plus <code>FireweedActionProgram</code> into one
              API-008 transaction.
            </p>
          </div>
          <table class="data">
            <thead><tr><th>Portable UMF profile</th><th>Contract</th><th>API-008 / executor mechanism</th></tr></thead>
            <tbody>{umf_profile_rows}</tbody>
          </table>
          <div class="prose"><h3>Executor capability profiles &amp; admission</h3></div>
          <table class="data">
            <thead><tr><th>Capability</th><th><code>pg_capabilities</code> (PostgreSQL 18)</th><th><code>turso_capabilities</code> (Turso MVCC)</th></tr></thead>
            <tbody>{umf_cap_rows}</tbody>
          </table>
          <div class="prose"><h3>Public <code>fireweed_umf::actions</code> bridge</h3></div>
          <table class="data">
            <thead><tr><th>Function</th><th>Role</th></tr></thead>
            <tbody>{umf_fn_rows}</tbody>
          </table>
          <div class="callout warn">
            <p>
              <strong>Limit &amp; projection boundaries:</strong>
              <code>lower_action</code> refuses non-integer or out-of-range
              <code>limit</code> values outside <code>0..=u32::MAX</code>;
              where-addressed <code>umf.actions.sets/1</code> <code>set</code> /
              <code>delete</code> effects cap <code>limit</code> at
              <code>1..=1000</code> (stricter than API-008's direct
              <code>MAX_UPDATE = 10_000</code>). In
              <code>fireweed.actions</code> (<code>0.1.0</code>),
              <code>queue_policy</code> (<code>leased</code>,
              <code>step_by</code>) is declared in the package schema but not
              yet wired into <code>lower_fireweed_action</code>, and exact
              <code>percentiles</code> aggregates remain a direct API-008
              <code>select</code> feature.
            </p>
          </div>
        </section>

        <section class="api-section" id="umf-actions">
          <h2>Machine-readable UMF JSON Schemas (<code>fireweed.actions</code> &amp; <code>fireweed.space</code>)</h2>
          <div class="prose">
            <p>
              Fireweed is a headless Rust library and JSON-lines CLI with no
              HTTP/OpenAPI server surface on <code>main</code>. Its
              machine-readable wire and extension contracts are API-008
              YAML/JSON and the two JSON Schema 2020-12 UMF extension packages
              rendered live from <code>crates/fireweed-umf/schemas/</code>
              below.
            </p>
          </div>
          <div class="stmt-card" data-tabgroup>
            <div class="api-tabs" role="tablist" aria-label="UMF JSON Schema viewer">
              <button class="api-tab" type="button" role="tab" aria-selected="true" aria-controls="schema-actions-defs"><code>fireweed.actions</code> (0.1.0) definitions</button>
              <button class="api-tab" type="button" role="tab" aria-selected="false" aria-controls="schema-actions-raw"><code>fireweed.actions</code> JSON Schema</button>
              <button class="api-tab" type="button" role="tab" aria-selected="false" aria-controls="schema-space-defs"><code>fireweed.space</code> (0.1.0) definitions</button>
              <button class="api-tab" type="button" role="tab" aria-selected="false" aria-controls="schema-space-raw"><code>fireweed.space</code> JSON Schema</button>
            </div>
            <div class="api-panel" id="schema-actions-defs" role="tabpanel">
              <div class="schema-viewer-meta">
                <span><code>$id: {html.escape(actions_pkg['schema']['$id'])}</code> · UMF core <code>{html.escape(actions_pkg['coreVersion'])}</code></span>
                <a href="schemas/fireweed-actions-0.1.0.package.json">Download package JSON →</a>
              </div>
              {render_schema_defs_table(actions_pkg)}
            </div>
            <div class="api-panel schema-raw" id="schema-actions-raw" role="tabpanel">
              <div class="schema-viewer-meta">
                <span>Source: <code>crates/fireweed-umf/schemas/fireweed-actions-0.1.0.package.json</code></span>
                <a href="schemas/fireweed-actions-0.1.0.package.json">Raw JSON →</a>
              </div>
              {code_block("fireweed-actions-0.1.0.package.json", actions_raw, "json")}
            </div>
            <div class="api-panel" id="schema-space-defs" role="tabpanel">
              <div class="schema-viewer-meta">
                <span><code>$id: {html.escape(space_pkg['schema']['$id'])}</code> · UMF core <code>{html.escape(space_pkg['coreVersion'])}</code></span>
                <a href="schemas/fireweed-space-0.1.0.package.json">Download package JSON →</a>
              </div>
              {render_schema_defs_table(space_pkg)}
            </div>
            <div class="api-panel schema-raw" id="schema-space-raw" role="tabpanel">
              <div class="schema-viewer-meta">
                <span>Source: <code>crates/fireweed-umf/schemas/fireweed-space-0.1.0.package.json</code></span>
                <a href="schemas/fireweed-space-0.1.0.package.json">Raw JSON →</a>
              </div>
              {code_block("fireweed-space-0.1.0.package.json", space_raw, "json")}
            </div>
          </div>
        </section>
"""
    return layout(
        page="api/index.html",
        active="api",
        title="DSL & UMF reference — Fireweed",
        body=body,
        meta=meta,
        description="Interactive Fireweed API-008 DSL contract, claim/renew/settle fencing, monotonic merge rules, API-009 UMF space schemas, API-010 UMF actions, and JSON Schema viewer.",
    )


def page_api_rust(meta: dict) -> str:
    body = f"""
        <div class="page-intro">
          <h2>Rust crates</h2>
          <p>
            <code>fireweed-dsl</code> reads and checks documents and defines the
            <code>Executor</code> trait; <code>fireweed</code> opens either
            executor from YAML config; <code>fireweed-postgres</code> and
            <code>fireweed-turso</code> execute programs; and
            <code>fireweed-umf</code> bridges UMF space schemas and actions.
            Generate the full docs with
            <code>cargo doc --workspace --no-deps --open</code>.
          </p>
        </div>
        <div class="prose">
          <h2>The <code>Executor</code> trait &amp; host facade</h2>
          <p>
            Every executor implements <code>fireweed_dsl::Executor</code>, so
            application code holds an <code>Arc&lt;dyn Executor&gt;</code> and
            names no executor. Each method returns a boxed <code>Send</code>
            future of <code>fireweed_dsl::Result</code>, and calls may run
            concurrently. <code>PgExecutor</code> keeps no cached rows or
            schemas between calls; <code>TursoExecutor</code> holds per-space
            file locks, shipping state, and a version-checked schema cache
            (<code>OpenSpace.schema</code>) verified against
            <code>fw_space.version</code> before reuse and cleared on schema
            apply or close.
          </p>
        </div>
        <table class="data">
          <thead><tr><th>Crate / entry point</th><th>Start it with</th></tr></thead>
          <tbody>
            <tr><td><code>fireweed</code> (host facade)</td><td><code>fireweed::open(&amp;Config::from_yaml(text)?)</code> or <code>fireweed::open_with_clock(&amp;config, clock)</code> (<code>fireweed::Clock</code>): selects PostgreSQL 18 (with optional <code>PostgresTlsConfig</code> / <code>PostgresTlsMode</code>: <code>disable | require | verify</code> and PEM <code>ca_cert</code>) or Turso (+ optional S3 log via feature <code>s3</code>), returning a <code>Backend</code> with <code>executor()</code>, <code>acquire(tenant, space, epoch)</code>, <code>release(tenant, space)</code>, and <code>close()</code>. <code>fireweed::open_postgres_pool(pool, clock, max_spaces)</code> uses a PostgreSQL pool the host already holds and opens no connection. The host owes connections with no open transaction and no session setting that changes how names or values are read. <code>release</code> and <code>close</code> leave that pool open. <code>upgrade_postgres_revision_with_pool</code> runs the same revision upgrade on it.</td></tr>
            <tr><td><code>fireweed_postgres::PgExecutor</code></td><td><code>PgExecutor::new(config)</code> without TLS, <code>with_connector</code> for TLS, or <code>with_pool</code> for a <code>PgPool</code> the host lends. <code>max_idle(n)</code> limits how many connections an address opening keeps. A host's pool keeps its own limit. Each call borrows one <code>PgLoan</code> and gives it back when the call has ended and no transaction is open.</td></tr>
            <tr><td><code>fireweed_turso::TursoExecutor</code></td><td><code>TursoExecutor::open(Config::new(dir))</code> plus <code>with_clock(clock)</code>: one database per space under <code>dir</code>. Set <code>Config::shipping</code> to ship each space's log to S3 (<code>S3LogStore</code>, feature <code>s3</code>) or a directory (<code>DirLogStore</code>). Each call runs on Tokio's blocking pool; <code>session()</code> gives a <code>Session</code> whose <code>blocking_*</code> methods run on the calling thread.</td></tr>
            <tr><td><code>fireweed_umf</code> (UMF bridge)</td><td><code>resources()</code>, <code>export</code>, <code>load</code>, <code>derive</code>, <code>deployment</code>, <code>Semantics</code> (<a href="index.html#api-009">API-009</a>), and <code>fireweed_umf::actions</code> (<code>pg_capabilities</code>, <code>turso_capabilities</code>, <code>CAP_MERGE_RULES</code>, <code>OUTBOX_TABLE</code>, <code>check_admission</code>, <code>schema_from_record_decls</code>, <code>lower_action_doc</code>, <code>lower_action</code>, <code>lower_fireweed_action</code>, <code>FireweedActionProgram</code>, <code>FireweedEffect</code>, <code>decode_action_response</code> — <a href="index.html#api-010">API-010</a>).</td></tr>
          </tbody>
        </table>
        <table class="data">
          <thead><tr><th>Method</th><th>Does</th></tr></thead>
          <tbody>
            <tr><td><code>apply_schema(tenant, space, &amp;Schema, expected: Option&lt;i64&gt;) -&gt; Applied</code></td><td>Creates a space, or applies an additive change. <code>expected</code> is the version being replaced, <code>None</code> for a new space. An identical schema is accepted unchanged.</td></tr>
            <tr><td><code>get_schema(tenant, space) -&gt; Option&lt;Schema&gt;</code></td><td>The stored schema of a space.</td></tr>
            <tr><td><code>execute(tenant, space, &amp;Program) -&gt; Response</code></td><td>Runs a program as one transaction. On PostgreSQL, retries a deadlock up to 5 times, then fails with <code>Contention</code>.</td></tr>
            <tr><td><code>execute_batch(tenant, space, &amp;[Program]) -&gt; Vec&lt;Result&lt;Response&gt;&gt;</code></td><td>Runs up to 64 independent programs in one transaction with one commit, each under its own savepoint. Results come back in order.</td></tr>
            <tr><td><code>sweep(tenant, space, batch: u32) -&gt; Swept</code></td><td>Writes back lapsed leases and deletes what retention has expired, at most <code>batch</code> rows per object, capped at 10,000 (<code>MAX_SWEEP_BATCH</code>) per call; a larger batch reports the number done so callers can sweep again.</td></tr>
          </tbody>
        </table>
        <div class="prose">
          <p>
            <code>fireweed_postgres</code> also offers the same five
            operations as functions over one <code>tokio_postgres::Client</code>,
            for a caller that keeps its own connection.
          </p>
        </div>
        <div class="prose" id="telemetry">
          <h2>Runtime telemetry</h2>
          <p>Enable the default-off <code>telemetry</code> feature on the facade or
            directly on an executor. The host installs a process-wide subscriber so
            events from Turso worker threads are captured; Fireweed installs none.</p>
          <pre><code>[dependencies]
fireweed = {{ version = "0.46", features = ["telemetry"] }}
tracing-subscriber = "0.3"</code></pre>
          <pre><code>// At host startup, before opening an executor:
tracing_subscriber::fmt().init();</code></pre>
          <p>Configure the subscriber to enable <code>fireweed::runtime</code> at
            the levels you need. Events run synchronously: keep the subscriber fast
            and avoid re-entering executors from callbacks. See the
            <a href="index.html#telemetry">event schema and timing</a>.</p>
        </div>
        <div class="prose">
          <h2>Types in <code>fireweed_dsl</code></h2>
        </div>
        <table class="data">
          <thead><tr><th>Item</th><th>What it is</th></tr></thead>
          <tbody>
            <tr><td><code>from_yaml&lt;T&gt;(&amp;str)</code></td><td>Reads a YAML or JSON document into a <code>Schema</code> or <code>Program</code>.</td></tr>
            <tr><td><code>Schema</code>, <code>Program</code>, <code>Statement</code></td><td>The documents, with serde names matching the YAML keys (including <code>OnConflict::Merge</code>, <code>StepOrder::Key</code>, <code>Update.patches</code>, and keyed-table user <code>id</code>).</td></tr>
            <tr><td><code>Response</code></td><td><code>request_id</code>, <code>status</code> (<code>Committed</code> or <code>Rejected</code>), <code>rejected</code>, <code>results: Vec&lt;Value&gt;</code> (wire format preserved), <code>durability</code>, <code>replayed</code>, <code>statement_result(&amp;Program, usize) -&gt; Result&lt;StatementResult&gt;</code>, and <code>committed_at_least(Durability)</code> (false for a read that asked for no level).</td></tr>
            <tr><td><code>StatementResult</code></td><td>Typed decoded variants: <code>Insert</code>, <code>Claim</code>, <code>LeaseItems</code>, <code>Affected &#123; matched, met, more, last, last_key &#125;</code>, <code>Rows</code>, and <code>Empty</code>.</td></tr>
            <tr><td><code>Applied</code></td><td><code>version</code> and whether the schema <code>changed</code>.</td></tr>
            <tr><td><code>Error</code></td><td><code>Invalid</code>, <code>SpaceNotFound</code>, <code>SpaceLimitReached</code>, <code>SchemaConflict</code>, <code>RequestIdConflict</code>, <code>RequestExpired</code>, <code>Contention</code>, <code>NotOwner</code>, <code>RetryLater</code>, <code>CatalogOutdated</code>, <code>PermissionDenied</code>, <code>Unavailable</code>. Non-exhaustive. <code>code()</code> returns the stable code of the API error table. <code>is_retryable()</code> says whether sending the same program again may succeed; <code>is_rate_limited()</code>, <code>is_busy()</code> and <code>is_superseded()</code> classify the rest the same way on every executor.</td></tr>
            <tr><td><code>check::resolve(&amp;Schema, &amp;Program)</code></td><td>Checks a program against a schema without a database.</td></tr>
            <tr><td><code>time::Clock</code></td><td>Shared RFC 3339 timestamp callback (<code>Arc&lt;dyn Fn() -&gt; String + Send + Sync&gt;</code>) accepted by <code>fireweed::open_with_clock</code> and executor <code>with_clock</code> builders.</td></tr>
          </tbody>
        </table>
        <div class="prose">
          <p>
            <code>Swept</code> reports
            <code>expired_leases</code> and <code>deleted</code>. For a working
            program, see <a href="../get-started.html">get started</a>.
          </p>
        </div>
"""
    return layout(
        page="api/rust.html",
        active="api",
        title="Rust crates — Fireweed",
        body=body,
        meta=meta,
        description="The Executor trait, fireweed host facade, fireweed-umf bridge, runtime telemetry, and fireweed-dsl types.",
    )


def page_performance(meta: dict, perf: dict) -> str:
    e2e_rows = "".join(
        f"<tr><td><strong>{html.escape(r['config'])}</strong></td>"
        f"<td><code>{html.escape(r['claims'])}</code></td>"
        f"<td><code>{html.escape(r['items_per_s'])}</code></td>"
        f"<td><code>{html.escape(r['claim_p50_ms'])} ms</code></td>"
        f"<td><code>{html.escape(r['claim_p99_ms'])} ms</code></td>"
        f"<td><code>{html.escape(r['settle_p50_ms'])} ms</code></td>"
        f"<td>{inline(r['note'])}</td></tr>"
        for r in perf["end_to_end"]["rows"]
    )
    pat_rows = "".join(
        f"<tr><td><strong>{html.escape(r['pattern'])}</strong></td>"
        f"<td><code>{html.escape(r['durability'])}</code><br/><span class='thin'>rid: {html.escape(r['request_id'])}</span></td>"
        f"<td><code>{html.escape(r['index'])}</code></td>"
        f"<td><code>{html.escape(r['nvme_rate'])}</code><br/><span class='thin'>p50 {html.escape(r['nvme_p50'])}</span></td>"
        f"<td><code>{html.escape(r['ship40_rate'])}</code><br/><span class='thin'>p50 {html.escape(r['ship40_p50'])}</span></td>"
        f"<td>{inline(r['note'])}</td></tr>"
        for r in perf["patterns"]["rows"]
    )
    d71_rows = "".join(
        f"<tr><td>{html.escape(r['shape'])}</td>"
        f"<td><code>{html.escape(r['postgres'])}</code></td>"
        f"<td><code>{html.escape(r['turso_ship_40ms'])}</code></td>"
        f"<td><strong>{html.escape(r['gain'])}</strong></td></tr>"
        for r in perf["d71_comparison"]["rows"]
    )
    repro = """cargo build --release -p fireweed-cli
# End-to-end queue throughput (B1/B2/B5, 400 B body + 1 KB audit row)
ITEMS=10000 CLAIMS="tracked durable" scripts/perf/run.sh \\
  turso "turso-ship SHIP_MS=10 PUT_DELAY_MS=40"
# Per-DSL-pattern latency and throughput on the microsite schema
python3 scripts/perf/dsl_patterns.py --items 5000 --batch 100"""
    body = f"""
        <div class="page-intro">
          <h2>Performance &amp; NVMe/S3 durability</h2>
          <p>
            Fireweed pairs <strong>local NVMe</strong> (high throughput, sub-10 ms
            latency, occasional disk loss) with <strong>S3</strong> (high
            throughput, high durability, ~40 ms PUT latency amortized across
            batched frames). Matching each statement's durability tier,
            <code>request_id</code>, and batch size to its actual recovery
            requirement is the primary lever for throughput per dollar.
          </p>
        </div>

        <div class="callout">
          <p>
            <strong>Measurement basis ({html.escape(perf["measured_on"])}, measured on v{html.escape(perf["version"])}; current workspace release v0.46.0):</strong>
            {html.escape(perf["host"])} · {html.escape(perf["payload_spec"])}.
            Every figure below is produced by committed scripts in
            <code>scripts/perf/</code>. For PostgreSQL 18 multi-space catalog
            scaling measurements (<code>SPIKE-002</code>), see
            <a href="architecture.html#data-design">Architecture &amp; data design</a>.
          </p>
        </div>

        <div class="section-title"><h2>End-to-end queue throughput</h2></div>
        <div class="prose">
          <p>{inline(perf["end_to_end"]["summary"])}.</p>
        </div>
        <table class="data">
          <thead>
            <tr>
              <th>Configuration</th>
              <th>Claim durability</th>
              <th>Throughput (items/s)</th>
              <th>Claim p50</th>
              <th>Claim p99</th>
              <th>Settle p50</th>
              <th>Takeaway</th>
            </tr>
          </thead>
          <tbody>{e2e_rows}</tbody>
        </table>

        <div class="section-title"><h2>Per-DSL-pattern performance</h2></div>
        <div class="prose">
          <p>
            {inline(perf["patterns"]["summary"])}. Each pattern corresponds directly
            to the worked examples under <a href="examples/index.html">Examples</a>
            (especially <a href="examples/batch-dispatch.html">At-most-once batch dispatch</a>).
          </p>
        </div>
        <table class="data">
          <thead>
            <tr>
              <th>DSL pattern</th>
              <th>Durability / rid</th>
              <th>Index path</th>
              <th>Turso NVMe</th>
              <th>Turso + 40 ms S3</th>
              <th>Notes</th>
            </tr>
          </thead>
          <tbody>{pat_rows}</tbody>
        </table>

        <div class="section-title"><h2>Why unified batch <code>renew</code> matters (ADR-027 D71)</h2></div>
        <div class="prose">
          <p>{inline(perf["d71_comparison"]["summary"])}.</p>
        </div>
        <table class="data">
          <thead>
            <tr><th>Program shape</th><th>PostgreSQL 18</th><th>Turso + 40 ms S3</th><th>Speedup</th></tr>
          </thead>
          <tbody>{d71_rows}</tbody>
        </table>

        <div class="section-title"><h2>Four rules for peak throughput</h2></div>
        <div class="grid-2">
          <article class="card card-body">
            <h3>1. Keep claims &amp; heartbeats <code>tracked</code></h3>
            <p>
              Claims and lease-only heartbeats recover automatically on lease
              expiry. Running them at <code>tracked</code> without
              <code>request_id</code> delivers <strong>4.3×</strong> higher
              throughput and <strong>10×</strong> lower p50 latency than waiting
              on S3 per claim, with zero <code>fw_requests</code> write amplification.
            </p>
          </article>
          <article class="card card-body">
            <h3>2. Batch at the statement level</h3>
            <p>
              Insert, claim, settle and renew up to 1,000 items per statement
              (using per-item <code>params</code> for item-specific values). One
              S3 frame or PostgreSQL commit covers the entire batch.
            </p>
          </article>
          <article class="card card-body">
            <h3>3. Omit <code>lease</code> when patching intent</h3>
            <p>
              A unified <code>renew</code> without <code>lease</code> leaves
              <code>due_at</code> untouched, skipping claim-index rewrites while
              still fencing on token and <code>version</code>.
            </p>
          </article>
          <article class="card card-body">
            <h3>4. Keep reads unrecorded and bulk ops stepped</h3>
            <p>
              Unrecorded reads skip fsync, checkpoints and S3 waits completely
              (p50 ~3 ms even during delayed shipping). Step bulk
              <code>update</code> / <code>delete</code> with
              <code>on_limit: step</code> so single-writer NVMe claims never stall.
            </p>
          </article>
        </div>

        <div class="section-title"><h2>Reproduce on your hardware</h2></div>
        {code_block("Run benchmarks", repro, "sh")}
"""
    return layout(
        page="performance.html",
        active="performance",
        title="Performance — Fireweed",
        body=body,
        meta=meta,
        description="Measured Fireweed throughput and latency across local NVMe, S3 log shipping, and PostgreSQL for every core DSL pattern.",
    )


def render_all() -> dict[str, str]:
    meta = load_meta()
    manifest = load_manifest()
    contract = load_contract()
    perf = load_perf()
    pages = {
        "index.html": page_home(meta, manifest["examples"]),
        "why.html": page_why(meta),
        "architecture.html": page_architecture(meta),
        "concepts.html": page_concepts(meta),
        "get-started.html": page_get_started(meta, manifest),
        "performance.html": page_performance(meta, perf),
        "support.html": page_support(meta),
        "contribute.html": page_contribute(meta),
        "examples/index.html": page_examples_index(meta, manifest),
        "api/index.html": page_api_index(meta, contract),
        "api/rust.html": page_api_rust(meta),
    }
    for ex in manifest["examples"]:
        pages[f"examples/{ex['slug']}.html"] = page_example(meta, ex, manifest)
    return pages


def sync_files() -> dict[str, bytes]:
    return {rel: src.read_bytes() for rel, src in SYNCED_FILES.items()}


def main() -> int:
    for rel, raw in sync_files().items():
        path = SITE / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(raw)
        print(f"synced {path.relative_to(ROOT)}")
    for page, content in render_all().items():
        path = SITE / page
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
        print(f"wrote {path.relative_to(ROOT)}")
    print("render complete")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
