---
ddx:
  id: adr-data-plane-interface-implementation-boundary
  depends_on:
    - prd
  status: accepted
---

# ADR-027: Fireweed's data-plane interface is the implementation boundary

| Date | Status | Deciders | Related | Confidence |
|------|--------|----------|---------|------------|
| 2026-11-16 | Accepted (D64) | Project owner | API-008 | Medium |

Consumers describe their data in a **schema** document: queues, tables,
fields, indexes and named reads. They change it with **programs**: lists
of typed statements, such as claim, settle, update and select, that run as
one transaction. Both are YAML or JSON documents (API-008).

An executor creates real tables and indexes from the schema, and runs each
statement as one SQL statement over them. The database does the work:
indexes choose rows, row locks order writers, and its clock decides when
something is due. The executor keeps nothing in the process between calls.

## Context

### Intent

The owner's statements of intent, in order:

- "The intention was for fireweed to provide an optimized interface for
  priority queues with multiple implementations. Postgres provides a good
  reference implementation." (2026-11-13, this repository.)
- "My hope had been that fireweed provides the complete data plane storage
  layer for snorri via an api that is detailed enough to abstract the
  implementation details out — for instance using a shared database server
  for an 'oracle' while we work out the details of a local nvme db with s3
  durability." (2026-11-14, relayed.)
- "All durable workflow 'data' (high volume, high rate of change) necessary
  to operate cayce and snorri must go through fireweed. The control plane
  can be separate, but must be largely static and low volume. 'Exhaust' data
  such as logs go to niflheim." (relayed.)
- "To allow for bulk changes and analytics on the queue we need a lot of
  flexibility. Maybe it should be a DSL instead of a series of methods?"
  (relayed.)
- "We also need to address ancillary storage needs … multiple 'shapes' using
  the same storage abstraction … I don't want cayce and snorri re-inventing
  fireweed in memory or jamming huge json blobs into a record over and over
  again to work around gaps in our design." (relayed.)
- "We are trying to define a DSL that allows for the claim, bulk change, and
  query flexibility we need without the limitations of a fixed function
  calling api. It may not need to be sql, and it might be typed, but it's
  going to need to compile down to sql." (2026-11-16, D33.)
- "This really shouldn't be much more than some sql to manipulate groups of
  rows in the database. If there are a bunch of in memory stores, caches,
  memos, or full table scans, the design is broken." (2026-11-16, D41.)

### Evidence

| Observation | Evidence |
|-------------|----------|
| Consumers work around missing shapes | Snorri rewrites instance state as one JSON blob on every commit, and keeps idempotency and seen-event sets in unbounded process memory (Snorri TD-012 §3.7). |
| A single-statement claim works on every candidate store | The Cayce storage spike (2026-11-14): `UPDATE … RETURNING` over a candidate subselect works on SQLite, tursodb and a Durable Object. A claim waits behind a large `UPDATE` when there is one writer. |

## Owner decisions

| # | Decision | Source | Status |
|---|----------|--------|----------------------|
| D1 | Time-driven transitions are in the contract; no caller tick. | Owner, 2026-11-13 | Kept: they are predicates on stored times (§7). |
| D2 | One time authority per storage. | Owner, 2026-11-13 | Kept: the database's clock (§7). Claims take an optional eligibility time; lease time always comes from the authority. |
| D6 | Core leases are token-fenced, with per-item outcomes. | Owner, 2026-11-13 | Kept (§8). |
| D8 | Snorri owns no tables. Its workflow state lives in Fireweed items; Fireweed provides group commit. | Owner via Cayce, 2026-11-15 | Kept (§5). |
| D9 | PostgreSQL is first-class, not only an oracle. A local engine (Turso MVCC on NVMe, S3 in the commit path; SQLite as comparison arm) follows and passes the same suite. Speed gates B1 to B4 apply to the local engine only. | Owner via Cayce, 2026-11-15 | Kept (§10), except the SQLite comparison arm, which D68 drops. |
| D10 | Cayce reads queue data only through versioned, named, declared reads, never engine tables. | Owner via Cayce, 2026-11-15 | Kept (§4). |
| D11 | All high-volume, fast-changing durable workflow data goes through Fireweed. The control plane is separate. Exhaust goes to Niflheim. | Owner via Cayce, 2026-11-15 | Kept (§1). |
| D12 | Requests are typed data with a selector, an action and a limit; a group commit is a list of them. No SQL from consumers. Small expression language. Every write capped. Durability reported per commit. | Owner via Cayce, 2026-11-15 | Kept (§4, §9). D33 replaces its fixed verbs with statements. |
| D13 | "atomic writes should be per workflow or per campaign." | Owner, 2026-11-15 | Kept (§3). |
| D14 | Durability per request with Niflheim's write modes (durable, tracked, fire and forget). "Just assume postgres is fully replicated and design the protocol to ensure transactions are used to achieve that assuming perfect server durability." | Owner, 2026-11-15 | Kept (§6). |
| D15 | "fencing should happen by the control plane. we'll have to have some sort of recheck interval to force readers to switch to the new node." Also: "the same applies to stopping old writers. the lease can be managed by the control plane via the embedder." | Owner, 2026-11-15 | Kept (§10). |
| D16 | "this system isn't really meant to store blobs. even history will need to be supported for timeline and event triggering … fireweed is exposing a generic interface similar to a sql database but with more constraints. define another table, be done." | Owner, 2026-11-15 | Kept: queues and tables; history is a sequenced table (§3). |
| D17 | "yes, add max_attempts": lease expiry counts toward `max_attempts`. | Owner, 2026-11-15 | Kept (§8). |
| D18 | "yes, bump item_version" on renew and reassign. | Owner, 2026-11-15 | Kept (§8). |
| D19 | Cohort deadline draft: "yes". Rejected requests recorded: "yes." Choices made without a ruling: "yes, as needed. serializable transactions seems pretty aggressive but if it's necessary..." | Owner, 2026-11-15 | Rejected requests are recorded (§5). `SERIALIZABLE` turned out not to be necessary: guards lock the rows they count (§5). Cohorts leave v1, so the deadline rule waits with them (question 37). |
| D20 | Field merge rules: "yes add merge rules". A guard-only operation: "agree". | Owner, 2026-11-15 | Kept (§3, §4). |
| D21 | "all high-volume ops should be in the data plane, not control plane." | Owner, 2026-11-15 | Kept: admission chunk state is a table row. |
| D22 | "no need for complex schema changes. these spaces will not have infinite lifetime" | Owner, 2026-11-15 | Kept: schema changes only add (§3). |
| D23 | Exact percentile: "agree." Names: "these are ok". | Owner, 2026-11-15 | Kept. |
| D24 | "object-log can be deprecated assuming we can implement the logs-to-s3 without it." | Owner, 2026-11-15 | Done: the object-log runtime is removed (D65). |
| D25 | "deprecate RESP for now in favor of the DSL"; "drop protubuf unless required for the DSL". | Owner, 2026-11-15 | Done: RESP is removed (D65). |
| D26 | "no need to migrate spaces"; "we don't need a migration path". | Owner, 2026-11-15 | Kept. |
| D27 | "we do need to ensure that the dsl can be fully implemented on this model". | Owner via the Turso-queue session, 2026-11-15 | Kept: API-008's Snorri inventory maps each construct to a statement. |
| D28 | "crashes can be handled by the control plane via the embedder (snorri/cayce)". | Owner via the Turso-queue session, 2026-11-15 | Kept. |
| D29 | "use the family space record" for re-entry across runs. | Owner, 2026-11-16 | Kept as one record per (family, subject), now in the workflow's own space; no family space (D51). |
| D30 | "accept Snorri's max_attempts opt-out". | Owner, 2026-11-16 | Kept (§8). |
| D31 | "Yes, cap at 256 KiB" for Snorri workflow definitions. | Owner, 2026-11-16 | Kept. No interface change. |
| D33 | "Fireweed *is* effectively a compiler from 'some typed ir' to 'some database backend (turso, sqlite, postgres)'." The IR: "Own IR, weft style". | Owner, 2026-11-16 | Kept: the DSL is the typed IR, checked against the schema and lowered to SQL (§2, §4). There is no logical plan, plan cache or interpreter. |
| D34 | "We should leverage umf for the typesystem, underlying schemas, ddl, etc" | Owner, 2026-11-16 | Staged: v1 uses UMF's scalar types in Fireweed's own schema document; a UMF loader is question 39 (§2). |
| D35 | "If there is a machinery we can share with weft, we shuold do so." The missing types are "obvious additions to weft". | Owner, 2026-11-16 | Kept. v1 needs none of weft's machinery: statements become SQL directly (§4). The shared crates serve a UMF loader (question 39). |
| D36 | "we need to measure. i'm worried deletes and indices will become problematic if we don't use indpendent tables" | Owner, 2026-11-16 | Open question 31. |
| D37 | "yaml (json) syntax is ok for now." | Owner, 2026-11-16 | Kept (§4). |
| D39 | No UMF declarative actions in v1; a narrow engine trait; claim indexes lead with due time; no combined-action statement; `Rearm` for non-charging waits. | Owner, 2026-11-16 | Kept: the engine trait is `fireweed_dsl::Executor` (D67); one claim index, `(due_at, priority, id)`, and claims in that order (D42). `Rearm` is a `release` settle with `after`. |
| D40 | Extract shared crates from weft and evolve weft's tooling with them. | Owner, 2026-11-16 | Done: DocumentDrivenDX/weft#70, merged. |
| D41 | "This really shouldn't be much more than some sql to manipulate groups of rows in the database. If there are a bunch of in memory stores, caches, memos, or full table scans, the design is broken." | Owner, 2026-11-16 | Adopted (§4). |
| D42 | "Fix them all", on the review findings, with claims ordered by due time and priority breaking ties, as recommended. | Owner, 2026-11-16 | Adopted (§3, §4, §5, §9). |
| D43 | "Full UMF documents"; "there is no reason I can see that fireweed schemas shouldn't be UMF schemas"; "if we need umf improvements we should get them." | Owner, 2026-11-16 | Accepted; proposed in API-009 (question 39). A space schema can be a UMF core 0.10 document. Its physical tables are `umf.tables` (UMF CONTRACT-081), and the queue semantics are the Fireweed extension `fireweed.space`. |
| D44 | "We should be targetting postgres 18." "The additional types and additions to umf tables should go straight to core." Asked whether the extension must live in UMF: it may live in Fireweed, registered through `umf-core`'s registry. | Owner, 2026-11-16 | Adopted. PostgreSQL 18 is the target, matching `umf.tables`' `postgresql18/0.1` profile, and the executor's tests run on PostgreSQL 18.7. The JSON value, string sets, `jsonb` and array columns, GIN, and partial and descending indexes go into UMF core and `umf.tables` (DocumentDrivenDX/umf#172, rewritten). |
| D45 | "We need the counters in dragonfly because they need to be cross run, campaign, list, and everything else. They are universal per tenant." "just check dragonfly in real time, it's stupidly fast and selected for this purpose because of that property." | Owner, 2026-11-16 | Adopted: Fireweed holds no tenant-wide counters. Resolves question 5. |
| D46 | "Dragonfly is part of the dataplane. That said, we should think about how to integrate it properly in the snorri model. It probably should be 'hidden' behind an effect handler." | Owner, 2026-11-16 | Snorri and Cayce design; outside Fireweed (D49). |
| D47 | "Thats an additional 'tenant scope' portion of the dataplane. We should think about how to include it in the design -- I think hiding it behind a 'deliverability check' action of sorts makes the most sense. Make sure these spec changes and scope limits are completely captured across fireweed AND snorri AND cayce specs." | Owner via the Cayce session, 2026-11-16 | Snorri and Cayce design; outside Fireweed (D49). |
| D48 | "I think we need control over fail open vs fail closed. Deliverability slotting should generally be fail open, isn't that how it is in 7thsense?" | Owner, 2026-11-16 | Cayce design; outside Fireweed (D49). |
| D49 | "Slotting shouldn't be part of any fireweed specs though, or even snorri. Snorri provides a port that cayce can use to implement slotting. That's it." | Owner, 2026-11-16 | Adopted. Fireweed's specs only state that tenant-wide state isn't Fireweed's (§1). Slotting, its counters and its failure policy are Cayce's. The port Cayce implements them behind is Snorri's. |
| D50 | Asked "Did you rule that Snorri has no shards, with one space per workflow?" (relayed from the Snorri session): "Yes, per workflow". | Owner, 2026-11-16 | Adopted. A Snorri space is one workflow, holding every run. The run is an indexed field on items and rows, and there are no shards. D13 is unchanged: a space is still never wider than one workflow or one campaign. |
| D51 | Asked "Can a Snorri re-entry family span more than one workflow?": "No, one workflow". | Owner, 2026-11-16 | Adopted. Resolves question 41. The re-entry record lives in the workflow's space, so admission and the re-entry check are one transaction, and there are no family spaces. |
| D52 | "it's definitely not one space per run, shard. Snorri doesn't need to know about shards. Shards are only necessary from a tenant / workflow load balancing standpoint across nodes, which means they are a cayce level concern, not snorri (single workflow) and fireweed (single space)" | Owner via the Cayce session, 2026-11-16 | Adopted with D50. Fireweed sees one space at a time and Snorri one workflow; neither has shards. Placing workflows' spaces onto nodes is Cayce's load balancing, done through the control plane that grants a space's writer (D15). Rechecked against shards: D13 (atomicity per workflow or campaign), D29 (now D51), D30 and D31 assume none. |
| D53 | "Fix up *all* the relevant specs, comments, and implementatinos so we stop getting wound around this axle. a) i think we can debate workflow per space vs. run per space. Given there are workflow specific tables to be stored, I think we can get away with per-workflow until proven otherwise, and put some constraint on number of runs, etc. b) account level state is in the control plane (fast, small, static) / niflheim (large, slow, delayed). If we need state that fits neither model we must design for it carefully. c) A guard should be able to access anything in the space it needs. But if there are technical constraints or limitations, we can address them. We will definitely need guards like "suppress contacts in the suppression list" and "dedupe by resolved entity" d) We need to figure this out, it should be part of the direct snorri AND OR fireweed DSL" | Owner via the Cayce session, 2026-11-16 | Adopted:<br>(a) one space per workflow until measurement shows otherwise, with a limit on open runs (§3);<br>(b) account-level state lives in the control plane or Niflheim, never in a Fireweed space, and §13 lists what fits neither;<br>(c) guards read any object in their space through indexed `exists` lookups (§14, API-008 §Lookups);<br>(d) host-supplied facts are written with ordinary DSL programs into the workflow space (§14). |
| D54 | Asked "suppression: (a) copies into each workflow space or (b) Cayce-side check at dispatch?": "copies in for performance with a background update of some variety" | Owner via the Cayce session, 2026-11-16 | Adopted. Resolves question 25 as (a). Copies live in each workflow space as Fireweed tables, and Cayce keeps them current from its authoritative list with the propagation in §14. |
| D56 | Asked whether only the cap configuration leaves Dragonfly, or the counters too: "Config only, counters stay" | Owner, 2026-11-16 | Adopted. Resolves question 43 as (A). Cap configuration (limits and windows) lives in the control plane. The counters stay in Dragonfly (D45, Cayce ADR-015), outside Fireweed (D49). |
| D57 | "Fireweed is not really appropriate for a tenant data plane, it's designed for short lifecycle scale-out data (lots of workflows with lots of runs) not a large scale centralized data store. Niflheim is generally that -- entity resolution, profiles and enrichment are all tenant wide and managed by nifleheim." Then: "I think suppression list masters *could* be in the control plane, they aren't high rate of change and they aren't that large." | Owner, 2026-11-16 | Adopted. Fireweed has no tenant data plane. Entity resolution, profiles and enrichment are Niflheim's. The suppression master lives in the control plane, as the source of D54's propagation. |
| D58 | "Policies across workflows are the definition of what the dragonfly data plane is used to enforce. The policy values themselves should come from the control plane." | Owner, 2026-11-16 | Adopted. Resolves question 44. Cross-workflow policies, such as send caps and any concurrency or holdout rules, are enforced in Dragonfly, with their values from the control plane. All of it is outside Fireweed (D49, D57). |
| D59 | "inbound events that arrived keyed only by contact go to niflheim, not a workflow. if for some reason, there could be a workflow that receives \"default\" events but right now I don't even know what that would be." | Owner, 2026-11-16 | Adopted. Resolves question 45. Contact-keyed inbound events (a reply, a STOP) go to Niflheim and are routed to no workflow space, so there's no fan-out and no routing index. A suppression they imply reaches the control-plane master through Cayce, then the workflow spaces (D54, D57). A workflow for "default" events may come later. Events about a sent message still reach their space through the send's tag. |
| D60 | Asked whether this ADR replaces the claim/commit interface: "Yes, supersede" | Owner, 2026-11-16 | Adopted. API-008 is the interface Snorri and Cayce use. |
| D61 | Asked whether to refuse expired request ids and never repeat versions: "Carry both" | Owner, 2026-11-16 | Adopted. A program carries the caller's `issued_at`, and a request id older than the record retention is refused (`request_expired`) rather than run twice. An object's versions never repeat, even after a delete and a reinsert with the same key. |
| D62 | Asked whether to batch independent programs: "Add execute_batch" | Owner, 2026-11-16 | Adopted. `execute_batch` sends many independent programs in one round trip; each commits or rejects on its own and gets its own response. |
| D63 | Asked how a consumer counts a queue: "Why can't we run an aggregate query on the table? Why can't we add indices on the necessary columns so it doesn't require a full table scan?" On the 100,000-row cap: "how in the hell would a count stop at 100k rows? That seems stupid." | Owner, 2026-11-16 | Adopted. No row cap. An aggregate whose columns one btree index holds needs no equality term and reads that index; queues get a `(state, due_at, attempts)` index for counts by state. Programs run with sequential scans off (§9, API-008 §Index rule). |
| D64 | Asked when ADR-027 takes effect: "Accept now, scrub docs" | Owner, 2026-11-16 | Adopted. ADR-027 is accepted. |
| D65 | Asked whether to remove the pre-DSL implementation and its documents now or at the cutover: "Remove it now" | Owner, 2026-11-16 | Adopted. The repository holds the DSL and its PostgreSQL executor only. The earlier queue crates, their documents, formal models, CI lanes and release tooling are removed. |
| D66 | Told the crates could be consumed by git revision: "Both of those are supposed to be released. Do not use vendoring or git pins, get the release cut." | Owner, 2026-11-30 | Adopted. `fireweed-dsl`, `fireweed-dsl-postgres` and `fireweed-umf` are published to crates.io from a `vX.Y.Z` tag on main by `release.yml`, with Trusted Publishing only ("we need to set up trusted publishing"). crates.io can't use Trusted Publishing for a crate's first version, so the owner publishes each crate's first version (0.33.0) once from their machine, then sets each crate to trusted publishing only; `fireweed-umf` depends on UMF 0.10.15 from crates.io. Consumers depend on versions, never on git revisions or vendored copies. On 2026-12-01 the owner asked for "a new release with all the necessary crates", so `fireweed-dsl-local` is published too from 0.35.0, its first version published once by the owner like the others; `fireweed-dsl-conformance` stays unpublished (test-only, and it includes the microsite's examples). |
| D67 | "Snorri should not be dependent on a specific fireweed backend" and "It should be able to operate against postgres or the turso+s3 backend" | Owner, 2026-12-01 | Adopted. `fireweed-dsl` defines `Executor`, the five functions as one trait. `fireweed_dsl_postgres::PgExecutor` (a pool of connections) and `fireweed_dsl_local::Local` (Turso MVCC with its log in S3; SQLite until D68) implement it. A consumer depends on `fireweed-dsl` only and holds an `Arc<dyn Executor>`; the host chooses the backend at startup. The conformance suite runs the same programs through the trait on every backend (API-008 §Executors). |
| D68 | Asked how executors share an interface without leaking their storage: the trait "Async, published"; refusals as "NotOwner + RetryLater"; "Durable everywhere" as the default; and of the SQLite backend, "Drop sqlite in favor of turso. Do we really need it?" When this met D67 on main: "Keep Executor, drop Engine", "Typed variants + keep is_*", and SQLite "Drop it in 0.37.0". | Owner, 2026-12-01 | Adopted in 0.37.0 (§4, §6, §10). D67's `Executor` is the one interface; no second trait. `Error` gains `NotOwner` (another engine holds the space, or a later owner fenced it) and `RetryLater { after_ms }` (shipping is behind), replacing `unavailable` messages with fixed prefixes; `is_retryable`, `is_rate_limited`, `is_busy` and `is_superseded` stay as methods over the variants. A program that names no level asks for `durable` on every backend. The local executor runs on Turso only; consumers' tests use Turso in a temporary directory. Executors expose nothing of their storage: the local executor's SQL, DDL and error types are private. |
| D69 | Asked why the DSL looked different for the local engine: "There's a dsl, and there are engines that run the dsl." Of the proposed names, "Yes, do it" for `fireweed-postgres` and `fireweed-turso`; and "scrub the microsite and align it with the dsl, crate names", with "a bunch of worked examples showing actual usage of the dsl to create a queue and operate on it." | Owner, 2026-12-01 | Adopted in 0.38.0 (§4). `fireweed-dsl` is the only crate that defines the language; executors are named for their database. `fireweed-dsl-postgres` becomes `fireweed-postgres`, `fireweed-dsl-local` becomes `fireweed-turso` (its `Local` becomes `TursoExecutor`), and the unpublished `fireweed-dsl-conformance` becomes `fireweed-conformance`. The old crates stay on crates.io at their last versions and get no new ones. The microsite's worked examples run in the conformance suite on every executor (API-008 §Conformance). |
| D70 | Asked "Shouldn't both of those executors live behind an \"Executor\" facade?"; told each host would otherwise write its own backend selection: "Yes, add the crate", since "We'd need that crate for a cli or server interface anyway." | Owner, 2026-12-03 | Adopted. The `fireweed` crate reads a config (`backend: turso` with `dir` and optional `ship` to a directory or S3, or `backend: postgres` with `url`) and opens it as `Arc<dyn Executor>`; features `turso` and `postgres` (default) and `s3`. Application code still depends on `fireweed-dsl` alone (D67); the binary that starts it, the `fireweed` command or a server, depends on `fireweed`. Published with the other crates; its first version is published by the owner (D66). |
| D71 | Asked whether to make the review's changes to API-008 and this ADR: "Yes, revise both". The change: one lease-fenced write for a whole batch. | Owner, 2026-12-07 | Adopted (§4, §8). `renew` takes an optional `lease`, `set` and `body`, and returns each item's new `version`. Items of `settle` and `renew` take an optional `version` check and their own `params`, so one statement can write different values. Measured with a prototype over 20,000 items in claims of 500, four workers, recording a dispatch intent per item (median items/s): `update` and `renew` in a program per item, 1,467 on PostgreSQL; one `renew` per item, 2,147 on PostgreSQL and 1,803 on Turso; one `renew` per claim, 18,214 and 4,944 (Turso with a simulated 40 ms object-store write). Per-item `params` were not part of the prototype. |
| D72 | Asked whether to make the review's changes to API-008 and this ADR: "Yes, revise both". The change: which writes may omit a request id. | Owner, 2026-12-07 | Adopted (§5). A program may omit it when every write is a `claim`, a `settle`, or a `renew` without `set` or `body`; the checker refuses any other write without one. Those three can be resent without repeating a change to a field or body. A `renew` that appends to a body, or an insert without a key, could apply twice. Omitting the id saved about 22% of log bytes for programs of one item and 1% to 4% for batches. |
| D73 | Asked whether to make the review's changes to API-008 and this ADR: "Yes, revise both". The change: what a read and a replay wait for. | Owner, 2026-12-07 | Adopted (§6). A read waits for nothing unless it asks for `durable`; then it waits until every commit it could have read is durable. A replay waits for the log as it stood when the replay ran. Waiting for the original commit's own sequence instead would mean storing that sequence with each request, for a wait that is already bounded. |
| D74 | Asked whether to make the review's changes to API-008 and this ADR: "Yes, revise both". The change: options left out. | Owner, 2026-12-07 | Adopted (§3). No `state_index: false`: dropping the full `(state, due_at, attempts)` index saved about 5% of log bytes on PostgreSQL and 2% on Turso over insert, claim and complete of 20,000 items, for a setting a live queue could never change. Larger queues were not measured. No field list on `claim`: no consumer needs one, since Snorri's dispatch reads the whole body. |

## Decision

### 1. Fireweed is the data plane for Snorri and Cayce

Fireweed stores the durable workflow data that is high in volume or rate
of change: work items, workflow state, per-recipient state, admission
chunk state, operational events and timelines. Large payloads are
not stored (D16); a field holds a reference.

Fireweed is the data plane's space scope: one workflow or campaign (D50,
D51), with transactional writes. State a tenant shares across all its spaces,
such as Cayce's send caps, is not Fireweed's. Fireweed holds none of it,
and nothing in these specs describes it (D45–D49).

Outside the data plane:
- the control plane (tenants, campaign definitions, configuration), in its
  own PostgreSQL;
- exhaust (logs, traces, full history, analytics across data sets), in
  Niflheim. Fireweed's analytics
cover live data: counts by state, lag and rate windows.

### 2. The DSL is the interface

Consumers write two kinds of documents, in YAML or JSON (D37). API-008 is
the reference for both.

- A **schema** declares a space's queues and tables, their typed fields,
  which fields are indexed, merge rules, retention, and named, versioned
  reads (D10). Changes only add (D22).
- A **program** is a list of statements that run in order as one
  transaction:
  - `insert`;
  - `claim`;
  - `settle`, which ends a lease as `complete`, `fail`, `retry` or
    `release`;
  - `renew`;
  - `update`, `delete` and `assert`;
  - `select` and `read`;
  - `pause` and `resume`.

  Statements take predicates, assignments and body patches written as
  typed data, never SQL text (D12).

```yaml
request_id: transition-r1-7
statements:
  - settle: {queue: instances, outcome: complete, items: [{id: 41, token: "6f1c…"}], set: {step: 3}, require_all: true}
  - insert:   {into: effects, rows: [{key: "r1-send-1", body: {template: welcome}}], on_conflict: reject}
  - update:
      target: chunks
      keys: [{run: r1, chunk: 3}]
      where: {eq: [version, 7]}
      set: {cursor: 1200}
      expect: {min: 1, max: 1}
```

The DSL is the compiler D33 asks for. A program is type-checked against the
space's schema: names resolve, operand types match with no implicit casts,
system columns are read-only, and every selection uses an index (§9).
Then each statement lowers to a fixed SQL shape with bound parameters
(§4). There is no logical plan, plan cache or interpreter.

The schema's types (`text`, `int`, `float`, `bool`, `timestamp`, `json`,
`text_set`) are a subset of UMF's scalar types. In v1 the schema is
Fireweed's own small document. It can also be written as a UMF document
with the Fireweed extension (D34, D43, D44), which `fireweed-umf` loads
into the same schema (API-009, question 39).

### 3. Spaces and shapes

A **space** is one atomic domain owned by one tenant, never wider than one
workflow or one campaign (D13). Snorri uses one space per workflow, holding
all its runs, with no shards (D50, D52). A run is an indexed `run` field on its
items and rows. A space holds named queues and tables, declared in its
schema, and each becomes a real table:

| Shape | Columns | Covers |
|-------|---------|--------|
| Queue | System columns `id`, `key`, `state`, `priority`, `due_at`, `attempts`, `version`, `lease_owner`, `lease_token`, `created_at`, `updated_at`, `finished_at`, and `body` (JSON); then one column per declared field. `due_at` is when the item next needs attention: when it becomes claimable, or when its lease expires. | Recipient and workflow work, Snorri instance heads and their await fields (D8), effect items, external events deduplicated by key |
| Table | `id`, `version`, `created_at`, `updated_at`, `expires_at`, and one column per declared field; the key fields get a unique index. | Keyed state, idempotency records, admission chunk state, suppression flags, counters |
| Sequenced table | A table whose `id` is assigned from a counter row in the same transaction, so ids are gapless and in commit order. Rows are immutable and leave by expiry. | Timelines, transition history, delivery events, outbox feeds |

The executor creates for every queue:
- the claim index `(due_at, priority, id)` over pending and leased items
  (D39). Claims run in that order, so a claim reads about `limit` index
  entries whether most items are due or most are sleeping. Priority
  breaks ties among items due at the same instant (D42);
- a unique index on `key`;
- an index on `finished_at` for retention;
- one index per declared indexed field. A btree index is `(field, id)`, so
  a stepped update on the field is a range scan; a `text_set` gets a GIN
  index, such as for Snorri's await keys.

Queue tables leave 20% free space per page (`fillfactor = 80`). That helps
updates of unindexed fields — including lease-fenced `renew` patches that
omit `lease` — stay on their page. Claims, settles and deadline-extending
renews change `state` or `due_at`, so they write every index on the item
(question 40). An index on `(state, due_at, attempts)` lets the sweep find
expired leases without a scan, and lets a whole-queue count by state read
only the index (D74). Indexes come only with new objects. A field added to a
live object is unindexed, because an index build would block the object's
writes.

Whether each space gets its own PostgreSQL tables, or spaces share tables
keyed by space id, is decided by measurement (question 31). The v1
executor gives each space its own PostgreSQL schema.

A table field may declare a merge rule (D20): `add_only` for a set,
`non_decreasing` for a number or time. An update that would break it
rejects the program unless it explicitly overrides the rule.

A rule that spans runs, such as Snorri's re-entry rules, is checked against
one keyed row per subject (D29) in the workflow's own space. A family never
spans workflows (D51), so admission and the re-entry check are one
transaction, and there are no family spaces.

Work on one run is a selection on its `run` field:
- cancelling a run is a stepped `update` over `{eq: [run, r]}`;
- an event for instances in several runs is one program;
- retiring a finished run deletes its items and rows (questions 31 and
  42).

**Until shown otherwise (D53).** One space per workflow holds the
workflow's own tables beside its queues. If measurement shows a workflow
outgrowing one space, the alternative is one space per run.

**A limit on runs.** A workflow space keeps at most a fixed number of open
runs; the draft is 64. Snorri sets the number, and finished runs are
retired (question 42). Fireweed doesn't count runs until question 42
gives the schema a declared run key.

A field updated with `{add: …}` holds a count within a space.

### 4. The executor is plain SQL

| Crate | Role |
|-------|------|
| `fireweed-dsl` | The schema and program types, YAML and JSON reading, the checker, the `Executor` trait every backend implements (D67), and what API-008 defines once for every executor (`exec`, D68). No I/O. |
| `fireweed-postgres` | The PostgreSQL executor: DDL from a schema, SQL for each statement, and the functions `apply_schema`, `get_schema`, `execute`, `execute_batch` and `sweep` over a connection; `PgExecutor` implements `Executor` over a pool of connections. Published as `fireweed-dsl-postgres` until 0.37.0; renamed in 0.38.0 (D69). |
| `fireweed-turso` | The Turso executor: the same functions over one database per space, with the log shipped to object storage (§Durability), plus ownership and shipping; `TursoExecutor` implements `Executor`. Published from 0.35.0 (D66) as `fireweed-dsl-local`; renamed in 0.38.0 (D69). |
| `fireweed` | Opens an executor from a config as `Arc<dyn Executor>` (D70), for the binary that starts one. |
| `fireweed-conformance` | The conformance cases every executor runs. Not published. Was `fireweed-dsl-conformance` until 0.37.0. |

The Turso executor keeps the same statement shapes
without `FOR UPDATE SKIP LOCKED`, since one writer holds a space's
database (§10). A statement may run as a few SQL statements in that
writer's transaction: a claim selects through the claim index and leases
the batch; a guarded update selects up to `limit + 1` ids, counts them and
updates the first `limit`.

The PostgreSQL executor takes a database connection and holds nothing
between calls:
- no loaded copies of queues or tables;
- no caches;
- no in-process locks;
- no stored "last time".

The Turso executor is its space's single writer (§10), so it holds what
being that writer takes: each open space's database handle with its
prepared statements, a lock that runs the space's programs one at a time,
the clock floor that keeps request time from going back, the space's
log-shipping state, and the schema it last read for each open space. It
holds no loaded copies of queues or tables.

Each open space caches the schema it last read together with the
`fw_space.version` it was read at (`OpenSpace.schema`,
`crates/fireweed-turso/src/lib.rs`). Every call reads the space's schema
row's version and horizon, checks the program, and runs it: while the
stored version still matches the cache, the parsed schema is reused
without re-reading the document; when the version differs — or after a
schema is applied or the database closes, which both clear the cache —
the document is read and parsed again (`cached_schema`,
`crates/fireweed-turso/src/lib.rs`).

| Statement | SQL on PostgreSQL |
|-----------|-------------------|
| `insert` | `INSERT … SELECT … FROM jsonb_to_recordset($rows) … ON CONFLICT (key) DO NOTHING / DO UPDATE … WHERE <expired or merge rules hold> RETURNING`, joined back to the rows in the same statement |
| `claim` | `UPDATE q SET state='leased', lease_token=gen_random_uuid(), due_at=now+lease, attempts=attempts+1, version=version+1 FROM (SELECT id FROM q WHERE <claimable> AND <where> ORDER BY due_at, priority, id LIMIT $n FOR UPDATE SKIP LOCKED) c WHERE q.id=c.id RETURNING …` |
| `settle`, `renew` | `UPDATE q SET … FROM jsonb_to_recordset($items) i WHERE q.id=i.id AND q.lease_token=i.token AND (i.version IS NULL OR q.version=i.version) AND <lease unexpired> RETURNING q.id, q.version`. The lease test is written so that only the id can use an index: a planner with old statistics would otherwise read every lease in the queue |
| `update` | One statement: a `FOR UPDATE` CTE of up to `limit + 1` rows in id order, their count, and `UPDATE … FROM` the first `limit` when the count allows, returning merge-rule checks |
| `delete` | The same shape with `DELETE … USING` (with optional `on_limit: step` and `leased: skip`) |
| `assert` | `SELECT count(*) FROM (SELECT 1 FROM obj WHERE <where> LIMIT $max+1 FOR SHARE)` |
| `select`, `read` | `SELECT jsonb_build_object(…) FROM obj WHERE … LIMIT $n`; sorted or aggregating selects add `GROUP BY` and `ORDER BY` |
| `pause`, `resume` | `INSERT … ON CONFLICT DO UPDATE` on the space's queue-state row |

Only `claim`, `settle` and `renew` write lease columns. `renew` accepts an
optional `lease`, `set` and `body`, so a lease-fenced change and a renewal
run in one SQL statement. Items of `settle` and `renew` may carry their own
`params`, which become columns of the statement's item list, so a batch with
different values per item is still one statement (D71). Set-based `update`
and `delete` remain separate ([API-008](../contracts/API-008-data-plane-dsl.md#renew)).

Each statement is one round trip. Queries are sent unprepared with text
parameters, so nothing is prepared or cached per connection. A program
adds four fixed round trips:
- BEGIN;
- one pipelined flight of the settings (timeouts first), a savepoint, the
  SQL function `fireweed.open_space`, and a second savepoint. `open_space`
  reads the space's schema row, refuses an expired request and writes the
  request record;
- writing the response (with a request id);
- the commit.

A one-statement claim is therefore five round trips. A program without a
request id writes no response, so it takes four.

### 5. One program is one transaction

A program's statements run in order in one transaction, and later
statements see earlier ones' effects. A statement can reject the program:
an unmet `expect`, a merge-rule break, a key conflict under `reject`, a
`limit` overrun, or a stale lease under `require_all`. Then every
statement rolls back and the response names the statement and reason.

A request id makes a program safe to resend: the second send returns the
first response. A writing program carries one unless every write is a
`claim`, a `settle`, or a `renew` without `set` or `body`, which can be
resent without repeating a change to a field or body (D72).
[API-008](../contracts/API-008-data-plane-dsl.md#transactions-and-request-ids)
defines what a resend returns in each case, and which errors leave the
outcome unknown. When a program carries a `request_id`, the space's
`fw_requests` table holds (`request_id`, `fingerprint`, `response`,
`issued_at`) (D61).

1. `fireweed.open_space` refuses a request issued more than 5 minutes
   ahead of the clock (`invalid`), or before the space's horizon or
   `now - request_retention` (`request_expired`). The sweep moves the
   horizon forward and deletes only records issued before it, so a
   request whose record may be gone is refused, never run twice.
2. It runs `INSERT INTO fw_requests … ON CONFLICT DO NOTHING`. A record is
   never taken over. If the row exists, the stored response is returned,
   and a different fingerprint fails with `request_id_conflict`. A
   concurrent program with the same id waits on the row lock, under the
   statement timeout, then replays. After a fresh insert it reads the
   horizon again, in case a sweep committed in between.
3. The statements run inside a savepoint.
4. On success, the response is written to the row and the transaction
   commits. A claim's items are recorded as ids and tokens only; a replay
   re-reads their current fields. On rejection, the savepoint is rolled back, the rejection is
   written to the row, and the transaction commits. A replay therefore
   returns the same rejection (D19).

`execute_batch` runs many independent programs in one transaction, each
under its own savepoint, with one commit (D62). A program that fails is
rolled back to its savepoint; the others go on. Versions come from one
sequence per space, so a key's versions never repeat after a delete and
reinsert, and a stale compare-and-set can't match a new row (D61).

Programs run at `READ COMMITTED`. Guards lock the rows they count:
- `update` and `delete` lock them `FOR UPDATE`;
- `assert` locks them `FOR SHARE`, which every update and delete of those
  rows waits for.

No counted row changes or leaves before commit. A guard can't lock rows
that don't exist yet, so a concurrent insert can still raise a count past
any `max`, not only `max: 0`. The insert and the guard then order as if the
guard ran first. A program retries deadlocks a bounded number of
times, then fails with `contention`.

A Snorri transition is one program:
- settle the instance-head item, patching its body and await fields;
- settle the consumed event item;
- insert effect items;
- insert its timeline row last.

### 6. Durability

| Level | Meaning |
|-------|---------|
| `fire_and_forget` | Visible; lost if the process or machine fails. |
| `tracked` | Survives a process crash and a reopen of local storage. |
| `durable` | Also survives loss of that storage. |

These are Niflheim's write modes (D14). On the local engine they reflect
the two storage tiers: **local NVMe** gives high throughput, low latency
and low cost with occasional local-storage durability loss (`tracked`,
streamed asynchronously to S3 in batched frames), while **S3** gives high
throughput, high durability and low cost with higher per-PUT latency
amortized across batches (`durable`). A writing program names the lowest
level it needs, and the response reports the level it reached.

| Backend | Levels | Default | How |
|---------|--------|---------|-----|
| PostgreSQL | `fire_and_forget`, `durable` | `durable` | The server is assumed fully replicated, so a commit is `durable` (`tracked` is satisfied at `durable`). `fire_and_forget` uses `SET LOCAL synchronous_commit = off`. |
| Local engine (Turso, S3 log) | All three | `durable` | `tracked` after the NVMe fsync; `durable` once the commit's log frame and every earlier one is in S3. Without a shipped log, or when the wait runs out, a `durable` program reaches `tracked`. |

A writing program that names no level asks for `durable` on every backend
(D68). A read-only program waits for nothing, unless it asks for `durable`:
then it waits until every commit it could have read is durable (D73). A
replay that asks for `durable` waits for the log as it stood when the replay
ran, which includes the original commit.

Ruling of the design owner, 25 December 2026: tracked work survives a
crash and a reopen on the host that holds the space; when another host takes
the space, at a higher epoch or by a takeover at the same one, work that was
only tracked on the earlier host and not yet stored is not part of the
space's history.
[API-008](../contracts/API-008-data-plane-dsl.md#durability) defines
`committed_at_least` and separates a commit's durability from each item's
success.

### 7. Time is the database's clock

Every statement reads the time from `fireweed.now()`. On PostgreSQL it is a
SQL function that returns `now()`, the transaction's start time, unless the
setting `fireweed.now` fixes an instant. This is the one time authority per
storage (D2).

Hosts supply that instant through `fireweed::Clock`, a thread-safe shared
callback returning RFC 3339 timestamps, handed to `fireweed::open_with_clock`
as the executor opens. Each program, batch and sweep transaction samples the
clock once, every retry attempt included. Each program of a scope samples it
once. PostgreSQL applies each sample as
`SET LOCAL fireweed.now` at the head of the transaction attempt, so every
statement in the attempt sees the one instant and the override dies with
the transaction. The local engine samples the clock in place of the system
clock, and a session may still fix an instant outright, as conformance tests
do. Callers stamp a request's `issued_at` from the same clock
([API-008](../contracts/API-008-data-plane-dsl.md#time)).

Time-driven changes (D1) are conditions on stored times:

- A pending item is claimable once `due_at <= now`.
- A leased item's `due_at` is its lease expiry. Once that passes, the
  item is claimable again if it has attempts left. If not, it counts as
  failed (D17).
- Statements that read `state` see this effective state, computed with a
  `CASE` on the stored columns.
- `sweep` writes effective states back and deletes rows past retention:
  finished items, expired table rows and old request records. It works
  in bounded batches. Results don't depend on when it runs, because every
  statement already applies these conditions.

A `claim` may pass `eligible_at`, which replaces now only when deciding
whether a pending item is due (Snorri CONTRACT-005's execution time).
Leases, attempts and retention always use now.

Request time isn't ordered across conflicting programs (question 38).
Lease safety rests on tokens: a stale token never settles or renews,
whatever the clocks say.

### 8. Leases

`settle` and `renew` address an item by id and lease token (D6), and bump
its `version` (D18). Either may also check the item's `version`; `renew`
returns the new one, since a heartbeat changes it too (D71). Only `claim`
returns a token.

Each claim charges an attempt. When a lease expires with attempts used up,
the item fails (D17). A queue may opt out with `max_attempts: unlimited`,
and its embedder then bounds redelivery itself (D30). Snorri parks an item
after K claims without a commit. `release` gives the attempt back, so a
timer that charges nothing is a `release` settle with `after` (D39).

### 9. Every statement is bounded

- Every statement that reads or writes rows has a `LIMIT`. API-008 fixes
  the caps on statements, rows and bytes per program, checked before any
  SQL runs.
- Every `where` in `select`, `update`, `delete` and `assert` must compare
  an indexed column with a value by equality, `in` or `contains`. Ranges
  don't count, because a range alone can match everything. `due_at`
  doesn't count either, because it leads only a partial index. The checker
  refuses a program without such a term, except an aggregate whose
  columns one index holds, which reads that index (D63). A selection by ids or keys is
  bounded by them, and `claim` uses the claim index.
- A `select` that sorts or aggregates reads every row its `where`
  matches, from an index; its `limit` bounds rows returned. There is no
  row cap (D63).
- Every transaction runs under a statement timeout.
- An `update` larger than its limit either rejects, or runs as steps. Each
  step changes up to `limit` rows in id order, returns the last id it
  changed, and is its own commit. The next step adds `{gt: [id, last]}` to
  its `where`. With a single `eq` on an indexed field that is a range scan
  on the `(field, id)` index. With `in`, `contains` or a table's key fields,
  each step reads the matches and sorts them by id. That is bounded by the
  matches, not by `limit`.
- A claim's `where` follows the same index rule. Without an access term, a
  rare filter value would walk the whole claim index.

### 10. Backends

| Backend | Status | Sharing |
|---------|--------|---------|
| PostgreSQL 18 | First, and production-supported (D44). Snorri and Cayce build against it. | Many processes per space; row locks order writers. |
| Turso on NVMe with an S3 log | The local engine. Gates B1 to B4 (D9) apply here, and need re-checking now that one writer serves a whole workflow (D50). One database per space. | One writer per space. |

**Local-engine ownership and log shipping.** The embedder's control plane
decides which node writes a space and fences old writers (D15, D28):

- **Grants (`Ownership::Granted` vs `Ownership::All`).** Under
  `Ownership::Granted`, `TursoExecutor::acquire(space, epoch)` records the
  control plane's grant, restores the space from object storage if needed,
  and writes a `Takeover` object at the next log sequence before accepting
  writes. Any request for an ungranted space fails immediately with
  `not_owner` without touching the log, so a misrouted request can never
  fence the live owner. `TursoExecutor::release(space)` ships all pending
  commits and closes that space alone while other spaces keep serving.
  `Ownership::All(epoch)` owns every space under the prefix for single-node
  deployments without a control plane.
- **Object-log layout and fencing.** Each space's log lives under
  `<prefix>/<tenant hex>/<space hex>/log/<seq>` in strict sequence order,
  written with put-if-absent (`If-None-Match: *` on S3). Objects are
  `Takeover`, `Frames` (contiguous byte ranges streamed from Turso's
  `space.db-log`), or `BaseRef`/`DeltaRef` referencing checkpoint images
  stored out-of-band under `<prefix>/<tenant hex>/<space hex>/img/`. If a
  put finds its sequence already occupied by a higher epoch, that space is
  fenced permanently: every subsequent request and every waiting `durable`
  program fails with `not_owner`. Because a `durable` commit may have
  already committed locally before the fence was observed, its outcome is
  unknown until the new owner answers a resend of the same `request_id` and
  `issued_at` (API-008). Fencing is isolated per space.
- **Checkpoints and restore.** Turso's automatic in-commit checkpoints are
  disabled so log truncation never races shipping. Background `Passive`
  checkpoints run every 4 MiB of log (`PASSIVE_CHECKPOINT_BYTES`) off the
  commit path; a generation-cutting `TRUNCATE` checkpoint is deferred until
  after the committing caller receives its reply. With a shipper, a space
  truncates and uploads its image when the log passes the shipped
  generation threshold `checkpoint_bytes` (default 16 MiB since v0.42.0,
  raised from 4 MiB to reduce image write amplification;
  `checkpoint_due` in `crates/fireweed-turso/src/ship.rs`, consulted by
  `prepare_checkpoint` in `crates/fireweed-turso/src/lib.rs`): the engine
  captures unshipped log bytes and uploads a page-delta (or full base once
  deltas outgrow the database) under `img/` before publishing its
  `BaseRef`/`DeltaRef` log object. Without a shipper, the same `Truncate`
  checkpoint instead fires at 32 MiB of local log
  (`LOCAL_TRUNCATE_BYTES`). Opening at a higher epoch replaces local
  files from the latest base plus deltas and contiguous frames. Reopening at
  the same epoch keeps local files and ships a fresh base only when the log
  holds nothing the local files lack; otherwise the opener restores, and the
  stored work wins over local work that was never stored. An opener decides
  this from `space.db.owner`, which it writes before its `Takeover`: the log
  position its files were complete up to, and the random ids of its own
  openings. Each `Takeover` carries such an id and each image reference a
  number derived from it, so every object after that position is known to be
  the host's own or another opener's. Losing the `Takeover`'s sequence to
  another commit repeats the whole decision. A database without the record,
  from an older version or never shipped, is kept only if it holds everything
  the log holds. Equal bytes prove that: its local log starts with the stored
  frames (Turso gives a log a new random salt at every truncation), or, with no
  frames stored since the image, its file equals the image. A checkpoint of
  work not yet stored changes those bytes, so otherwise the opener compares
  copies of the two databases: every stored request record is present or past
  the request horizon, the stored request horizon is not ahead of the local
  one, every queue's pause state matches, no counter is behind, and every
  stored row is present unchanged, has a newer version, or was deleted. On a
  conflict at the same epoch the stored history wins. A database that was
  never shipped, or that cannot be told from one of an older version without
  an owner record, is moved aside to `space.db.set-aside` in the space's
  directory before that restore; an operator removes it. If it cannot be
  moved aside, the open fails and nothing is deleted. After the restore the
  local database has an owner record, so this happens at most once for a
  space on a host. Known limits of this landing: a higher epoch still
  replaces local files as before, a data folder rolled back to an old copy
  is not repaired, and no tool merges or publishes a database that was set
  aside.
- **Backpressure.** When unshipped bytes exceed `max_unshipped_bytes`
  (default 64 MiB, `crates/fireweed-turso/src/ship.rs`), new writes fail with
  `retry_later { after_ms }` until the uploader catches up.
- **S3 verification.** CI runs `fireweed-turso --features s3` and
  `fireweed --features s3` against MinIO (`If-None-Match: *`). Before
  cutting a release that changes `s3.rs` or `ship.rs`, run the same
  `--features s3` suite manually against a real AWS S3 bucket by setting
  `FIREWEED_S3_TEST_ENDPOINT` (or AWS credentials + bucket) to verify
  provider conditional-put semantics end to end.

Clients recheck placement on an interval and after a refusal. A space stays
on the backend it starts on (D26).

**PostgreSQL TLS.** The `fireweed` facade configures PostgreSQL TLS through
`PostgresConfig.tls` (`mode: disable | require | verify`, with an optional
PEM `ca_cert` bundle defaulting to the operating system root store).

### 11. Conformance

Each executor's tests run DSL documents against a real database and check
the results and the rows left behind. They cover:
- the DDL and indexes a schema creates, and additive changes;
- every statement;
- rejection with the request record kept;
- replay;
- concurrent claims from several connections;
- lease expiry and attempt exhaustion under a fixed `fireweed.now`;
- merge rules, expectations and stepping;
- checks that a claim on a mostly sleeping queue reads a handful of index
  entries, and that claims, selections and keyed updates over thousands of
  items do no sequential scans.

The Turso executor runs the same documents, with and without a shipped
log, through the same `Executor` trait.

### 12. Consumer helpers

Consumers call an executor's functions with schema and program documents.
Helpers that build common programs (enqueue, claim, complete and renew)
can sit beside the executor. Maintenance belongs to each executor: sweeps,
index builds, S3 shipping and ownership.

### 13. Account-level state

Account-level state is not in any Fireweed space (D53). Fireweed holds
short-lived, scale-out data, many workflows with many runs, and has no
tenant data plane (D57). Account-level state lives in one of two places:
- **the control plane**, for small, static state that's fast to read:
  tenants, configuration and campaign definitions;
- **Niflheim**, for large state that can be slow and delayed: history,
  analytics and exports.

Three kinds of state that Snorri and Cayce need fit neither. Each needs its
own design, and each is drafted here for the owner:

1. **The suppression list.** It is account-wide and written by events
   (bounce, STOP, complaint), and must be exact at send time. That makes
   it neither static nor delayed. Decided (D54): copies live in each
   workflow space as a Fireweed table, kept current by a background update
   from Cayce's authoritative list (§14), so send guards read them inside
   their own space. The master list, with its per-account event sequence,
   lives in the control plane (D57). It changes rarely and isn't large.
2. **Resolved entities, for dedupe.** Entity resolution, profiles and
   enrichment are tenant-wide and Niflheim's (D57). Cayce resolves the
   entity when it admits a contact, and stamps it on the item as an
   indexed `entity` field. The dedupe guard then reads only its space,
   for example "no completed item with this entity" (§14).
3. **Policies across workflows.** Dragonfly enforces policies that span a
   tenant's workflows (D58). Per-contact send caps are one; concurrency
   limits and holdouts would be others. Each policy's values (limits and
   windows) come from the control plane, and its live counters are in
   Dragonfly (D45, D56). Dragonfly is the one store beside the control
   plane and Niflheim, and it is outside Fireweed (D49).

### 14. Guards and host-supplied facts

**Guards.** A guard is a DSL statement that checks space state before a
send or admission commits:
- `assert`, or `update`/`delete` with `expect`. With `on_unmet: report`, a
  guard returns `met: false` instead of rejecting its program, so a batch
  gets one result per guard.
- Any `where`, including a claim's, can test another object of the same
  space with an indexed lookup:
  `{exists: {in: <object>, match: {<field>: <value or outer field>}, where: …}}`
  (API-008 §Lookups).

The two guards D53 names:
- "suppress contacts in the suppression list":
  `claim … where: {not: {exists: {in: suppression, match: {address: {field: email}}}}}`
  for a batch, or `assert` on the address before one send;
- "dedupe by resolved entity":
  `{not: {exists: {in: instances, match: {entity: {field: entity}}, where: {eq: [state, complete]}}}}`.

A lookup must match an indexed field of the other object. A claim filter
made only of `not exists` exclusions needs no access term of its own,
because it skips only the few items it excludes. There are no joins: a
lookup tests existence and returns no columns. That limit is technical,
and D53 allows revisiting it if a guard needs more.

**Host-supplied facts.** Facts the host owns, such as suppression entries
(§13), reach a workflow space through ordinary DSL programs, which Cayce
runs with the Fireweed executor:
- `insert … on_conflict: merge`, with `reasons` (`add_only`) and `seq`
  (`non_decreasing`), so up to 1,000 out-of-order events converge in one
  statement without `merge_violation`;
- a `request_id` built from the event and the space, so a retry replays.

Snorri's workflow schema declares the fact tables, and Snorri's guards read
them. Snorri itself doesn't write them.

**Ordering against a send.** Within one space it is linearizable:
- a fact committed before a send's program is seen by that program's guard;
- a send that commits first went out before the fact, which is a valid
  order;
- a guard locks the fact rows it reads (`FOR SHARE`), so a change to an
  existing fact waits for it.

A fact row that doesn't exist yet can't be locked. So a new fact committing
beside a send orders as if the send ran first.

Across spaces there is no atomicity. Cayce writes each active workflow
space separately, and seeds a new workflow space from its own record when
the space is created.

**Suppression propagation (D54).** This is the "background update" that
keeps every workflow space's suppression copy current. Cayce runs it with
ordinary programs; Fireweed needs nothing new.

- **The source.** The master list in the control plane (D57) records each change
  (suppress, lift) as an event with a per-account sequence number `seq`
  that only increases.
- **The copy.** Each workflow space declares two tables:
  - `suppression`, keyed by contact address: `reasons` (text_set,
    `add_only`), `lifted_at`, and `seq` (int, `non_decreasing`), the last
    event applied to that row;
  - `host_cursors`, keyed by source: `seq` (`non_decreasing`), the last
    event applied to the whole space.
- **One step.** A background worker reads the space's cursor, takes the
  next events after it (up to 1,000), and writes them in one program:
  - the rows;
  - the cursor, advanced to the batch's last `seq`.

  Its `request_id` is (space, source, last `seq`), so a retried step
  replays. Rows and cursor commit together, so a crash never leaves a gap.
- **Convergence.** Applying a batch twice, or two batches out of order,
  ends in the same state:
  - a suppress event adds its reason, and `add_only` refuses removals;
  - every row write is guarded by `where: {lt: [seq, <event seq>]}` with
    `expect.on_unmet: report`, so an older event than the row has seen is
    a no-op;
  - a lift is the one write with `override_merge: true`. It clears the
    reasons and sets `lifted_at`, under the same `seq` guard, so a later
    suppress event re-adds a reason.
- **A new space.** When Cayce creates a workflow space, it loads a
  snapshot of the account's current list in steps (1,000 rows per insert),
  then sets the cursor to the snapshot's `seq`, and propagation continues
  from there. Cayce doesn't activate the workflow, so nothing sends, until
  the cursor is set.
- **Lag.** Between a suppression reaching the authoritative list and its
  copy reaching a space, a send isn't blocked. That lag is the residual
  window D54 accepts for send-time performance. It is bounded by the
  worker: Cayce sets its target, for example a few seconds at p99, and
  alerts on cursors that fall behind the source. If a space's cursor falls
  too far behind, Cayce can `pause` its send queue until the cursor
  catches up, failing closed.
- **Cost.** Each event is written once per active workflow space of the
  account. A bulk import of suppressions is that many rows times the
  number of active workflows, in bounded steps.

## Alternatives

| Option | Evaluation |
|--------|------------|
| A queue-only interface, with Snorri keeping its own tables | Rejected (D8). |
| One method per operation | Rejected (D12): every bulk change would need a new method. |
| Let consumers send SQL | Rejected (D12): unbounded work, and every backend is tied to one dialect. |
| Run requests in Rust over rows loaded from storage | Rejected (D41): it loads whole objects, cannot use indexes or `SKIP LOCKED`, and serializes each space behind one lock. |
| A logical plan, plan cache, reference interpreter and differential test | Rejected (D41): fixed statement templates make them unnecessary. |
| weft's backend pipeline (manifest, assess, lower, emit) under Fireweed's IR | Not used in v1: each statement has one SQL shape per dialect, built directly. weft's shared crates stay available if UMF loading (question 39) or shared emission needs them. |
| A separate in-memory backend | Rejected: Turso in a temporary directory runs the same SQL. |
| SQLite as a second local backend | Dropped (D68): Turso covers consumers' tests, and the comparison it gave is recorded in the local engine's build plan. |
| **A DSL of schema and program documents, checked against the schema and run as plain SQL over generated tables, PostgreSQL first** | **Accepted (D64).** |

## Consequences

| Type | Impact |
|------|--------|
| Positive | Work per request scales with the rows it touches, through indexes, not with the size of a queue. |
| Positive | Many processes can claim from one PostgreSQL queue at once, with `SKIP LOCKED`. |
| Positive | Bulk changes, claims and live queries need no new methods, only DSL statements over declared fields. |
| Positive | One SQL path per dialect. Nothing in memory has to agree with the database. |
| Negative | Behaviour follows each database's SQL semantics. API-008 pins where Turso differs from PostgreSQL. |
| Negative | Request time isn't ordered across conflicting programs. Tokens keep leases safe. |
| Negative | Large payloads need a store outside Fireweed. |
| Negative | Records scoped to an account can't be checked in the same transaction as a campaign's effects (question 25). |
| Negative | Every selection needs an index-backed condition, which limits ad-hoc queries. |
| Negative | v1 leaves out cohorts, group ordering, gates and recurrence (API-008 §Not in v1). |

### Migration order

1. `fireweed-dsl` and the PostgreSQL executor `fireweed-postgres`, with
   tests against PostgreSQL 18. Done.
2. Snorri and Cayce adopt the DSL on PostgreSQL.
3. The Turso executor, running the same test documents, and gates B1 to
   B4 (D9).

## Open questions for the owner

Questions 1 to 4, 6 to 24 and 26 to 36 are resolved (D13 to D40).
Question 5 (counters) is closed: tenant-wide counters are not
Fireweed's: configuration in the control plane, counters in Dragonfly
(D45, D49, D56). Question 25 (suppression) is resolved by D54, and
question 44 (policies across workflows) by D58. Question 45 (routing
contact-keyed inbound events) is resolved by D59: they go to Niflheim.

31. **PostgreSQL layout.** Each space gets its own tables, or spaces share
    tables with the space id leading every key and index. Both are being
    measured (D36):
    - claim and commit latency;
    - index size and bloat;
    - vacuum load;
    - the cost of creating and deleting a space;
    - catalog cost.

    With one space per workflow (D50), there are fewer, larger spaces. So
    the main cost moves to retiring a finished run inside a workflow's
    queue: a mass delete, with its bloat and vacuum. The measurement
    compares that delete with PostgreSQL 18 partitioning of queue and
    table by `run`, where a run is retired by detaching and dropping its
    partition. Results and a recommendation, for the owner's ruling:
    SPIKE-002 (`docs/helix/02-design/spikes/SPIKE-002-postgres-space-layout.md`).
37. **Cohorts.** Cohorts (claim a group whole, fail it at a
    deadline) are in no Snorri or Cayce inventory item, and no
    implementation supports them. Draft: leave them out of v1.
38. **Time ordering.** Request time isn't ordered across conflicting
    programs (§7). Draft: accept, since tokens
    fence leases.
39. **UMF schema documents.** Accepted in API-009 (and extended with UMF
    `umf.actions.tx/2` qualification in API-010). A space schema can be a
    UMF core 0.10 document: core Records and Fields, `umf.tables` for the
    physical tables, and Fireweed's `fireweed.space` extension, registered
    through `umf-codegen`'s registry (D34, D43, D44). `fireweed-umf` exports
    a schema to its canonical document and loads a document back. A loaded
    document must be canonical, so its `umf.tables` declaration always
    describes the executor's tables. A PostgreSQL 18 test shows UMF's DDL
    and the executor's create the same catalog. The executor still installs
    its own DDL, and Fireweed's own document stays accepted.
    - **Where index choices live.** UMF keeps them out of the logical field,
      in the `umf.tables` declaration, and the loader takes them from there
      into `index: true`. Fireweed's own document keeps `index` on the
      field.
    - **weft.** Its shared crates have no `json` or set types, and no `not`,
      `in` or `contains`, so v1 doesn't use them. Its PostgreSQL identifier
      and parameter helpers (`weft-postgresql-emit`) fit. weft#71 set up
      their crates.io release, which waits on the registry token. Until
      they're published, names are validated `[a-z0-9_]` and quoted.
40. **A narrow lease table.** Every claim, settle and renew changes
    indexed columns (`state`, `due_at`), so it writes every index on the
    item, including the field indexes and the GIN index. Splitting the
    lease columns into a narrow table beside the item would keep lease
    churn off those indexes, at the cost of a join on reads. Draft: measure
    it in question 31's run before deciding. Measured in SPIKE-002
    (Finding 11).

42. **Garbage collection of runs.** With one space per workflow (D50), a
    long-lived workflow accumulates runs. Today two mechanisms clear it:
    - finished queue items are deleted once past their queue's
      `retention`;
    - table rows with `expire_after_write` expire.

    Two gaps remain. Rows in tables without expiry, such as admission
    chunks, stay forever. And a run is retired only row by row, as its
    items age out. Draft:
    - **Declare the run key.** The schema names the field that identifies
      a run, for example `runs: {field: run}`. Every queue and table that
      holds run data carries it.
    - **One retire operation.** A `retire(tenant, space, run, batch)`
      executor function, beside `sweep`, removes a finished run's items and
      rows across every object in bounded steps. If question 31
      recommends partitioning by run, it detaches and drops the run's
      partitions instead. It refuses while the run still has pending or
      leased items, unless forced.
    - **Who calls it.** The embedder (Snorri or Cayce) calls retire when it
      closes a run. The sweep then only handles retention and expiry.

    The run layout measurement (question 31) decides between bounded
    deletes and partitions. SPIKE-002 compares them (Findings 9, 10, 12
    and 13).

## Risks

| Risk | Prob | Impact | Mitigation |
|------|------|--------|------------|
| PostgreSQL and Turso disagree on an expression result | M | H | API-008 pins each difference and the SQL that removes it; the suite runs on both. |
| Every transition in a space waits on its sequenced table's counter row | M | M | Sequenced inserts come last in a program, so the row is held only for the final round trips. Question 31 measures it. |
| An absence `assert` misses a concurrent insert of the same key | L | M | The two order as if the guard ran first. Copying suppression into each campaign space (question 25) keeps checks keyed. |
| The interface grows into a general database | M | H | No joins, capped statements, index-backed selections, live data only. |
| A suppression checked outside the send's transaction lets a send through | M | H | Question 25. |
| A single writer stalls claims behind a bulk change on the local engine | H | M | Statement caps, stepped bulk changes, gate B4. |
| Thousands of per-space tables strain PostgreSQL's catalog | M | M | Question 31's measurement. The review measured 119 ms to plan a first query on a new table and 0.4 ms warm: a cost per connection and per space. |

## Validation

| Success metric | Review trigger |
|----------------|----------------|
| No backend loads an object whole or holds request state in memory | A request's work grows with queue size, or a cache appears. |
| Statements read about as many index entries as they return; the suite checks a claim on a mostly sleeping queue and selects over thousands of items | A sequential scan or a whole-index walk. |
| `fireweed-dsl` depends on no storage crate | A storage crate enters its tree. |
| Every backend passes the suite for what it declares | A backend released without it. |
| Snorri runs with no tables of its own and no unbounded in-memory state | Snorri adds a table or cache to work around a gap. |
| Cayce's UI uses declared reads only | Cayce reads an engine table. |
| The local engine meets B1 to B4 | A gate misses its floor. |

## References

- `docs/helix/02-design/spikes/SPIKE-002-postgres-space-layout.md`
  (question 31's measurement, with questions 40 and 42)
- `docs/helix/02-design/contracts/API-008-data-plane-dsl.md`
- `docs/helix/04-build/turso-queue-implementation-plan.md` (branch
  `claude/fireweed-sqlite-s3-logs-37f26c`)
- Snorri `CONTRACT-005-workflow-state-store-port.md`; Snorri TD-012 §3.7
- DocumentDrivenDX/umf#172; DocumentDrivenDX/weft#70
