//! The microsite's example documents (docs/site/examples/src), included
//! unchanged. Every one is listed in docs/site/_meta/example-manifest.yaml.

macro_rules! docs {
    ($($name:ident = $path:literal;)*) => {
        $(pub const $name: &str = include_str!(concat!("../../../docs/site/examples/src/", $path));)*
    };
}

docs! {
    SCHEMA = "schema.yaml";

    FIRST_SEND = "create-queue/1-first-send.yaml";

    ENQUEUE = "queue-lifecycle/1-enqueue.yaml";
    CLAIM = "queue-lifecycle/2-claim.yaml";
    SETTLE = "queue-lifecycle/3-settle.yaml";

    ONCE_ENQUEUE = "enqueue-once/1-enqueue.yaml";
    ONCE_OVERLAP = "enqueue-once/2-overlap.yaml";
    ONCE_STRICT = "enqueue-once/3-strict.yaml";

    SCHEDULE = "scheduling/1-schedule.yaml";
    CLAIM_NOW = "scheduling/2-claim-now.yaml";
    CLAIM_LATER = "scheduling/3-claim-later.yaml";

    LONG_ENQUEUE = "long-work/1-enqueue.yaml";
    LONG_CLAIM = "long-work/2-claim.yaml";
    LONG_RENEW = "long-work/3-renew.yaml";
    LONG_CHECKPOINT = "long-work/4-checkpoint.yaml";
    LONG_COMPLETE = "long-work/5-complete.yaml";

    RETRY_ENQUEUE = "retries/1-enqueue.yaml";
    RETRY_CLAIM = "retries/2-claim.yaml";
    RETRY_SETTLE = "retries/3-settle.yaml";
    RETRY_INSPECT = "retries/4-inspect.yaml";

    FILTER_ENQUEUE = "filtered-claim/1-enqueue.yaml";
    FILTER_SUPPRESS = "filtered-claim/2-suppress.yaml";
    FILTER_CLAIM = "filtered-claim/3-claim.yaml";

    OPS_ENQUEUE = "operate/1-enqueue.yaml";
    OPS_PAUSE = "operate/2-pause.yaml";
    OPS_RESCHEDULE = "operate/3-reschedule.yaml";
    OPS_CANCEL = "operate/4-cancel.yaml";
    OPS_CANCEL_REST = "operate/5-cancel-rest.yaml";

    CREATE_CHUNK = "guarded-update/1-create-chunk.yaml";
    ADVANCE_CURSOR = "guarded-update/2-advance-cursor.yaml";
    GUARDED_SEND = "guarded-update/3-guarded-send.yaml";

    COUNTS = "indexed-count/1-counts.yaml";

    SCHEMA_V2 = "schema-change/1-schema-v2.yaml";
    SCHEMA_V2_USE = "schema-change/2-use.yaml";

    BATCH_ENQUEUE = "batch-dispatch/1-enqueue.yaml";
    BATCH_CLAIM = "batch-dispatch/2-claim.yaml";
    BATCH_INTENT = "batch-dispatch/3-intent.yaml";
    BATCH_SETTLE = "batch-dispatch/4-settle.yaml";
    BATCH_RETIRE = "batch-dispatch/5-retire.yaml";
}
