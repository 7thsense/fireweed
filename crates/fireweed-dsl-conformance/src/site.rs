//! The microsite's example documents (docs/site/examples/src), included
//! unchanged.

pub const SCHEMA: &str = include_str!("../../../docs/site/examples/src/schema.yaml");
pub const ENQUEUE: &str =
    include_str!("../../../docs/site/examples/src/queue-lifecycle/1-enqueue.yaml");
pub const CLAIM: &str =
    include_str!("../../../docs/site/examples/src/queue-lifecycle/2-claim.yaml");
pub const SETTLE: &str =
    include_str!("../../../docs/site/examples/src/queue-lifecycle/3-settle.yaml");
pub const CREATE_CHUNK: &str =
    include_str!("../../../docs/site/examples/src/guarded-update/1-create-chunk.yaml");
pub const ADVANCE_CURSOR: &str =
    include_str!("../../../docs/site/examples/src/guarded-update/2-advance-cursor.yaml");
pub const GUARDED_SEND: &str =
    include_str!("../../../docs/site/examples/src/guarded-update/3-guarded-send.yaml");
pub const COUNTS: &str =
    include_str!("../../../docs/site/examples/src/indexed-count/1-counts.yaml");
