//! Log shipping and the ownership fence (API-006 §Local engine rules 2–4).
//! Placeholder; implemented in the next step.

use std::path::Path;
use std::sync::Arc;

use fireweed_interface::{DpResult, SpaceKey};

#[derive(Clone)]
pub struct Shipping {
    pub epoch: u64,
}

pub struct SpaceShipper;

impl SpaceShipper {
    pub fn start(
        _cfg: &Shipping,
        _key: &SpaceKey,
        _db: &Path,
        _fence: Arc<dyn Fn() + Send + Sync>,
    ) -> DpResult<Arc<Self>> {
        unimplemented!()
    }
    pub fn durable_storage(
        self: &Arc<Self>,
    ) -> Arc<dyn turso_core::mvcc::persistent_storage::DurableStorage> {
        unimplemented!()
    }
    pub fn committed(&self) -> u64 {
        0
    }
    pub fn await_durable(&self, _n: u64) -> DpResult<()> {
        Ok(())
    }
    pub fn check(&self) -> DpResult<()> {
        Ok(())
    }
    pub fn flush(&self) -> DpResult<()> {
        Ok(())
    }
}
