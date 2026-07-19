use crate::{result::ResMsg, Operation, Block, Event};
use std::time::SystemTime;

mod batch;
mod trace;

pub use batch::{BatchWorkload, BatchConfig};
pub use trace::{TraceWorkload, TraceConfig};
use crossbeam::channel::Sender;

/// An actor which issues and waits for accesses.
pub trait Workload {
    /// An iterator over blocks which should be initially available.
    fn init(&self) -> Box<dyn Iterator<Item = (Block, Option<String>)>>;    fn start(&mut self, now: SystemTime) -> Box<dyn Iterator<Item = (SystemTime, Event)> + '_>;
    /// Notify that the given access has finished. Returns the time when the
    /// next operations should start getting issued and future requests ready to be made then.
    fn done(
        &mut self,
        access: Operation,
        now: SystemTime,
        tx: &mut Sender<ResMsg>,
    ) -> Box<dyn Iterator<Item = (SystemTime, Event)> + '_>;
}
