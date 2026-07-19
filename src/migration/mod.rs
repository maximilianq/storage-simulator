use std::{
    collections::HashMap,
    time::{Duration, SystemTime},
};

use crate::{
    result::ResMsg,
    storage::{DeviceState, DiskId},
    Block, Event,
};

mod frequency;
mod noop;
mod trace;

use crossbeam::channel::Sender;
use duration_str::deserialize_duration;
pub use frequency::FrequencyPolicy;
pub use noop::Noop;
pub use trace::TracePolicy;
use serde::Deserialize;

// 3. Define the Trace Migration schema mappings
#[derive(Deserialize, Debug, Clone)]
pub struct TraceOperation {
    pub step: usize,
    pub block: usize,
    pub target: String,
}


#[derive(Deserialize)]
pub enum MigrationConfig {
    Frequency {
        #[serde(deserialize_with = "deserialize_duration")]
        interval: Duration,
        reactiveness: usize,
        decay: f32,
    },
    Trace {
        operations: Vec<TraceOperation>,
    },
    Noop,
}

impl MigrationConfig {
    pub fn build(&self) -> Box<dyn MigrationPolicy> {
        match self {
            MigrationConfig::Frequency {
                interval,
                reactiveness,
                decay,
            } => Box::new(FrequencyPolicy::new(*interval, *reactiveness, *decay)),
            MigrationConfig::Trace { operations } => {
                Box::new(TracePolicy::new(operations.clone()))
            }
            MigrationConfig::Noop => Box::new(Noop {}),
        }
    }
}

#[derive(Debug, PartialEq)]
pub enum MigrationMsg {
    Fetched(Block),
    Written(Block),
    Migrate,
}

impl MigrationMsg {
    pub fn block(&self) -> &Block {
        match self {
            MigrationMsg::Fetched(block) | MigrationMsg::Written(block) => block,
            _ => unimplemented!(),
        }
    }
}

/// A policy adjusting data migration live.
pub trait MigrationPolicy {
    fn init(
        &mut self,
        devices: &HashMap<DiskId, DeviceState>,
        blocks: &HashMap<Block, DiskId>,
        now: SystemTime,
    ) -> Box<dyn Iterator<Item = (SystemTime, Event)>>;
    fn update(
        &mut self,
        msg: MigrationMsg,
        devices: &mut HashMap<DiskId, DeviceState>,
        blocks: &HashMap<Block, DiskId>,
        now: SystemTime,
        tx: &mut Sender<ResMsg>,
    ) -> Box<dyn Iterator<Item = (SystemTime, Event)>>;
    fn migrate(
        &mut self,
        devices: &mut HashMap<DiskId, DeviceState>,
        blocks: &HashMap<Block, DiskId>,
        now: SystemTime,
        tx: &mut Sender<ResMsg>,
    ) -> Box<dyn Iterator<Item = (SystemTime, Event)>>;
}
