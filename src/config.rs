use crate::{
    workload::{Workload, BatchWorkload, BatchConfig, TraceWorkload, TraceConfig},
    cache::{Cache, CacheLogic, Fifo, Lru, Noop},
    migration::MigrationConfig,
    storage::{to_device, DeviceLatencyTable, DeviceState, DiskId},
    Block, SimError,
};

use serde::Deserialize;
use std::collections::{HashMap, VecDeque};
use strum::EnumIter;

#[derive(Deserialize)]
pub struct Config {
    pub results: Results,
    pub workload: WorkloadConfig,
    pub cache: CacheConfig,
    pub migration: MigrationConfig,
    pub devices: HashMap<String, DeviceConfig>,
}

#[derive(Deserialize)]
pub struct Results {
    pub path: Option<std::path::PathBuf>,
}

impl Config {
    pub fn devices(
        &self,
        loaded_devices: &HashMap<String, DeviceLatencyTable>,
    ) -> Result<HashMap<DiskId, DeviceState>, SimError> {
        let mut map = HashMap::new();
        for (id, (name, dev)) in self.devices.iter().enumerate() {
            map.insert(
                DiskId(id),
                DeviceState {
                    name: name.to_string(),
                    kind: to_device(&dev.kind, loaded_devices, dev.capacity)?,
                    free: dev.capacity,
                    total: dev.capacity,
                    reserved_until: std::time::UNIX_EPOCH,
                    can_requeue_at: std::time::UNIX_EPOCH,
                    max_queue_len: 128,
                    total_q: std::time::Duration::ZERO,
                    total_req: 0,
                    max_q: std::time::Duration::ZERO,
                    idle_time: std::time::Duration::ZERO,
                    current_queue_len: 0,
                },
            );
        }
        Ok(map)
    }

    pub fn cache(
        &self,
        loaded_devices: &HashMap<String, DeviceLatencyTable>,
    ) -> Result<CacheLogic, SimError> {
        Ok(CacheLogic::new(self.cache.build(loaded_devices)?))
    }
}

#[derive(Deserialize, EnumIter, Debug)]
pub enum WorkloadConfig {
    Batch(BatchConfig),
    Trace(TraceConfig),
}

impl WorkloadConfig {
    pub fn build(&self) -> Box<dyn Workload> {
        match self {
            WorkloadConfig::Batch(config) => Box::new(BatchWorkload::new(config)),
            WorkloadConfig::Trace(config) => Box::new(TraceWorkload::new(config)),
        }
    }
}

#[derive(Deserialize)]
pub struct DeviceConfig {
    kind: String,
    capacity: usize,
}

#[derive(Deserialize)]
pub enum CacheConfig {
    Lru {
        device: String,
        capacity: usize,
    },
    Fifo {
        device: String,
        capacity: usize,
    },
    Noop,
}

impl CacheConfig {
    pub fn build(
        &self,
        loaded_devices: &HashMap<String, DeviceLatencyTable>,
    ) -> Result<Box<dyn Cache>, SimError> {
        match self {
            CacheConfig::Lru { device, capacity } => Ok(Box::new(Lru::new(
                *capacity,
                to_device(device, loaded_devices, *capacity)?,
            ))),
            CacheConfig::Fifo { device, capacity } => Ok(Box::new(Fifo::new(
                *capacity,
                to_device(device, loaded_devices, *capacity)?,
            ))),
            CacheConfig::Noop => Ok(Box::new(Noop {})),
        }
    }
}