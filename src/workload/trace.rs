use std::{
    collections::HashMap,
    time::{Duration, SystemTime},
};
use crossbeam::channel::Sender;
use duration_str::deserialize_duration;
use serde::Deserialize;

use crate::{
    result::{OpsInfo, ResMsg},
    Operation, Block, Event,
};
use super::Workload;

#[derive(Deserialize, Debug, Clone)]
pub enum TraceOperation {
    Read { block: usize },
    Write { block: usize },
}

#[derive(Deserialize, Debug, Clone)]
pub struct TracePlacement {
    pub block: usize,
    pub device: String,
}

#[derive(Deserialize, Debug, Default)]
pub struct TraceConfig {
    #[serde(deserialize_with = "deserialize_duration")]
    pub interval: Duration,
    pub initial: Vec<TracePlacement>,
    pub operations: Vec<TraceOperation>,
}

pub struct TraceWorkload {
    interval: Duration,
    initial: Vec<TracePlacement>,
    operations: Vec<Operation>,
    index: usize,
    active_reqs: HashMap<Operation, (SystemTime, usize)>,
    write_latency: Vec<Duration>,
    read_latency: Vec<Duration>,
}

impl TraceWorkload {
    pub fn new(config: &TraceConfig) -> Self {

        let operations = config
            .operations
            .iter()
            .map(|op| match op {
                TraceOperation::Read { block } => Operation::Read(Block(*block)),
                TraceOperation::Write { block } => Operation::Write(Block(*block)),
            })
            .collect();

        Self {
            interval: config.interval,
            initial: config.initial.clone(),
            operations,
            index: 0,
            active_reqs: HashMap::new(),
            write_latency: vec![],
            read_latency: vec![],
        }
    }
}

impl Workload for TraceWorkload {

    fn init(&self) -> Box<dyn Iterator<Item = (Block, Option<String>)>> {

        let mut blocks: Vec<Block> = self.operations.iter().map(|operation| *operation.block()).collect();

        for placement in &self.initial {
            blocks.push(Block(placement.block));
        }

        blocks.sort_unstable_by_key(|b| b.0);
        blocks.dedup();

        let initial_map: HashMap<usize, String> = self
            .initial
            .iter()
            .map(|p| (p.block, p.device.clone()))
            .collect();

        Box::new(blocks.into_iter().map(move |b| {
            let dev = initial_map.get(&b.0).cloned();
            (b, dev)
        }))
    }

    fn start(&mut self, now: SystemTime) -> Box<dyn Iterator<Item = (SystemTime, Event)> + '_> {

        if self.index >= self.operations.len() {
            return Box::new([].into_iter());
        }

        let access = self.operations[self.index].clone();
        self.index += 1;

        let entry = self.active_reqs.entry(access.clone()).or_insert((now, 0));
        entry.1 += 1;

        let event = match access {
            Operation::Read(b) => Event::Cache(crate::cache::CacheMsg::Get(b)),
            Operation::Write(b) => Event::Cache(crate::cache::CacheMsg::Put(b)),
        };

        return Box::new([(now, event)].into_iter())
    }

    fn done(
        &mut self,
        access: Operation,
        now: SystemTime,
        tx: &mut Sender<ResMsg>,
    ) -> Box<dyn Iterator<Item = (SystemTime, Event)> + '_> {

        let entry = self.active_reqs.get_mut(&access).unwrap();

        let issued = entry.0;

        entry.1 -= 1;
        if entry.1 == 0 {
            self.active_reqs.remove(&access);
        }

        let latency = match access {
            Operation::Read(_) => &mut self.read_latency,
            Operation::Write(_) => &mut self.write_latency,
        };

        latency.push(now.duration_since(issued).expect("Negative Time"));

        if self.index >= self.operations.len() && self.active_reqs.is_empty() {

            let mut writes = Vec::new();
            std::mem::swap(&mut self.write_latency, &mut writes);

            let mut reads = Vec::new();
            std::mem::swap(&mut self.read_latency, &mut reads);

            tx.send(ResMsg::Workload {now, interval: self.interval, writes: OpsInfo { all: writes }, reads: OpsInfo { all: reads }, }).unwrap();

            return Box::new([(now, Event::Terminate)].into_iter());
        }

        self.start(now + self.interval)
    }
}