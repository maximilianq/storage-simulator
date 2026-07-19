use std::{collections::HashMap, time::SystemTime};

use crossbeam::channel::Sender;

use crate::{
    result::{MovementInfo, ResMsg},
    storage::{DeviceState, DiskId, Step, StorageMsg},
    Block, Event,
};

use super::{MigrationMsg, MigrationPolicy, TraceOperation};

pub struct TracePolicy {
    operations: Vec<TraceOperation>,
    current: usize,
}

impl TracePolicy {
    pub fn new(operations: Vec<TraceOperation>) -> Self {
        Self {
            operations,
            current: 0,
        }
    }
}

impl MigrationPolicy for TracePolicy {

    fn init(
        &mut self,
        _devices: &HashMap<DiskId, DeviceState>,
        _blocks: &HashMap<Block, DiskId>,
        _now: SystemTime,
    ) -> Box<dyn Iterator<Item = (SystemTime, Event)>> {
        Box::new([].into_iter())
    }

    fn update(
        &mut self,
        msg: MigrationMsg,
        devices: &mut HashMap<DiskId, DeviceState>,
        blocks: &HashMap<Block, DiskId>,
        now: SystemTime,
        tx: &mut Sender<ResMsg>,
    ) -> Box<dyn Iterator<Item = (SystemTime, Event)>> {

        match msg {
            MigrationMsg::Migrate => return Box::new([].into_iter()),
            MigrationMsg::Fetched(block) | MigrationMsg::Written(block) => {}
        }

        self.current += 1;
        self.migrate(devices, blocks, now, tx)
    }

    fn migrate(
        &mut self,
        devices: &mut HashMap<DiskId, DeviceState>,
        blocks: &HashMap<Block, DiskId>,
        now: SystemTime,
        tx: &mut Sender<ResMsg>,
    ) -> Box<dyn Iterator<Item = (SystemTime, Event)>> {

        let mut events = Vec::new();
        let mut movements = Vec::new();

        for operation in self.operations.iter().filter(|operation| operation.step == self.current) {

            let block = Block(operation.block);

            if let Some(target_disk) = devices.iter().find(|(_, state)| state.name == operation.target).map(|(id, _)| *id) {
                if let Some(source_disk) = blocks.get(&block) {

                    if *source_disk != target_disk {

                        if devices.get(&target_disk).map_or(false, |state| state.free > 0) {

                            let target_state = devices.get_mut(&target_disk).unwrap();
                            target_state.free -= 1;
                            let target_name = target_state.name.clone();

                            let source_state = devices.get_mut(source_disk).unwrap();
                            source_state.free += 1;
                            let source_name = source_state.name.clone();

                            movements.push(MovementInfo { from: source_name, to: target_name, size: 1, });
                            events.push((now, Event::Storage(StorageMsg::Process(Step::MoveInit(block, target_disk))),));
                        }
                    }
                }
            }
        }

        if !movements.is_empty() {
            tx.send(ResMsg::Policy { now, moved: movements }).unwrap();
        }

        Box::new(events.into_iter())
    }
}