//! Causation: the id of a command, the id of its chain and its direct cause.
//!
//! The events of a command carry the first two as fields (`command_id`, `correlation_id`). Every task the command's
//! planner plans carries all three as metadata keys: the core stamps them ([`stamp_task`](Causation::stamp_task)) and
//! derives the task's id from the command's ([`task_id`](Causation::task_id)). A command issued while handling such a
//! task continues the chain ([`CommandMetadata::from_task`](crate::command::metadata::CommandMetadata::from_task)):
//! same correlation id, caused by the task. Filtering events and tasks by the correlation id shows the whole chain,
//! across aggregates and services.
use crate::{
    domain::command::CommandId,
    task::{NewTask, format::TaskFormat},
};
use serde_json::{Map, Value};
use sha1::{Digest, Sha1};
use uuid::Uuid;

/// Task metadata key of the id of the command that planned the task.
pub const COMMAND_ID: &str = "command_id";
/// Task metadata key of the id shared by every command, event and task of one chain.
pub const CORRELATION_ID: &str = "correlation_id";
/// Task metadata key of the direct cause: the command itself, or the task whose handler issued the command.
pub const CAUSATION_ID: &str = "causation_id";

/// The namespace of the task ids the core derives ([`Causation::task_id`]): part of the id contract, never
/// changed.
pub const TASK_ID_NAMESPACE: Uuid = Uuid::from_u128(0x54d8_4115_fda8_4ff1_bc65_dd24_f9a6_a084);

/// Who caused a command: its own id, the id of its chain and its direct cause.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Causation {
    pub command_id: CommandId,
    pub correlation_id: CommandId,
    /// The direct cause: the command itself, or the task whose handler issued it.
    pub causation_id: Uuid,
}

impl Causation {
    /// `task` with the three ids in its metadata, replacing only those keys. The core calls it on
    /// every planned task, after the planner's [`NewTask::with_metadata`], which replaces the whole
    /// object.
    #[must_use = "the stamped task is the one returned"]
    pub fn stamp_task(&self, mut task: NewTask) -> NewTask {
        task.merge_metadata(Map::from_iter([
            (COMMAND_ID.to_owned(), Value::String(self.command_id.to_string())),
            (CORRELATION_ID.to_owned(), Value::String(self.correlation_id.to_string())),
            (CAUSATION_ID.to_owned(), Value::String(self.causation_id.to_string())),
        ]));
        task
    }

    /// The id of the `ordinal`-th task of `format` (counted from 0) this command plans on one aggregate:
    /// a UUID v5 over [`TASK_ID_NAMESPACE`], the aggregate type and id, the command id, the format and
    /// the ordinal. Every attempt of the command plans the same ids; the same command id on the same aggregate
    /// a second time writes nothing, because the journal holds one event of an aggregate per command, so its tasks
    /// never reach the outbox.
    #[must_use]
    pub fn task_id(&self, aggregate_type: &str, aggregate_id: &str, format: &TaskFormat, ordinal: usize) -> Uuid {
        // Every variable-length field is length-prefixed, so no two inputs share a name.
        let mut name = Vec::with_capacity(64 + aggregate_type.len() + aggregate_id.len() + format.task_type().len());
        for field in [aggregate_type, aggregate_id] {
            name.extend_from_slice(&(field.len() as u64).to_be_bytes());
            name.extend_from_slice(field.as_bytes());
        }
        name.extend_from_slice(Uuid::from(self.command_id).as_bytes());
        name.extend_from_slice(&(format.task_type().len() as u64).to_be_bytes());
        name.extend_from_slice(format.task_type().as_bytes());
        name.extend_from_slice(&format.task_version().to_be_bytes());
        name.extend_from_slice(&(ordinal as u64).to_be_bytes());
        uuid_v5(&TASK_ID_NAMESPACE, &name)
    }
}

/// RFC 9562 version 5, as `Uuid::new_v5` computes it: the first 16 bytes of SHA-1 over the namespace and
/// the name, with the version and variant bits set.
fn uuid_v5(namespace: &Uuid, name: &[u8]) -> Uuid {
    let mut hash = Sha1::new();
    hash.update(namespace.as_bytes());
    hash.update(name);
    let digest: [u8; 20] = hash.finalize().into();
    let [bytes @ .., _, _, _, _] = digest;
    uuid::Builder::from_sha1_bytes(bytes).into_uuid()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::task::{Task, format::TaskFormat};
    use proptest::prelude::*;
    use serde_json::json;

    #[derive(serde::Serialize)]
    struct Ship {}

    impl Task for Ship {
        const TYPE: &'static str = "ship_order";
        const VERSION: i32 = 1;
    }

    #[test]
    fn stamping_a_task_replaces_only_the_three_ids_and_keeps_application_keys() {
        let causation = Causation {
            command_id: CommandId::generate(),
            correlation_id: CommandId::generate(),
            causation_id: Uuid::now_v7(),
        };
        let task = NewTask::try_new(Ship {})
            .unwrap()
            .with_metadata(serde_json::from_value(json!({ "order_id": "o-7", "command_id": "stale", "source": "app" })).unwrap());
        let id = task.id();
        let stamped = causation.stamp_task(task);
        assert_eq!(stamped.id(), id);
        assert_eq!(
            stamped.metadata(),
            &json!({
                "order_id": "o-7",
                "source": "app",
                "command_id": causation.command_id.to_string(),
                "correlation_id": causation.correlation_id.to_string(),
                "causation_id": causation.causation_id.to_string(),
            })
        );
    }

    #[test]
    fn uuid_v5_matches_the_fixtures_of_the_uuid_crate() {
        assert_eq!(
            uuid_v5(&Uuid::NAMESPACE_DNS, b"example.org").to_string(),
            "aad03681-8b63-5304-89e0-8ca8f49461b5"
        );
        assert_eq!(
            uuid_v5(&Uuid::NAMESPACE_DNS, b"rust-lang.org").to_string(),
            "c66bbb60-d62e-5f17-a399-3a0bd237c503"
        );
    }

    fn causation(command_id: u128) -> Causation {
        Causation {
            command_id: CommandId::from(Uuid::from_u128(command_id)),
            correlation_id: CommandId::from(Uuid::nil()),
            causation_id: Uuid::nil(),
        }
    }

    #[test]
    fn task_ids_are_stable_v5_and_change_with_every_input() {
        let format = TaskFormat::try_new("ship_order", 1).unwrap();
        let id = causation(7).task_id("order", "o-1", &format, 0);
        assert_eq!(
            id,
            causation(7).task_id("order", "o-1", &format, 0),
            "the same inputs, the same id"
        );
        assert_eq!(id.get_version_num(), 5);
        assert_eq!(id.get_variant(), uuid::Variant::RFC4122);
        assert_eq!(
            id.to_string(),
            "869d67a2-dc88-5dcc-a3a3-37962d8ab1a1",
            "the derivation is a contract: ids of queued tasks must not change"
        );
        let others = [
            causation(7).task_id("invoice", "o-1", &format, 0),
            causation(7).task_id("order", "o-2", &format, 0),
            causation(8).task_id("order", "o-1", &format, 0),
            causation(7).task_id("order", "o-1", &TaskFormat::try_new("ship_parcel", 1).unwrap(), 0),
            causation(7).task_id("order", "o-1", &TaskFormat::try_new("ship_order", 2).unwrap(), 0),
            causation(7).task_id("order", "o-1", &format, 1),
        ];
        for other in others {
            assert_ne!(other, id);
        }
        // The correlation and the cause are not part of the id.
        let mut relabelled = causation(7);
        (relabelled.correlation_id, relabelled.causation_id) = (CommandId::generate(), Uuid::now_v7());
        assert_eq!(relabelled.task_id("order", "o-1", &format, 0), id);
    }

    #[test]
    fn the_task_id_name_cannot_shift_between_fields() {
        let format = TaskFormat::try_new("ship_order", 1).unwrap();
        assert_ne!(
            causation(7).task_id("ab", "c", &format, 0),
            causation(7).task_id("a", "bc", &format, 0)
        );
        assert_ne!(
            causation(7).task_id("", "abc", &format, 0),
            causation(7).task_id("abc", "", &format, 0)
        );
    }

    proptest! {
        #[test]
        fn distinct_task_inputs_give_distinct_ids(
            left in ("[a-z]{0,6}", "[a-z0-9:-]{0,12}", any::<u128>(), "[a-z_]{1,8}", 1..4_i32, 0..4_usize),
            right in ("[a-z]{0,6}", "[a-z0-9:-]{0,12}", any::<u128>(), "[a-z_]{1,8}", 1..4_i32, 0..4_usize),
        ) {
            let id = |(aggregate_type, aggregate_id, command_id, task_type, version, ordinal): &(String, String, u128, String, i32, usize)| {
                causation(*command_id).task_id(aggregate_type, aggregate_id, &TaskFormat::try_new(task_type.clone(), *version).unwrap(), *ordinal)
            };
            prop_assert_eq!(id(&left) == id(&right), left == right);
        }
    }
}
