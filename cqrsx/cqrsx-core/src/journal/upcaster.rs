use crate::{domain::event::EventFormat, journal::serialized_event::SerializedEvent};

/// Brings a stored event of an older version to its current form while the journal is read: the journal keeps every
/// event as it was written, and the upcasters let the present code decode the old ones.
pub trait EventUpcaster: Send + Sync {
    /// Whether this upcaster applies to an event of `format`, judged from its type and version alone.
    fn can_upcast(&self, format: EventFormat<'_>) -> bool;

    /// The event in the form this upcaster produces; called only for an event whose format
    /// [`can_upcast`](Self::can_upcast) accepted. The payload is JSON text: an upcaster that changes it parses it
    /// (`serde_json::from_str`) and writes it back; an event whose payload it cannot read it returns unchanged, and
    /// the decoding of that payload then fails.
    fn upcast(&self, event: SerializedEvent) -> SerializedEvent;
}
