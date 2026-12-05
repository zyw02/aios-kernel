use std::any::{Any, TypeId};
use std::collections::{BTreeMap, VecDeque};
use std::error::Error;
use std::fmt;
use std::marker::PhantomData;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use crate::runtime::{State, run_component};
use crate::task::TaskOwner;
use crate::{EventBatch, Manifest};

/// The stable name and major version of a notification topic.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct TopicId {
    pub name: &'static str,
    pub major: u16,
}

impl fmt::Display for TopicId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}@{}", self.name, self.major)
    }
}

pub trait Topic: 'static {
    const ID: TopicId;
    type Payload: Send + Sync + 'static;
}

/// The native contract a component uses to publish or subscribe.
#[derive(Clone, Copy, Debug)]
pub struct TopicContract {
    id: TopicId,
    pub(crate) marker: TypeId,
}

impl TopicContract {
    pub fn of<T: Topic>() -> Self {
        Self {
            id: T::ID,
            marker: TypeId::of::<T>(),
        }
    }

    pub fn id(self) -> TopicId {
        self.id
    }

    fn matches<T: Topic>(self) -> bool {
        self.id == T::ID && self.marker == TypeId::of::<T>()
    }
}

/// A component instance's declared access to its scope's events.
#[derive(Clone)]
pub struct ComponentEvents {
    pub(crate) state: Weak<Mutex<State>>,
    pub(crate) scope: Arc<str>,
    pub(crate) owner: Arc<TaskOwner>,
    pub(crate) manifest: Arc<Manifest>,
}

impl ComponentEvents {
    /// Publish after the component has committed and while it remains available.
    pub fn publish<T: Topic>(&self, payload: T::Payload) -> Result<u64, MessageError> {
        self.allow::<T>(&self.manifest.emits)?;
        let state = self.state()?;
        let payload: Payload = Arc::new(payload);
        let (sequence, displaced) = {
            let mut state = state.lock().expect("kernel state");
            let scope = state.event_scope_mut(self)?;
            let revision = scope.revision();
            let recorded = scope
                .messages
                .append(T::ID, revision, self.manifest.id, &payload)?;
            state.events_changed.notify_all();
            recorded
        };
        // Last references may run a component's destructor.
        drop(displaced);
        Ok(sequence)
    }

    /// Read notifications published since this instance became active.
    pub fn subscribe<T: Topic>(&self) -> Result<MessageSubscription<T>, MessageError> {
        self.allow::<T>(&self.manifest.observes)?;
        Ok(MessageSubscription {
            events: self.clone(),
            sequence: None,
            topic: PhantomData,
        })
    }

    /// Observe this scope's committed changes, beginning with this instance's activation.
    pub fn subscribe_lifecycle(&self) -> Result<LifecycleSubscription, MessageError> {
        if !self.manifest.observes_lifecycle {
            return Err(MessageError::LifecycleForbidden(self.manifest.id));
        }
        Ok(LifecycleSubscription {
            events: self.clone(),
            revision: self.owner.id.revision - 1,
        })
    }

    fn allow<T: Topic>(&self, contracts: &[TopicContract]) -> Result<(), MessageError> {
        if contracts.iter().any(|contract| contract.matches::<T>()) {
            return Ok(());
        }
        Err(MessageError::Forbidden {
            component: self.manifest.id,
            topic: T::ID,
        })
    }

    fn state(&self) -> Result<Arc<Mutex<State>>, MessageError> {
        self.state
            .upgrade()
            .ok_or(MessageError::Inactive(self.manifest.id))
    }
}

pub struct MessageSubscription<T: Topic> {
    events: ComponentEvents,
    sequence: Option<u64>,
    topic: PhantomData<fn() -> T>,
}

impl<T: Topic> MessageSubscription<T> {
    /// Read available messages without waiting. A gap and the remaining
    /// messages are returned together when bounded history has expired.
    pub fn poll(&mut self) -> Result<MessageBatch<T>, MessageError> {
        self.wait(Duration::ZERO)
    }

    /// Wait up to the budget for new messages. Loss of the owning instance
    /// wakes the reader. An empty batch marks a timeout.
    pub fn wait(&mut self, budget: Duration) -> Result<MessageBatch<T>, MessageError> {
        let state = self.events.state()?;
        let activation = self.events.owner.id.revision;
        let (records, lagged) = {
            let state = state.lock().expect("kernel state");
            let signal = state.events_changed.clone();
            let (state, _) = signal
                .wait_timeout_while(state, budget, |state| {
                    state
                        .event_scope(&self.events)
                        .is_ok_and(|scope| !scope.messages.ready(T::ID, activation, self.sequence))
                })
                .expect("kernel state");
            state
                .event_scope(&self.events)?
                .messages
                .read(T::ID, activation, self.sequence)
        };
        let messages = records
            .into_iter()
            .map(Message::from_record)
            .collect::<Result<Vec<_>, _>>()?;
        if let Some(last) = messages.last() {
            self.sequence = Some(last.sequence);
        }
        Ok(MessageBatch { lagged, messages })
    }
}

pub struct LifecycleSubscription {
    events: ComponentEvents,
    revision: u64,
}

impl LifecycleSubscription {
    pub fn poll(&mut self) -> Result<EventBatch, MessageError> {
        self.wait(Duration::ZERO)
    }

    /// Wait up to the budget for an assembly change or withdrawal.
    pub fn wait(&mut self, budget: Duration) -> Result<EventBatch, MessageError> {
        let state = self.events.state()?;
        let state = state.lock().expect("kernel state");
        let signal = state.events_changed.clone();
        let (state, _) = signal
            .wait_timeout_while(state, budget, |state| {
                state
                    .event_scope(&self.events)
                    .is_ok_and(|scope| scope.revision() <= self.revision)
            })
            .expect("kernel state");
        Ok(state
            .event_scope(&self.events)?
            .poll_events(&mut self.revision))
    }
}

pub struct MessageBatch<T: Topic> {
    pub lagged: bool,
    pub messages: Vec<Message<T>>,
}

pub struct Message<T: Topic> {
    pub sequence: u64,
    pub revision: u64,
    pub publisher: &'static str,
    pub payload: Arc<T::Payload>,
}

impl<T: Topic> Message<T> {
    fn from_record(record: Record) -> Result<Self, MessageError> {
        Ok(Self {
            sequence: record.sequence,
            revision: record.revision,
            publisher: record.publisher,
            payload: record
                .payload
                .downcast()
                .map_err(|_| MessageError::TypeMismatch(T::ID))?,
        })
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum MessageError {
    Forbidden {
        component: &'static str,
        topic: TopicId,
    },
    LifecycleForbidden(&'static str),
    Inactive(&'static str),
    Withdrawn(&'static str),
    SequenceExhausted(TopicId),
    TypeMismatch(TopicId),
}

impl fmt::Display for MessageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Forbidden { component, topic } => {
                write!(f, "{component} did not declare this operation on {topic}")
            }
            Self::LifecycleForbidden(component) => {
                write!(f, "{component} did not declare a lifecycle subscription")
            }
            Self::Inactive(component) => write!(f, "{component} is not the active instance"),
            Self::Withdrawn(component) => write!(f, "{component} was withdrawn"),
            Self::SequenceExhausted(topic) => write!(f, "sequence exhausted for {topic}"),
            Self::TypeMismatch(topic) => write!(f, "different Rust contract for {topic}"),
        }
    }
}

impl Error for MessageError {}

type Payload = Arc<dyn Any + Send + Sync>;

#[derive(Clone)]
struct Record {
    sequence: u64,
    revision: u64,
    publisher: &'static str,
    payload: Payload,
}

#[derive(Default)]
struct TopicJournal {
    records: VecDeque<Record>,
    // The last discarded event suffices because revisions and sequences
    // both increase within the topic.
    discarded: Option<(u64, u64)>,
}

pub(crate) struct Messages {
    topics: BTreeMap<TopicId, TopicJournal>,
    capacity: usize,
}

impl Messages {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            topics: BTreeMap::new(),
            capacity,
        }
    }

    fn append(
        &mut self,
        topic: TopicId,
        revision: u64,
        publisher: &'static str,
        payload: &Payload,
    ) -> Result<(u64, Option<Record>), MessageError> {
        let journal = self.topics.entry(topic).or_default();
        let sequence = journal
            .records
            .back()
            .map_or(0, |record| record.sequence)
            .checked_add(1)
            .ok_or(MessageError::SequenceExhausted(topic))?;
        let displaced = (journal.records.len() == self.capacity).then(|| {
            journal
                .records
                .pop_front()
                .expect("nonempty bounded journal")
        });
        if let Some(record) = &displaced {
            journal.discarded = Some((record.sequence, record.revision));
        }
        journal.records.push_back(Record {
            sequence,
            revision,
            publisher,
            payload: payload.clone(),
        });
        Ok((sequence, displaced))
    }

    fn read(&self, topic: TopicId, activation: u64, sequence: Option<u64>) -> (Vec<Record>, bool) {
        let Some(journal) = self.topics.get(&topic) else {
            return (Vec::new(), false);
        };
        let records = journal
            .records
            .iter()
            .filter(|record| {
                record.revision >= activation && sequence.is_none_or(|seen| record.sequence > seen)
            })
            .cloned()
            .collect();
        let lagged = journal.discarded.is_some_and(|(discarded, revision)| {
            revision >= activation && sequence.is_none_or(|seen| discarded > seen)
        });
        (records, lagged)
    }

    fn ready(&self, topic: TopicId, activation: u64, sequence: Option<u64>) -> bool {
        self.topics
            .get(&topic)
            .and_then(|journal| journal.records.back())
            .is_some_and(|record| {
                record.revision >= activation && sequence.is_none_or(|seen| record.sequence > seen)
            })
    }

    pub(crate) fn detach(&mut self) -> Self {
        let topics = std::mem::take(&mut self.topics);
        Self {
            topics,
            capacity: self.capacity,
        }
    }

    pub(crate) fn purge(self) -> usize {
        let mut failures = 0;
        for record in self
            .topics
            .into_values()
            .flat_map(|journal| journal.records)
        {
            if run_component(|| {
                drop(record);
                Ok(())
            })
            .is_err()
            {
                failures += 1;
            }
        }
        failures
    }
}
