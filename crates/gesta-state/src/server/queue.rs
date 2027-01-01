use super::{Request, Response, Server};
use crate::v2;
use std::collections::{BTreeMap, btree_map::Entry};

/// A delivery is paused before a transaction, after it commits or rolls back,
/// or before the final HTTP response reaches the client.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Barrier {
    Before,
    After,
    Reply,
}

#[derive(Clone)]
enum Message {
    Public(Request),
    Private(Response),
    Committed(Response),
    Reply(Response),
}

/// Volatile protocol 2 coordinator. Caller-chosen delivery ids are independent
/// of request ids. A held message does not hold a connection or transaction.
pub struct Queue<'a> {
    server: &'a Server,
    messages: BTreeMap<u64, Message>,
}

impl Server {
    pub fn queue(&self) -> Option<Queue<'_>> {
        self.registered.then(|| Queue { server: self, messages: BTreeMap::new() })
    }
}

impl Queue<'_> {
    fn insert(&mut self, id: u64, message: Message) -> bool {
        if let Entry::Vacant(slot) = self.messages.entry(id) {
            slot.insert(message);
            true
        } else {
            false
        }
    }

    /// Queue a public request. Never overwrite an in-flight delivery.
    pub fn send(&mut self, id: u64, request: Request) -> bool {
        self.insert(id, Message::Public(request))
    }

    pub fn duplicate(&mut self, id: u64, copy: u64) -> bool {
        let Some(message) = self.messages.get(&id).cloned() else { return false };
        self.insert(copy, message)
    }

    pub fn discard(&mut self, id: u64) -> bool {
        self.messages.remove(&id).is_some()
    }

    /// Execute one transaction or enqueue its result. Stop at a final reply.
    pub fn step(&mut self, id: u64) -> Option<Barrier> {
        let slot = self.messages.get_mut(&id)?;
        let response = match slot {
            Message::Public(request) => self.server.begin(request),
            Message::Private(reply) => match v2::continuation(reply) {
                Ok(rpc) => self.server.participate(&rpc),
                Err(_) => v2::unavailable(),
            },
            Message::Committed(_) => {
                let Message::Committed(reply) = self.messages.remove(&id)? else { return None };
                return Some(if reply.status == 202 {
                    self.messages.insert(id, Message::Private(reply));
                    Barrier::Before
                } else {
                    self.messages.insert(id, Message::Reply(reply));
                    Barrier::Reply
                });
            }
            Message::Reply(_) => return Some(Barrier::Reply),
        };
        *slot = Message::Committed(response);
        Some(Barrier::After)
    }

    pub fn receive(&mut self, id: u64) -> Option<Response> {
        if !matches!(self.messages.get(&id), Some(Message::Reply(_))) {
            return None;
        }
        match self.messages.remove(&id)? {
            Message::Reply(response) => Some(response),
            _ => None,
        }
    }
}
