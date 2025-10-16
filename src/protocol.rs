use crate::types::{PeerId, PeerAddr, NATType};
use serde::{Deserialize, Serialize};

pub const PROTOCOL_VERSION: u32 = 1;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Message {
    Hello {
        peer_id: PeerId,
    },
    HelloResponse {
        peer_id: PeerId,
    },
    RegisterPeer {
        peer_id: PeerId,
        addr: PeerAddr,
        nat_type: NATType,
    },
    RegisterResponse {
        success: bool,
        message: String,
    },
    QueryPeer {
        peer_id: PeerId,
    },
    QueryResponse {
        peer_id: Option<PeerId>,
        addr: Option<PeerAddr>,
        nat_type: Option<NATType>,
    },
    InitiateHolePunch {
        requester: PeerId,
        target: PeerId,
    },
    HolePunchReady {
        peer_id: PeerId,
        addr: PeerAddr,
        sync_time: u64,
    },
    HolePunchSync {
        peer_id: PeerId,
        sequence: u32,
    },
    Data {
        payload: Vec<u8>,
    },
    Ping {
        timestamp: u64,
    },
    Pong {
        timestamp: u64,
    },
    Disconnect {
        reason: String,
    },
    Heartbeat {
        peer_id: PeerId,
    },
    Error {
        code: u32,
        message: String,
    },
}

impl Message {
    pub fn to_bytes(&self) -> Result<Vec<u8>, bincode::Error> {
        bincode::serialize(self)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, bincode::Error> {
        bincode::deserialize(bytes)
    }
}

#[derive(Debug)]
pub struct Frame {
    pub version: u32,
    pub message: Message,
}

impl Frame {
    pub fn new(message: Message) -> Self {
        Self {
            version: PROTOCOL_VERSION,
            message,
        }
    }

    pub fn encode(&self) -> Result<Vec<u8>, bincode::Error> {
        let payload = bincode::serialize(&(self.version, &self.message))?;
        let len = payload.len() as u32;

        let mut result = Vec::with_capacity(4 + payload.len());
        result.extend_from_slice(&len.to_be_bytes());
        result.extend_from_slice(&payload);

        Ok(result)
    }
}

#[repr(u32)]
pub enum ErrorCode {
    UnknownError = 0,
    ProtocolVersionMismatch = 1,
    InvalidMessage = 2,
    PeerNotFound = 3,
    ConnectionFailed = 4,
    Timeout = 5,
}
