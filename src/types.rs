use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use std::str::FromStr;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PeerId(Uuid);

impl PeerId {
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }

    pub fn from_uuid(uuid: Uuid) -> Self {
        Self(uuid)
    }

    pub fn as_uuid(&self) -> &Uuid {
        &self.0
    }
}

impl Default for PeerId {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Display for PeerId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for PeerId {
    type Err = uuid::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(Self(Uuid::parse_str(s)?))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PeerAddr {
    pub public_addr: SocketAddr,
    pub local_addr: Option<SocketAddr>,
}

impl PeerAddr {
    pub fn new(public_addr: SocketAddr) -> Self {
        Self {
            public_addr,
            local_addr: None,
        }
    }

    pub fn with_local(public_addr: SocketAddr, local_addr: SocketAddr) -> Self {
        Self {
            public_addr,
            local_addr: Some(local_addr),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NATType {
    None,
    FullCone,
    RestrictedCone,
    PortRestrictedCone,
    Symmetric,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionState {
    Connecting,
    Connected,
    Disconnected,
    Failed,
}

#[derive(Debug, Clone)]
pub struct PeerInfo {
    pub peer_id: PeerId,
    pub addr: PeerAddr,
    pub state: ConnectionState,
    pub nat_type: NATType,
}

impl PeerInfo {
    pub fn new(peer_id: PeerId, addr: PeerAddr) -> Self {
        Self {
            peer_id,
            addr,
            state: ConnectionState::Connecting,
            nat_type: NATType::Unknown,
        }
    }
}
