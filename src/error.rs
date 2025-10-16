use thiserror::Error;
use std::io;

#[derive(Error, Debug)]
pub enum P2PError {
    #[error("IO error: {0}")]
    Io(#[from] io::Error),

    #[error("Connection error: {0}")]
    Connection(String),

    #[error("Connection timeout")]
    Timeout,

    #[error("Connection refused")]
    ConnectionRefused,

    #[error("Connection failed: {0}")]
    ConnectionFailed(String),

    #[error("Protocol error: {0}")]
    Protocol(String),

    #[error("Serialization error: {0}")]
    Serialization(String),

    #[error("Peer not found: {0}")]
    PeerNotFound(String),

    #[error("NAT traversal failed: {0}")]
    NatTraversal(String),

    #[error("Hole punching failed")]
    HolePunchingFailed,

    #[error("Invalid address: {0}")]
    InvalidAddress(String),

    #[error("Channel send error")]
    ChannelSend,

    #[error("Channel receive error")]
    ChannelReceive,

    #[error("Node not started")]
    NodeNotStarted,

    #[error("Already connected to peer")]
    AlreadyConnected,

    #[error("Configuration error: {0}")]
    Configuration(String),
}

impl From<bincode::Error> for P2PError {
    fn from(e: bincode::Error) -> Self {
        P2PError::Serialization(e.to_string())
    }
}

pub type Result<T> = std::result::Result<T, P2PError>;
