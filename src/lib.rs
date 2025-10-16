//! # P2P Networking Library
//!
//! A peer-to-peer networking library that supports TCP connections and NAT traversal
//! through TCP hole punching.
//!
//! ## Features
//!
//! - Direct TCP connections between peers
//! - NAT type detection
//! - TCP hole punching for NAT traversal
//! - Rendezvous server for peer discovery
//! - Async/await support with Tokio
//! - Easy-to-use builder pattern API
//!
//! ## Example
//!
//! ```no_run
//! use rustp2p::{P2PNode, PeerId};
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     // Create a P2P node
//!     let node = P2PNode::builder()
//!         .bind_addr("0.0.0.0:8080".parse()?)
//!         .enable_hole_punching(true)
//!         .build()
//!         .await?;
//!
//!     println!("Node started with ID: {}", node.peer_id());
//!
//!     // Connect to a peer
//!     let peer_id = PeerId::new();
//!     node.connect_addr(peer_id, "127.0.0.1:8081".parse()?).await?;
//!
//!     // Send data
//!     node.send(peer_id, b"Hello, peer!".to_vec()).await?;
//!
//!     // Receive events
//!     while let Some(event) = node.next_event().await {
//!         println!("Event: {:?}", event);
//!     }
//!
//!     Ok(())
//! }
//! ```

pub mod connection;
pub mod error;
pub mod hole_punch;
pub mod nat;
pub mod node;
pub mod peer_manager;
pub mod protocol;
pub mod rendezvous;
pub mod types;

// Re-export main types
pub use error::{P2PError, Result};
pub use node::{P2PConfig, P2PNode, P2PNodeBuilder};
pub use peer_manager::PeerEvent;
pub use rendezvous::{RendezvousClient, RendezvousServer};
pub use types::{ConnectionState, NATType, PeerAddr, PeerId, PeerInfo};

// Re-export protocol for advanced users
pub use protocol::Message;
