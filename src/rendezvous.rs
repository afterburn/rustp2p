use crate::connection::Connection;
use crate::error::{P2PError, Result};
use crate::hole_punch::HolePunchCoordinator;
use crate::protocol::Message;
use crate::types::{NATType, PeerAddr, PeerId};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::RwLock;
use tokio::time::interval;
use tracing::{debug, error, info, warn};

const PEER_TIMEOUT: Duration = Duration::from_secs(300);
const CLEANUP_INTERVAL: Duration = Duration::from_secs(60);
const MAX_PEERS: usize = 10_000;
const MAX_PENDING_REQUESTS_PER_PEER: usize = 100;

#[derive(Debug, Clone)]
struct PeerEntry {
    peer_id: PeerId,
    addr: PeerAddr,
    nat_type: NATType,
    last_heartbeat: SystemTime,
}

impl PeerEntry {
    fn new(peer_id: PeerId, addr: PeerAddr, nat_type: NATType) -> Self {
        Self {
            peer_id,
            addr,
            nat_type,
            last_heartbeat: SystemTime::now(),
        }
    }

    fn is_expired(&self) -> bool {
        self.last_heartbeat.elapsed().unwrap_or(Duration::MAX) > PEER_TIMEOUT
    }

    fn update_heartbeat(&mut self) {
        self.last_heartbeat = SystemTime::now();
    }
}

pub struct RendezvousServer {
    peers: Arc<RwLock<HashMap<PeerId, PeerEntry>>>,
    pending_requests: Arc<RwLock<HashMap<PeerId, Vec<Message>>>>,
    coordinator: HolePunchCoordinator,
}

impl RendezvousServer {
    pub fn new() -> Self {
        Self {
            peers: Arc::new(RwLock::new(HashMap::new())),
            pending_requests: Arc::new(RwLock::new(HashMap::new())),
            coordinator: HolePunchCoordinator::new(),
        }
    }

    pub async fn start(self: Arc<Self>, bind_addr: SocketAddr) -> Result<()> {
        let listener = TcpListener::bind(bind_addr).await?;
        info!("Rendezvous server listening on {}", bind_addr);

        // Start cleanup task
        let cleanup_peers = Arc::clone(&self.peers);
        tokio::spawn(async move {
            Self::cleanup_task(cleanup_peers).await;
        });

        // Accept connections
        loop {
            match listener.accept().await {
                Ok((stream, addr)) => {
                    debug!("Accepted connection from {}", addr);
                    let server = Arc::clone(&self);
                    tokio::spawn(async move {
                        if let Err(e) = server.handle_client(stream, addr).await {
                            error!("Error handling client {}: {}", addr, e);
                        }
                    });
                }
                Err(e) => {
                    error!("Error accepting connection: {}", e);
                }
            }
        }
    }

    async fn handle_client(&self, stream: TcpStream, addr: SocketAddr) -> Result<()> {
        let mut conn = Connection::new(stream);

        loop {
            match conn.receive_message().await {
                Ok(message) => {
                    if let Err(e) = self.process_message(message, &mut conn, addr).await {
                        error!("Error processing message from {}: {}", addr, e);
                        break;
                    }
                }
                Err(_) => {
                    break;
                }
            }
        }

        Ok(())
    }

    async fn process_message(
        &self,
        message: Message,
        conn: &mut Connection,
        addr: SocketAddr,
    ) -> Result<()> {
        match message {
            Message::RegisterPeer {
                peer_id,
                mut addr,
                nat_type,
            } => {
                // Update public address with the actual connection address
                addr.public_addr = conn.peer_addr()?;

                info!("Registering peer {} at {:?}", peer_id, addr.public_addr);

                let mut peers = self.peers.write().await;

                if !peers.contains_key(&peer_id) && peers.len() >= MAX_PEERS {
                    conn.send_message(Message::RegisterResponse {
                        success: false,
                        message: "Server at capacity".to_string(),
                    })
                    .await?;
                    return Ok(());
                }

                peers.insert(peer_id, PeerEntry::new(peer_id, addr, nat_type));

                conn.send_message(Message::RegisterResponse {
                    success: true,
                    message: "Peer registered successfully".to_string(),
                })
                .await?;
            }

            Message::QueryPeer { peer_id } => {
                let peers = self.peers.read().await;
                if let Some(entry) = peers.get(&peer_id) {
                    conn.send_message(Message::QueryResponse {
                        peer_id: Some(entry.peer_id),
                        addr: Some(entry.addr.clone()),
                        nat_type: Some(entry.nat_type),
                    })
                    .await?;
                } else {
                    conn.send_message(Message::QueryResponse {
                        peer_id: None,
                        addr: None,
                        nat_type: None,
                    })
                    .await?;
                }
            }

            Message::InitiateHolePunch { requester, target } => {
                info!("Initiating hole punch between {} and {}", requester, target);

                let peers = self.peers.read().await;
                let requester_entry = peers.get(&requester);
                let target_entry = peers.get(&target);

                match (requester_entry, target_entry) {
                    (Some(req), Some(tgt)) => {
                        let (msg_to_requester, msg_to_target) = self
                            .coordinator
                            .create_hole_punch_messages(
                                requester,
                                req.addr.clone(),
                                target,
                                tgt.addr.clone(),
                            );

                        drop(peers);

                        let mut pending = self.pending_requests.write().await;
                        let target_pending = pending.entry(target).or_insert_with(Vec::new);

                        if target_pending.len() >= MAX_PENDING_REQUESTS_PER_PEER {
                            warn!("Too many pending requests for peer {}", target);
                            conn.send_message(Message::Error {
                                code: 4,
                                message: "Target peer has too many pending requests".to_string(),
                            })
                            .await?;
                            return Ok(());
                        }

                        target_pending.push(msg_to_target);

                        conn.send_message(msg_to_requester).await?;
                    }
                    _ => {
                        conn.send_message(Message::Error {
                            code: 3,
                            message: "One or both peers not found".to_string(),
                        })
                        .await?;
                    }
                }
            }

            Message::Heartbeat { peer_id } => {
                let mut peers = self.peers.write().await;
                if let Some(entry) = peers.get_mut(&peer_id) {
                    entry.update_heartbeat();
                }
                drop(peers);

                let mut pending = self.pending_requests.write().await;
                if let Some(mut messages) = pending.remove(&peer_id) {
                    for msg in messages.drain(..) {
                        if let Err(e) = conn.send_message(msg).await {
                            error!("Failed to send pending message to {}: {}", peer_id, e);
                        }
                    }
                }
            }

            _ => {
                warn!("Unexpected message from {}: {:?}", addr, message);
            }
        }

        Ok(())
    }

    async fn cleanup_task(peers: Arc<RwLock<HashMap<PeerId, PeerEntry>>>) {
        let mut cleanup_interval = interval(CLEANUP_INTERVAL);

        loop {
            cleanup_interval.tick().await;

            let mut peers_map = peers.write().await;
            let before_count = peers_map.len();

            peers_map.retain(|peer_id, entry| {
                if entry.is_expired() {
                    debug!("Removing expired peer {}", peer_id);
                    false
                } else {
                    true
                }
            });

            let after_count = peers_map.len();
            if before_count != after_count {
                info!(
                    "Cleaned up {} stale peers ({} remaining)",
                    before_count - after_count,
                    after_count
                );
            }
        }
    }

    pub async fn peer_count(&self) -> usize {
        let peers = self.peers.read().await;
        peers.len()
    }

    pub async fn list_peers(&self) -> Vec<PeerId> {
        let peers = self.peers.read().await;
        peers.keys().copied().collect()
    }
}

impl Default for RendezvousServer {
    fn default() -> Self {
        Self::new()
    }
}

pub struct RendezvousClient {
    server_addr: SocketAddr,
    connection: Option<Connection>,
}

impl RendezvousClient {
    pub fn new(server_addr: SocketAddr) -> Self {
        Self {
            server_addr,
            connection: None,
        }
    }

    pub async fn connect(&mut self) -> Result<()> {
        let conn = Connection::connect(self.server_addr).await?;
        self.connection = Some(conn);
        info!("Connected to rendezvous server at {}", self.server_addr);
        Ok(())
    }

    pub async fn register(
        &mut self,
        peer_id: PeerId,
        addr: PeerAddr,
        nat_type: NATType,
    ) -> Result<()> {
        let conn = self
            .connection
            .as_mut()
            .ok_or(P2PError::Connection("Not connected".to_string()))?;

        conn.send_message(Message::RegisterPeer {
            peer_id,
            addr,
            nat_type,
        })
        .await?;

        // Wait for response
        match conn.receive_message().await? {
            Message::RegisterResponse { success, message } => {
                if success {
                    info!("Successfully registered with rendezvous server");
                    Ok(())
                } else {
                    Err(P2PError::Protocol(format!("Registration failed: {}", message)))
                }
            }
            _ => Err(P2PError::Protocol("Unexpected response".to_string())),
        }
    }

    pub async fn query_peer(&mut self, peer_id: PeerId) -> Result<Option<(PeerAddr, NATType)>> {
        let conn = self
            .connection
            .as_mut()
            .ok_or(P2PError::Connection("Not connected".to_string()))?;

        conn.send_message(Message::QueryPeer { peer_id }).await?;

        match conn.receive_message().await? {
            Message::QueryResponse {
                peer_id: Some(_),
                addr: Some(addr),
                nat_type: Some(nat_type),
            } => Ok(Some((addr, nat_type))),
            Message::QueryResponse { .. } => Ok(None),
            _ => Err(P2PError::Protocol("Unexpected response".to_string())),
        }
    }

    pub async fn request_hole_punch(
        &mut self,
        requester: PeerId,
        target: PeerId,
    ) -> Result<Message> {
        let conn = self
            .connection
            .as_mut()
            .ok_or(P2PError::Connection("Not connected".to_string()))?;

        conn.send_message(Message::InitiateHolePunch { requester, target })
            .await?;

        let response = conn.receive_message().await?;
        Ok(response)
    }

    pub async fn send_heartbeat(&mut self, peer_id: PeerId) -> Result<()> {
        let conn = self
            .connection
            .as_mut()
            .ok_or(P2PError::Connection("Not connected".to_string()))?;

        conn.send_message(Message::Heartbeat { peer_id }).await?;
        Ok(())
    }

    pub async fn disconnect(self) -> Result<()> {
        if let Some(conn) = self.connection {
            conn.close("Client closing".to_string()).await?;
        }
        Ok(())
    }
}
