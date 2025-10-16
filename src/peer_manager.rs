use crate::connection::{Connection, ConnectionReader, ConnectionWriter};
use crate::error::{P2PError, Result};
use crate::protocol::Message;
use crate::types::{ConnectionState, PeerId, PeerInfo};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{mpsc, RwLock};
use tracing::{error, info, warn};

const MAX_PEERS: usize = 1_000;

#[derive(Debug, Clone)]
pub enum PeerEvent {
    Connected(PeerId),
    Disconnected(PeerId),
    Message { from: PeerId, data: Vec<u8> },
    ConnectionFailed(PeerId),
}

struct PeerConnection {
    info: PeerInfo,
    writer: Arc<tokio::sync::Mutex<ConnectionWriter>>,
    disconnect_tx: mpsc::Sender<()>,
}

pub struct PeerManager {
    peers: Arc<RwLock<HashMap<PeerId, PeerConnection>>>,
    event_tx: mpsc::UnboundedSender<PeerEvent>,
    event_rx: Arc<tokio::sync::Mutex<mpsc::UnboundedReceiver<PeerEvent>>>,
}

impl PeerManager {
    pub fn new() -> Self {
        let (event_tx, event_rx) = mpsc::unbounded_channel();

        Self {
            peers: Arc::new(RwLock::new(HashMap::new())),
            event_tx,
            event_rx: Arc::new(tokio::sync::Mutex::new(event_rx)),
        }
    }

    pub async fn add_peer(&self, peer_id: PeerId, connection: Connection) -> Result<()> {
        // Check if peer already exists and enforce max peers limit
        {
            let peers = self.peers.read().await;
            if peers.contains_key(&peer_id) {
                return Err(P2PError::AlreadyConnected);
            }
            if peers.len() >= MAX_PEERS {
                return Err(P2PError::Connection("Maximum peer limit reached".to_string()));
            }
        }

        let peer_addr = connection.peer_addr()?;
        let mut info = PeerInfo::new(
            peer_id,
            crate::types::PeerAddr::new(peer_addr),
        );
        info.state = ConnectionState::Connected;

        // Split connection into reader and writer
        let (reader, writer) = connection.split();
        let writer = Arc::new(tokio::sync::Mutex::new(writer));

        // Create disconnect channel
        let (disconnect_tx, disconnect_rx) = mpsc::channel(1);

        // Store peer connection
        {
            let mut peers = self.peers.write().await;
            peers.insert(
                peer_id,
                PeerConnection {
                    info,
                    writer: Arc::clone(&writer),
                    disconnect_tx,
                },
            );
        }

        // Spawn reader task
        let peers_clone = Arc::clone(&self.peers);
        let event_tx = self.event_tx.clone();
        tokio::spawn(Self::handle_peer_messages(
            peer_id,
            reader,
            peers_clone,
            event_tx,
            disconnect_rx,
        ));

        // Emit connected event
        let _ = self.event_tx.send(PeerEvent::Connected(peer_id));

        info!("Peer {} added successfully", peer_id);
        Ok(())
    }

    async fn handle_peer_messages(
        peer_id: PeerId,
        mut reader: ConnectionReader,
        peers: Arc<RwLock<HashMap<PeerId, PeerConnection>>>,
        event_tx: mpsc::UnboundedSender<PeerEvent>,
        mut disconnect_rx: mpsc::Receiver<()>,
    ) {
        loop {
            tokio::select! {
                // Receive message from peer
                result = reader.receive_message() => {
                    match result {
                        Ok(message) => {
                            if let Err(e) = Self::process_message(peer_id, message, &peers, &event_tx).await {
                                error!("Error processing message from {}: {}", peer_id, e);
                            }
                        }
                        Err(e) => {
                            warn!("Error receiving message from {}: {}", peer_id, e);
                            break;
                        }
                    }
                }
                // Disconnect signal
                _ = disconnect_rx.recv() => {
                    break;
                }
            }
        }

        // Remove peer from manager
        {
            let mut peers_map = peers.write().await;
            peers_map.remove(&peer_id);
        }

        // Emit disconnected event
        let _ = event_tx.send(PeerEvent::Disconnected(peer_id));
        info!("Peer {} disconnected", peer_id);
    }

    async fn process_message(
        peer_id: PeerId,
        message: Message,
        peers: &Arc<RwLock<HashMap<PeerId, PeerConnection>>>,
        event_tx: &mpsc::UnboundedSender<PeerEvent>,
    ) -> Result<()> {
        match message {
            Message::Data { payload } => {
                let _ = event_tx.send(PeerEvent::Message {
                    from: peer_id,
                    data: payload,
                });
            }
            Message::Ping { timestamp } => {
                let peers_read = peers.read().await;
                if let Some(peer) = peers_read.get(&peer_id) {
                    let mut writer = peer.writer.lock().await;
                    writer.send_message(Message::Pong { timestamp }).await?;
                }
            }
            Message::Pong { .. } => {}
            Message::Hello { .. } | Message::HelloResponse { .. } => {
                warn!("Received unexpected handshake message from {}: {:?}", peer_id, message);
            }
            Message::Disconnect { reason } => {
                info!("Peer {} disconnecting: {}", peer_id, reason);
                return Err(P2PError::Connection("Peer disconnected".to_string()));
            }
            _ => {
                warn!("Unexpected message from {}: {:?}", peer_id, message);
            }
        }
        Ok(())
    }

    pub async fn send_to_peer(&self, peer_id: PeerId, data: Vec<u8>) -> Result<()> {
        let peers = self.peers.read().await;

        let peer = peers
            .get(&peer_id)
            .ok_or_else(|| P2PError::PeerNotFound(peer_id.to_string()))?;

        let mut writer = peer.writer.lock().await;
        writer.send_message(Message::Data { payload: data }).await?;

        Ok(())
    }

    pub async fn disconnect_peer(&self, peer_id: PeerId) -> Result<()> {
        let peers = self.peers.read().await;
        let peer = peers
            .get(&peer_id)
            .ok_or_else(|| P2PError::PeerNotFound(peer_id.to_string()))?;

        // Send disconnect signal
        peer.disconnect_tx
            .send(())
            .await
            .map_err(|_| P2PError::ChannelSend)?;

        Ok(())
    }

    pub async fn get_peer_info(&self, peer_id: PeerId) -> Option<PeerInfo> {
        let peers = self.peers.read().await;
        peers.get(&peer_id).map(|p| p.info.clone())
    }

    pub async fn list_peers(&self) -> Vec<PeerId> {
        let peers = self.peers.read().await;
        peers.keys().copied().collect()
    }

    pub async fn is_connected(&self, peer_id: PeerId) -> bool {
        let peers = self.peers.read().await;
        peers.contains_key(&peer_id)
    }

    pub async fn peer_count(&self) -> usize {
        let peers = self.peers.read().await;
        peers.len()
    }

    pub async fn next_event(&self) -> Option<PeerEvent> {
        let mut rx = self.event_rx.lock().await;
        rx.recv().await
    }

    pub fn event_sender(&self) -> mpsc::UnboundedSender<PeerEvent> {
        self.event_tx.clone()
    }

    pub async fn shutdown(&self) {
        info!("Shutting down peer manager");

        let peer_ids: Vec<PeerId> = {
            let peers = self.peers.read().await;
            peers.keys().copied().collect()
        };

        for peer_id in peer_ids {
            let _ = self.disconnect_peer(peer_id).await;
        }
    }
}

impl Default for PeerManager {
    fn default() -> Self {
        Self::new()
    }
}
