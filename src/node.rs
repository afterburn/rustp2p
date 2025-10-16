use crate::connection::Connection;
use crate::error::{P2PError, Result};
use crate::hole_punch::connect_with_strategies;
use crate::nat::NATDetector;
use crate::peer_manager::{PeerEvent, PeerManager};
use crate::protocol::Message;
use crate::rendezvous::RendezvousClient;
use crate::types::{NATType, PeerAddr, PeerId};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, RwLock};
use tracing::{debug, error, info};

const DEFAULT_BIND_ADDR: SocketAddr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0));

#[derive(Debug, Clone)]
pub struct P2PConfig {
    pub bind_addr: SocketAddr,
    pub rendezvous_addr: Option<SocketAddr>,
    pub enable_hole_punching: bool,
    pub stun_servers: Vec<SocketAddr>,
}

impl Default for P2PConfig {
    fn default() -> Self {
        Self {
            bind_addr: DEFAULT_BIND_ADDR,
            rendezvous_addr: None,
            enable_hole_punching: true,
            stun_servers: Vec::new(),
        }
    }
}

pub struct P2PNodeBuilder {
    config: P2PConfig,
}

impl P2PNodeBuilder {
    pub fn new() -> Self {
        Self {
            config: P2PConfig::default(),
        }
    }

    pub fn bind_addr(mut self, addr: SocketAddr) -> Self {
        self.config.bind_addr = addr;
        self
    }

    pub fn rendezvous_server(mut self, addr: SocketAddr) -> Self {
        self.config.rendezvous_addr = Some(addr);
        self
    }

    pub fn enable_hole_punching(mut self, enabled: bool) -> Self {
        self.config.enable_hole_punching = enabled;
        self
    }

    pub fn add_stun_server(mut self, addr: SocketAddr) -> Self {
        self.config.stun_servers.push(addr);
        self
    }

    pub async fn build(self) -> Result<P2PNode> {
        P2PNode::new(self.config).await
    }
}

impl Default for P2PNodeBuilder {
    fn default() -> Self {
        Self::new()
    }
}

pub struct P2PNode {
    peer_id: PeerId,
    config: P2PConfig,
    local_addr: SocketAddr,
    nat_type: NATType,
    peer_manager: Arc<PeerManager>,
    rendezvous_client: Arc<RwLock<Option<RendezvousClient>>>,
    shutdown_tx: mpsc::Sender<()>,
}

impl P2PNode {
    async fn new(config: P2PConfig) -> Result<Self> {
        info!("Creating P2P node with config: {:?}", config);

        let peer_id = PeerId::new();
        info!("Generated peer ID: {}", peer_id);

        // Start listening for incoming connections
        let listener = TcpListener::bind(config.bind_addr).await?;
        let local_addr = listener.local_addr()?;
        info!("Listening on {}", local_addr);

        // Detect NAT type
        let nat_type = if !config.stun_servers.is_empty() {
            let mut detector = NATDetector::new();
            for server in &config.stun_servers {
                detector.add_server(*server);
            }
            detector.detect_nat_type().await.unwrap_or(NATType::Unknown)
        } else {
            NATType::Unknown
        };

        info!("Detected NAT type: {:?}", nat_type);

        let peer_manager = Arc::new(PeerManager::new());
        let (shutdown_tx, shutdown_rx) = mpsc::channel(1);

        let mut node = Self {
            peer_id,
            config: config.clone(),
            local_addr,
            nat_type,
            peer_manager: Arc::clone(&peer_manager),
            rendezvous_client: Arc::new(RwLock::new(None)),
            shutdown_tx,
        };

        // Connect to rendezvous server if configured
        if let Some(rendezvous_addr) = config.rendezvous_addr {
            node.connect_to_rendezvous(rendezvous_addr).await?;
        }

        // Start accepting incoming connections
        tokio::spawn(Self::accept_connections(
            listener,
            Arc::clone(&peer_manager),
            peer_id,
            shutdown_rx,
        ));

        Ok(node)
    }

    pub fn builder() -> P2PNodeBuilder {
        P2PNodeBuilder::new()
    }

    pub fn peer_id(&self) -> PeerId {
        self.peer_id
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub fn nat_type(&self) -> NATType {
        self.nat_type
    }

    async fn connect_to_rendezvous(&mut self, server_addr: SocketAddr) -> Result<()> {
        info!("Connecting to rendezvous server at {}", server_addr);

        let mut client = RendezvousClient::new(server_addr);
        client.connect().await?;

        let peer_addr = PeerAddr::new(self.local_addr);
        client
            .register(self.peer_id, peer_addr, self.nat_type)
            .await?;

        *self.rendezvous_client.write().await = Some(client);
        info!("Successfully registered with rendezvous server");

        Ok(())
    }

    async fn accept_connections(
        listener: TcpListener,
        peer_manager: Arc<PeerManager>,
        local_peer_id: PeerId,
        mut shutdown_rx: mpsc::Receiver<()>,
    ) {
        loop {
            tokio::select! {
                result = listener.accept() => {
                    match result {
                        Ok((stream, addr)) => {
                            debug!("Accepted connection from {}", addr);

                            let peer_manager_clone = Arc::clone(&peer_manager);
                            tokio::spawn(async move {
                                let mut connection = Connection::new(stream);
                                match connection.perform_handshake_responder(local_peer_id).await {
                                    Ok(remote_peer_id) => {
                                        if let Err(e) = peer_manager_clone.add_peer(remote_peer_id, connection).await {
                                            error!("Failed to add peer {}: {}", remote_peer_id, e);
                                        }
                                    }
                                    Err(e) => {
                                        error!("Handshake failed with {}: {}", addr, e);
                                    }
                                }
                            });
                        }
                        Err(e) => {
                            error!("Error accepting connection: {}", e);
                        }
                    }
                }
                _ = shutdown_rx.recv() => {
                    info!("Accept loop shutting down");
                    break;
                }
            }
        }
    }

    pub async fn connect(&self, peer_id: PeerId) -> Result<()> {
        info!("Connecting to peer {}", peer_id);

        // Query rendezvous server for peer information
        let mut rendezvous = self.rendezvous_client.write().await;
        let client = rendezvous
            .as_mut()
            .ok_or(P2PError::Configuration(
                "Rendezvous server not configured".to_string(),
            ))?;

        let (remote_addr, remote_nat_type) = client
            .query_peer(peer_id)
            .await?
            .ok_or_else(|| P2PError::PeerNotFound(peer_id.to_string()))?;

        drop(rendezvous);

        // Determine connection strategy
        let sync_time = if self.config.enable_hole_punching
            && crate::nat::can_traverse_nat(self.nat_type, remote_nat_type)
        {
            // Request hole punch coordination
            let mut rendezvous = self.rendezvous_client.write().await;
            let client = rendezvous
                .as_mut()
                .ok_or(P2PError::Configuration(
                    "Rendezvous server not configured".to_string(),
                ))?;

            match client.request_hole_punch(self.peer_id, peer_id).await? {
                Message::HolePunchReady { sync_time, .. } => Some(sync_time),
                _ => None,
            }
        } else {
            None
        };

        // Attempt connection with various strategies
        let connection = connect_with_strategies(
            self.local_addr,
            self.peer_id,
            peer_id,
            remote_addr,
            sync_time,
        )
        .await?;

        // Add to peer manager
        self.peer_manager.add_peer(peer_id, connection).await?;

        info!("Successfully connected to peer {}", peer_id);
        Ok(())
    }

    pub async fn connect_addr(&self, expected_peer_id: PeerId, addr: SocketAddr) -> Result<()> {
        info!("Connecting to peer {} at {}", expected_peer_id, addr);

        let mut connection = Connection::connect(addr).await?;
        let remote_peer_id = connection.perform_handshake_initiator(self.peer_id).await?;

        if remote_peer_id != expected_peer_id {
            return Err(P2PError::Protocol(format!(
                "Peer ID mismatch: expected {}, got {}",
                expected_peer_id, remote_peer_id
            )));
        }

        self.peer_manager.add_peer(remote_peer_id, connection).await?;

        info!("Successfully connected to peer {}", remote_peer_id);
        Ok(())
    }

    pub async fn send(&self, peer_id: PeerId, data: Vec<u8>) -> Result<()> {
        self.peer_manager.send_to_peer(peer_id, data).await
    }

    pub async fn next_event(&self) -> Option<PeerEvent> {
        self.peer_manager.next_event().await
    }

    pub async fn disconnect(&self, peer_id: PeerId) -> Result<()> {
        info!("Disconnecting from peer {}", peer_id);
        self.peer_manager.disconnect_peer(peer_id).await
    }

    pub async fn list_peers(&self) -> Vec<PeerId> {
        self.peer_manager.list_peers().await
    }

    pub async fn is_connected(&self, peer_id: PeerId) -> bool {
        self.peer_manager.is_connected(peer_id).await
    }

    pub async fn peer_count(&self) -> usize {
        self.peer_manager.peer_count().await
    }

    pub async fn shutdown(self) -> Result<()> {
        info!("Shutting down P2P node");

        // Send shutdown signal
        let _ = self.shutdown_tx.send(()).await;

        // Disconnect all peers
        self.peer_manager.shutdown().await;

        // Disconnect from rendezvous server
        let rendezvous = self.rendezvous_client.write().await.take();
        if let Some(client) = rendezvous {
            let _ = client.disconnect().await;
        }

        info!("P2P node shutdown complete");
        Ok(())
    }
}
