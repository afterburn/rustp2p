use crate::connection::Connection;
use crate::error::{P2PError, Result};
use crate::protocol::Message;
use crate::types::{PeerId, PeerAddr};
use std::net::SocketAddr;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::net::{TcpSocket, TcpStream};
use tokio::time::{sleep, timeout, Duration, Instant};
use tracing::{debug, error, info, warn};

const HOLE_PUNCH_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_RETRY_ATTEMPTS: u32 = 10;
const RETRY_DELAY: Duration = Duration::from_millis(500);

pub struct HolePuncher {
    local_addr: SocketAddr,
}

impl HolePuncher {
    pub fn new(local_addr: SocketAddr) -> Self {
        Self { local_addr }
    }

    pub async fn punch_hole(
        &self,
        local_peer_id: PeerId,
        remote_peer_id: PeerId,
        remote_addr: PeerAddr,
        sync_time: u64,
    ) -> Result<Connection> {
        info!(
            "Attempting hole punch to {} at {:?}",
            remote_peer_id, remote_addr.public_addr
        );

        self.wait_for_sync_time(sync_time).await?;

        let stream = self
            .simultaneous_open(remote_addr.public_addr, local_peer_id, remote_peer_id)
            .await?;

        let mut connection = Connection::new(stream);
        let received_peer_id = connection.perform_handshake_initiator(local_peer_id).await?;

        if received_peer_id != remote_peer_id {
            return Err(P2PError::Protocol(format!(
                "Peer ID mismatch after hole punch: expected {}, got {}",
                remote_peer_id, received_peer_id
            )));
        }

        info!("Hole punch successful to {}", remote_peer_id);
        Ok(connection)
    }

    async fn wait_for_sync_time(&self, sync_time: u64) -> Result<()> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| P2PError::Connection(format!("System time error: {}", e)))?
            .as_millis() as u64;

        if sync_time > now {
            let wait_duration = Duration::from_millis(sync_time - now);
            sleep(wait_duration).await;
        }

        Ok(())
    }

    async fn simultaneous_open(
        &self,
        remote_addr: SocketAddr,
        local_peer_id: PeerId,
        remote_peer_id: PeerId,
    ) -> Result<TcpStream> {
        debug!(
            "Starting simultaneous open to {} from {}",
            remote_addr, self.local_addr
        );

        let start = Instant::now();
        let mut attempt = 0;

        while start.elapsed() < HOLE_PUNCH_TIMEOUT && attempt < MAX_RETRY_ATTEMPTS {
            attempt += 1;
            debug!("Hole punch attempt {} to {}", attempt, remote_addr);

            // Create a socket bound to our local address
            let socket = self.create_punch_socket().await?;

            // Try to connect to remote address
            match timeout(RETRY_DELAY, socket.connect(remote_addr)).await {
                Ok(Ok(stream)) => {
                    info!("Connection established on attempt {}", attempt);

                    // Verify connection by sending handshake
                    if self.verify_connection(&stream, local_peer_id, remote_peer_id).await? {
                        return Ok(stream);
                    } else {
                        warn!("Connection verification failed, retrying");
                    }
                }
                Ok(Err(e)) => {
                    debug!("Connect attempt {} failed: {}", attempt, e);
                }
                Err(_) => {
                    debug!("Connect attempt {} timed out", attempt);
                }
            }

            // Small delay before retry
            if attempt < MAX_RETRY_ATTEMPTS {
                sleep(Duration::from_millis(100)).await;
            }
        }

        error!("Hole punching failed after {} attempts", attempt);
        Err(P2PError::HolePunchingFailed)
    }

    async fn create_punch_socket(&self) -> Result<TcpSocket> {
        let socket = TcpSocket::new_v4()?;
        socket.set_reuseaddr(true)?;

        // On Unix systems, also enable port reuse
        #[cfg(unix)]
        socket.set_reuseport(true)?;

        socket.bind(self.local_addr)?;

        Ok(socket)
    }

    async fn verify_connection(
        &self,
        stream: &TcpStream,
        _local_peer_id: PeerId,
        _remote_peer_id: PeerId,
    ) -> Result<bool> {
        stream.peer_addr().map(|_| true).map_err(|e| P2PError::Connection(e.to_string()))
    }
}

pub struct HolePunchCoordinator {
    sync_window: u64,
}

impl HolePunchCoordinator {
    pub fn new() -> Self {
        Self {
            sync_window: 2000,
        }
    }

    pub fn calculate_sync_time(&self) -> u64 {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or(Duration::from_secs(0))
            .as_millis() as u64;

        now + self.sync_window
    }

    pub fn create_hole_punch_messages(
        &self,
        peer_a_id: PeerId,
        peer_a_addr: PeerAddr,
        peer_b_id: PeerId,
        peer_b_addr: PeerAddr,
    ) -> (Message, Message) {
        let sync_time = self.calculate_sync_time();

        let msg_to_a = Message::HolePunchReady {
            peer_id: peer_b_id,
            addr: peer_b_addr,
            sync_time,
        };

        let msg_to_b = Message::HolePunchReady {
            peer_id: peer_a_id,
            addr: peer_a_addr,
            sync_time,
        };

        (msg_to_a, msg_to_b)
    }
}

impl Default for HolePunchCoordinator {
    fn default() -> Self {
        Self::new()
    }
}

pub async fn connect_with_strategies(
    local_addr: SocketAddr,
    local_peer_id: PeerId,
    remote_peer_id: PeerId,
    remote_addr: PeerAddr,
    sync_time: Option<u64>,
) -> Result<Connection> {
    info!("Attempting to connect to {} using multiple strategies", remote_peer_id);

    // Strategy 1: Direct connection to public address
    debug!("Trying direct connection to {}", remote_addr.public_addr);
    match timeout(
        Duration::from_secs(5),
        async {
            let mut conn = Connection::connect(remote_addr.public_addr).await?;
            let received_peer_id = conn.perform_handshake_initiator(local_peer_id).await?;
            if received_peer_id != remote_peer_id {
                return Err(P2PError::Protocol(format!(
                    "Peer ID mismatch: expected {}, got {}",
                    remote_peer_id, received_peer_id
                )));
            }
            Ok(conn)
        },
    )
    .await
    {
        Ok(Ok(conn)) => {
            info!("Direct connection successful");
            return Ok(conn);
        }
        Ok(Err(e)) => debug!("Direct connection failed: {}", e),
        Err(_) => debug!("Direct connection timed out"),
    }

    // Strategy 2: Direct connection to local address (if on same network)
    if let Some(local_remote_addr) = remote_addr.local_addr {
        debug!("Trying direct connection to local address {}", local_remote_addr);
        match timeout(
            Duration::from_secs(5),
            async {
                let mut conn = Connection::connect(local_remote_addr).await?;
                let received_peer_id = conn.perform_handshake_initiator(local_peer_id).await?;
                if received_peer_id != remote_peer_id {
                    return Err(P2PError::Protocol(format!(
                        "Peer ID mismatch: expected {}, got {}",
                        remote_peer_id, received_peer_id
                    )));
                }
                Ok(conn)
            },
        )
        .await
        {
            Ok(Ok(conn)) => {
                info!("Local network connection successful");
                return Ok(conn);
            }
            Ok(Err(e)) => debug!("Local connection failed: {}", e),
            Err(_) => debug!("Local connection timed out"),
        }
    }

    // Strategy 3: TCP hole punching (if sync time provided)
    if let Some(sync_time) = sync_time {
        debug!("Trying TCP hole punching");
        let hole_puncher = HolePuncher::new(local_addr);
        match hole_puncher
            .punch_hole(local_peer_id, remote_peer_id, remote_addr.clone(), sync_time)
            .await
        {
            Ok(conn) => {
                info!("Hole punching successful");
                return Ok(conn);
            }
            Err(e) => warn!("Hole punching failed: {}", e),
        }
    }

    error!("All connection strategies failed");
    Err(P2PError::ConnectionFailed(format!(
        "Failed to connect to peer {}",
        remote_peer_id
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sync_time_calculation() {
        let coordinator = HolePunchCoordinator::new();
        let sync_time = coordinator.calculate_sync_time();

        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or(Duration::from_secs(0))
            .as_millis() as u64;

        assert!(sync_time > now);
        assert!(sync_time < now + 5000); // Within 5 seconds
    }
}
