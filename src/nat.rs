use crate::error::{P2PError, Result};
use crate::types::NATType;
use std::net::{SocketAddr, IpAddr, Ipv4Addr, SocketAddrV4};
use tokio::net::{TcpSocket, TcpStream};
use tokio::time::{timeout, Duration};
use tracing::{debug, info, warn};

const NAT_DETECT_TIMEOUT: Duration = Duration::from_secs(10);
const ANY_ADDR: SocketAddr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0));

pub struct NATDetector {
    stun_servers: Vec<SocketAddr>,
}

impl NATDetector {
    pub fn new() -> Self {
        Self {
            stun_servers: vec![],
        }
    }

    pub fn with_servers(stun_servers: Vec<SocketAddr>) -> Self {
        Self { stun_servers }
    }

    pub fn add_server(&mut self, server: SocketAddr) {
        self.stun_servers.push(server);
    }

    pub async fn detect_nat_type(&self) -> Result<NATType> {
        if self.stun_servers.is_empty() {
            warn!("No STUN servers configured, assuming Unknown NAT type");
            return Ok(NATType::Unknown);
        }

        // Test 1: Can we get our public address?
        let public_addr = match self.get_public_address().await {
            Ok(addr) => addr,
            Err(_) => return Ok(NATType::Unknown),
        };

        // Check if we're behind NAT
        if !self.is_behind_nat(&public_addr).await {
            info!("No NAT detected");
            return Ok(NATType::None);
        }

        // Test 2: Check if we can receive from different port on same host
        let nat_type = self.classify_nat_type().await?;
        info!("Detected NAT type: {:?}", nat_type);

        Ok(nat_type)
    }

    async fn get_public_address(&self) -> Result<SocketAddr> {
        for stun_server in &self.stun_servers {
            debug!("Querying STUN server: {}", stun_server);

            match timeout(NAT_DETECT_TIMEOUT, TcpStream::connect(stun_server)).await {
                Ok(Ok(stream)) => {
                    if let Ok(local_addr) = stream.local_addr() {
                        // In a real implementation, we would send a STUN request
                        // and parse the response to get our public address.
                        // For now, we'll return the local address as a placeholder.
                        debug!("Got public address: {}", local_addr);
                        return Ok(local_addr);
                    }
                }
                Ok(Err(e)) => {
                    warn!("Failed to connect to STUN server {}: {}", stun_server, e);
                }
                Err(_) => {
                    warn!("Timeout connecting to STUN server {}", stun_server);
                }
            }
        }

        Err(P2PError::NatTraversal(
            "Failed to get public address from any STUN server".to_string(),
        ))
    }

    async fn is_behind_nat(&self, public_addr: &SocketAddr) -> bool {
        // Get local addresses
        let local_addrs = self.get_local_addresses();

        // If public address matches any local address, we're not behind NAT
        for local_addr in local_addrs {
            if local_addr.ip() == public_addr.ip() {
                return false;
            }
        }

        true
    }

    fn get_local_addresses(&self) -> Vec<SocketAddr> {
        use std::net::UdpSocket;

        let mut addrs = Vec::new();

        // Try to get local address by connecting to a remote address
        // This doesn't actually send data, just determines routing
        if let Ok(socket) = UdpSocket::bind("0.0.0.0:0") {
            if let Ok(_) = socket.connect("8.8.8.8:80") {
                if let Ok(local_addr) = socket.local_addr() {
                    addrs.push(local_addr);
                }
            }
        }

        addrs
    }

    async fn classify_nat_type(&self) -> Result<NATType> {
        // Test 1: Bind to a local port and try to connect from different sources
        let test_socket = self.create_test_socket().await?;
        let local_addr = test_socket.local_addr()?;

        debug!("Test socket bound to: {}", local_addr);

        // Test 2: Try connecting to multiple STUN servers from the same local port
        let mut same_mapping = true;
        let mut first_mapped_port = None;

        for stun_server in &self.stun_servers {
            match timeout(
                NAT_DETECT_TIMEOUT,
                TcpStream::connect(stun_server),
            )
            .await
            {
                Ok(Ok(stream)) => {
                    if let Ok(local) = stream.local_addr() {
                        if let Some(first) = first_mapped_port {
                            if first != local.port() {
                                same_mapping = false;
                                break;
                            }
                        } else {
                            first_mapped_port = Some(local.port());
                        }
                    }
                }
                _ => continue,
            }
        }

        // Simplified NAT classification
        // In a real implementation, this would be more sophisticated
        if same_mapping {
            // Port mapping is consistent
            Ok(NATType::FullCone)
        } else {
            // Port mapping changes (likely symmetric NAT)
            Ok(NATType::Symmetric)
        }
    }

    async fn create_test_socket(&self) -> Result<TcpSocket> {
        let socket = TcpSocket::new_v4()?;
        socket.set_reuseaddr(true)?;

        #[cfg(unix)]
        socket.set_reuseport(true)?;

        socket.bind(ANY_ADDR)?;
        Ok(socket)
    }
}

impl Default for NATDetector {
    fn default() -> Self {
        Self::new()
    }
}

pub fn is_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ipv4) => {
            // Check for private IPv4 ranges
            !ipv4.is_private()
                && !ipv4.is_loopback()
                && !ipv4.is_link_local()
                && !ipv4.is_broadcast()
                && !ipv4.is_documentation()
        }
        IpAddr::V6(ipv6) => {
            // Check for private IPv6 ranges
            !ipv6.is_loopback()
                && !ipv6.is_unspecified()
                && !ipv6.is_multicast()
        }
    }
}

pub fn can_traverse_nat(local_nat: NATType, remote_nat: NATType) -> bool {
    use NATType::*;

    match (local_nat, remote_nat) {
        // No NAT on either side
        (None, _) | (_, None) => true,

        // Symmetric NAT is very difficult to traverse
        (Symmetric, Symmetric) => false,

        // One symmetric NAT might work with assisted techniques
        (Symmetric, _) | (_, Symmetric) => false,

        // Other combinations are generally traversable
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_public_ip() {
        use std::net::Ipv4Addr;

        // Private addresses
        assert!(!is_public_ip(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1))));
        assert!(!is_public_ip(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1))));
        assert!(!is_public_ip(IpAddr::V4(Ipv4Addr::new(172, 16, 0, 1))));

        // Loopback
        assert!(!is_public_ip(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1))));

        // Public addresses
        assert!(is_public_ip(IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8))));
        assert!(is_public_ip(IpAddr::V4(Ipv4Addr::new(1, 1, 1, 1))));
    }

    #[test]
    fn test_can_traverse_nat() {
        use NATType::*;

        assert!(can_traverse_nat(None, None));
        assert!(can_traverse_nat(None, FullCone));
        assert!(can_traverse_nat(FullCone, RestrictedCone));
        assert!(!can_traverse_nat(Symmetric, Symmetric));
        assert!(!can_traverse_nat(Symmetric, FullCone));
    }
}
