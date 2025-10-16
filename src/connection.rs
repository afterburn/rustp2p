use crate::error::{P2PError, Result};
use crate::protocol::{Frame, Message, PROTOCOL_VERSION};
use crate::types::PeerId;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::{timeout, Duration};
use tracing::{debug, error, trace};

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_MESSAGE_SIZE: u32 = 10 * 1024 * 1024;

pub struct Connection {
    stream: TcpStream,
    read_timeout: Duration,
    write_timeout: Duration,
}

impl Connection {
    pub fn new(stream: TcpStream) -> Self {
        Self {
            stream,
            read_timeout: DEFAULT_TIMEOUT,
            write_timeout: DEFAULT_TIMEOUT,
        }
    }

    pub async fn connect(addr: std::net::SocketAddr) -> Result<Self> {
        let stream = timeout(DEFAULT_TIMEOUT, TcpStream::connect(addr))
            .await
            .map_err(|_| P2PError::Timeout)?
            .map_err(|e| {
                if e.kind() == std::io::ErrorKind::ConnectionRefused {
                    P2PError::ConnectionRefused
                } else {
                    P2PError::Connection(e.to_string())
                }
            })?;

        // Set TCP nodelay for lower latency
        stream.set_nodelay(true)?;

        Ok(Self::new(stream))
    }

    pub fn set_read_timeout(&mut self, duration: Duration) {
        self.read_timeout = duration;
    }

    pub fn set_write_timeout(&mut self, duration: Duration) {
        self.write_timeout = duration;
    }

    pub fn peer_addr(&self) -> Result<std::net::SocketAddr> {
        self.stream
            .peer_addr()
            .map_err(|e| P2PError::Connection(e.to_string()))
    }

    pub fn local_addr(&self) -> Result<std::net::SocketAddr> {
        self.stream
            .local_addr()
            .map_err(|e| P2PError::Connection(e.to_string()))
    }

    pub async fn send_message(&mut self, message: Message) -> Result<()> {
        trace!("Sending message: {:?}", message);

        let frame = Frame::new(message);
        let data = frame.encode()?;

        timeout(self.write_timeout, async {
            self.stream.write_all(&data).await?;
            self.stream.flush().await?;
            Ok::<_, P2PError>(())
        })
        .await
        .map_err(|_| P2PError::Timeout)??;

        Ok(())
    }

    pub async fn receive_message(&mut self) -> Result<Message> {
        // Read length prefix (4 bytes)
        let len = timeout(self.read_timeout, async {
            let mut len_bytes = [0u8; 4];
            self.stream.read_exact(&mut len_bytes).await?;
            Ok::<_, P2PError>(u32::from_be_bytes(len_bytes))
        })
        .await
        .map_err(|_| P2PError::Timeout)??;

        // Validate message size
        if len > MAX_MESSAGE_SIZE {
            error!("Message too large: {} bytes", len);
            return Err(P2PError::Protocol(format!(
                "Message too large: {} bytes",
                len
            )));
        }

        // Read payload
        let mut buffer = vec![0u8; len as usize];
        timeout(self.read_timeout, self.stream.read_exact(&mut buffer))
            .await
            .map_err(|_| P2PError::Timeout)??;

        // Deserialize
        let (version, message): (u32, Message) = bincode::deserialize(&buffer)?;

        // Check protocol version
        if version != PROTOCOL_VERSION {
            error!("Protocol version mismatch: expected {}, got {}", PROTOCOL_VERSION, version);
            return Err(P2PError::Protocol(format!(
                "Protocol version mismatch: expected {}, got {}",
                PROTOCOL_VERSION, version
            )));
        }

        trace!("Received message: {:?}", message);
        Ok(message)
    }

    pub async fn perform_handshake_initiator(&mut self, local_peer_id: PeerId) -> Result<PeerId> {
        self.send_message(Message::Hello { peer_id: local_peer_id }).await?;

        match self.receive_message().await? {
            Message::HelloResponse { peer_id } => Ok(peer_id),
            msg => Err(P2PError::Protocol(format!("Expected HelloResponse, got {:?}", msg))),
        }
    }

    pub async fn perform_handshake_responder(&mut self, local_peer_id: PeerId) -> Result<PeerId> {
        match self.receive_message().await? {
            Message::Hello { peer_id } => {
                self.send_message(Message::HelloResponse { peer_id: local_peer_id }).await?;
                Ok(peer_id)
            }
            msg => Err(P2PError::Protocol(format!("Expected Hello, got {:?}", msg))),
        }
    }

    pub async fn close(mut self, reason: String) -> Result<()> {
        debug!("Closing connection: {}", reason);
        let _ = self.send_message(Message::Disconnect { reason }).await;

        // Shutdown the connection
        self.stream.shutdown().await?;
        Ok(())
    }

    pub fn split(self) -> (ConnectionReader, ConnectionWriter) {
        let (read_half, write_half) = self.stream.into_split();
        (
            ConnectionReader {
                stream: read_half,
                read_timeout: self.read_timeout,
            },
            ConnectionWriter {
                stream: write_half,
                write_timeout: self.write_timeout,
            },
        )
    }
}

pub struct ConnectionReader {
    stream: tokio::net::tcp::OwnedReadHalf,
    read_timeout: Duration,
}

impl ConnectionReader {
    pub async fn receive_message(&mut self) -> Result<Message> {
        // Read length prefix (4 bytes)
        let len = timeout(self.read_timeout, async {
            let mut len_bytes = [0u8; 4];
            self.stream.read_exact(&mut len_bytes).await?;
            Ok::<_, P2PError>(u32::from_be_bytes(len_bytes))
        })
        .await
        .map_err(|_| P2PError::Timeout)??;

        // Validate message size
        if len > MAX_MESSAGE_SIZE {
            return Err(P2PError::Protocol(format!(
                "Message too large: {} bytes",
                len
            )));
        }

        // Read payload
        let mut buffer = vec![0u8; len as usize];
        timeout(self.read_timeout, self.stream.read_exact(&mut buffer))
            .await
            .map_err(|_| P2PError::Timeout)??;

        // Deserialize
        let (version, message): (u32, Message) = bincode::deserialize(&buffer)?;

        // Check protocol version
        if version != PROTOCOL_VERSION {
            return Err(P2PError::Protocol(format!(
                "Protocol version mismatch: expected {}, got {}",
                PROTOCOL_VERSION, version
            )));
        }

        Ok(message)
    }
}

pub struct ConnectionWriter {
    stream: tokio::net::tcp::OwnedWriteHalf,
    write_timeout: Duration,
}

impl ConnectionWriter {
    pub async fn send_message(&mut self, message: Message) -> Result<()> {
        let frame = Frame::new(message);
        let data = frame.encode()?;

        timeout(self.write_timeout, async {
            self.stream.write_all(&data).await?;
            self.stream.flush().await?;
            Ok::<_, P2PError>(())
        })
        .await
        .map_err(|_| P2PError::Timeout)??;

        Ok(())
    }

    pub async fn shutdown(&mut self) -> Result<()> {
        self.stream.shutdown().await?;
        Ok(())
    }
}
