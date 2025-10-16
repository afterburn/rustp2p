# rustp2p

A peer-to-peer networking library for Rust with TCP hole punching and NAT traversal capabilities.

## Project Status

This library is in early development. Core functionality for direct peer connections is implemented and tested. NAT traversal features are partially implemented but not production-ready.

### Working Features

- Direct TCP connections between peers
- Peer discovery via rendezvous server
- Bidirectional messaging
- Connection lifecycle management
- Multiple simultaneous peer connections
- Graceful shutdown handling

### In Progress

- STUN protocol implementation (placeholder implementation exists)
- Full NAT type detection algorithm
- TCP hole punching (implemented but success depends on NAT configuration)

### Planned Features

- TLS/encryption for secure communication
- Cryptographic peer authentication
- UDP transport support for improved hole punching
- Relay server for symmetric NAT traversal

## Installation

Add to your `Cargo.toml`:

```toml
[dependencies]
rustp2p = "0.1.0"
tokio = { version = "1.35", features = ["full"] }
```

## Usage

### Basic Example

```rust
use rustp2p::{P2PNode, PeerEvent, PeerId};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let node = P2PNode::builder()
        .bind_addr("0.0.0.0:8080".parse()?)
        .build()
        .await?;

    println!("Peer ID: {}", node.peer_id());

    let peer_id = PeerId::new();
    node.connect_addr(peer_id, "127.0.0.1:8081".parse()?).await?;

    node.send(peer_id, b"Hello".to_vec()).await?;

    while let Some(event) = node.next_event().await {
        match event {
            PeerEvent::Message { from, data } => {
                println!("Received: {:?}", data);
            }
            PeerEvent::Disconnected(_) => break,
            _ => {}
        }
    }

    node.shutdown().await?;
    Ok(())
}
```

### Running Examples

Start a server:
```bash
cargo run --example simple_connection server 8080
```

Connect a client (use the peer ID displayed by the server):
```bash
cargo run --example simple_connection client 8080 <peer_id>
```

Interactive chat:
```bash
cargo run --example chat 8080
cargo run --example chat 8081 127.0.0.1:8080
```

Rendezvous server:
```bash
cargo run --example rendezvous_server 8888
```

## Architecture

The library consists of several modules:

- `node` - High-level P2P node API
- `connection` - TCP connection handling with message framing
- `peer_manager` - Manages multiple peer connections
- `protocol` - Message serialization and protocol definitions
- `rendezvous` - Server and client for peer discovery
- `hole_punch` - TCP hole punching implementation
- `nat` - NAT type detection (incomplete)
- `types` - Core types and data structures

## Protocol

Messages use length-prefixed framing with bincode serialization:

```
[4 bytes: length][4 bytes: version][payload]
```

The protocol includes peer registration, querying, hole punch coordination, data transfer, keepalive, and disconnect messages.

## Limitations

- All communication is unencrypted
- No cryptographic peer identity verification
- TCP hole punching success rate is lower than UDP-based approaches
- Symmetric NAT requires relay server (not implemented)
- STUN implementation returns placeholder values
- Maximum message size is 10MB
- DoS protection limits: 10,000 peers per rendezvous server, 1,000 peers per node

## Testing

Run the test suite:
```bash
cargo test
```

Run with logging:
```bash
RUST_LOG=debug cargo test
```

## License

MIT

## Contributing

This is an experimental project. Contributions are welcome but please note the early stage of development.
