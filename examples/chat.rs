use rustp2p::{P2PNode, PeerEvent, PeerId};
use std::io::{self, Write};
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, BufReader};
use tracing::{error, info};
use tracing_subscriber;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize logging
    tracing_subscriber::fmt::init();

    // Parse command line arguments
    let args: Vec<String> = std::env::args().collect();

    if args.len() < 2 {
        eprintln!("Usage: {} <port> [peer_address:peer_port]", args[0]);
        eprintln!("Example:");
        eprintln!("  Terminal 1: {} 8080", args[0]);
        eprintln!("  Terminal 2: {} 8081 127.0.0.1:8080", args[0]);
        std::process::exit(1);
    }

    let port: u16 = args[1].parse()?;
    let bind_addr = format!("0.0.0.0:{}", port).parse()?;

    // Create P2P node
    info!("Creating P2P node on port {}", port);
    let node = P2PNode::builder()
        .bind_addr(bind_addr)
        .enable_hole_punching(false)
        .build()
        .await?;

    println!("===================================");
    println!("P2P Chat Application");
    println!("===================================");
    println!("Node ID: {}", node.peer_id());
    println!("Listening on: {}", node.local_addr());
    println!("===================================\n");

    // Connect to peer if address provided
    if args.len() >= 3 {
        let peer_addr = args[2].parse()?;
        let peer_id = PeerId::new();

        info!("Connecting to peer at {}", peer_addr);
        println!("Connecting to peer at {}...", peer_addr);

        match node.connect_addr(peer_id, peer_addr).await {
            Ok(_) => {
                println!("Connected to peer: {}\n", peer_id);
            }
            Err(e) => {
                eprintln!("Failed to connect: {}", e);
            }
        }
    } else {
        println!("Waiting for incoming connections...\n");
    }

    println!("Type messages and press Enter to send.");
    println!("Type '/quit' to exit.\n");

    // Wrap node in Arc for sharing
    let node = Arc::new(node);

    // Spawn task to handle events
    let node_clone = Arc::clone(&node);
    tokio::spawn(async move {
        handle_events(node_clone).await;
    });

    // Handle user input
    let stdin = tokio::io::stdin();
    let reader = BufReader::new(stdin);
    let mut lines = reader.lines();

    loop {
        print!("> ");
        io::stdout().flush()?;

        if let Some(line) = lines.next_line().await? {
            if line.trim() == "/quit" {
                println!("Shutting down...");
                break;
            }

            if line.trim() == "/peers" {
                let peers = node.list_peers().await;
                println!("Connected peers: {:?}", peers);
                continue;
            }

            if !line.trim().is_empty() {
                // Send message to all connected peers
                let peers = node.list_peers().await;
                if peers.is_empty() {
                    println!("No peers connected!");
                } else {
                    for peer_id in peers {
                        if let Err(e) = node.send(peer_id, line.as_bytes().to_vec()).await {
                            error!("Failed to send message to {}: {}", peer_id, e);
                        }
                    }
                }
            }
        }
    }

    // Get inner node and shutdown
    let node = Arc::try_unwrap(node).unwrap_or_else(|_arc| {
        // If there are still references, just clone the data we need
        panic!("Cannot shutdown with active references");
    });
    node.shutdown().await?;
    Ok(())
}

async fn handle_events(node: Arc<P2PNode>) {
    loop {
        match node.next_event().await {
            Some(PeerEvent::Connected(peer_id)) => {
                println!("\n[System] Peer {} connected", peer_id);
                print!("> ");
                io::stdout().flush().ok();
            }
            Some(PeerEvent::Disconnected(peer_id)) => {
                println!("\n[System] Peer {} disconnected", peer_id);
                print!("> ");
                io::stdout().flush().ok();
            }
            Some(PeerEvent::Message { from, data }) => {
                if let Ok(message) = String::from_utf8(data) {
                    println!("\n[{}] {}", from, message);
                    print!("> ");
                    io::stdout().flush().ok();
                }
            }
            Some(PeerEvent::ConnectionFailed(peer_id)) => {
                println!("\n[System] Connection to {} failed", peer_id);
                print!("> ");
                io::stdout().flush().ok();
            }
            None => break,
        }
    }
}
