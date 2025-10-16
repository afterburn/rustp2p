use rustp2p::{P2PNode, PeerEvent, PeerId};
use tracing::info;
use tracing_subscriber;

/// Simple example demonstrating basic P2P connection
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize logging
    tracing_subscriber::fmt::init();

    // Parse arguments
    let args: Vec<String> = std::env::args().collect();

    if args.len() < 2 {
        eprintln!("Usage: {} <server|client> [port] [server_peer_id]", args[0]);
        eprintln!("Example:");
        eprintln!("  Terminal 1: {} server 8080", args[0]);
        eprintln!("  Terminal 2: {} client 8080 <peer_id_from_terminal_1>", args[0]);
        std::process::exit(1);
    }

    let mode = &args[1];

    match mode.as_str() {
        "server" => run_server(args).await?,
        "client" => run_client(args).await?,
        _ => {
            eprintln!("Invalid mode. Use 'server' or 'client'");
            std::process::exit(1);
        }
    }

    Ok(())
}

async fn run_server(args: Vec<String>) -> Result<(), Box<dyn std::error::Error>> {
    let port: u16 = if args.len() >= 3 {
        args[2].parse()?
    } else {
        8080
    };

    let bind_addr = format!("0.0.0.0:{}", port).parse()?;

    info!("Starting server on {}", bind_addr);
    let node = P2PNode::builder().bind_addr(bind_addr).build().await?;

    println!("Server started!");
    println!("Peer ID: {}", node.peer_id());
    println!("Address: {}", node.local_addr());
    println!("\nWaiting for connections...\n");

    // Handle events
    loop {
        if let Some(event) = node.next_event().await {
            match event {
                PeerEvent::Connected(peer_id) => {
                    println!("Client connected: {}", peer_id);

                    // Send welcome message
                    let message = b"Hello from server!".to_vec();
                    node.send(peer_id, message).await?;
                }
                PeerEvent::Disconnected(peer_id) => {
                    println!("Client disconnected: {}", peer_id);
                }
                PeerEvent::Message { from, data } => {
                    let message = String::from_utf8_lossy(&data);
                    println!("Received from {}: {}", from, message);

                    // Echo back
                    let response = format!("Echo: {}", message);
                    node.send(from, response.as_bytes().to_vec()).await?;
                }
                PeerEvent::ConnectionFailed(peer_id) => {
                    println!("Connection failed: {}", peer_id);
                }
            }
        }
    }
}

async fn run_client(args: Vec<String>) -> Result<(), Box<dyn std::error::Error>> {
    let server_port: u16 = if args.len() >= 3 {
        args[2].parse()?
    } else {
        8080
    };

    if args.len() < 4 {
        eprintln!("Error: Server peer ID required");
        eprintln!("Usage: {} client <port> <server_peer_id>", args[0]);
        std::process::exit(1);
    }

    let server_peer_id: PeerId = args[3].parse()?;
    let server_addr = format!("127.0.0.1:{}", server_port).parse()?;

    info!("Starting client");
    let node = P2PNode::builder()
        .bind_addr("0.0.0.0:0".parse()?)
        .build()
        .await?;

    println!("Client started!");
    println!("Peer ID: {}", node.peer_id());
    println!("Address: {}", node.local_addr());

    // Connect to server
    println!("\nConnecting to server {} at {}...", server_peer_id, server_addr);
    node.connect_addr(server_peer_id, server_addr).await?;
    println!("Connected to server!");

    // Send a message
    println!("\nSending message to server...");
    let message = b"Hello from client!".to_vec();
    node.send(server_peer_id, message).await?;

    // Wait for responses
    println!("\nWaiting for responses (10 seconds)...\n");
    let timeout = tokio::time::sleep(tokio::time::Duration::from_secs(10));
    tokio::pin!(timeout);

    loop {
        tokio::select! {
            Some(event) = node.next_event() => {
                match event {
                    PeerEvent::Disconnected(peer_id) => {
                        println!("Server disconnected: {}", peer_id);
                        break;
                    }
                    PeerEvent::Message { from: _, data } => {
                        let message = String::from_utf8_lossy(&data);
                        println!("Received from server: {}", message);
                    }
                    _ => {}
                }
            }
            _ = &mut timeout => {
                println!("\nTimeout reached, shutting down...");
                break;
            }
        }
    }

    node.shutdown().await?;
    Ok(())
}
