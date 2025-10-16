use rustp2p::RendezvousServer;
use std::sync::Arc;
use tracing::info;
use tracing_subscriber;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize logging
    tracing_subscriber::fmt::init();

    // Parse command line arguments
    let args: Vec<String> = std::env::args().collect();

    let port: u16 = if args.len() >= 2 {
        args[1].parse()?
    } else {
        8888
    };

    let bind_addr = format!("0.0.0.0:{}", port).parse()?;

    println!("===================================");
    println!("P2P Rendezvous Server");
    println!("===================================");
    println!("Starting on: {}", bind_addr);
    println!("===================================\n");

    // Create and start rendezvous server
    let server = Arc::new(RendezvousServer::new());

    info!("Rendezvous server starting...");
    server.start(bind_addr).await?;

    Ok(())
}
