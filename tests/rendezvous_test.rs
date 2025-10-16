use rustp2p::{RendezvousClient, RendezvousServer, PeerId, PeerAddr, NATType};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::timeout;
use std::sync::atomic::{AtomicU16, Ordering};

static TEST_PORT: AtomicU16 = AtomicU16::new(19000);

fn get_test_port() -> u16 {
    TEST_PORT.fetch_add(1, Ordering::SeqCst)
}

#[tokio::test]
async fn test_rendezvous_registration() {
    let port = get_test_port();
    let server = Arc::new(RendezvousServer::new());
    let bind_addr = format!("127.0.0.1:{}", port).parse().unwrap();

    let server_clone = Arc::clone(&server);
    let server_task = tokio::spawn(async move {
        server_clone.start(bind_addr).await
    });

    tokio::time::sleep(Duration::from_millis(200)).await;

    let peer_id = PeerId::new();
    let peer_addr = PeerAddr::new("127.0.0.1:8080".parse().unwrap());

    let mut client = RendezvousClient::new(bind_addr);

    timeout(Duration::from_secs(5), async {
        client.connect().await.expect("Failed to connect");
        client.register(peer_id, peer_addr, NATType::Unknown).await.expect("Failed to register");
    })
    .await
    .expect("Timeout during registration");

    assert_eq!(server.peer_count().await, 1);
    assert!(server.list_peers().await.contains(&peer_id));

    server_task.abort();
}

#[tokio::test]
async fn test_rendezvous_query() {
    let port = get_test_port();
    let server = Arc::new(RendezvousServer::new());
    let bind_addr = format!("127.0.0.1:{}", port).parse().unwrap();

    let server_clone = Arc::clone(&server);
    tokio::spawn(async move {
        let _ = server_clone.start(bind_addr).await;
    });

    tokio::time::sleep(Duration::from_millis(200)).await;

    let peer_id = PeerId::new();
    let peer_addr = PeerAddr::new("127.0.0.1:8080".parse().unwrap());

    let mut client = RendezvousClient::new(bind_addr);

    timeout(Duration::from_secs(5), async {
        client.connect().await.expect("Failed to connect");
        client.register(peer_id, peer_addr.clone(), NATType::FullCone).await.expect("Failed to register");
    })
    .await
    .expect("Timeout during registration");

    let result = timeout(Duration::from_secs(5), client.query_peer(peer_id))
        .await
        .expect("Timeout during query")
        .expect("Query failed");

    assert!(result.is_some());
    let (_returned_addr, nat_type) = result.unwrap();
    assert_eq!(nat_type, NATType::FullCone);
}

#[tokio::test]
async fn test_rendezvous_query_nonexistent() {
    let port = get_test_port();
    let server = Arc::new(RendezvousServer::new());
    let bind_addr = format!("127.0.0.1:{}", port).parse().unwrap();

    let server_clone = Arc::clone(&server);
    tokio::spawn(async move {
        let _ = server_clone.start(bind_addr).await;
    });

    tokio::time::sleep(Duration::from_millis(200)).await;

    let mut client = RendezvousClient::new(bind_addr);

    timeout(Duration::from_secs(5), client.connect())
        .await
        .expect("Timeout during connect")
        .expect("Failed to connect");

    let nonexistent_peer = PeerId::new();
    let result = timeout(Duration::from_secs(5), client.query_peer(nonexistent_peer))
        .await
        .expect("Timeout during query")
        .expect("Query failed");

    assert!(result.is_none());
}

#[tokio::test]
async fn test_rendezvous_multiple_peers() {
    let port = get_test_port();
    let server = Arc::new(RendezvousServer::new());
    let bind_addr = format!("127.0.0.1:{}", port).parse().unwrap();

    let server_clone = Arc::clone(&server);
    tokio::spawn(async move {
        let _ = server_clone.start(bind_addr).await;
    });

    tokio::time::sleep(Duration::from_millis(200)).await;

    let num_peers = 10;
    let mut peer_ids = Vec::new();

    for i in 0..num_peers {
        let peer_id = PeerId::new();
        let peer_addr = PeerAddr::new(format!("127.0.0.1:{}", 8080 + i).parse().unwrap());

        let mut client = RendezvousClient::new(bind_addr);

        timeout(Duration::from_secs(5), async {
            client.connect().await.expect("Failed to connect");
            client.register(peer_id, peer_addr, NATType::Unknown).await.expect("Failed to register");
        })
        .await
        .expect("Timeout during registration");

        peer_ids.push(peer_id);
    }

    tokio::time::sleep(Duration::from_millis(200)).await;

    assert_eq!(server.peer_count().await, num_peers);

    let listed_peers = server.list_peers().await;
    for peer_id in peer_ids {
        assert!(listed_peers.contains(&peer_id));
    }
}
