use rustp2p::{P2PNode, PeerEvent};
use std::time::Duration;
use tokio::time::timeout;

#[tokio::test]
async fn test_direct_connection() {
    let server = P2PNode::builder()
        .bind_addr("127.0.0.1:0".parse().unwrap())
        .build()
        .await
        .expect("Failed to create server node");

    let server_addr = server.local_addr();
    let server_peer_id = server.peer_id();

    let client = P2PNode::builder()
        .bind_addr("127.0.0.1:0".parse().unwrap())
        .build()
        .await
        .expect("Failed to create client node");

    let client_peer_id = client.peer_id();

    client
        .connect_addr(server_peer_id, server_addr)
        .await
        .expect("Failed to connect to server");

    let event = timeout(Duration::from_secs(2), server.next_event())
        .await
        .expect("Timeout waiting for event")
        .expect("No event received");

    match event {
        PeerEvent::Connected(peer_id) => {
            assert_eq!(peer_id, client_peer_id);
        }
        _ => panic!("Expected Connected event, got {:?}", event),
    }

    server.shutdown().await.expect("Failed to shutdown server");
    client.shutdown().await.expect("Failed to shutdown client");
}

#[tokio::test]
async fn test_bidirectional_messaging() {
    let server = P2PNode::builder()
        .bind_addr("127.0.0.1:0".parse().unwrap())
        .build()
        .await
        .expect("Failed to create server node");

    let server_addr = server.local_addr();
    let server_peer_id = server.peer_id();

    let client = P2PNode::builder()
        .bind_addr("127.0.0.1:0".parse().unwrap())
        .build()
        .await
        .expect("Failed to create client node");

    let client_peer_id = client.peer_id();

    client
        .connect_addr(server_peer_id, server_addr)
        .await
        .expect("Failed to connect to server");

    timeout(Duration::from_secs(2), server.next_event())
        .await
        .expect("Timeout waiting for connection event")
        .expect("No event received");

    let test_data = b"Hello from client!".to_vec();
    client
        .send(server_peer_id, test_data.clone())
        .await
        .expect("Failed to send message");

    let event = timeout(Duration::from_secs(2), server.next_event())
        .await
        .expect("Timeout waiting for message event")
        .expect("No event received");

    match event {
        PeerEvent::Message { from, data } => {
            assert_eq!(from, client_peer_id);
            assert_eq!(data, test_data);
        }
        _ => panic!("Expected Message event, got {:?}", event),
    }

    let response_data = b"Hello from server!".to_vec();
    server
        .send(client_peer_id, response_data.clone())
        .await
        .expect("Failed to send response");

    tokio::time::sleep(Duration::from_millis(100)).await;

    loop {
        let event = timeout(Duration::from_secs(2), client.next_event())
            .await
            .expect("Timeout waiting for response event")
            .expect("No event received");

        match event {
            PeerEvent::Message { from, data } => {
                assert_eq!(from, server_peer_id);
                assert_eq!(data, response_data);
                break;
            }
            PeerEvent::Connected(_) => continue,
            _ => panic!("Expected Message event, got {:?}", event),
        }
    }

    server.shutdown().await.expect("Failed to shutdown server");
    client.shutdown().await.expect("Failed to shutdown client");
}

#[tokio::test]
async fn test_peer_info() {
    let node = P2PNode::builder()
        .bind_addr("127.0.0.1:0".parse().unwrap())
        .build()
        .await
        .expect("Failed to create node");

    assert_eq!(node.peer_count().await, 0);
    assert_eq!(node.list_peers().await.len(), 0);

    node.shutdown().await.expect("Failed to shutdown");
}

#[tokio::test]
async fn test_disconnect() {
    let server = P2PNode::builder()
        .bind_addr("127.0.0.1:0".parse().unwrap())
        .build()
        .await
        .expect("Failed to create server node");

    let server_addr = server.local_addr();
    let server_peer_id = server.peer_id();

    let client = P2PNode::builder()
        .bind_addr("127.0.0.1:0".parse().unwrap())
        .build()
        .await
        .expect("Failed to create client node");

    let client_peer_id = client.peer_id();

    client
        .connect_addr(server_peer_id, server_addr)
        .await
        .expect("Failed to connect to server");

    timeout(Duration::from_secs(2), server.next_event())
        .await
        .expect("Timeout waiting for connection event")
        .expect("No event received");

    assert!(server.is_connected(client_peer_id).await);
    assert_eq!(server.peer_count().await, 1);

    client
        .disconnect(server_peer_id)
        .await
        .expect("Failed to disconnect");

    let event = timeout(Duration::from_secs(2), server.next_event())
        .await
        .expect("Timeout waiting for disconnect event")
        .expect("No event received");

    match event {
        PeerEvent::Disconnected(peer_id) => {
            assert_eq!(peer_id, client_peer_id);
        }
        _ => panic!("Expected Disconnected event, got {:?}", event),
    }

    assert!(!server.is_connected(client_peer_id).await);
    assert_eq!(server.peer_count().await, 0);

    server.shutdown().await.expect("Failed to shutdown server");
    client.shutdown().await.expect("Failed to shutdown client");
}

#[tokio::test]
async fn test_multiple_connections() {
    let server = P2PNode::builder()
        .bind_addr("127.0.0.1:0".parse().unwrap())
        .build()
        .await
        .expect("Failed to create server node");

    let server_addr = server.local_addr();
    let server_peer_id = server.peer_id();

    let mut clients = Vec::new();
    let num_clients = 5;

    for _ in 0..num_clients {
        let client = P2PNode::builder()
            .bind_addr("127.0.0.1:0".parse().unwrap())
            .build()
            .await
            .expect("Failed to create client node");

        client
            .connect_addr(server_peer_id, server_addr)
            .await
            .expect("Failed to connect to server");

        clients.push(client);
    }

    for _ in 0..num_clients {
        timeout(Duration::from_secs(2), server.next_event())
            .await
            .expect("Timeout waiting for connection event")
            .expect("No event received");
    }

    assert_eq!(server.peer_count().await, num_clients);

    for client in clients {
        client.shutdown().await.expect("Failed to shutdown client");
    }

    server.shutdown().await.expect("Failed to shutdown server");
}

#[tokio::test]
async fn test_invalid_peer_id() {
    use rustp2p::PeerId;

    let server = P2PNode::builder()
        .bind_addr("127.0.0.1:0".parse().unwrap())
        .build()
        .await
        .expect("Failed to create server node");

    let server_addr = server.local_addr();

    let client = P2PNode::builder()
        .bind_addr("127.0.0.1:0".parse().unwrap())
        .build()
        .await
        .expect("Failed to create client node");

    let wrong_peer_id = PeerId::new();

    let result = client.connect_addr(wrong_peer_id, server_addr).await;
    assert!(result.is_err());

    server.shutdown().await.expect("Failed to shutdown server");
    client.shutdown().await.expect("Failed to shutdown client");
}
