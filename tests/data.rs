use nenet_rs::{Host, Event};
use std::net::SocketAddr;
use std::time::{Duration, Instant};

#[test]
fn test_client_sends_reliable_data_to_server() {
    let _ = env_logger::builder().filter_level(log::LevelFilter::Trace).is_test(true).try_init();

    // 1. Setup connection
    let server_addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut server = Host::new(server_addr).expect("Could not create server");
    let bound_server_addr = server.local_addr().unwrap();

    let client_addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut client = Host::new(client_addr).expect("Could not create client");

    let client_peer_id_for_server = client.connect(bound_server_addr, 1).unwrap().id;

    let mut server_peer_id = 0;
    let mut client_connected = false;
    let start_time = Instant::now();
    while start_time.elapsed() < Duration::from_secs(5) {
        if let Some(Event::Connect { peer_id }) = server.service().unwrap() {
            server_peer_id = peer_id;
        }
        if let Some(Event::Connect { .. }) = client.service().unwrap() {
            client_connected = true;
        }
        if client_connected && server_peer_id != 0 {
            break;
        }
    }
    assert!(client_connected, "Client did not connect");
    assert_ne!(server_peer_id, 0, "Server did not get a peer");

    // 2. Client sends data
    let payload = b"hello server";
    client.send_reliable_packet(client_peer_id_for_server, 0, payload).unwrap();

    // 3. Service until server receives it
    let mut received_data = None;
    let start_time = Instant::now();
    while start_time.elapsed() < Duration::from_secs(5) {
        // Client must be serviced to handle the ACK for the reliable packet
        let _ = client.service(); 

        if let Some(Event::Receive { peer_id, channel_id, data }) = server.service().unwrap() {
            if peer_id == server_peer_id {
                assert_eq!(channel_id, 0);
                received_data = Some(data);
                break;
            }
        }
    }

    // 4. Assert
    assert_eq!(received_data.as_deref(), Some(payload as &[u8]));
}
