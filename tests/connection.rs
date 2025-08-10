use nenet_rs::{Host, Event};
use std::net::SocketAddr;
use std::time::{Duration, Instant};

#[test]
fn test_client_server_connection() {
    let _ = env_logger::builder().is_test(true).try_init();

    // 1. Create server and client hosts
    let server_addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut server = Host::new(server_addr).expect("Could not create server");
    let bound_server_addr = server.local_addr().unwrap();

    let client_addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut client = Host::new(client_addr).expect("Could not create client");

    // 2. Client initiates connection
    client.connect(bound_server_addr, 1).expect("Could not connect");

    // 3. Service loop
    let mut server_connected = false;
    let mut client_connected = false;
    let start_time = Instant::now();

    while start_time.elapsed() < Duration::from_secs(5) {
        // Service server
        while let Some(event) = server.service().unwrap() {
            match event {
                Event::Connect { .. } => {
                    server_connected = true;
                }
                _ => {}
            }
        }

        // Service client
        while let Some(event) = client.service().unwrap() {
            match event {
                Event::Connect { .. } => {
                    client_connected = true;
                }
                _ => {}
            }
        }

        if server_connected && client_connected {
            break;
        }
    }

    // 4. Assertions
    assert!(server_connected, "Server did not receive a connect event");
    assert!(client_connected, "Client did not receive a connect event");
}
