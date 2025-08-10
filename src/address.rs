use std::net::{SocketAddr, ToSocketAddrs};

/// Resolves a host and port into a `SocketAddr`.
///
/// This function is a wrapper around `ToSocketAddrs::to_socket_addrs`
/// and is intended to replace the functionality of `enet_address_set_host`
/// and `enet_address_get_host_ip` from the C library.
pub fn resolve_address<A: ToSocketAddrs>(addr: A) -> Option<SocketAddr> {
    addr.to_socket_addrs().ok()?.next()
}

/// Converts a `SocketAddr` to a string representation of its host.
///
/// This is equivalent to `enet_address_get_host` from the C library.
pub fn address_to_host_string(addr: &SocketAddr) -> String {
    addr.ip().to_string()
}

/// Converts a `SocketAddr` to its port number.
///
/// This is equivalent to `enet_address_get_port` from the C library.
pub fn address_to_port(addr: &SocketAddr) -> u16 {
    addr.port()
}
