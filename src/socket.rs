use crate::error::EnetError;
use mio::net::UdpSocket;
use std::net::SocketAddr;

#[derive(Debug)]
pub struct Socket {
    inner: UdpSocket,
}

impl Socket {
    pub fn new(addr: SocketAddr) -> Result<Self, EnetError> {
        let inner = UdpSocket::bind(addr)?;
        Ok(Self { inner })
    }

    pub fn send_to(&self, buf: &[u8], target: SocketAddr) -> Result<usize, EnetError> {
        Ok(self.inner.send_to(buf, target)?)
    }

    pub fn recv_from(&self, buf: &mut [u8]) -> Result<(usize, SocketAddr), EnetError> {
        Ok(self.inner.recv_from(buf)?)
    }

    pub fn local_addr(&self) -> Result<SocketAddr, EnetError> {
        Ok(self.inner.local_addr()?)
    }
}