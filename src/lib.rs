//! `nenet-rs` is a Rust port of the ENet reliable UDP networking library.
//! It aims to provide a safe, performant, and idiomatic Rust API while maintaining
//! wire protocol compatibility with the original ENet library.

pub mod address;
pub mod compress;
pub mod error;
pub mod host;
pub mod packet;
pub mod peer;
pub mod protocol;
pub mod socket;

pub use error::EnetError;
pub use host::{Event, Host};
pub use packet::{Packet, PacketFlags};
pub use peer::Peer;
