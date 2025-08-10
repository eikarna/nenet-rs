use crate::error::EnetError;
use bytes::Bytes;

bitflags::bitflags! {
    /// Flags associated with a packet, controlling its delivery and lifecycle.
    #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
    pub struct PacketFlags: u32 {
        /// The packet is reliable and must be acknowledged.
        const RELIABLE = 1 << 0;
        /// The packet is not part of a sequence and can be delivered out of order.
        const UNSEQUENCED = 1 << 1;
        /// The packet will not be automatically deallocated after being sent.
        const NO_ALLOCATE = 1 << 2;
        /// The packet is part of a fragment.
        const UNRELIABLE_FRAGMENT = 1 << 3;
        /// The packet was sent from a server.
        const SENT = 1 << 8;
    }
}

/// Represents a data packet to be sent or that has been received.
#[derive(Clone, Debug)]
pub struct Packet {
    /// Flags controlling the packet's behavior.
    pub flags: PacketFlags,
    /// The raw payload data.
    pub data: Bytes,
}

impl Packet {
    /// Creates a new packet with the given data and flags.
    ///
    /// # Errors
    ///
    /// Returns `EnetError::PacketTooLarge` if the data slice is larger than
    /// the maximum allowed packet size.
    pub fn new(data: &[u8], flags: PacketFlags) -> Result<Self, EnetError> {
        // A basic check, can be refined later.
        if data.len() > crate::protocol::PROTOCOL_MAXIMUM_MTU {
            return Err(EnetError::PacketTooLarge(data.len()));
        }

        Ok(Self {
            flags,
            data: Bytes::copy_from_slice(data),
        })
    }
}
