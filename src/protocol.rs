use bytemuck::{Pod, Zeroable};

/// Defines the ENet wire protocol structures and constants.
///
/// These structures are marked with `#[repr(C)]` to ensure they have
/// the exact same memory layout as their C counterparts, allowing for safe
/// and direct casting from raw byte buffers.

// Constants are sourced directly from the C implementation's `protocol.h`.
pub const PROTOCOL_MINIMUM_MTU: usize = 576;
pub const PROTOCOL_MAXIMUM_MTU: usize = 4096;
pub const PROTOCOL_MAXIMUM_PACKET_COMMANDS: usize = 32;
pub const PROTOCOL_MINIMUM_WINDOW_SIZE: usize = 4096;
pub const PROTOCOL_MAXIMUM_WINDOW_SIZE: usize = 65536;
pub const PROTOCOL_MINIMUM_CHANNEL_COUNT: u8 = 1;
pub const PROTOCOL_MAXIMUM_CHANNEL_COUNT: u8 = 255;
pub const PROTOCOL_MAXIMUM_PEER_ID: u16 = 0xFFF;
pub const PROTOCOL_MAXIMUM_FRAGMENT_COUNT: usize = 1024 * 1024;

/// Enum representing the type of a protocol command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ProtocolCommand {
    None = 0,
    Acknowledge = 1,
    Connect = 2,
    VerifyConnect = 3,
    Disconnect = 4,
    Ping = 5,
    SendReliable = 6,
    SendUnreliable = 7,
    SendFragment = 8,
    SendUnsequenced = 9,
    BandwidthLimit = 10,
    ThrottleConfigure = 11,
    SendUnreliableFragment = 12,
}

impl TryFrom<u8> for ProtocolCommand {
    type Error = crate::error::EnetError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(ProtocolCommand::None),
            1 => Ok(ProtocolCommand::Acknowledge),
            2 => Ok(ProtocolCommand::Connect),
            3 => Ok(ProtocolCommand::VerifyConnect),
            4 => Ok(ProtocolCommand::Disconnect),
            5 => Ok(ProtocolCommand::Ping),
            6 => Ok(ProtocolCommand::SendReliable),
            7 => Ok(ProtocolCommand::SendUnreliable),
            8 => Ok(ProtocolCommand::SendFragment),
            9 => Ok(ProtocolCommand::SendUnsequenced),
            10 => Ok(ProtocolCommand::BandwidthLimit),
            11 => Ok(ProtocolCommand::ThrottleConfigure),
            12 => Ok(ProtocolCommand::SendUnreliableFragment),
            _ => Err(crate::error::EnetError::InvalidCommand(value)),
        }
    }
}

pub const PROTOCOL_COMMAND_MASK: u8 = 0x0F;

/// Flags for protocol commands and headers.
#[repr(u16)]
pub enum ProtocolFlag {
    CommandAcknowledge = 1 << 7,
    CommandUnsequenced = 1 << 6,
    HeaderCompressed = 1 << 14,
    HeaderSentTime = 1 << 15,
}

pub const PROTOCOL_HEADER_FLAG_MASK: u16 =
    ProtocolFlag::HeaderCompressed as u16 | ProtocolFlag::HeaderSentTime as u16;
pub const PROTOCOL_HEADER_SESSION_MASK: u16 = 3 << 12;
pub const PROTOCOL_HEADER_SESSION_SHIFT: u8 = 12;

/// Header for all ENet packets.
#[derive(Debug, Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub struct ProtocolHeader {
    /// ID of the peer, or flags and session info.
    pub peer_id: u16,
    /// Time the packet was sent.
    pub sent_time: u16,
}

/// Header for all protocol commands.
#[derive(Debug, Clone, Copy)]
#[repr(C)]
pub struct ProtocolCommandHeader {
    pub command: u8,
    pub channel_id: u8,
    pub reliable_sequence_number: u16,
}

unsafe impl bytemuck::Pod for ProtocolCommandHeader {}
unsafe impl bytemuck::Zeroable for ProtocolCommandHeader {}

/// Acknowledge command structure.
#[derive(Debug, Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub struct ProtocolAcknowledge {
    pub header: ProtocolCommandHeader,
    pub received_reliable_sequence_number: u16,
    pub received_sent_time: u16,
}

/// Connect command structure.
#[derive(Debug, Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub struct ProtocolConnect {
    pub header: ProtocolCommandHeader,
    pub outgoing_peer_id: u16,
    pub incoming_session_id: u8,
    pub outgoing_session_id: u8,
    pub mtu: u32,
    pub window_size: u32,
    pub channel_count: u32,
    pub incoming_bandwidth: u32,
    pub outgoing_bandwidth: u32,
    pub packet_throttle_interval: u32,
    pub packet_throttle_acceleration: u32,
    pub packet_throttle_deceleration: u32,
    pub connect_id: u32,
    pub data: u32,
}

/// Verify Connect command structure.
#[derive(Debug, Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub struct ProtocolVerifyConnect {
    pub header: ProtocolCommandHeader,
    pub outgoing_peer_id: u16,
    pub incoming_session_id: u8,
    pub outgoing_session_id: u8,
    pub mtu: u32,
    pub window_size: u32,
    pub channel_count: u32,
    pub incoming_bandwidth: u32,
    pub outgoing_bandwidth: u32,
    pub packet_throttle_interval: u32,
    pub packet_throttle_acceleration: u32,
    pub packet_throttle_deceleration: u32,
    pub connect_id: u32,
}

/// Bandwidth Limit command structure.
#[derive(Debug, Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub struct ProtocolBandwidthLimit {
    pub header: ProtocolCommandHeader,
    pub incoming_bandwidth: u32,
    pub outgoing_bandwidth: u32,
}

/// Throttle Configure command structure.
#[derive(Debug, Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub struct ProtocolThrottleConfigure {
    pub header: ProtocolCommandHeader,
    pub packet_throttle_interval: u32,
    pub packet_throttle_acceleration: u32,
    pub packet_throttle_deceleration: u32,
}

/// Disconnect command structure.
#[derive(Debug, Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub struct ProtocolDisconnect {
    pub header: ProtocolCommandHeader,
    pub data: u32,
}

/// Ping command structure.
#[derive(Debug, Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub struct ProtocolPing {
    pub header: ProtocolCommandHeader,
}

/// Send Reliable command structure.
#[derive(Debug, Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub struct ProtocolSendReliable {
    pub header: ProtocolCommandHeader,
    pub data_length: u16,
}

/// Send Unreliable command structure.
#[derive(Debug, Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub struct ProtocolSendUnreliable {
    pub header: ProtocolCommandHeader,
    pub unreliable_sequence_number: u16,
    pub data_length: u16,
}

/// Send Unsequenced command structure.
#[derive(Debug, Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub struct ProtocolSendUnsequenced {
    pub header: ProtocolCommandHeader,
    pub unsequenced_group: u16,
    pub data_length: u16,
}

/// Send Fragment command structure.
#[derive(Debug, Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub struct ProtocolSendFragment {
    pub header: ProtocolCommandHeader,
    pub start_sequence_number: u16,
    pub data_length: u16,
    pub fragment_count: u32,
    pub fragment_number: u32,
    pub total_length: u32,
    pub fragment_offset: u32,
}

/// Send Unreliable Fragment command structure.
#[derive(Debug, Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub struct ProtocolSendUnreliableFragment {
    pub header: ProtocolCommandHeader,
    pub unreliable_sequence_number: u16,
    pub data_length: u16,
    pub fragment_count: u32,
    pub fragment_number: u32,
    pub total_length: u32,
    pub fragment_offset: u32,
}



#[cfg(test)]
mod tests {
    use super::*;
    use std::mem;

    #[test]
    fn test_protocol_command_try_from() {
        assert_eq!(ProtocolCommand::try_from(0).unwrap(), ProtocolCommand::None);
        assert_eq!(ProtocolCommand::try_from(1).unwrap(), ProtocolCommand::Acknowledge);
        assert_eq!(ProtocolCommand::try_from(12).unwrap(), ProtocolCommand::SendUnreliableFragment);
        assert!(ProtocolCommand::try_from(13).is_err());
        assert!(ProtocolCommand::try_from(255).is_err());
    }

    #[test]
    fn test_protocol_header_size() {
        assert_eq!(mem::size_of::<ProtocolHeader>(), 4);
    }

    #[test]
    fn test_protocol_command_header_size() {
        assert_eq!(mem::size_of::<ProtocolCommandHeader>(), 4);
    }

    #[test]
    fn test_protocol_acknowledge_size() {
        assert_eq!(mem::size_of::<ProtocolAcknowledge>(), 8);
    }

    #[test]
    fn test_protocol_connect_size() {
        assert_eq!(mem::size_of::<ProtocolConnect>(), 48);
    }

    #[test]
    fn test_protocol_verify_connect_size() {
        assert_eq!(mem::size_of::<ProtocolVerifyConnect>(), 44);
    }

    #[test]
    fn test_protocol_disconnect_size() {
        assert_eq!(mem::size_of::<ProtocolDisconnect>(), 8);
    }

    #[test]
    fn test_protocol_ping_size() {
        assert_eq!(mem::size_of::<ProtocolPing>(), 4);
    }

    #[test]
    fn test_protocol_send_reliable_size() {
        assert_eq!(mem::size_of::<ProtocolSendReliable>(), 6);
    }

    #[test]
    fn test_protocol_send_unreliable_size() {
        assert_eq!(mem::size_of::<ProtocolSendUnreliable>(), 8);
    }

    #[test]
    fn test_protocol_send_unsequenced_size() {
        assert_eq!(mem::size_of::<ProtocolSendUnsequenced>(), 8);
    }

    #[test]
    fn test_protocol_send_fragment_size() {
        assert_eq!(mem::size_of::<ProtocolSendFragment>(), 24);
    }

    #[test]
    fn test_protocol_bandwidth_limit_size() {
        assert_eq!(mem::size_of::<ProtocolBandwidthLimit>(), 12);
    }

    #[test]
    fn test_protocol_throttle_configure_size() {
        assert_eq!(mem::size_of::<ProtocolThrottleConfigure>(), 16);
    }

    #[test]
    fn test_protocol_send_unreliable_fragment_size() {
        assert_eq!(mem::size_of::<ProtocolSendUnreliableFragment>(), 24);
    }
}
