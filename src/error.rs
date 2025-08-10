use thiserror::Error;

#[derive(Error, Debug)]
pub enum EnetError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Packet creation failed: size {0} exceeds maximum allowed size")]
    PacketTooLarge(usize),

    #[error("Invalid command value: {0}")]
    InvalidCommand(u8),

    #[error("Invalid packet data: {0}")]
    InvalidPacketData(&'static str),
}
