use bytes::Bytes;
use log::{debug, info, trace, warn};
use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::time::{Duration, Instant};

/// Represents the state of a peer connection.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum PeerState {
    Disconnected,
    Connecting,
    AcknowledgingConnect,
    ConnectionPending,
    ConnectionSucceeded,
    Connected,
    Disconnecting,
    AcknowledgingDisconnect,
}

/// Represents a sent reliable command that is awaiting acknowledgment.
#[derive(Debug)]
pub struct SentReliableCommand {
    pub command_data: Bytes,
    pub sent_time_local: Instant,
    pub sent_time_network: u16, // The 16-bit sentTime value sent over the network
    pub retransmissions: u32,
    pub reliable_sequence_number: u16,
}

/// Represents a connected peer in the ENet network.
#[derive(Debug)]
pub struct Peer {
    pub id: u16,
    pub address: SocketAddr,
    pub state: PeerState,
    pub channels: Vec<Channel>,
    pub outgoing_reliable_sequence_number: u16,
    pub incoming_reliable_sequence_number: u16,
    pub sent_reliable_commands: VecDeque<SentReliableCommand>,
    pub acknowledgements: VecDeque<(u16, u16)>, // (reliable_sequence_number, sent_time)
    pub incoming_bandwidth: u32,
    pub outgoing_bandwidth: u32,
    pub packet_throttle_interval: u32,
    pub packet_throttle_acceleration: u32,
    pub packet_throttle_deceleration: u32,
    pub round_trip_time: u32,
    pub round_trip_time_variance: u32,
    pub retransmission_timeout: Duration,
    pub connect_id: u32,
}

/// Represents the reassembly state for a fragmented packet.
#[derive(Debug)]
pub struct FragmentReassemblyState {
    pub total_length: u32,
    pub fragment_count: u32,
    pub fragments: Vec<Option<Bytes>>,
    pub received_fragments: u32,
}

/// Represents a communication channel between peers.
#[derive(Debug)]
pub struct Channel {
    pub outgoing_reliable_sequence_number: u16,
    pub incoming_reliable_sequence_number: u16,
    pub outgoing_reliable_commands: VecDeque<()>, // Placeholder for actual commands
    pub outgoing_unreliable_commands: VecDeque<()>, // Placeholder for actual commands
    pub outgoing_unreliable_sequence_number: u16,
    pub incoming_unreliable_sequence_number: u16, // New field for incoming unreliable sequence number
    pub incoming_reliable_commands: HashMap<u16, Bytes>, // For buffering out-of-order reliable commands
    pub incoming_unreliable_commands: HashMap<u16, Bytes>, // For buffering out-of-order unreliable commands
    pub incoming_fragments: HashMap<u16, FragmentReassemblyState>, // Key: start_sequence_number
}

const ENET_PEER_DEFAULT_ROUND_TRIP_TIME: u32 = 500;

impl Peer {
    pub fn new(id: u16, address: SocketAddr) -> Self {
        let rtt = ENET_PEER_DEFAULT_ROUND_TRIP_TIME;
        Self {
            id,
            address,
            state: PeerState::Disconnected,
            channels: Vec::new(), // Will be initialized with actual channels later
            outgoing_reliable_sequence_number: 0,
            incoming_reliable_sequence_number: 0,
            sent_reliable_commands: VecDeque::new(),
            acknowledgements: VecDeque::new(),
            incoming_bandwidth: 0,
            outgoing_bandwidth: 0,
            packet_throttle_interval: 0,
            packet_throttle_acceleration: 0,
            packet_throttle_deceleration: 0,
            round_trip_time: rtt,
            round_trip_time_variance: 0,
            retransmission_timeout: Duration::from_millis(rtt as u64),
            connect_id: 0,
        }
    }

    /// Initializes the channels for the peer.
    pub fn initialize_channels(&mut self, count: u8) {
        debug!("Peer {} initializing {} channels.", self.id, count);
        self.channels.clear();
        for _ in 0..count {
            self.channels.push(Channel {
                outgoing_reliable_sequence_number: 0,
                incoming_reliable_sequence_number: 0,
                outgoing_reliable_commands: VecDeque::new(),
                outgoing_unreliable_commands: VecDeque::new(),
                outgoing_unreliable_sequence_number: 0,
                incoming_unreliable_sequence_number: 0,
                incoming_reliable_commands: HashMap::new(),
                incoming_unreliable_commands: HashMap::new(),
                incoming_fragments: HashMap::new(),
            });
        }
    }

    /// Handles incoming data for a specific channel.
    pub fn handle_incoming_data(&mut self, channel_id: u8, reliable_sequence_number: u16, data: Bytes) {
        if channel_id as usize >= self.channels.len() {
            warn!(
                "Peer {} received data on invalid channel {}. Data: {:?}",
                self.id, channel_id, data
            );
            return;
        }

        let channel = &mut self.channels[channel_id as usize];

        // Basic sequencing check for reliable/unreliable commands
        if reliable_sequence_number == channel.incoming_reliable_sequence_number {
            // In-order packet
            debug!(
                "Peer {} received in-order data on channel {}: seq={}, data-len={}",
                self.id, channel_id, reliable_sequence_number, data.len()
            );
            channel.incoming_reliable_sequence_number += 1;

            // Check for buffered packets that can now be delivered
            while let Some(buffered_data) = channel.incoming_reliable_commands.remove(&channel.incoming_reliable_sequence_number) {
                debug!(
                    "Peer {} delivered buffered data on channel {}: seq={}, data-len={}",
                    self.id,
                    channel_id,
                    channel.incoming_reliable_sequence_number,
                    buffered_data.len()
                );
                channel.incoming_reliable_sequence_number += 1;
            }
        } else if reliable_sequence_number > channel.incoming_reliable_sequence_number {
            // Out-of-order packet, buffer it
            debug!(
                "Peer {} received out-of-order data on channel {}: seq={}, expected={}, buffering data-len={}",
                self.id, channel_id, reliable_sequence_number, channel.incoming_reliable_sequence_number, data.len()
            );
            channel.incoming_reliable_commands.insert(reliable_sequence_number, data);
        } else {
            // Duplicate or old packet, ignore
            debug!(
                "Peer {} received duplicate/old data on channel {}: seq={}, expected={}, ignoring data-len={}",
                self.id, channel_id, reliable_sequence_number, channel.incoming_reliable_sequence_number, data.len()
            );
        }
    }

    /// Handles an incoming Acknowledge command.
    pub fn handle_acknowledge(&mut self, reliable_sequence_number: u16, sent_time: u16) {
        // Find the command that was acknowledged.
        let cmd_index = self.sent_reliable_commands.iter().position(|cmd| {
            cmd.reliable_sequence_number == reliable_sequence_number && cmd.sent_time_network == sent_time
        });

        if let Some(index) = cmd_index {
            // Remove the command from the queue.
            if let Some(cmd) = self.sent_reliable_commands.remove(index) {
                debug!("Peer {} received ACK for seq {}", self.id, cmd.reliable_sequence_number);

                // Calculate and update round trip time.
                let rtt = Instant::now().duration_since(cmd.sent_time_local).as_millis() as u32;
                let rtt_delta = if rtt > self.round_trip_time { rtt - self.round_trip_time } else { self.round_trip_time - rtt };

                // Apply smoothing algorithm (same as C ENet).
                self.round_trip_time = (self.round_trip_time * 7 + rtt) / 8;
                self.round_trip_time_variance = (self.round_trip_time_variance * 3 + rtt_delta) / 4;

                // Update retransmission timeout
                self.retransmission_timeout = Duration::from_millis((self.round_trip_time + 4 * self.round_trip_time_variance) as u64);

                trace!(
                    "  -> RTT updated to {}ms (variance {}ms), timeout {}ms",
                    self.round_trip_time, self.round_trip_time_variance, self.retransmission_timeout.as_millis()
                );
            }
        } else {
            warn!(
                "Peer {} received ACK for unknown seq={}, sent_time={}",
                self.id, reliable_sequence_number, sent_time
            );
        }
    }

    /// Handles an incoming fragment of a larger packet.
    pub fn handle_incoming_fragment(
        &mut self,
        channel_id: u8,
        start_sequence_number: u16,
        _data_length: u16,
        fragment_count: u32,
        fragment_number: u32,
        total_length: u32,
        _fragment_offset: u32,
        data: Bytes,
    ) -> Option<(u8, Bytes)> {
        if channel_id as usize >= self.channels.len() {
            warn!("Peer {} received fragment on invalid channel {}.", self.id, channel_id);
            return None;
        }

        let channel = &mut self.channels[channel_id as usize];

        // Get or create the fragment reassembly state for this start_sequence_number
        let reassembly_state = channel.incoming_fragments.entry(start_sequence_number).or_insert_with(|| {
            let mut fragments_vec = Vec::with_capacity(fragment_count as usize);
            fragments_vec.resize(fragment_count as usize, None);
            FragmentReassemblyState {
                total_length,
                fragment_count,
                fragments: fragments_vec,
                received_fragments: 0,
            }
        });

        if fragment_number as usize >= reassembly_state.fragments.len() {
            warn!("Peer {} received fragment with invalid fragment_number {}.", self.id, fragment_number);
            return None;
        }

        // Store the fragment if not already received
        if reassembly_state.fragments[fragment_number as usize].is_none() {
            reassembly_state.fragments[fragment_number as usize] = Some(data);
            reassembly_state.received_fragments += 1;
        }

        trace!(
            "Peer {} received fragment {}/{} for total_length {}.",
            self.id, fragment_number, fragment_count, total_length
        );

        // Check if all fragments have been received
        if reassembly_state.received_fragments == reassembly_state.fragment_count {
            debug!("All fragments received for total_length {}. Reassembling...", total_length);
            let mut reassembled_data = Vec::with_capacity(total_length as usize);
            for frag_option in reassembly_state.fragments.drain(..) {
                if let Some(frag_bytes) = frag_option {
                    reassembled_data.extend_from_slice(&frag_bytes);
                }
            }
            // Remove from incoming_fragments after reassembly
            channel.incoming_fragments.remove(&start_sequence_number);

            // Return the reassembled packet as an event
            Some((channel_id, Bytes::from(reassembled_data)))
        } else {
            None
        }
    }

    /// Updates the peer's bandwidth limits.
    pub fn update_bandwidth_limits(&mut self, incoming_bandwidth: u32, outgoing_bandwidth: u32) {
        self.incoming_bandwidth = incoming_bandwidth;
        self.outgoing_bandwidth = outgoing_bandwidth;
        info!(
            "Peer {} bandwidth updated: incoming={}, outgoing={}",
            self.id, incoming_bandwidth, outgoing_bandwidth
        );
    }

    /// Configures the peer's packet throttle settings.
    pub fn configure_throttle(
        &mut self,
        packet_throttle_interval: u32,
        packet_throttle_acceleration: u32,
        packet_throttle_deceleration: u32,
    ) {
        self.packet_throttle_interval = packet_throttle_interval;
        self.packet_throttle_acceleration = packet_throttle_acceleration;
        self.packet_throttle_deceleration = packet_throttle_deceleration;
        info!(
            "Peer {} throttle configured: interval={}, accel={}, decel={}",
            self.id, packet_throttle_interval, packet_throttle_acceleration, packet_throttle_deceleration
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::SocketAddr;
    use std::str::FromStr;
    use std::thread;

    #[test]
    fn test_handle_acknowledge_rtt_calculation() {
        let addr = SocketAddr::from_str("127.0.0.1:1234").unwrap();
        let mut peer = Peer::new(1, addr);

        // Check initial RTT and timeout
        assert_eq!(peer.round_trip_time, ENET_PEER_DEFAULT_ROUND_TRIP_TIME);
        assert_eq!(peer.round_trip_time_variance, 0);
        assert_eq!(peer.retransmission_timeout, Duration::from_millis(ENET_PEER_DEFAULT_ROUND_TRIP_TIME as u64));
        assert_eq!(peer.connect_id, 0);

        // Simulate a command sent 100ms ago
        let sent_time = Instant::now() - Duration::from_millis(100);
        let reliable_sequence_number = 123;
        let sent_time_network = 456;

        peer.sent_reliable_commands.push_back(SentReliableCommand {
            command_data: Bytes::new(),
            sent_time_local: sent_time,
            sent_time_network,
            retransmissions: 0,
            reliable_sequence_number,
        });

        // Wait a tiny bit to ensure time passes before ACK
        thread::sleep(Duration::from_millis(2));

        // Handle the ACK
        peer.handle_acknowledge(reliable_sequence_number, sent_time_network);

        // The RTT should be ~100ms. The new smoothed RTT is (500*7 + 100) / 8 = 450
        // The variance delta is |100 - 500| = 400. The new variance is (0*3 + 400) / 4 = 100
        // We check for a range to account for small delays in test execution.
        assert!((449..=452).contains(&peer.round_trip_time), "RTT is {}", peer.round_trip_time);
        assert!((98..=102).contains(&peer.round_trip_time_variance), "RTT variance is {}", peer.round_trip_time_variance);

        // New timeout = rtt + 4 * variance = 450 + 4 * 100 = 850 (approx)
        let lower_bound = Duration::from_millis(449 + 4 * 98); // 841
        let upper_bound = Duration::from_millis(452 + 4 * 102); // 860
        assert!((lower_bound..=upper_bound).contains(&peer.retransmission_timeout), "Timeout is {:?}", peer.retransmission_timeout);

        // Ensure the command was removed
        assert!(peer.sent_reliable_commands.is_empty());
    }
}
