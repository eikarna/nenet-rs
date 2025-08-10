use crate::error::EnetError;
use bytemuck::{try_from_bytes};
use crate::peer::{Peer, PeerState, SentReliableCommand};
use crate::protocol::{
    ProtocolAcknowledge, ProtocolCommand, ProtocolCommandHeader, ProtocolConnect, ProtocolDisconnect,
    ProtocolHeader, ProtocolPing, ProtocolSendFragment, ProtocolSendReliable, ProtocolSendUnreliable,
    ProtocolSendUnreliableFragment, ProtocolSendUnsequenced, ProtocolThrottleConfigure,
    ProtocolVerifyConnect, ProtocolBandwidthLimit, PROTOCOL_COMMAND_MASK, PROTOCOL_MAXIMUM_WINDOW_SIZE,
};
use crate::socket::Socket;
use bytes::Bytes;
use log::{debug, info, trace, warn};
use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::time::{Duration, Instant};

/// Represents an ENet host, managing connections to peers.
#[derive(Debug)]
pub struct Host {
    socket: Socket,
    peers: HashMap<u16, Peer>,
    next_peer_id: u16,
    event_queue: VecDeque<Event>,
    acknowledgements_to_send: VecDeque<(ProtocolAcknowledge, SocketAddr)>,
    last_ping_time: Instant,
    ping_interval: Duration,
}

/// Represents an event that occurred on the host.
#[derive(Debug)]
pub enum Event {
    /// A peer has connected.
    Connect { peer_id: u16 },
    /// A peer has disconnected.
    Disconnect { peer_id: u16 },
    /// A packet has been received from a peer.
    Receive { peer_id: u16, channel_id: u8, data: Bytes },
}

impl Host {
    /// Creates a new ENet host bound to the given address.
    pub fn new(addr: SocketAddr) -> Result<Self, EnetError> {
        let socket = Socket::new(addr)?;
        Ok(Self {
            socket,
            peers: HashMap::new(),
            next_peer_id: 0,
            event_queue: VecDeque::new(),
            acknowledgements_to_send: VecDeque::new(),
            last_ping_time: Instant::now(),
            ping_interval: Duration::from_secs(1),
        })
    }

    /// Returns the local socket address of the host.
    pub fn local_addr(&self) -> Result<SocketAddr, EnetError> {
        self.socket.local_addr()
    }

    /// Helper function to send a protocol command with optional data.
    // DEPRECATED: This helper is flawed as it sends raw commands without a ProtocolHeader.
    // It will be removed once a centralized packet-sending mechanism (e.g., a flush method) is implemented.
    fn send_command<T: bytemuck::Pod>(
        socket: &Socket,
        command: &T,
        data: Option<&[u8]>,
        target_addr: SocketAddr,
    ) -> Result<Vec<u8>, EnetError> {
        let mut packet_bytes = Vec::new();
        packet_bytes.extend_from_slice(bytemuck::bytes_of(command));
        if let Some(d) = data {
            packet_bytes.extend_from_slice(d);
        }
        socket.send_to(&packet_bytes, target_addr)?;
        Ok(packet_bytes)
    }

    /// Connects to a remote host.
    pub fn connect(&mut self, addr: SocketAddr, channel_count: u8) -> Result<&mut Peer, EnetError> {
        let peer_id = self.next_peer_id;
        self.next_peer_id += 1;

        let mut peer = Peer::new(peer_id, addr);
        peer.initialize_channels(channel_count);

        // Generate a connect_id. A simple pseudo-random number for now.
        let connect_id = (
            Instant::now().elapsed().as_nanos() % u32::MAX as u128
        ) as u32;
        peer.connect_id = connect_id;

        // After sending the connect packet, the peer is pending verification.
        peer.state = PeerState::ConnectionPending;

        self.peers.insert(peer_id, peer);

        let peer_ref = self.peers.get_mut(&peer_id).unwrap();

        let reliable_sequence_number = peer_ref.outgoing_reliable_sequence_number;
        let sent_time_network = (Instant::now().elapsed().as_millis() % 65536) as u16;

        let connect_cmd = ProtocolConnect {
            header: ProtocolCommandHeader {
                command: ProtocolCommand::Connect as u8,
                channel_id: 0, // Connect command always uses channel 0
                reliable_sequence_number: reliable_sequence_number.to_be(),
            },
            outgoing_peer_id: peer_id.to_be(),
            incoming_session_id: 0, // TODO: Generate session ID
            outgoing_session_id: 0, // TODO: Generate session ID
            mtu: crate::protocol::PROTOCOL_MAXIMUM_MTU as u32,
            window_size: PROTOCOL_MAXIMUM_WINDOW_SIZE as u32,
            channel_count: channel_count as u32,
            incoming_bandwidth: 0, // TODO: Implement bandwidth tracking
            outgoing_bandwidth: 0, // TODO: Implement bandwidth tracking
            packet_throttle_interval: 0, // TODO: Implement throttle
            packet_throttle_acceleration: 0, // TODO: Implement throttle
            packet_throttle_deceleration: 0, // TODO: Implement throttle
            connect_id: connect_id.to_be(),
            data: 0, // TODO: User data
        };

        // Manually construct the full packet with header for this special case
        let packet_header = ProtocolHeader {
            // For a new connection, the peer_id is special.
            peer_id: 0xFFFF_u16.to_be(),
            sent_time: sent_time_network.to_be(),
        };

        let mut full_packet_bytes = Vec::new();
        full_packet_bytes.extend_from_slice(bytemuck::bytes_of(&packet_header));
        full_packet_bytes.extend_from_slice(bytemuck::bytes_of(&connect_cmd));

        self.socket.send_to(&full_packet_bytes, addr)?;

        peer_ref.outgoing_reliable_sequence_number = reliable_sequence_number + 1;

        peer_ref.sent_reliable_commands.push_back(SentReliableCommand {
            command_data: Bytes::copy_from_slice(&full_packet_bytes),
            sent_time_local: Instant::now(),
            sent_time_network,
            retransmissions: 0,
            reliable_sequence_number,
        });

        Ok(peer_ref)
    }

    /// Sends a reliable packet to a specific peer on a given channel.
    pub fn send_reliable_packet(
        &mut self,
        peer_id: u16,
        channel_id: u8,
        data: &[u8],
    ) -> Result<(), EnetError> {
        let peer = self.peers.get_mut(&peer_id).ok_or(EnetError::InvalidPacketData("Peer not found"))?;

        let reliable_sequence_number = peer.outgoing_reliable_sequence_number;
        let sent_time_network = (Instant::now().elapsed().as_millis() % 65536) as u16;

        let send_cmd = ProtocolSendReliable {
            header: ProtocolCommandHeader {
                command: ProtocolCommand::SendReliable as u8,
                channel_id,
                reliable_sequence_number: reliable_sequence_number.to_be(),
            },
            data_length: (data.len() as u16).to_be(),
        };

        let packet_header = ProtocolHeader {
            peer_id: peer.id.to_be(),
            sent_time: sent_time_network.to_be(),
        };

        let mut full_packet_bytes = Vec::new();
        full_packet_bytes.extend_from_slice(bytemuck::bytes_of(&packet_header));
        full_packet_bytes.extend_from_slice(bytemuck::bytes_of(&send_cmd));
        full_packet_bytes.extend_from_slice(data);

        self.socket.send_to(&full_packet_bytes, peer.address)?;

        peer.outgoing_reliable_sequence_number = reliable_sequence_number + 1;

        peer.sent_reliable_commands.push_back(SentReliableCommand {
            command_data: Bytes::from(full_packet_bytes),
            sent_time_local: Instant::now(),
            sent_time_network,
            retransmissions: 0,
            reliable_sequence_number,
        });

        Ok(())
    }

    /// Sends an unreliable packet to a specific peer on a given channel.
    pub fn send_unreliable_packet(
        &mut self,
        peer_id: u16,
        channel_id: u8,
        data: &[u8],
    ) -> Result<(), EnetError> {
        let peer = self.peers.get_mut(&peer_id).ok_or(EnetError::InvalidPacketData("Peer not found"))?;

        let unreliable_sequence_number =
            peer.channels[channel_id as usize].outgoing_unreliable_sequence_number;
        let sent_time_network = (Instant::now().elapsed().as_millis() % 65536) as u16;

        let send_cmd = ProtocolSendUnreliable {
            header: ProtocolCommandHeader {
                command: ProtocolCommand::SendUnreliable as u8,
                channel_id,
                reliable_sequence_number: unreliable_sequence_number.to_be(), // Unreliable commands use reliable sequence numbers for ordering within channel
            },
            unreliable_sequence_number: 0, // TODO: Implement unreliable sequence numbers if needed
            data_length: (data.len() as u16).to_be(),
        };

        let packet_header = ProtocolHeader {
            peer_id: peer.id.to_be(),
            sent_time: sent_time_network.to_be(),
        };

        let mut full_packet_bytes = Vec::new();
        full_packet_bytes.extend_from_slice(bytemuck::bytes_of(&packet_header));
        full_packet_bytes.extend_from_slice(bytemuck::bytes_of(&send_cmd));
        full_packet_bytes.extend_from_slice(data);

        self.socket.send_to(&full_packet_bytes, peer.address)?;

        peer.channels[channel_id as usize].outgoing_unreliable_sequence_number = unreliable_sequence_number + 1;

        Ok(())
    }

    /// Sends an unsequenced packet to a specific peer on a given channel.
    pub fn send_unsequenced_packet(
        &mut self,
        peer_id: u16,
        channel_id: u8,
        data: &[u8],
    ) -> Result<(), EnetError> {
        let peer = self.peers.get_mut(&peer_id).ok_or(EnetError::InvalidPacketData("Peer not found"))?;
        let sent_time_network = (Instant::now().elapsed().as_millis() % 65536) as u16;

        let send_cmd = ProtocolSendUnsequenced {
            header: ProtocolCommandHeader {
                command: ProtocolCommand::SendUnsequenced as u8,
                channel_id,
                reliable_sequence_number: 0, // Unsequenced commands don't use reliable sequence numbers
            },
            unsequenced_group: 0, // TODO: Implement unsequenced groups if needed
            data_length: (data.len() as u16).to_be(),
        };

        let packet_header = ProtocolHeader {
            peer_id: peer.id.to_be(),
            sent_time: sent_time_network.to_be(),
        };

        let mut full_packet_bytes = Vec::new();
        full_packet_bytes.extend_from_slice(bytemuck::bytes_of(&packet_header));
        full_packet_bytes.extend_from_slice(bytemuck::bytes_of(&send_cmd));
        full_packet_bytes.extend_from_slice(data);

        self.socket.send_to(&full_packet_bytes, peer.address)?;

        Ok(())
    }

    /// Disconnects a peer from the host.
    pub fn disconnect(&mut self, peer_id: u16, data: u32) -> Result<(), EnetError> {
        if let Some(peer) = self.peers.get_mut(&peer_id) {
            peer.state = PeerState::Disconnecting;
            let sent_time_network = (Instant::now().elapsed().as_millis() % 65536) as u16;

            let disconnect_cmd = ProtocolDisconnect {
                header: ProtocolCommandHeader {
                    command: ProtocolCommand::Disconnect as u8,
                    channel_id: 0, // Disconnect command typically uses channel 0
                    reliable_sequence_number: 0, // Disconnect command is not reliable
                },
                data: data.to_be(),
            };

            let packet_header = ProtocolHeader {
                peer_id: peer.id.to_be(),
                sent_time: sent_time_network.to_be(),
            };

            let mut full_packet_bytes = Vec::new();
            full_packet_bytes.extend_from_slice(bytemuck::bytes_of(&packet_header));
            full_packet_bytes.extend_from_slice(bytemuck::bytes_of(&disconnect_cmd));

            self.socket.send_to(&full_packet_bytes, peer.address)?;
        }
        Ok(())
    }

    /// Services the host for incoming events.
    /// Returns `Some(Event)` if an event occurred, `None` otherwise.
    pub fn service(&mut self) -> Result<Option<Event>, EnetError> {
        // First, drain any pending events from the queue
        if let Some(event) = self.event_queue.pop_front() {
            return Ok(Some(event));
        }

        let mut buf = [0u8; 4096]; // Max MTU

        loop {
            match self.socket.recv_from(&mut buf) {
                Ok((len, remote_addr)) => {
                    if len < std::mem::size_of::<ProtocolHeader>() {
                        // Packet too small to contain a header
                        continue;
                    }

                    let header = match try_from_bytes::<ProtocolHeader>(&buf[0..std::mem::size_of::<ProtocolHeader>()]) {
                        Ok(h) => h,
                        Err(_) => {
                            warn!("Not enough bytes for ProtocolHeader");
                            continue;
                        }
                    };

                    let peer_id = u16::from_be(header.peer_id);
                    let sent_time = u16::from_be(header.sent_time);

                    trace!(
                        "Received packet from {}: peer_id={}, sent_time={}",
                        remote_addr, peer_id, sent_time
                    );

                    let mut current_offset = std::mem::size_of::<ProtocolHeader>();

                    while current_offset < len {
                        if len - current_offset < std::mem::size_of::<ProtocolCommandHeader>() {
                            warn!("Not enough bytes for command header");
                            break;
                        }

                        let cmd_header = match try_from_bytes::<ProtocolCommandHeader>(&buf[current_offset..]) {
                            Ok(h) => h,
                            Err(_) => {
                                warn!("Not enough bytes for command header");
                                break;
                            }
                        };

                        let command_type = cmd_header.command & PROTOCOL_COMMAND_MASK;
                        let reliable_sequence_number =
                            u16::from_be(cmd_header.reliable_sequence_number);

                        trace!(
                            "  Command: type={}, channel_id={}, reliable_sequence_number={}",
                            command_type, cmd_header.channel_id, reliable_sequence_number
                        );

                        match ProtocolCommand::try_from(command_type) {
                            Ok(ProtocolCommand::Acknowledge) => {
                                if len - current_offset < std::mem::size_of::<ProtocolAcknowledge>()
                                {
                                    warn!("Not enough bytes for Acknowledge command");
                                    break;
                                }
                                let cmd = match try_from_bytes::<ProtocolAcknowledge>(&buf[current_offset..]) {
                                    Ok(c) => c,
                                    Err(_) => {
                                        warn!("Not enough bytes for Acknowledge command");
                                        break;
                                    }
                                };
                                trace!(
                                    "    Acknowledge: received_reliable_sequence_number={}, received_sent_time={}",
                                    u16::from_be(cmd.received_reliable_sequence_number),
                                    u16::from_be(cmd.received_sent_time)
                                );

                                if let Some(peer) = self.peers.get_mut(&peer_id) {
                                    peer.handle_acknowledge(
                                        u16::from_be(cmd.received_reliable_sequence_number),
                                        u16::from_be(cmd.received_sent_time),
                                    );
                                }

                                current_offset += std::mem::size_of::<ProtocolAcknowledge>();
                            }
                            Ok(ProtocolCommand::Connect) => {
                                if len - current_offset < std::mem::size_of::<ProtocolConnect>() {
                                    warn!("Not enough bytes for Connect command");
                                    break;
                                }
                                let cmd = match try_from_bytes::<ProtocolConnect>(&buf[current_offset..]) {
                                    Ok(c) => c,
                                    Err(_) => {
                                        warn!("Not enough bytes for Connect command");
                                        break;
                                    }
                                };
                                info!(
                                    "Incoming connection from new peer: outgoing_peer_id={}, mtu={}, connect_id={}",
                                    u16::from_be(cmd.outgoing_peer_id),
                                    u32::from_be(cmd.mtu),
                                    u32::from_be(cmd.connect_id)
                                );

                                // Create and initialize new peer
                                let outgoing_peer_id = self.next_peer_id;
                                self.next_peer_id += 1;

                                let mut new_peer =
                                    Peer::new(outgoing_peer_id, remote_addr);
                                new_peer.state = PeerState::AcknowledgingConnect;
                                new_peer.initialize_channels(u32::from_be(cmd.channel_count) as u8);
                                new_peer.connect_id = u32::from_be(cmd.connect_id);

                                // Send VerifyConnect back to the client
                                let reliable_sequence_number = new_peer.outgoing_reliable_sequence_number;
                                let sent_time_network = (Instant::now().elapsed().as_millis() % 65536) as u16;

                                let verify_cmd = ProtocolVerifyConnect {
                                    header: ProtocolCommandHeader {
                                        command: ProtocolCommand::VerifyConnect as u8,
                                        channel_id: 0,
                                        reliable_sequence_number: reliable_sequence_number.to_be(),
                                    },
                                    outgoing_peer_id: outgoing_peer_id.to_be(),
                                    incoming_session_id: 0, // TODO: Generate session ID
                                    outgoing_session_id: 0, // TODO: Generate session ID
                                    mtu: u32::from_be(cmd.mtu),
                                    window_size: u32::from_be(cmd.window_size),
                                    channel_count: u32::from_be(cmd.channel_count),
                                    incoming_bandwidth: u32::from_be(cmd.incoming_bandwidth),
                                    outgoing_bandwidth: u32::from_be(cmd.outgoing_bandwidth),
                                    packet_throttle_interval: u32::from_be(cmd.packet_throttle_interval),
                                    packet_throttle_acceleration: u32::from_be(cmd.packet_throttle_acceleration),
                                    packet_throttle_deceleration: u32::from_be(cmd.packet_throttle_deceleration),
                                    connect_id: cmd.connect_id, // Echo the connect_id
                                };

                                let packet_header = ProtocolHeader {
                                    peer_id: cmd.outgoing_peer_id, // Send back the client's peer id
                                    sent_time: sent_time_network.to_be(),
                                };

                                let mut full_packet_bytes = Vec::new();
                                full_packet_bytes.extend_from_slice(unsafe { std::slice::from_raw_parts(&packet_header as *const _ as *const u8, std::mem::size_of::<ProtocolHeader>()) });
                                full_packet_bytes.extend_from_slice(unsafe { std::slice::from_raw_parts(&verify_cmd as *const _ as *const u8, std::mem::size_of::<ProtocolVerifyConnect>()) });

                                self.socket.send_to(&full_packet_bytes, new_peer.address)?;

                                new_peer.outgoing_reliable_sequence_number = reliable_sequence_number + 1;
                                new_peer.sent_reliable_commands.push_back(SentReliableCommand {
                                    command_data: Bytes::copy_from_slice(&full_packet_bytes),
                                    sent_time_local: Instant::now(),
                                    sent_time_network,
                                    retransmissions: 0,
                                    reliable_sequence_number,
                                });

                                self.peers.insert(outgoing_peer_id, new_peer);

                                // Enqueue Connect event for the server application
                                self.event_queue.push_back(Event::Connect { peer_id: outgoing_peer_id });

                                current_offset += std::mem::size_of::<ProtocolConnect>();
                            }
                            Ok(ProtocolCommand::VerifyConnect) => {
                                if len - current_offset < std::mem::size_of::<ProtocolVerifyConnect>()
                                {
                                    warn!("Not enough bytes for VerifyConnect command");
                                    break;
                                }
                                let cmd = match try_from_bytes::<ProtocolVerifyConnect>(&buf[current_offset..]) {
                                    Ok(c) => c,
                                    Err(_) => {
                                        warn!("Not enough bytes for VerifyConnect command");
                                        break;
                                    }
                                };
                                trace!(
                                    "    VerifyConnect: outgoing_peer_id={}, mtu={}, connect_id={}",
                                    u16::from_be(cmd.outgoing_peer_id),
                                    u32::from_be(cmd.mtu),
                                    u32::from_be(cmd.connect_id)
                                );

                                if let Some(peer) =
                                    self.peers.get_mut(&u16::from_be(cmd.outgoing_peer_id))
                                {
                                    if peer.state != PeerState::ConnectionPending {
                                        warn!("Received VerifyConnect for peer {} not in ConnectionPending state", peer.id);
                                        break;
                                    }

                                    let connect_id = u32::from_be(cmd.connect_id);
                                    if peer.connect_id != connect_id {
                                        warn!("Received VerifyConnect with mismatched connect_id. Expected {}, got {}.", peer.connect_id, connect_id);
                                        break;
                                    }

                                    peer.state = PeerState::Connected;
                                    peer.initialize_channels(
                                        u32::from_be(cmd.channel_count) as u8
                                    );
                                    info!("    Peer {} connected successfully.", peer.id);
                                    // Enqueue Connect event (for client side)
                                    self.event_queue.push_back(Event::Connect { peer_id: peer.id });
                                }

                                current_offset += std::mem::size_of::<ProtocolVerifyConnect>();
                            }
                            Ok(ProtocolCommand::Disconnect) => {
                                if len - current_offset < std::mem::size_of::<ProtocolDisconnect>() {
                                    warn!("Not enough bytes for Disconnect command");
                                    break;
                                }
                                let cmd = match try_from_bytes::<ProtocolDisconnect>(&buf[current_offset..]) {
                                    Ok(c) => c,
                                    Err(_) => {
                                        warn!("Not enough bytes for Disconnect command");
                                        break;
                                    }
                                };
                                info!("    Disconnect: data={}", u32::from_be(cmd.data));

                                if let Some(peer) = self.peers.get_mut(&peer_id) {
                                    peer.state = PeerState::Disconnected;
                                    // Enqueue Disconnect event
                                    self.event_queue.push_back(Event::Disconnect { peer_id: peer.id });
                                }

                                current_offset += std::mem::size_of::<ProtocolDisconnect>();
                            }
                            Ok(ProtocolCommand::Ping) => {
                                if len - current_offset < std::mem::size_of::<ProtocolPing>() {
                                    warn!("Not enough bytes for Ping command");
                                    break;
                                }
                                let _cmd = match try_from_bytes::<ProtocolPing>(&buf[current_offset..]) {
                                    Ok(c) => c,
                                    Err(_) => {
                                        warn!("Not enough bytes for Ping command");
                                        break;
                                    }
                                };
                                trace!("    Ping: received");
                                // Respond with a Ping command
                                let ping_response = ProtocolPing {
                                    header: ProtocolCommandHeader {
                                        command: ProtocolCommand::Ping as u8,
                                        channel_id: cmd_header.channel_id,
                                        reliable_sequence_number: reliable_sequence_number.to_be(),
                                    },
                                };
                                Host::send_command(&self.socket, &ping_response, None, remote_addr)?;
                                current_offset += std::mem::size_of::<ProtocolPing>();
                            }
                            Ok(ProtocolCommand::SendReliable) => {
                                if len - current_offset < std::mem::size_of::<ProtocolSendReliable>()
                                {
                                    warn!("Not enough bytes for SendReliable command");
                                    break;
                                }
                                let cmd = match try_from_bytes::<ProtocolSendReliable>(&buf[current_offset..]) {
                                    Ok(c) => c,
                                    Err(_) => {
                                        warn!("Not enough bytes for SendReliable command");
                                        break;
                                    }
                                };
                                trace!("    SendReliable: data_length={}", u16::from_be(cmd.data_length));
                                // Enqueue Receive event
                                let data_start =
                                    current_offset + std::mem::size_of::<ProtocolSendReliable>();
                                let data_end =
                                    data_start + u16::from_be(cmd.data_length) as usize;
                                if data_end <= len {
                                    if let Some(peer) = self.peers.get_mut(&peer_id) {
                                        peer.handle_incoming_data(
                                            cmd_header.channel_id,
                                            reliable_sequence_number,
                                            Bytes::copy_from_slice(&buf[data_start..data_end]),
                                        );

                                        // Generate Acknowledge command and queue it
                                        let ack_packet = ProtocolAcknowledge {
                                            header: ProtocolCommandHeader {
                                                command: ProtocolCommand::Acknowledge as u8,
                                                channel_id: cmd_header.channel_id,
                                                reliable_sequence_number: reliable_sequence_number
                                                    .to_be(),
                                            },
                                            received_reliable_sequence_number: reliable_sequence_number
                                                .to_be(),
                                            received_sent_time: sent_time.to_be(),
                                        };
                                        self.acknowledgements_to_send
                                            .push_back((ack_packet, remote_addr));
                                    }
                                    self.event_queue.push_back(Event::Receive {
                                        peer_id,
                                        channel_id: cmd_header.channel_id,
                                        data: Bytes::copy_from_slice(&buf[data_start..data_end]),
                                    });
                                }
                                current_offset += std::mem::size_of::<ProtocolSendReliable>()
                                    + u16::from_be(cmd.data_length) as usize;
                            }
                            Ok(ProtocolCommand::SendUnreliable) => {
                                if len - current_offset
                                    < std::mem::size_of::<ProtocolSendUnreliable>()
                                {
                                    warn!("Not enough bytes for SendUnreliable command");
                                    break;
                                }
                                let cmd = match try_from_bytes::<ProtocolSendUnreliable>(&buf[current_offset..]) {
                                    Ok(c) => c,
                                    Err(_) => {
                                        warn!("Not enough bytes for SendUnreliable command");
                                        break;
                                    }
                                };
                                trace!(
                                    "    SendUnreliable: unreliable_sequence_number={}, data_length={}",
                                    u16::from_be(cmd.unreliable_sequence_number),
                                    u16::from_be(cmd.data_length)
                                );
                                // Enqueue Receive event
                                let data_start = current_offset
                                    + std::mem::size_of::<ProtocolSendUnreliable>();
                                let data_end =
                                    data_start + u16::from_be(cmd.data_length) as usize;
                                if data_end <= len {
                                    if let Some(peer) = self.peers.get_mut(&peer_id) {
                                        peer.handle_incoming_data(
                                            cmd_header.channel_id,
                                            reliable_sequence_number,
                                            Bytes::copy_from_slice(&buf[data_start..data_end]),
                                        );
                                    }
                                    self.event_queue.push_back(Event::Receive {
                                        peer_id,
                                        channel_id: cmd_header.channel_id,
                                        data: Bytes::copy_from_slice(&buf[data_start..data_end]),
                                    });
                                }
                                current_offset += std::mem::size_of::<ProtocolSendUnreliable>()
                                    + u16::from_be(cmd.data_length) as usize;
                            }
                            Ok(ProtocolCommand::SendUnsequenced) => {
                                if len - current_offset
                                    < std::mem::size_of::<ProtocolSendUnsequenced>()
                                {
                                    warn!("Not enough bytes for SendUnsequenced command");
                                    break;
                                }
                                let cmd = match try_from_bytes::<ProtocolSendUnsequenced>(&buf[current_offset..]) {
                                    Ok(c) => c,
                                    Err(_) => {
                                        warn!("Not enough bytes for SendUnsequenced command");
                                        break;
                                    }
                                };
                                trace!(
                                    "    SendUnsequenced: unsequenced_group={}, data_length={}",
                                    u16::from_be(cmd.unsequenced_group),
                                    u16::from_be(cmd.data_length)
                                );
                                // Enqueue Receive event
                                let data_start = current_offset
                                    + std::mem::size_of::<ProtocolSendUnsequenced>();
                                let data_end =
                                    data_start + u16::from_be(cmd.data_length) as usize;
                                if data_end <= len {
                                    if let Some(peer) = self.peers.get_mut(&peer_id) {
                                        // Unsequenced commands don't use reliable_sequence_number for ordering
                                        peer.handle_incoming_data(
                                            cmd_header.channel_id,
                                            0,
                                            Bytes::copy_from_slice(&buf[data_start..data_end]),
                                        );
                                    }
                                    self.event_queue.push_back(Event::Receive {
                                        peer_id,
                                        channel_id: cmd_header.channel_id,
                                        data: Bytes::copy_from_slice(&buf[data_start..data_end]),
                                    });
                                }
                                current_offset += std::mem::size_of::<ProtocolSendUnsequenced>()
                                    + u16::from_be(cmd.data_length) as usize;
                            }
                            Ok(ProtocolCommand::SendFragment) => {
                                if len - current_offset < std::mem::size_of::<ProtocolSendFragment>() {
                                    warn!("Not enough bytes for SendFragment command");
                                    break;
                                }
                                let cmd = match try_from_bytes::<ProtocolSendFragment>(&buf[current_offset..]) {
                                    Ok(c) => c,
                                    Err(_) => {
                                        warn!("Not enough bytes for SendFragment command");
                                        break;
                                    }
                                };
                                trace!(
                                    "    SendFragment: start_sequence_number={}, data_length={}, fragment_count={}, fragment_number={}, total_length={}, fragment_offset={}",
                                    u16::from_be(cmd.start_sequence_number),
                                    u16::from_be(cmd.data_length),
                                    u32::from_be(cmd.fragment_count),
                                    u32::from_be(cmd.fragment_number),
                                    u32::from_be(cmd.total_length),
                                    u32::from_be(cmd.fragment_offset)
                                );
                                // Enqueue Receive event if reassembled
                                let data_start =
                                    current_offset + std::mem::size_of::<ProtocolSendFragment>();
                                let data_end =
                                    data_start + u16::from_be(cmd.data_length) as usize;
                                if data_end <= len {
                                    if let Some(peer) = self.peers.get_mut(&peer_id) {
                                        if let Some((channel_id, reassembled_data)) =
                                            peer.handle_incoming_fragment(
                                                cmd_header.channel_id,
                                                u16::from_be(cmd.start_sequence_number),
                                                u16::from_be(cmd.data_length),
                                                u32::from_be(cmd.fragment_count),
                                                u32::from_be(cmd.fragment_number),
                                                u32::from_be(cmd.total_length),
                                                u32::from_be(cmd.fragment_offset),
                                                Bytes::copy_from_slice(&buf[data_start..data_end]),
                                            )
                                        {
                                            // For reliable fragments, pass to handle_incoming_data for sequencing
                                            peer.handle_incoming_data(
                                                channel_id,
                                                u16::from_be(cmd.start_sequence_number),
                                                reassembled_data,
                                            );
                                        }
                                    }
                                }
                                current_offset += std::mem::size_of::<ProtocolSendFragment>()
                                    + u16::from_be(cmd.data_length) as usize;
                            }
                            Ok(ProtocolCommand::BandwidthLimit) => {
                                if len - current_offset
                                    < std::mem::size_of::<ProtocolBandwidthLimit>()
                                {
                                    warn!("Not enough bytes for BandwidthLimit command");
                                    break;
                                }
                                let cmd = match try_from_bytes::<ProtocolBandwidthLimit>(&buf[current_offset..]) {
                                    Ok(c) => c,
                                    Err(_) => {
                                        warn!("Not enough bytes for BandwidthLimit command");
                                        break;
                                    }
                                };
                                trace!(
                                    "    BandwidthLimit: incoming_bandwidth={}, outgoing_bandwidth={}",
                                    u32::from_be(cmd.incoming_bandwidth),
                                    u32::from_be(cmd.outgoing_bandwidth)
                                );
                                if let Some(peer) = self.peers.get_mut(&peer_id) {
                                    peer.update_bandwidth_limits(
                                        u32::from_be(cmd.incoming_bandwidth),
                                        u32::from_be(cmd.outgoing_bandwidth),
                                    );
                                }
                                current_offset += std::mem::size_of::<ProtocolBandwidthLimit>();
                            }
                            Ok(ProtocolCommand::ThrottleConfigure) => {
                                if len - current_offset
                                    < std::mem::size_of::<ProtocolThrottleConfigure>()
                                {
                                    warn!("Not enough bytes for ThrottleConfigure command");
                                    break;
                                }
                                let cmd = match try_from_bytes::<ProtocolThrottleConfigure>(&buf[current_offset..]) {
                                    Ok(c) => c,
                                    Err(_) => {
                                        warn!("Not enough bytes for ThrottleConfigure command");
                                        break;
                                    }
                                };
                                trace!(
                                    "    ThrottleConfigure: packet_throttle_interval={}, packet_throttle_acceleration={}, packet_throttle_deceleration={}",
                                    u32::from_be(cmd.packet_throttle_interval),
                                    u32::from_be(cmd.packet_throttle_acceleration),
                                    u32::from_be(cmd.packet_throttle_deceleration)
                                );
                                if let Some(peer) = self.peers.get_mut(&peer_id) {
                                    peer.configure_throttle(
                                        u32::from_be(cmd.packet_throttle_interval),
                                        u32::from_be(cmd.packet_throttle_acceleration),
                                        u32::from_be(cmd.packet_throttle_deceleration),
                                    );
                                }
                                current_offset += std::mem::size_of::<ProtocolThrottleConfigure>();
                            }
                            Ok(ProtocolCommand::SendUnreliableFragment) => {
                                if len - current_offset
                                    < std::mem::size_of::<ProtocolSendUnreliableFragment>()
                                {
                                    warn!("Not enough bytes for SendUnreliableFragment command");
                                    break;
                                }
                                let cmd = match try_from_bytes::<ProtocolSendUnreliableFragment>(&buf[current_offset..]) {
                                    Ok(c) => c,
                                    Err(_) => {
                                        warn!("Not enough bytes for SendUnreliableFragment command");
                                        break;
                                    }
                                };
                                trace!(
                                    "    SendUnreliableFragment: unreliable_sequence_number={}, data_length={}, fragment_count={}, fragment_number={}, total_length={}, fragment_offset={}",
                                    u16::from_be(cmd.unreliable_sequence_number),
                                    u16::from_be(cmd.data_length),
                                    u32::from_be(cmd.fragment_count),
                                    u32::from_be(cmd.fragment_number),
                                    u32::from_be(cmd.total_length),
                                    u32::from_be(cmd.fragment_offset)
                                );
                                // Enqueue Receive event if reassembled
                                let data_start = current_offset
                                    + std::mem::size_of::<ProtocolSendUnreliableFragment>();
                                let data_end =
                                    data_start + u16::from_be(cmd.data_length) as usize;
                                if data_end <= len {
                                    if let Some(peer) = self.peers.get_mut(&peer_id) {
                                        if let Some((channel_id, reassembled_data)) =
                                            peer.handle_incoming_fragment(
                                                cmd_header.channel_id,
                                                u16::from_be(cmd.unreliable_sequence_number), // Use unreliable_sequence_number as start_sequence_number
                                                u16::from_be(cmd.data_length),
                                                u32::from_be(cmd.fragment_count),
                                                u32::from_be(cmd.fragment_number),
                                                u32::from_be(cmd.total_length),
                                                u32::from_be(cmd.fragment_offset),
                                                Bytes::copy_from_slice(&buf[data_start..data_end]),
                                            )
                                        {
                                            // For unreliable fragments, directly enqueue Receive event
                                            self.event_queue.push_back(Event::Receive {
                                                peer_id,
                                                channel_id,
                                                data: reassembled_data,
                                            });
                                        }
                                    }
                                }
                                current_offset +=
                                    std::mem::size_of::<ProtocolSendUnreliableFragment>()
                                        + u16::from_be(cmd.data_length) as usize;
                            }
                            Err(_) | Ok(ProtocolCommand::None) => {
                                warn!("  Unknown or None command type: {}", command_type);
                                // Advance by command header size for unknown commands
                                current_offset += std::mem::size_of::<ProtocolCommandHeader>();
                            }
                        }
                    }
                }
                Err(e) => {
                    if let EnetError::Io(io_err) = e {
                        if io_err.kind() == std::io::ErrorKind::WouldBlock {
                            break;
                        } else {
                            return Err(io_err.into());
                        }
                    } else {
                        return Err(e);
                    }
                }
            }
        }

        // Send queued acknowledgements
        while let Some((ack_packet, target_addr)) = self.acknowledgements_to_send.pop_front() {
            let ack_bytes = bytemuck::bytes_of(&ack_packet);
            self.socket.send_to(ack_bytes, target_addr)?;
        }

        // Retransmit reliable commands
        for peer in self.peers.values_mut() {
            let mut retransmit_indices = Vec::new();
            for (i, cmd) in peer.sent_reliable_commands.iter().enumerate() {
                if cmd.sent_time_local.elapsed() > peer.retransmission_timeout {
                    retransmit_indices.push(i);
                }
            }

            // Retransmit in reverse order to avoid issues with VecDeque indexing after removal
            for i in retransmit_indices.into_iter().rev() {
                if let Some(cmd) = peer.sent_reliable_commands.get_mut(i) {
                    debug!(
                        "Retransmitting reliable command for peer {} seq {} (timeout: {:?})",
                        peer.id, cmd.reliable_sequence_number, peer.retransmission_timeout
                    );
                    // Re-send the actual command data
                    self.socket.send_to(&cmd.command_data, peer.address)?;

                    // Update sent_time_local and increment retransmissions
                    cmd.sent_time_local = Instant::now();
                    cmd.retransmissions += 1;
                }
            }
        }

        // Send periodic pings
        if self.last_ping_time.elapsed() >= self.ping_interval {
            for peer in self.peers.values_mut() {
                let ping_command = ProtocolPing {
                    header: ProtocolCommandHeader {
                        command: ProtocolCommand::Ping as u8,
                        channel_id: 0, // Ping commands typically use channel 0
                        reliable_sequence_number: 0, // Ping commands are not reliable
                    },
                };
                Host::send_command(&self.socket, &ping_command, None, peer.address)?;
            }
            self.last_ping_time = Instant::now();
        }

        Ok(None)
    }

    /// Sets the bandwidth limits for all peers on the host.
    pub fn bandwidth_limit(&mut self, incoming_bandwidth: u32, outgoing_bandwidth: u32) {
        for peer in self.peers.values_mut() {
            peer.incoming_bandwidth = incoming_bandwidth;
            peer.outgoing_bandwidth = outgoing_bandwidth;

            let reliable_sequence_number = peer.outgoing_reliable_sequence_number;
            let sent_time_network = (Instant::now().elapsed().as_millis() % 65536) as u16;

            let bandwidth_limit_cmd = ProtocolBandwidthLimit {
                header: ProtocolCommandHeader {
                    command: ProtocolCommand::BandwidthLimit as u8,
                    channel_id: 0, // Typically sent on channel 0
                    reliable_sequence_number: reliable_sequence_number.to_be(),
                },
                incoming_bandwidth: incoming_bandwidth.to_be(),
                outgoing_bandwidth: outgoing_bandwidth.to_be(),
            };

            let packet_bytes = Host::send_command(
                &self.socket,
                &bandwidth_limit_cmd,
                None,
                peer.address,
            ).unwrap(); // Should we handle this error?

            peer.outgoing_reliable_sequence_number = reliable_sequence_number + 1;
            peer.sent_reliable_commands.push_back(SentReliableCommand {
                command_data: Bytes::copy_from_slice(&packet_bytes),
                sent_time_local: Instant::now(),
                sent_time_network,
                retransmissions: 0,
                reliable_sequence_number,
            });
        }
    }

    /// Configures the packet throttle for a specific peer.
    pub fn throttle_configure(
        &mut self,
        peer_id: u16,
        interval: u32,
        acceleration: u32,
        deceleration: u32,
    ) -> Result<(), EnetError> {
        let peer = self.peers.get_mut(&peer_id).ok_or(EnetError::InvalidPacketData("Peer not found"))?;

        peer.packet_throttle_interval = interval;
        peer.packet_throttle_acceleration = acceleration;
        peer.packet_throttle_deceleration = deceleration;

        let reliable_sequence_number = peer.outgoing_reliable_sequence_number;
        let sent_time_network = (Instant::now().elapsed().as_millis() % 65536) as u16;

        let throttle_cmd = ProtocolThrottleConfigure {
            header: ProtocolCommandHeader {
                command: ProtocolCommand::ThrottleConfigure as u8,
                channel_id: 0, // Typically sent on channel 0
                reliable_sequence_number: reliable_sequence_number.to_be(),
            },
            packet_throttle_interval: interval.to_be(),
            packet_throttle_acceleration: acceleration.to_be(),
            packet_throttle_deceleration: deceleration.to_be(),
        };

        let packet_bytes = Host::send_command(
            &self.socket,
            &throttle_cmd,
            None,
            peer.address,
        )?;

        peer.outgoing_reliable_sequence_number = reliable_sequence_number + 1;
        peer.sent_reliable_commands.push_back(SentReliableCommand {
            command_data: Bytes::copy_from_slice(&packet_bytes),
            sent_time_local: Instant::now(),
            sent_time_network,
            retransmissions: 0,
            reliable_sequence_number,
        });

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::peer::Peer;
    use std::net::SocketAddr;
    use std::str::FromStr;

    #[test]
    fn test_bandwidth_limit_queues_command() {
        let addr = SocketAddr::from_str("127.0.0.1:0").unwrap();
        let mut host = Host::new(addr).unwrap();

        let peer_addr = SocketAddr::from_str("127.0.0.1:1234").unwrap();
        let peer = Peer::new(1, peer_addr);
        host.peers.insert(1, peer);

        host.bandwidth_limit(1000, 2000);

        let peer = host.peers.get(&1).unwrap();
        assert_eq!(peer.sent_reliable_commands.len(), 1);
        let sent_cmd = &peer.sent_reliable_commands[0];
        assert_eq!(sent_cmd.command_data.len(), std::mem::size_of::<ProtocolBandwidthLimit>());
    }

    #[test]
    fn test_throttle_configure_queues_command() {
        let addr = SocketAddr::from_str("127.0.0.1:0").unwrap();
        let mut host = Host::new(addr).unwrap();

        let peer_addr = SocketAddr::from_str("127.0.0.1:1234").unwrap();
        let peer = Peer::new(1, peer_addr);
        host.peers.insert(1, peer);

        host.throttle_configure(1, 100, 2, 3).unwrap();

        let peer = host.peers.get(&1).unwrap();
        assert_eq!(peer.sent_reliable_commands.len(), 1);
        let sent_cmd = &peer.sent_reliable_commands[0];
        assert_eq!(sent_cmd.command_data.len(), std::mem::size_of::<ProtocolThrottleConfigure>());
    }
}

