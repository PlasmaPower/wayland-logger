use eyre::{bail, Error};
use std::io::Write;

#[derive(Debug, PartialEq, Eq, Clone, Copy, Hash)]
pub struct WaylandHeader {
    pub object_id: u32,
    pub opcode: u16,
    pub message_length: u16,
}

impl WaylandHeader {
    const SIZE: usize = 4 + 2 + 2;
}

impl From<[u8; WaylandHeader::SIZE]> for WaylandHeader {
    fn from(value: [u8; WaylandHeader::SIZE]) -> Self {
        let object_id = u32::from_ne_bytes(value[..4].try_into().unwrap());
        let opcode = u16::from_ne_bytes(value[4..6].try_into().unwrap());
        let message_length = u16::from_ne_bytes(value[6..].try_into().unwrap());
        Self {
            object_id,
            opcode,
            message_length,
        }
    }
}

impl Into<[u8; WaylandHeader::SIZE]> for WaylandHeader {
    fn into(self) -> [u8; WaylandHeader::SIZE] {
        let mut out = [0u8; WaylandHeader::SIZE];
        out[..4].copy_from_slice(&self.object_id.to_ne_bytes());
        out[4..6].copy_from_slice(&self.opcode.to_ne_bytes());
        out[6..].copy_from_slice(&self.message_length.to_ne_bytes());
        out
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub struct WaylandMessage {
    pub header: WaylandHeader,
    pub arguments: Vec<u8>,
}

impl TryFrom<&[u8]> for WaylandMessage {
    type Error = Error;

    fn try_from(data: &[u8]) -> std::result::Result<Self, Self::Error> {
        if data.len() < WaylandHeader::SIZE {
            bail!(
                "wayland message length {} is less than header length {}",
                data.len(),
                WaylandHeader::SIZE,
            );
        }
        let header_data: [u8; WaylandHeader::SIZE] =
            data[..WaylandHeader::SIZE].try_into().unwrap();
        let header = WaylandHeader::from(header_data);
        let message_length = usize::from(header.message_length);
        if message_length < WaylandHeader::SIZE {
            bail!(
                "wayland message length value from header {message_length} is less than header length {} (received message length {})",
                WaylandHeader::SIZE,
                data.len(),
            );
        }
        if data.len() < message_length {
            bail!(
                "wayland received message length {} is less than message length value from header {message_length}",
                data.len(),
            );
        }
        Ok(WaylandMessage {
            header,
            arguments: data[WaylandHeader::SIZE..header.message_length.into()].to_vec(),
        })
    }
}
