//! Pure-Rust virtual USB CD-ROM (ISO image) over one SPICE usbredir channel.
//!
//! Emulates a read-only USB 2.0 Mass Storage Bulk-Only Transport (BBB) optical
//! drive implementing SCSI SPC/MMC commands (`INQUIRY`, `TEST UNIT READY`,
//! `REQUEST SENSE`, `READ CAPACITY(10)`, `READ TOC/PMA/ATIP`, `READ(10)`,
//! `READ(12)`, `GET CONFIGURATION`, `GET EVENT STATUS NOTIFICATION`,
//! `MODE SENSE(6)/(10)`, `READ DISC INFORMATION`, `MECHANISM STATUS`,
//! `PREVENT ALLOW MEDIUM REMOVAL`, `START STOP UNIT`).

use std::collections::VecDeque;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use oxide_spice_client::{UsbRedirChannel, UsbRedirSendError};
use oxide_spice_protocol::{
    USBREDIR_PACKET_HELLO, UsbRedirCapabilities, UsbRedirPacket, UsbRedirStreamDecoder,
    encode_usbredir_hello, encode_usbredir_packet, usbredir_capability,
};
use tokio::sync::watch;

/// CD-ROM sector size in bytes (Mode 1 data sector).
pub const CDROM_SECTOR_BYTES: u64 = 2048;

// usbredir packet types (usbredirproto.h)
const USB_REDIR_DEVICE_CONNECT: u32 = 1;
const USB_REDIR_DEVICE_DISCONNECT: u32 = 2;
const USB_REDIR_RESET: u32 = 3;
const USB_REDIR_INTERFACE_INFO: u32 = 4;
const USB_REDIR_EP_INFO: u32 = 5;
const USB_REDIR_SET_CONFIGURATION: u32 = 6;
const USB_REDIR_GET_CONFIGURATION: u32 = 7;
const USB_REDIR_CONFIGURATION_STATUS: u32 = 8;
const USB_REDIR_SET_ALT_SETTING: u32 = 9;
const USB_REDIR_GET_ALT_SETTING: u32 = 10;
const USB_REDIR_ALT_SETTING_STATUS: u32 = 11;
const USB_REDIR_CANCEL_DATA_PACKET: u32 = 21;
const USB_REDIR_FILTER_REJECT: u32 = 22;
const USB_REDIR_FILTER_FILTER: u32 = 23;
const USB_REDIR_DEVICE_DISCONNECT_ACK: u32 = 24;
const USB_REDIR_CONTROL_PACKET: u32 = 100;
const USB_REDIR_BULK_PACKET: u32 = 101;

// usbredir status codes (usbredirproto.h)
const USB_REDIR_SUCCESS: u8 = 0;
const USB_REDIR_STALL: u8 = 4;

// usbredir speed & endpoint types
const USB_REDIR_SPEED_HIGH: u8 = 2;
const USB_REDIR_TYPE_CONTROL: u8 = 0;
const USB_REDIR_TYPE_BULK: u8 = 2;
const USB_REDIR_TYPE_INVALID: u8 = 255;

// Virtual CD-ROM USB identity (QEMU / Red Hat virtual optical drive)
const VIRTUAL_CDROM_VENDOR_ID: u16 = 0x1b36;
const VIRTUAL_CDROM_PRODUCT_ID: u16 = 0x000d;
const VIRTUAL_CDROM_BCD_DEVICE: u16 = 0x0100;

const EP_BULK_OUT: u8 = 0x01;
const EP_BULK_IN: u8 = 0x81;

// Bulk-Only Transport signatures
const CBW_SIGNATURE: u32 = 0x4342_5355; // "USBC"
const CSW_SIGNATURE: u32 = 0x5342_5355; // "USBS"
const CSW_STATUS_PASSED: u8 = 0;
const CSW_STATUS_FAILED: u8 = 1;

// SCSI opcodes
const SCSI_TEST_UNIT_READY: u8 = 0x00;
const SCSI_REQUEST_SENSE: u8 = 0x03;
const SCSI_INQUIRY: u8 = 0x12;
const SCSI_MODE_SENSE_6: u8 = 0x1A;
const SCSI_START_STOP_UNIT: u8 = 0x1B;
const SCSI_PREVENT_ALLOW_MEDIUM_REMOVAL: u8 = 0x1E;
const SCSI_READ_CAPACITY_10: u8 = 0x25;
const SCSI_READ_10: u8 = 0x28;
const SCSI_READ_TOC: u8 = 0x43;
const SCSI_GET_CONFIGURATION: u8 = 0x46;
const SCSI_GET_EVENT_STATUS_NOTIFICATION: u8 = 0x4A;
const SCSI_READ_DISC_INFORMATION: u8 = 0x51;
const SCSI_MODE_SENSE_10: u8 = 0x5A;
const SCSI_READ_12: u8 = 0xA8;
const SCSI_MECHANISM_STATUS: u8 = 0xBD;

/// Errors returned by virtual CD-ROM setup or execution.
#[derive(Debug, thiserror::Error)]
pub enum VirtualCdromError {
    #[error("ISO image is not a readable regular file: {0}")]
    InvalidImage(String),
    #[error("ISO image is empty")]
    EmptyImage,
    #[error("ISO image exceeds 32-bit CD-ROM LBA limit")]
    ImageTooLarge,
    #[error("virtual CD-ROM I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("usbredir protocol error: {0}")]
    Protocol(String),
    #[error("usbredir channel failed: {0}")]
    Transport(#[from] UsbRedirSendError),
}

/// Sense data returned by `REQUEST SENSE`.
#[derive(Debug, Clone, Copy, Default)]
struct ScsiSense {
    key: u8,
    asc: u8,
    ascq: u8,
}

impl ScsiSense {
    const NONE: Self = Self {
        key: 0x00,
        asc: 0x00,
        ascq: 0x00,
    };
    const UNIT_ATTENTION_MEDIA_CHANGED: Self = Self {
        key: 0x06,
        asc: 0x28,
        ascq: 0x00,
    };
    const ILLEGAL_REQUEST_INVALID_OPCODE: Self = Self {
        key: 0x05,
        asc: 0x20,
        ascq: 0x00,
    };
    const ILLEGAL_REQUEST_LBA_OUT_OF_RANGE: Self = Self {
        key: 0x05,
        asc: 0x21,
        ascq: 0x00,
    };
    const ILLEGAL_REQUEST_INVALID_FIELD: Self = Self {
        key: 0x05,
        asc: 0x24,
        ascq: 0x00,
    };
    const NOT_READY_MEDIUM_NOT_PRESENT: Self = Self {
        key: 0x02,
        asc: 0x3A,
        ascq: 0x00,
    };

    fn to_fixed_bytes(self) -> [u8; 18] {
        let mut out = [0u8; 18];
        out[0] = 0x70; // Current errors, fixed format
        out[2] = self.key & 0x0F;
        out[7] = 10; // Additional sense length
        out[12] = self.asc;
        out[13] = self.ascq;
        out
    }
}

/// Pure-Rust virtual USB CD-ROM device state machine.
pub(crate) struct VirtualCdromDevice {
    file: File,
    byte_len: u64,
    sector_count: u32,
    media_present: bool,
    unit_attention: bool,
    sense: ScsiSense,
    pending_in_data: VecDeque<u8>,
    pending_csw: Option<[u8; 13]>,
    configuration: u8,
    alt_setting: u8,
}

impl VirtualCdromDevice {
    /// Opens a local ISO image as a read-only virtual CD-ROM.
    pub(crate) fn open(path: impl AsRef<Path>) -> Result<Self, VirtualCdromError> {
        let path = path.as_ref();
        let metadata = std::fs::metadata(path)
            .map_err(|err| VirtualCdromError::InvalidImage(format!("{}: {err}", path.display())))?;
        if !metadata.is_file() {
            return Err(VirtualCdromError::InvalidImage(format!(
                "{} is not a regular file",
                path.display()
            )));
        }
        let byte_len = metadata.len();
        if byte_len == 0 {
            return Err(VirtualCdromError::EmptyImage);
        }
        let sectors = byte_len.div_ceil(CDROM_SECTOR_BYTES);
        let sector_count = u32::try_from(sectors).map_err(|_| VirtualCdromError::ImageTooLarge)?;
        let file = File::open(path)?;
        Ok(Self {
            file,
            byte_len,
            sector_count,
            media_present: true,
            unit_attention: true,
            sense: ScsiSense::UNIT_ATTENTION_MEDIA_CHANGED,
            pending_in_data: VecDeque::new(),
            pending_csw: None,
            configuration: 1,
            alt_setting: 0,
        })
    }

    fn reset_bbb(&mut self) {
        self.pending_in_data.clear();
        self.pending_csw = None;
    }

    fn handle_control(
        &mut self,
        request_type: u8,
        request: u8,
        value: u16,
        _index: u16,
        length: u16,
    ) -> (u8, Vec<u8>) {
        let max_len = usize::from(length);
        match (request_type, request) {
            // Class-specific Mass Storage GET_MAX_LUN
            (0xA1, 0xFE) => (USB_REDIR_SUCCESS, vec![0u8; max_len.min(1)]),
            // Class-specific Mass Storage BULK_ONLY_RESET
            (0x21, 0xFF) => {
                self.reset_bbb();
                (USB_REDIR_SUCCESS, Vec::new())
            }
            // Standard CLEAR_FEATURE (ENDPOINT_HALT)
            (0x02, 0x01) => (USB_REDIR_SUCCESS, Vec::new()),
            // Standard GET_DESCRIPTOR
            (0x80, 0x06) => {
                let desc_type = (value >> 8) as u8;
                let desc_index = (value & 0xFF) as u8;
                let bytes = match (desc_type, desc_index) {
                    // Device descriptor (18 bytes, USB 2.0)
                    (0x01, 0x00) => vec![
                        18,
                        0x01,
                        0x00,
                        0x02,
                        0x00,
                        0x00,
                        0x00,
                        64,
                        (VIRTUAL_CDROM_VENDOR_ID & 0xFF) as u8,
                        (VIRTUAL_CDROM_VENDOR_ID >> 8) as u8,
                        (VIRTUAL_CDROM_PRODUCT_ID & 0xFF) as u8,
                        (VIRTUAL_CDROM_PRODUCT_ID >> 8) as u8,
                        (VIRTUAL_CDROM_BCD_DEVICE & 0xFF) as u8,
                        (VIRTUAL_CDROM_BCD_DEVICE >> 8) as u8,
                        0x01,
                        0x02,
                        0x03,
                        0x01,
                    ],
                    // Configuration descriptor (9B config + 9B interface + 2x7B bulk endpoints = 32B)
                    (0x02, 0x00) => vec![
                        9,
                        0x02,
                        32,
                        0,
                        1,
                        1,
                        0,
                        0x80,
                        50,
                        9,
                        0x04,
                        0,
                        0,
                        2,
                        0x08,
                        0x06,
                        0x50,
                        0,
                        7,
                        0x05,
                        EP_BULK_OUT,
                        0x02,
                        0x00,
                        0x02,
                        0,
                        7,
                        0x05,
                        EP_BULK_IN,
                        0x02,
                        0x00,
                        0x02,
                        0,
                    ],
                    // Device qualifier descriptor (10 bytes)
                    (0x06, 0x00) => vec![10, 0x06, 0x00, 0x02, 0x00, 0x00, 0x00, 64, 1, 0],
                    // String descriptor 0: supported language IDs (en-US 0x0409)
                    (0x03, 0x00) => vec![4, 0x03, 0x09, 0x04],
                    (0x03, 0x01) => encode_usb_string_descriptor("OxideSpice"),
                    (0x03, 0x02) => encode_usb_string_descriptor("Virtual CD-ROM"),
                    (0x03, 0x03) => encode_usb_string_descriptor("0001"),
                    _ => return (USB_REDIR_STALL, Vec::new()),
                };
                let truncated = bytes.into_iter().take(max_len).collect();
                (USB_REDIR_SUCCESS, truncated)
            }
            // Standard GET_STATUS
            (0x80..=0x82, 0x00) => (USB_REDIR_SUCCESS, vec![0u8; max_len.min(2)]),
            _ => (USB_REDIR_STALL, Vec::new()),
        }
    }

    fn handle_bulk_out(&mut self, data: &[u8]) -> u8 {
        if data.len() != 31 {
            return USB_REDIR_STALL;
        }
        let signature = u32::from_le_bytes(data[0..4].try_into().expect("CBW signature"));
        if signature != CBW_SIGNATURE {
            return USB_REDIR_STALL;
        }
        let tag = u32::from_le_bytes(data[4..8].try_into().expect("CBW tag"));
        let data_transfer_len = u32::from_le_bytes(data[8..12].try_into().expect("CBW length"));
        let lun = data[13] & 0x0F;
        let cb_len = usize::from(data[14] & 0x1F).min(16);
        let cdb = &data[15..15 + cb_len];

        self.pending_in_data.clear();
        let (status, payload) = if lun != 0 || cb_len == 0 {
            self.sense = ScsiSense::ILLEGAL_REQUEST_INVALID_FIELD;
            (CSW_STATUS_FAILED, Vec::new())
        } else {
            self.execute_scsi(cdb, data_transfer_len as usize)
        };

        let expected = data_transfer_len as usize;
        let delivered = payload.len().min(expected);
        self.pending_in_data.extend(&payload[..delivered]);
        let residue = expected.saturating_sub(delivered) as u32;

        let mut csw = [0u8; 13];
        csw[0..4].copy_from_slice(&CSW_SIGNATURE.to_le_bytes());
        csw[4..8].copy_from_slice(&tag.to_le_bytes());
        csw[8..12].copy_from_slice(&residue.to_le_bytes());
        csw[12] = status;
        self.pending_csw = Some(csw);
        USB_REDIR_SUCCESS
    }

    fn handle_bulk_in(&mut self, requested_len: usize) -> (u8, Vec<u8>) {
        if !self.pending_in_data.is_empty() {
            let take = requested_len.min(self.pending_in_data.len());
            let data: Vec<u8> = self.pending_in_data.drain(..take).collect();
            return (USB_REDIR_SUCCESS, data);
        }
        if let Some(csw) = self.pending_csw.take() {
            let take = requested_len.min(csw.len());
            return (USB_REDIR_SUCCESS, csw[..take].to_vec());
        }
        (USB_REDIR_STALL, Vec::new())
    }

    fn execute_scsi(&mut self, cdb: &[u8], alloc_len: usize) -> (u8, Vec<u8>) {
        let opcode = cdb[0];
        // Clear pending unit attention on any command except INQUIRY / REQUEST SENSE.
        if !matches!(opcode, SCSI_INQUIRY | SCSI_REQUEST_SENSE) && self.unit_attention {
            self.unit_attention = false;
            self.sense = ScsiSense::UNIT_ATTENTION_MEDIA_CHANGED;
            return (CSW_STATUS_FAILED, Vec::new());
        }

        match opcode {
            SCSI_TEST_UNIT_READY => {
                if self.media_present {
                    self.sense = ScsiSense::NONE;
                    (CSW_STATUS_PASSED, Vec::new())
                } else {
                    self.sense = ScsiSense::NOT_READY_MEDIUM_NOT_PRESENT;
                    (CSW_STATUS_FAILED, Vec::new())
                }
            }
            SCSI_REQUEST_SENSE => {
                let bytes = self.sense.to_fixed_bytes();
                self.sense = ScsiSense::NONE;
                let len = alloc_len.min(bytes.len());
                (CSW_STATUS_PASSED, bytes[..len].to_vec())
            }
            SCSI_INQUIRY => {
                let evpd = cdb.get(1).copied().unwrap_or(0) & 0x01 != 0;
                let page_code = cdb.get(2).copied().unwrap_or(0);
                if evpd {
                    match page_code {
                        0x00 => (CSW_STATUS_PASSED, vec![0x05, 0x00, 0x00, 0x02, 0x00, 0x80]),
                        0x80 => {
                            let mut page = vec![0x05, 0x80, 0x00, 0x08];
                            page.extend_from_slice(b"OXIDE001");
                            (CSW_STATUS_PASSED, page)
                        }
                        _ => {
                            self.sense = ScsiSense::ILLEGAL_REQUEST_INVALID_FIELD;
                            (CSW_STATUS_FAILED, Vec::new())
                        }
                    }
                } else {
                    let mut resp = vec![0u8; 36];
                    resp[0] = 0x05; // CD/DVD-ROM peripheral device type
                    resp[1] = 0x80; // Removable medium
                    resp[2] = 0x05; // SPC-3
                    resp[3] = 0x02; // Response data format 2
                    resp[4] = 31; // Additional length
                    resp[8..16].copy_from_slice(b"OXIDE   ");
                    resp[16..32].copy_from_slice(b"VIRTUAL CD-ROM  ");
                    resp[32..36].copy_from_slice(b"0.1 ");
                    let len = alloc_len.min(resp.len());
                    (CSW_STATUS_PASSED, resp[..len].to_vec())
                }
            }
            SCSI_READ_CAPACITY_10 => {
                if !self.media_present {
                    self.sense = ScsiSense::NOT_READY_MEDIUM_NOT_PRESENT;
                    return (CSW_STATUS_FAILED, Vec::new());
                }
                let last_lba = self.sector_count.saturating_sub(1);
                let mut resp = [0u8; 8];
                resp[0..4].copy_from_slice(&last_lba.to_be_bytes());
                resp[4..8].copy_from_slice(&(CDROM_SECTOR_BYTES as u32).to_be_bytes());
                self.sense = ScsiSense::NONE;
                (CSW_STATUS_PASSED, resp.to_vec())
            }
            SCSI_READ_10 if cdb.len() >= 10 => {
                let lba = u32::from_be_bytes(cdb[2..6].try_into().expect("READ(10) LBA"));
                let blocks = u32::from(u16::from_be_bytes(
                    cdb[7..9].try_into().expect("READ(10) blocks"),
                ));
                self.read_sectors(lba, blocks)
            }
            SCSI_READ_12 if cdb.len() >= 12 => {
                let lba = u32::from_be_bytes(cdb[2..6].try_into().expect("READ(12) LBA"));
                let blocks = u32::from_be_bytes(cdb[6..10].try_into().expect("READ(12) blocks"));
                self.read_sectors(lba, blocks)
            }
            SCSI_READ_TOC if cdb.len() >= 10 => {
                if !self.media_present {
                    self.sense = ScsiSense::NOT_READY_MEDIUM_NOT_PRESENT;
                    return (CSW_STATUS_FAILED, Vec::new());
                }
                let msf = cdb[1] & 0x02 != 0;
                let format = cdb[2] & 0x0F;
                let resp = self.build_toc(format, msf);
                let len = alloc_len.min(resp.len());
                self.sense = ScsiSense::NONE;
                (CSW_STATUS_PASSED, resp[..len].to_vec())
            }
            SCSI_GET_CONFIGURATION => {
                let resp = self.build_get_configuration();
                let len = alloc_len.min(resp.len());
                self.sense = ScsiSense::NONE;
                (CSW_STATUS_PASSED, resp[..len].to_vec())
            }
            SCSI_GET_EVENT_STATUS_NOTIFICATION => {
                // Report media status event: media present (bit 1 = 0x02).
                let media_bits = if self.media_present { 0x02 } else { 0x00 };
                let resp = vec![0x00, 0x06, 0x04, 0x10, 0x00, media_bits, 0x00, 0x00];
                let len = alloc_len.min(resp.len());
                self.sense = ScsiSense::NONE;
                (CSW_STATUS_PASSED, resp[..len].to_vec())
            }
            SCSI_READ_DISC_INFORMATION => {
                if !self.media_present {
                    self.sense = ScsiSense::NOT_READY_MEDIUM_NOT_PRESENT;
                    return (CSW_STATUS_FAILED, Vec::new());
                }
                let mut resp = vec![0u8; 34];
                resp[0..2].copy_from_slice(&32u16.to_be_bytes());
                resp[2] = 0x0E; // Complete disc, last session complete
                resp[3] = 1; // First track
                resp[4] = 1; // Number of sessions
                resp[5] = 1; // First track in last session
                resp[6] = 1; // Last track in last session
                let len = alloc_len.min(resp.len());
                self.sense = ScsiSense::NONE;
                (CSW_STATUS_PASSED, resp[..len].to_vec())
            }
            SCSI_MODE_SENSE_6 => {
                // Mode parameter header (4 bytes): write-protected bit (0x80)
                let resp = vec![3, 0x01, 0x80, 0x00];
                let len = alloc_len.min(resp.len());
                self.sense = ScsiSense::NONE;
                (CSW_STATUS_PASSED, resp[..len].to_vec())
            }
            SCSI_MODE_SENSE_10 => {
                // Mode parameter header (8 bytes): write-protected bit (0x80)
                let resp = vec![0x00, 0x06, 0x01, 0x80, 0x00, 0x00, 0x00, 0x00];
                let len = alloc_len.min(resp.len());
                self.sense = ScsiSense::NONE;
                (CSW_STATUS_PASSED, resp[..len].to_vec())
            }
            SCSI_PREVENT_ALLOW_MEDIUM_REMOVAL => {
                self.sense = ScsiSense::NONE;
                (CSW_STATUS_PASSED, Vec::new())
            }
            SCSI_START_STOP_UNIT => {
                let flags = cdb.get(4).copied().unwrap_or(0);
                // loej=1, start=0 => guest requested eject
                if flags & 0x03 == 0x02 {
                    self.media_present = false;
                }
                self.sense = ScsiSense::NONE;
                (CSW_STATUS_PASSED, Vec::new())
            }
            SCSI_MECHANISM_STATUS => {
                let resp = vec![0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
                let len = alloc_len.min(resp.len());
                self.sense = ScsiSense::NONE;
                (CSW_STATUS_PASSED, resp[..len].to_vec())
            }
            _ => {
                self.sense = ScsiSense::ILLEGAL_REQUEST_INVALID_OPCODE;
                (CSW_STATUS_FAILED, Vec::new())
            }
        }
    }

    fn read_sectors(&mut self, lba: u32, blocks: u32) -> (u8, Vec<u8>) {
        if !self.media_present {
            self.sense = ScsiSense::NOT_READY_MEDIUM_NOT_PRESENT;
            return (CSW_STATUS_FAILED, Vec::new());
        }
        if blocks == 0 {
            self.sense = ScsiSense::NONE;
            return (CSW_STATUS_PASSED, Vec::new());
        }
        let end_lba = u64::from(lba) + u64::from(blocks);
        if end_lba > u64::from(self.sector_count) {
            self.sense = ScsiSense::ILLEGAL_REQUEST_LBA_OUT_OF_RANGE;
            return (CSW_STATUS_FAILED, Vec::new());
        }
        let byte_offset = u64::from(lba) * CDROM_SECTOR_BYTES;
        let total_bytes = (u64::from(blocks) * CDROM_SECTOR_BYTES) as usize;
        let mut buffer = vec![0u8; total_bytes];
        let available = self.byte_len.saturating_sub(byte_offset) as usize;
        let to_read = total_bytes.min(available);
        if to_read > 0 {
            if self.file.seek(SeekFrom::Start(byte_offset)).is_err()
                || self.file.read_exact(&mut buffer[..to_read]).is_err()
            {
                self.sense = ScsiSense::NOT_READY_MEDIUM_NOT_PRESENT;
                return (CSW_STATUS_FAILED, Vec::new());
            }
        }
        self.sense = ScsiSense::NONE;
        (CSW_STATUS_PASSED, buffer)
    }

    fn build_toc(&self, format: u8, msf: bool) -> Vec<u8> {
        let mut out = Vec::with_capacity(20);
        match format {
            0x01 => {
                // Multi-session info: single session starting at track 1, LBA 0.
                out.extend_from_slice(&10u16.to_be_bytes());
                out.push(1); // first session
                out.push(1); // last session
                out.extend_from_slice(&[0x00, 0x14, 0x01, 0x00]);
                if msf {
                    out.extend_from_slice(&lba_to_msf(0));
                } else {
                    out.extend_from_slice(&0u32.to_be_bytes());
                }
            }
            _ => {
                // Format 0 TOC: Track 1 (data) + Lead-out (0xAA)
                out.extend_from_slice(&18u16.to_be_bytes());
                out.push(1); // first track
                out.push(1); // last track
                // Track 1 descriptor
                out.extend_from_slice(&[0x00, 0x14, 0x01, 0x00]);
                if msf {
                    out.extend_from_slice(&lba_to_msf(0));
                } else {
                    out.extend_from_slice(&0u32.to_be_bytes());
                }
                // Lead-out descriptor (0xAA)
                out.extend_from_slice(&[0x00, 0x14, 0xAA, 0x00]);
                if msf {
                    out.extend_from_slice(&lba_to_msf(self.sector_count));
                } else {
                    out.extend_from_slice(&self.sector_count.to_be_bytes());
                }
            }
        }
        out
    }

    fn build_get_configuration(&self) -> Vec<u8> {
        // Profile 0x0010 (DVD-ROM) if > 700 MiB, else 0x0008 (CD-ROM).
        let profile: u16 = if self.byte_len > 700 * 1024 * 1024 {
            0x0010
        } else {
            0x0008
        };
        let current_profile = if self.media_present { profile } else { 0x0000 };
        let mut features = Vec::new();
        // Profile List feature (0x0000)
        features.extend_from_slice(&0x0000u16.to_be_bytes());
        features.push(0x03); // persistent + current
        features.push(4); // 1 profile descriptor (4 bytes)
        features.extend_from_slice(&profile.to_be_bytes());
        features.push(u8::from(self.media_present));
        features.push(0);
        // Core feature (0x0001)
        features.extend_from_slice(&0x0001u16.to_be_bytes());
        features.push(0x03);
        features.push(4);
        features.extend_from_slice(&8u32.to_be_bytes()); // USB physical interface
        // Removable Medium feature (0x0003)
        features.extend_from_slice(&0x0003u16.to_be_bytes());
        features.push(0x03);
        features.push(4);
        features.extend_from_slice(&[0x29, 0x00, 0x00, 0x00]); // tray, ejectable

        let mut out = Vec::with_capacity(8 + features.len());
        let data_len = (4 + features.len()) as u32;
        out.extend_from_slice(&data_len.to_be_bytes());
        out.extend_from_slice(&0u16.to_be_bytes());
        out.extend_from_slice(&current_profile.to_be_bytes());
        out.extend_from_slice(&features);
        out
    }
}

fn lba_to_msf(lba: u32) -> [u8; 4] {
    let total_frames = lba.saturating_add(150);
    let frames = (total_frames % 75) as u8;
    let total_seconds = total_frames / 75;
    let seconds = (total_seconds % 60) as u8;
    let minutes = (total_seconds / 60).min(255) as u8;
    [0, minutes, seconds, frames]
}

fn encode_usb_string_descriptor(text: &str) -> Vec<u8> {
    let utf16: Vec<u16> = text.encode_utf16().collect();
    let len = (2 + utf16.len() * 2).min(254);
    let mut out = Vec::with_capacity(len);
    out.push(len as u8);
    out.push(0x03);
    for unit in utf16.into_iter().take((len - 2) / 2) {
        out.extend_from_slice(&unit.to_le_bytes());
    }
    out
}

/// Runs a virtual USB CD-ROM backed by `iso_path` on `channel` until `stop` becomes `true` or the channel closes.
pub async fn run_virtual_cdrom(
    mut channel: UsbRedirChannel,
    iso_path: PathBuf,
    mut stop: watch::Receiver<bool>,
) -> Result<(), VirtualCdromError> {
    let mut device = VirtualCdromDevice::open(&iso_path)?;
    let local_caps = UsbRedirCapabilities::from_word(
        (1 << usbredir_capability::CONNECT_DEVICE_VERSION)
            | (1 << usbredir_capability::DEVICE_DISCONNECT_ACK)
            | (1 << usbredir_capability::EP_INFO_MAX_PACKET_SIZE)
            | (1 << usbredir_capability::IDS_64BIT)
            | (1 << usbredir_capability::BULK_LENGTH_32BIT),
    );
    let hello = encode_usbredir_hello("OxideSpice-CDROM 0.1", local_caps)
        .map_err(|err| VirtualCdromError::Protocol(err.to_string()))?;
    channel.write(&hello).await?;

    let mut decoder = UsbRedirStreamDecoder::new(local_caps);
    let mut packets = Vec::new();
    let mut connected = false;
    let mut peer_caps = UsbRedirCapabilities::default();

    loop {
        if *stop.borrow() {
            break;
        }
        tokio::select! {
            _ = stop.changed() => {
                if *stop.borrow() {
                    break;
                }
            }
            inbound = channel.next() => {
                let chunk = inbound?;
                decoder
                    .push_bytes(&chunk.bytes, &mut packets)
                    .map_err(|err| VirtualCdromError::Protocol(err.to_string()))?;
                let wide_ids = decoder.uses_64_bit_ids();
                for packet in packets.drain(..) {
                    if packet.packet_type == USBREDIR_PACKET_HELLO {
                        peer_caps = UsbRedirCapabilities::from_word(
                            decoder
                                .peer_hello()
                                .and_then(|h| h.capabilities.first().copied())
                                .unwrap_or(0),
                        );
                        if !connected {
                            send_connect_sequence(&channel, peer_caps, wide_ids).await?;
                            connected = true;
                        }
                        continue;
                    }
                    if let Some(reply) = handle_usbredir_packet(
                        &mut device,
                        &packet,
                        peer_caps,
                        wide_ids,
                    )? {
                        channel.write(&reply).await?;
                    }
                }
            }
        }
    }

    if connected {
        let wide_ids = decoder.uses_64_bit_ids();
        if let Ok(disconnect) =
            encode_usbredir_packet(USB_REDIR_DEVICE_DISCONNECT, 0, &[], wide_ids)
        {
            let _ = channel.write(&disconnect).await;
        }
    }
    Ok(())
}

pub(crate) enum VirtualCdromCommand {
    Mount(PathBuf),
    Eject,
}

fn iso_display_name(path: &Path) -> String {
    path.file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("image.iso")
        .to_string()
}

/// Runs a persistent virtual USB CD-ROM host on one `usbredir` channel so the
/// channel can mount, eject, and remount ISO images without dropping the stream.
pub(crate) async fn run_virtual_cdrom_channel<F>(
    mut channel: UsbRedirChannel,
    initial_path: PathBuf,
    mut commands: tokio::sync::mpsc::Receiver<VirtualCdromCommand>,
    on_state: F,
) -> Result<(), VirtualCdromError>
where
    F: Fn(Option<String>) + Send,
{
    let local_caps = UsbRedirCapabilities::from_word(
        (1 << usbredir_capability::CONNECT_DEVICE_VERSION)
            | (1 << usbredir_capability::DEVICE_DISCONNECT_ACK)
            | (1 << usbredir_capability::EP_INFO_MAX_PACKET_SIZE)
            | (1 << usbredir_capability::IDS_64BIT)
            | (1 << usbredir_capability::BULK_LENGTH_32BIT),
    );
    let hello = encode_usbredir_hello("OxideSpice-CDROM 0.1", local_caps)
        .map_err(|err| VirtualCdromError::Protocol(err.to_string()))?;
    channel.write(&hello).await?;

    let mut decoder = UsbRedirStreamDecoder::new(local_caps);
    let mut packets = Vec::new();
    let mut hello_done = false;
    let mut connected = false;
    let mut awaiting_disconnect_ack = false;
    let mut peer_caps = UsbRedirCapabilities::default();
    let mut active: Option<(String, VirtualCdromDevice)> = None;
    let mut pending_mount: Option<(String, VirtualCdromDevice)> =
        match VirtualCdromDevice::open(&initial_path) {
            Ok(dev) => Some((iso_display_name(&initial_path), dev)),
            Err(_) => {
                on_state(None);
                None
            }
        };

    loop {
        if hello_done
            && !connected
            && !awaiting_disconnect_ack
            && let Some((name, dev)) = pending_mount.take()
        {
            let wide_ids = decoder.uses_64_bit_ids();
            send_connect_sequence(&channel, peer_caps, wide_ids).await?;
            active = Some((name.clone(), dev));
            connected = true;
            on_state(Some(name));
        }

        tokio::select! {
            cmd = commands.recv() => {
                match cmd {
                    None => break,
                    Some(VirtualCdromCommand::Eject) => {
                        pending_mount = None;
                        if connected {
                            let wide_ids = decoder.uses_64_bit_ids();
                            if let Ok(disconnect) = encode_usbredir_packet(
                                USB_REDIR_DEVICE_DISCONNECT,
                                0,
                                &[],
                                wide_ids,
                            ) {
                                channel.write(&disconnect).await?;
                            }
                            connected = false;
                            active = None;
                            awaiting_disconnect_ack =
                                peer_caps.contains(usbredir_capability::DEVICE_DISCONNECT_ACK);
                        }
                        on_state(None);
                    }
                    Some(VirtualCdromCommand::Mount(path)) => {
                        match VirtualCdromDevice::open(&path) {
                            Ok(dev) => {
                                pending_mount = Some((iso_display_name(&path), dev));
                                if connected {
                                    let wide_ids = decoder.uses_64_bit_ids();
                                    if let Ok(disconnect) = encode_usbredir_packet(
                                        USB_REDIR_DEVICE_DISCONNECT,
                                        0,
                                        &[],
                                        wide_ids,
                                    ) {
                                        channel.write(&disconnect).await?;
                                    }
                                    connected = false;
                                    active = None;
                                    awaiting_disconnect_ack = peer_caps
                                        .contains(usbredir_capability::DEVICE_DISCONNECT_ACK);
                                }
                            }
                            Err(_) => {
                                // Report current actual mount state instead of claiming the failed ISO mounted.
                                on_state(active.as_ref().map(|(n, _)| n.clone()));
                            }
                        }
                    }
                }
            }
            inbound = channel.next() => {
                let chunk = inbound?;
                decoder
                    .push_bytes(&chunk.bytes, &mut packets)
                    .map_err(|err| VirtualCdromError::Protocol(err.to_string()))?;
                let wide_ids = decoder.uses_64_bit_ids();
                for packet in packets.drain(..) {
                    if packet.packet_type == USBREDIR_PACKET_HELLO {
                        peer_caps = UsbRedirCapabilities::from_word(
                            decoder
                                .peer_hello()
                                .and_then(|h| h.capabilities.first().copied())
                                .unwrap_or(0),
                        );
                        hello_done = true;
                        continue;
                    }
                    if packet.packet_type == USB_REDIR_DEVICE_DISCONNECT_ACK {
                        awaiting_disconnect_ack = false;
                        continue;
                    }
                    if let Some((_, ref mut device)) = active
                        && let Some(reply) = handle_usbredir_packet(
                            device,
                            &packet,
                            peer_caps,
                            wide_ids,
                        )?
                    {
                        channel.write(&reply).await?;
                    }
                }
            }
        }
    }

    if connected {
        let wide_ids = decoder.uses_64_bit_ids();
        if let Ok(disconnect) =
            encode_usbredir_packet(USB_REDIR_DEVICE_DISCONNECT, 0, &[], wide_ids)
        {
            let _ = channel.write(&disconnect).await;
        }
    }
    Ok(())
}

async fn send_connect_sequence(
    channel: &UsbRedirChannel,
    peer_caps: UsbRedirCapabilities,
    wide_ids: bool,
) -> Result<(), VirtualCdromError> {
    // 1. interface_info
    let mut iface = Vec::with_capacity(4 + 32 * 4);
    iface.extend_from_slice(&1u32.to_le_bytes()); // interface_count = 1
    let mut numbers = [0u8; 32];
    let mut classes = [0u8; 32];
    let mut subclasses = [0u8; 32];
    let mut protocols = [0u8; 32];
    numbers[0] = 0;
    classes[0] = 0x08; // Mass Storage
    subclasses[0] = 0x06; // SCSI transparent command set
    protocols[0] = 0x50; // Bulk-Only Transport
    iface.extend_from_slice(&numbers);
    iface.extend_from_slice(&classes);
    iface.extend_from_slice(&subclasses);
    iface.extend_from_slice(&protocols);
    let pkt = encode_usbredir_packet(USB_REDIR_INTERFACE_INFO, 0, &iface, wide_ids)
        .map_err(|err| VirtualCdromError::Protocol(err.to_string()))?;
    channel.write(&pkt).await?;

    // 2. ep_info
    let mut ep_type = [USB_REDIR_TYPE_INVALID; 32];
    ep_type[0] = USB_REDIR_TYPE_CONTROL; // EP 0x00 OUT
    ep_type[16] = USB_REDIR_TYPE_CONTROL; // EP 0x80 IN
    ep_type[1] = USB_REDIR_TYPE_BULK; // EP 0x01 OUT
    ep_type[17] = USB_REDIR_TYPE_BULK; // EP 0x81 IN
    let interval = [0u8; 32];
    let ep_interface = [0u8; 32];
    let mut ep = Vec::with_capacity(32 * 3 + 64);
    ep.extend_from_slice(&ep_type);
    ep.extend_from_slice(&interval);
    ep.extend_from_slice(&ep_interface);
    if peer_caps.contains(usbredir_capability::EP_INFO_MAX_PACKET_SIZE) {
        let mut max_pkt = [0u16; 32];
        max_pkt[0] = 64;
        max_pkt[16] = 64;
        max_pkt[1] = 512;
        max_pkt[17] = 512;
        for sz in max_pkt {
            ep.extend_from_slice(&sz.to_le_bytes());
        }
    }
    let pkt = encode_usbredir_packet(USB_REDIR_EP_INFO, 0, &ep, wide_ids)
        .map_err(|err| VirtualCdromError::Protocol(err.to_string()))?;
    channel.write(&pkt).await?;

    // 3. device_connect
    let mut connect = Vec::with_capacity(10);
    connect.push(USB_REDIR_SPEED_HIGH);
    connect.push(0x00); // device_class (defined per interface)
    connect.push(0x00); // device_subclass
    connect.push(0x00); // device_protocol
    connect.extend_from_slice(&VIRTUAL_CDROM_VENDOR_ID.to_le_bytes());
    connect.extend_from_slice(&VIRTUAL_CDROM_PRODUCT_ID.to_le_bytes());
    if peer_caps.contains(usbredir_capability::CONNECT_DEVICE_VERSION) {
        connect.extend_from_slice(&VIRTUAL_CDROM_BCD_DEVICE.to_le_bytes());
    }
    let pkt = encode_usbredir_packet(USB_REDIR_DEVICE_CONNECT, 0, &connect, wide_ids)
        .map_err(|err| VirtualCdromError::Protocol(err.to_string()))?;
    channel.write(&pkt).await?;
    Ok(())
}

fn handle_usbredir_packet(
    device: &mut VirtualCdromDevice,
    packet: &UsbRedirPacket,
    peer_caps: UsbRedirCapabilities,
    wide_ids: bool,
) -> Result<Option<Vec<u8>>, VirtualCdromError> {
    match packet.packet_type {
        USB_REDIR_RESET => {
            device.reset_bbb();
            Ok(None)
        }
        USB_REDIR_SET_CONFIGURATION => {
            let cfg = packet.payload.first().copied().unwrap_or(1);
            device.configuration = cfg;
            device.reset_bbb();
            let reply = encode_usbredir_packet(
                USB_REDIR_CONFIGURATION_STATUS,
                packet.id,
                &[USB_REDIR_SUCCESS, cfg],
                wide_ids,
            )
            .map_err(|err| VirtualCdromError::Protocol(err.to_string()))?;
            Ok(Some(reply))
        }
        USB_REDIR_GET_CONFIGURATION => {
            let reply = encode_usbredir_packet(
                USB_REDIR_CONFIGURATION_STATUS,
                packet.id,
                &[USB_REDIR_SUCCESS, device.configuration],
                wide_ids,
            )
            .map_err(|err| VirtualCdromError::Protocol(err.to_string()))?;
            Ok(Some(reply))
        }
        USB_REDIR_SET_ALT_SETTING => {
            let iface = packet.payload.first().copied().unwrap_or(0);
            let alt = packet.payload.get(1).copied().unwrap_or(0);
            device.alt_setting = alt;
            let reply = encode_usbredir_packet(
                USB_REDIR_ALT_SETTING_STATUS,
                packet.id,
                &[USB_REDIR_SUCCESS, iface, alt],
                wide_ids,
            )
            .map_err(|err| VirtualCdromError::Protocol(err.to_string()))?;
            Ok(Some(reply))
        }
        USB_REDIR_GET_ALT_SETTING => {
            let iface = packet.payload.first().copied().unwrap_or(0);
            let reply = encode_usbredir_packet(
                USB_REDIR_ALT_SETTING_STATUS,
                packet.id,
                &[USB_REDIR_SUCCESS, iface, device.alt_setting],
                wide_ids,
            )
            .map_err(|err| VirtualCdromError::Protocol(err.to_string()))?;
            Ok(Some(reply))
        }
        USB_REDIR_CONTROL_PACKET if packet.payload.len() >= 10 => {
            let endpoint = packet.payload[0];
            let request = packet.payload[1];
            let request_type = packet.payload[2];
            let value = u16::from_le_bytes(packet.payload[4..6].try_into().expect("value"));
            let index = u16::from_le_bytes(packet.payload[6..8].try_into().expect("index"));
            let length = u16::from_le_bytes(packet.payload[8..10].try_into().expect("length"));
            let (status, data) = device.handle_control(request_type, request, value, index, length);
            let reply_len = u16::try_from(data.len()).unwrap_or(u16::MAX);
            let mut body = Vec::with_capacity(10 + data.len());
            body.push(endpoint);
            body.push(request);
            body.push(request_type);
            body.push(status);
            body.extend_from_slice(&value.to_le_bytes());
            body.extend_from_slice(&index.to_le_bytes());
            body.extend_from_slice(&reply_len.to_le_bytes());
            body.extend_from_slice(&data);
            let reply =
                encode_usbredir_packet(USB_REDIR_CONTROL_PACKET, packet.id, &body, wide_ids)
                    .map_err(|err| VirtualCdromError::Protocol(err.to_string()))?;
            Ok(Some(reply))
        }
        USB_REDIR_BULK_PACKET => {
            let has_32bit_len = peer_caps.contains(usbredir_capability::BULK_LENGTH_32BIT);
            let hdr_len = if has_32bit_len { 10 } else { 8 };
            if packet.payload.len() < hdr_len {
                return Err(VirtualCdromError::Protocol(
                    "truncated usbredir bulk packet".into(),
                ));
            }
            let endpoint = packet.payload[0];
            let len_low = u16::from_le_bytes(packet.payload[2..4].try_into().expect("len_low"));
            let stream_id = u32::from_le_bytes(packet.payload[4..8].try_into().expect("stream_id"));
            let len_high = if has_32bit_len {
                u16::from_le_bytes(packet.payload[8..10].try_into().expect("len_high"))
            } else {
                0
            };
            let length = (usize::from(len_high) << 16) | usize::from(len_low);
            let data = &packet.payload[hdr_len..];

            let (status, reply_data) = if endpoint == EP_BULK_OUT {
                (device.handle_bulk_out(data), Vec::new())
            } else if endpoint == EP_BULK_IN {
                device.handle_bulk_in(length)
            } else {
                (USB_REDIR_STALL, Vec::new())
            };

            let reply_len = if endpoint == EP_BULK_OUT {
                data.len()
            } else {
                reply_data.len()
            };
            let mut body = Vec::with_capacity(hdr_len + reply_data.len());
            body.push(endpoint);
            body.push(status);
            body.extend_from_slice(&(reply_len as u16).to_le_bytes());
            body.extend_from_slice(&stream_id.to_le_bytes());
            if has_32bit_len {
                body.extend_from_slice(&((reply_len >> 16) as u16).to_le_bytes());
            }
            if endpoint == EP_BULK_IN {
                body.extend_from_slice(&reply_data);
            }
            let reply = encode_usbredir_packet(USB_REDIR_BULK_PACKET, packet.id, &body, wide_ids)
                .map_err(|err| VirtualCdromError::Protocol(err.to_string()))?;
            Ok(Some(reply))
        }
        USB_REDIR_CANCEL_DATA_PACKET
        | USB_REDIR_FILTER_REJECT
        | USB_REDIR_FILTER_FILTER
        | USB_REDIR_DEVICE_DISCONNECT_ACK => Ok(None),
        _ => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build_cbw(tag: u32, transfer_len: u32, flags: u8, cdb: &[u8]) -> [u8; 31] {
        let mut cbw = [0u8; 31];
        cbw[0..4].copy_from_slice(&CBW_SIGNATURE.to_le_bytes());
        cbw[4..8].copy_from_slice(&tag.to_le_bytes());
        cbw[8..12].copy_from_slice(&transfer_len.to_le_bytes());
        cbw[12] = flags;
        cbw[13] = 0; // LUN 0
        cbw[14] = cdb.len() as u8;
        cbw[15..15 + cdb.len()].copy_from_slice(cdb);
        cbw
    }

    #[test]
    fn virtual_cdrom_serves_scsi_inquiry_capacity_toc_and_read10() {
        let iso =
            std::env::temp_dir().join(format!("oxide-spice-cdrom-test-{}.iso", std::process::id()));
        let mut image = vec![0u8; (CDROM_SECTOR_BYTES * 2 + 128) as usize];
        image[0..5].copy_from_slice(b"BOOT0");
        image[CDROM_SECTOR_BYTES as usize..CDROM_SECTOR_BYTES as usize + 5]
            .copy_from_slice(b"SECT1");
        image[(CDROM_SECTOR_BYTES * 2) as usize..(CDROM_SECTOR_BYTES * 2) as usize + 4]
            .copy_from_slice(b"TAIL");
        std::fs::write(&iso, &image).unwrap();

        let mut dev = VirtualCdromDevice::open(&iso).unwrap();
        assert_eq!(dev.sector_count, 3);

        // INQUIRY works even while Unit Attention is pending.
        let cbw = build_cbw(1, 36, 0x80, &[SCSI_INQUIRY, 0, 0, 0, 36, 0]);
        assert_eq!(dev.handle_bulk_out(&cbw), USB_REDIR_SUCCESS);
        let (st, data) = dev.handle_bulk_in(36);
        assert_eq!(st, USB_REDIR_SUCCESS);
        assert_eq!(data[0], 0x05); // CD/DVD-ROM
        assert_eq!(&data[8..16], b"OXIDE   ");
        let (st, csw) = dev.handle_bulk_in(13);
        assert_eq!(st, USB_REDIR_SUCCESS);
        assert_eq!(&csw[0..4], &CSW_SIGNATURE.to_le_bytes());
        assert_eq!(csw[12], CSW_STATUS_PASSED);

        // First TEST UNIT READY clears initial Unit Attention (CHECK CONDITION).
        let cbw = build_cbw(2, 0, 0, &[SCSI_TEST_UNIT_READY, 0, 0, 0, 0, 0]);
        assert_eq!(dev.handle_bulk_out(&cbw), USB_REDIR_SUCCESS);
        let (_, csw) = dev.handle_bulk_in(13);
        assert_eq!(csw[12], CSW_STATUS_FAILED);

        // READ CAPACITY(10) reports last LBA = 2, block size = 2048.
        let cbw = build_cbw(
            3,
            8,
            0x80,
            &[SCSI_READ_CAPACITY_10, 0, 0, 0, 0, 0, 0, 0, 0, 0],
        );
        assert_eq!(dev.handle_bulk_out(&cbw), USB_REDIR_SUCCESS);
        let (_, cap) = dev.handle_bulk_in(8);
        assert_eq!(u32::from_be_bytes(cap[0..4].try_into().unwrap()), 2);
        assert_eq!(
            u32::from_be_bytes(cap[4..8].try_into().unwrap()),
            CDROM_SECTOR_BYTES as u32
        );
        let (_, csw) = dev.handle_bulk_in(13);
        assert_eq!(csw[12], CSW_STATUS_PASSED);

        // READ(10) sector 1..=2 (including zero-padded partial final sector).
        let cbw = build_cbw(4, 4096, 0x80, &[SCSI_READ_10, 0, 0, 0, 0, 1, 0, 0, 2, 0]);
        assert_eq!(dev.handle_bulk_out(&cbw), USB_REDIR_SUCCESS);
        let (_, payload) = dev.handle_bulk_in(4096);
        assert_eq!(payload.len(), 4096);
        assert_eq!(&payload[0..5], b"SECT1");
        assert_eq!(&payload[2048..2052], b"TAIL");
        assert!(payload[2048 + 128..].iter().all(|&b| b == 0));
        let (_, csw) = dev.handle_bulk_in(13);
        assert_eq!(csw[12], CSW_STATUS_PASSED);

        // USB enumeration: device descriptor (18B), config descriptor (32B),
        // qualifier (10B), and unsupported descriptor STALL (= 4).
        let (st, dev_desc) = dev.handle_control(0x80, 0x06, 0x0100, 0, 18);
        assert_eq!(st, USB_REDIR_SUCCESS);
        assert_eq!(dev_desc.len(), 18);
        assert_eq!(dev_desc[1], 0x01);
        assert_eq!(
            u16::from_le_bytes([dev_desc[8], dev_desc[9]]),
            VIRTUAL_CDROM_VENDOR_ID
        );
        assert_eq!(
            u16::from_le_bytes([dev_desc[10], dev_desc[11]]),
            VIRTUAL_CDROM_PRODUCT_ID
        );

        let (st, cfg_hdr) = dev.handle_control(0x80, 0x06, 0x0200, 0, 9);
        assert_eq!(st, USB_REDIR_SUCCESS);
        assert_eq!(cfg_hdr.len(), 9);
        assert_eq!(u16::from_le_bytes([cfg_hdr[2], cfg_hdr[3]]), 32);

        let (st, cfg_full) = dev.handle_control(0x80, 0x06, 0x0200, 0, 64);
        assert_eq!(st, USB_REDIR_SUCCESS);
        assert_eq!(cfg_full.len(), 32);
        assert_eq!(cfg_full[14], 0x08); // Mass Storage class
        assert_eq!(cfg_full[15], 0x06); // SCSI transparent
        assert_eq!(cfg_full[16], 0x50); // Bulk-Only Transport

        let (st, _) = dev.handle_control(0x80, 0x06, 0x9900, 0, 18);
        assert_eq!(st, 4); // usb_redir_stall

        // GET_MAX_LUN control transfer returns 0 (single LUN).
        let (st, lun) = dev.handle_control(0xA1, 0xFE, 0, 0, 1);
        assert_eq!(st, USB_REDIR_SUCCESS);
        assert_eq!(lun, vec![0]);

        let _ = std::fs::remove_file(&iso);
    }
}
