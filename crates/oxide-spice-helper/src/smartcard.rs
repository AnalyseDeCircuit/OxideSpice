//! PC/SC backend for one SPICE virtual smartcard channel.

use std::ffi::{CStr, CString};
use std::sync::Arc;

use oxide_spice_client::{
    SMARTCARD_UNDEFINED_READER_ID, SmartcardChannel, SmartcardInbound, SmartcardMessageType,
    SmartcardSendError,
};
use pcsc::{Card, Context, Protocols, Scope, ShareMode};

const VSC_SUCCESS: u32 = 0;
const VSC_GENERAL_ERROR: u32 = 1;
const SMARTCARD_RESPONSE_BYTES: usize = pcsc::MAX_BUFFER_SIZE_EXTENDED;

/// One PC/SC reader name retained without lossy character conversion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PcscReader {
    name: CString,
}

impl PcscReader {
    pub fn name(&self) -> &CStr {
        &self.name
    }

    pub fn display_name(&self) -> String {
        self.name.to_string_lossy().into_owned()
    }
}

/// Failures from PC/SC ownership or VSC protocol state transitions.
#[derive(Debug, thiserror::Error)]
pub enum SmartcardRedirectionError {
    #[error("local smartcard worker: {0}")]
    Io(#[from] std::io::Error),
    #[error("PC/SC failed: {0}")]
    Pcsc(#[from] pcsc::Error),
    #[error("SPICE Smartcard transport failed: {0}")]
    Transport(#[from] SmartcardSendError),
    #[error("Smartcard reader name contains an interior NUL byte")]
    InvalidReaderName,
    #[error("server rejected the Smartcard reader with VSC status {0}")]
    ReaderRejected(u32),
    #[error("server returned a malformed Smartcard acknowledgement")]
    InvalidAcknowledgement,
    #[error("server sent an invalid Smartcard state transition")]
    InvalidState,
    #[error("Smartcard worker panicked")]
    WorkerPanicked,
}

/// Lists every reader visible through the current PC/SC context.
pub fn list_pcsc_readers() -> Result<Vec<PcscReader>, SmartcardRedirectionError> {
    let context = Context::establish(Scope::User)?;
    Ok(context
        .list_readers_owned()?
        .into_iter()
        .map(|name| PcscReader { name })
        .collect())
}

/// Confirms that the PC/SC client library can enter its system-service boundary.
pub fn check_pcsc_client_library() -> Result<(), SmartcardRedirectionError> {
    match Context::establish(Scope::User) {
        Ok(_) | Err(pcsc::Error::NoService | pcsc::Error::ServiceStopped) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Redirects one already-selected PC/SC reader until the SPICE channel closes.
pub async fn run_smartcard_redirection(
    channel: SmartcardChannel,
    reader: PcscReader,
) -> Result<(), SmartcardRedirectionError> {
    let reader_name = reader.name.clone();
    let (card, atr) = tokio::task::spawn_blocking(move || open_card(&reader_name))
        .await
        .map_err(|_| SmartcardRedirectionError::WorkerPanicked)??;
    serve(
        channel,
        reader.name().to_bytes(),
        atr,
        CardIo::Physical(Arc::new(card)),
    )
    .await
}
enum CardIo {
    Physical(Arc<Card>),
    Software {
        input: tokio::process::ChildStdin,
        output: tokio::process::ChildStdout,
    },
}
async fn response(out: &mut tokio::process::ChildStdout, max: usize) -> std::io::Result<Vec<u8>> {
    use tokio::io::AsyncReadExt;
    let len = out.read_u32().await? as usize;
    if len == 0 || len > max {
        return Err(std::io::Error::other("invalid software card response"));
    }
    let mut data = vec![0; len];
    out.read_exact(&mut data).await?;
    Ok(data)
}
impl CardIo {
    async fn exchange(&mut self, cmd: Arc<[u8]>) -> Result<Vec<u8>, SmartcardRedirectionError> {
        use tokio::io::AsyncWriteExt;
        match self {
            Self::Physical(card) => {
                let card = card.clone();
                Ok(
                    tokio::task::spawn_blocking(move || transmit_apdu(&card, &cmd))
                        .await
                        .map_err(|_| SmartcardRedirectionError::WorkerPanicked)??,
                )
            }
            Self::Software { input, output } => {
                if cmd.is_empty() || cmd.len() > 65544 {
                    return Err(SmartcardRedirectionError::InvalidState);
                }
                input.write_u32(cmd.len() as u32).await?;
                input.write_all(&cmd).await?;
                Ok(response(output, 65538).await?)
            }
        }
    }
}
async fn serve(
    mut channel: SmartcardChannel,
    name: &[u8],
    atr: Vec<u8>,
    mut io: CardIo,
) -> Result<(), SmartcardRedirectionError> {
    channel
        .send(
            SmartcardMessageType::ReaderAdd,
            SMARTCARD_UNDEFINED_READER_ID,
            name,
        )
        .await?;
    let reader_id = receive_success_acknowledgement(&mut channel).await?;
    channel
        .send(SmartcardMessageType::Atr, reader_id, &atr)
        .await?;

    loop {
        let incoming = channel.next().await?;
        match incoming.message_type {
            SmartcardMessageType::Apdu => {
                if incoming.reader_id != reader_id {
                    return Err(SmartcardRedirectionError::InvalidState);
                }
                match io.exchange(incoming.data).await {
                    Ok(response) => {
                        channel
                            .send(SmartcardMessageType::Apdu, reader_id, &response)
                            .await?;
                    }
                    Err(_) => {
                        channel
                            .send(
                                SmartcardMessageType::Error,
                                reader_id,
                                &VSC_GENERAL_ERROR.to_le_bytes(),
                            )
                            .await?;
                    }
                }
            }
            SmartcardMessageType::Flush => {
                channel
                    .send(SmartcardMessageType::FlushComplete, reader_id, &[])
                    .await?;
            }
            SmartcardMessageType::Init => {
                channel
                    .send(
                        SmartcardMessageType::Error,
                        reader_id,
                        &VSC_SUCCESS.to_le_bytes(),
                    )
                    .await?;
            }
            SmartcardMessageType::Error => {
                validate_success_acknowledgement(&incoming)?;
            }
            SmartcardMessageType::ReaderAdd
            | SmartcardMessageType::ReaderRemove
            | SmartcardMessageType::Atr
            | SmartcardMessageType::CardRemove
            | SmartcardMessageType::FlushComplete => {
                return Err(SmartcardRedirectionError::InvalidState);
            }
        }
    }
}

pub(crate) struct SoftwareCard {
    child: tokio::process::Child,
    config: String,
}
impl SoftwareCard {
    pub fn spawn(database: &std::path::Path, certificates: &[String; 3]) -> std::io::Result<Self> {
        use std::process::Stdio;
        let db = database
            .to_str()
            .filter(|s| {
                s.len() <= 4096 && !s.contains(['"', '\n', '\r', '\0']) && database.is_absolute()
            })
            .ok_or(std::io::Error::other("invalid NSS database path"))?;
        if certificates.iter().any(|c| {
            c.is_empty()
                || c.len() > 256
                || c.chars().any(|x| x.is_control() || ",()\"".contains(x))
        }) {
            return Err(std::io::Error::other("invalid NSS certificate nickname"));
        }
        let config = format!(
            "db=\"sql:{db}\" use_hw=no soft=(,OxideSpice,CAC,,{},{},{})",
            certificates[0], certificates[1], certificates[2]
        );
        let exe = std::env::current_exe()?.with_file_name(format!(
            "oxide-spice-softcard{}",
            std::env::consts::EXE_SUFFIX
        ));
        let child = tokio::process::Command::new(exe)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()?;
        Ok(Self { child, config })
    }
    pub async fn run(mut self, ch: SmartcardChannel) -> Result<(), SmartcardRedirectionError> {
        use tokio::io::AsyncWriteExt;
        let mut input = self.child.stdin.take().unwrap();
        let mut output = self.child.stdout.take().unwrap();
        input.write_u32(self.config.len() as u32).await?;
        input.write_all(self.config.as_bytes()).await?;
        let atr = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            response(&mut output, 64),
        )
        .await
        .map_err(|_| std::io::Error::other("software card initialization timed out"))??;
        let result = serve(ch, b"OxideSpice", atr, CardIo::Software { input, output }).await;
        let _ = self.child.kill().await;
        result
    }
}
fn open_card(reader_name: &CStr) -> Result<(Card, Vec<u8>), pcsc::Error> {
    let context = Context::establish(Scope::User)?;
    let card = context.connect(
        reader_name,
        ShareMode::Shared,
        Protocols::T0 | Protocols::T1,
    )?;
    let atr = card.status2_owned()?.atr().to_vec();
    Ok((card, atr))
}

fn transmit_apdu(card: &Card, command: &[u8]) -> Result<Vec<u8>, pcsc::Error> {
    let mut response = vec![0; SMARTCARD_RESPONSE_BYTES];
    let response_length = card.transmit(command, &mut response)?.len();
    response.truncate(response_length);
    Ok(response)
}

async fn receive_success_acknowledgement(
    channel: &mut SmartcardChannel,
) -> Result<u32, SmartcardRedirectionError> {
    let acknowledgement = channel.next().await?;
    validate_success_acknowledgement(&acknowledgement)?;
    if acknowledgement.reader_id == SMARTCARD_UNDEFINED_READER_ID {
        return Err(SmartcardRedirectionError::InvalidAcknowledgement);
    }
    Ok(acknowledgement.reader_id)
}

fn validate_success_acknowledgement(
    acknowledgement: &SmartcardInbound,
) -> Result<(), SmartcardRedirectionError> {
    if acknowledgement.message_type != SmartcardMessageType::Error
        || acknowledgement.data.len() != size_of::<u32>()
    {
        return Err(SmartcardRedirectionError::InvalidAcknowledgement);
    }
    let status = u32::from_le_bytes(
        acknowledgement
            .data
            .as_ref()
            .try_into()
            .expect("four-byte VSC status"),
    );
    if status != VSC_SUCCESS {
        return Err(SmartcardRedirectionError::ReaderRejected(status));
    }
    Ok(())
}
