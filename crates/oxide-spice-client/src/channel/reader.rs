use super::*;

// The Main task can receive a migration reply between any two socket reads.
// Keep every partial header, body and SASL record with its transport, not its read future.
#[derive(Default)]
pub(super) struct FrameReader {
    header: [u8; 18],
    header_used: usize,
    pending: Option<DataHeader>,
    body: Vec<u8>,
    body_used: usize,
    sasl: SaslReader,
}
#[derive(Default)]
struct SaslReader {
    prefix: [u8; 4],
    prefix_used: usize,
    token: Zeroizing<Vec<u8>>,
    token_used: usize,
    decoded: Vec<u8>,
    offset: usize,
}
async fn fill<S: AsyncRead + Unpin>(
    stream: &mut S,
    buf: &mut [u8],
    used: &mut usize,
) -> Result<(), ClientError> {
    while *used < buf.len() {
        let n = stream.read(&mut buf[*used..]).await?;
        if n == 0 {
            return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
        }
        *used += n;
    }
    Ok(())
}
impl SaslReader {
    async fn fill<S: AsyncRead + Unpin>(
        &mut self,
        stream: &mut S,
        codec: &mut Option<SaslCodec>,
        buf: &mut [u8],
        used: &mut usize,
    ) -> Result<(), ClientError> {
        let Some(codec) = codec else {
            return fill(stream, buf, used).await;
        };
        while *used < buf.len() {
            if self.offset == self.decoded.len() {
                fill(stream, &mut self.prefix, &mut self.prefix_used).await?;
                let len = u32::from_be_bytes(self.prefix) as usize;
                if len == 0 || len > SASL_MAX_DATA_BYTES {
                    return Err(protocol_value_error("SASL security token length"));
                }
                self.token.resize(len, 0);
                fill(stream, &mut self.token, &mut self.token_used).await?;
                self.decoded = codec.decode(&self.token)?;
                self.token = Zeroizing::default();
                self.token_used = 0;
                self.prefix_used = 0;
                self.offset = 0;
            }
            let n = (buf.len() - *used).min(self.decoded.len() - self.offset);
            buf[*used..*used + n].copy_from_slice(&self.decoded[self.offset..self.offset + n]);
            self.offset += n;
            *used += n;
        }
        Ok(())
    }
}
impl FrameReader {
    pub(super) fn at_header(&self) -> bool {
        self.pending.is_none()
    }
    pub(super) async fn read<S: AsyncRead + Unpin>(
        &mut self,
        stream: &mut S,
        codec: &mut Option<SaslCodec>,
        framing: Framing,
        maximum: usize,
        out: &mut Vec<u8>,
    ) -> Result<DataHeader, ClientError> {
        if self.pending.is_none() {
            let header = &mut self.header[..framing.header_len()];
            self.sasl
                .fill(stream, codec, header, &mut self.header_used)
                .await?;
            let parsed = DataHeader::decode(framing, header)?;
            if parsed.body_size as usize > maximum {
                return Err(ClientError::MessageTooLarge {
                    declared: parsed.body_size,
                    maximum,
                });
            }
            self.body = std::mem::take(out);
            self.body.resize(parsed.body_size as usize, 0);
            self.pending = Some(parsed);
        }
        self.sasl
            .fill(stream, codec, &mut self.body, &mut self.body_used)
            .await?;
        self.body_used = 0;
        self.header_used = 0;
        *out = std::mem::take(&mut self.body);
        Ok(self.pending.take().unwrap())
    }
}
