use std::io;

use async_compression::Level;
use async_compression::tokio::bufread::{BrotliDecoder, BrotliEncoder, GzipDecoder, GzipEncoder};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, BufReader};

/// HTTP representation coding handled by the gateway before OCIP inspection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ContentEncoding {
    Identity,
    Gzip,
    Brotli,
}

#[derive(Debug)]
pub enum EncodingError {
    Invalid,
    SizeLimit,
    Io(io::Error),
}

impl ContentEncoding {
    pub fn from_header(value: Option<&str>) -> Option<Self> {
        let value = value.unwrap_or("identity").trim();
        if value.eq_ignore_ascii_case("identity") {
            Some(Self::Identity)
        } else if value.eq_ignore_ascii_case("gzip") {
            Some(Self::Gzip)
        } else if value.eq_ignore_ascii_case("br") {
            Some(Self::Brotli)
        } else {
            None
        }
    }

    /// Decodes a complete representation. The caller separately limits the
    /// encoded input using HTTP framing.
    pub async fn decode(
        self,
        input: impl AsyncRead + Unpin,
        output: impl AsyncWrite + Unpin,
        limit: usize,
    ) -> Result<u64, EncodingError> {
        let mut input = BufReader::new(input);
        if self != Self::Identity
            && input
                .fill_buf()
                .await
                .map_err(EncodingError::Io)?
                .is_empty()
        {
            return Err(EncodingError::Invalid);
        }
        let mut output = output;
        match self {
            Self::Identity => copy_bounded(&mut input, &mut output, limit, EncodingError::Io).await,
            Self::Gzip => {
                let mut decoder = GzipDecoder::new(&mut input);
                decoder.multiple_members(true);
                copy_bounded(&mut decoder, &mut output, limit, |_| EncodingError::Invalid).await
            }
            Self::Brotli => {
                let mut decoder = BrotliDecoder::new(&mut input);
                let bytes =
                    copy_bounded(&mut decoder, &mut output, limit, |_| EncodingError::Invalid)
                        .await?;
                if !input
                    .fill_buf()
                    .await
                    .map_err(EncodingError::Io)?
                    .is_empty()
                {
                    return Err(EncodingError::Invalid);
                }
                Ok(bytes)
            }
        }
    }

    /// Encodes a replacement using the original representation coding.
    pub async fn encode(
        self,
        input: impl AsyncRead + Unpin,
        mut output: impl AsyncWrite + Unpin,
        limit: usize,
    ) -> Result<u64, EncodingError> {
        let mut input = BufReader::new(input);
        match self {
            Self::Identity => copy_bounded(&mut input, &mut output, limit, EncodingError::Io).await,
            Self::Gzip => {
                copy_bounded(
                    &mut GzipEncoder::new(input),
                    &mut output,
                    limit,
                    EncodingError::Io,
                )
                .await
            }
            Self::Brotli => {
                copy_bounded(
                    &mut BrotliEncoder::with_quality(input, Level::Precise(4)),
                    &mut output,
                    limit,
                    EncodingError::Io,
                )
                .await
            }
        }
    }
}

async fn copy_bounded(
    input: &mut (impl AsyncRead + Unpin),
    output: &mut (impl AsyncWrite + Unpin),
    limit: usize,
    read_error: impl Fn(io::Error) -> EncodingError,
) -> Result<u64, EncodingError> {
    use tokio::io::AsyncWriteExt;
    let mut buffer = [0; 8192];
    let mut total = 0;
    loop {
        let count = input.read(&mut buffer).await.map_err(&read_error)?;
        if count == 0 {
            return Ok(total as u64);
        }
        if count > limit - total {
            return Err(EncodingError::SizeLimit);
        }
        output
            .write_all(&buffer[..count])
            .await
            .map_err(EncodingError::Io)?;
        total += count;
        tokio::task::yield_now().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn validates_complete_representations_and_caps_expansion() {
        let body = [0x80; 20_000];
        for encoding in [ContentEncoding::Gzip, ContentEncoding::Brotli] {
            let mut encoded = Vec::new();
            encoding
                .encode(&body[..], &mut encoded, body.len())
                .await
                .unwrap();
            let mut decoded = Vec::new();
            assert_eq!(
                encoding
                    .decode(&encoded[..], &mut decoded, body.len())
                    .await
                    .unwrap(),
                body.len() as u64
            );
            assert!(decoded == body);
            assert!(matches!(
                encoding
                    .decode(&encoded[..], tokio::io::sink(), body.len() - 1)
                    .await,
                Err(EncodingError::SizeLimit)
            ));
            for invalid in [
                &[][..],
                &encoded[..encoded.len() - 1],
                &[&encoded[..], b"junk"].concat(),
            ] {
                assert!(
                    matches!(
                        encoding
                            .decode(invalid, tokio::io::sink(), body.len())
                            .await,
                        Err(EncodingError::Invalid)
                    ),
                    "{encoding:?}: {} encoded bytes",
                    invalid.len()
                );
            }
        }
    }
}
