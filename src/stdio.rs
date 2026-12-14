use tokio::io::{
    AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader, BufWriter, Stdin, Stdout,
};

use crate::error::{Error, Result};

const MAX_JSONRPC_LINE_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug)]
pub struct StdioCodec {
    reader: BufReader<Stdin>,
    writer: BufWriter<Stdout>,
    /// Persistent buffer so `read_message` is cancel-safe inside `tokio::select!`.
    line_buf: Vec<u8>,
}

impl StdioCodec {
    pub fn new(stdin: Stdin, stdout: Stdout) -> Self {
        Self {
            reader: BufReader::new(stdin),
            writer: BufWriter::new(stdout),
            line_buf: Vec::new(),
        }
    }

    /// Reads the next non-empty JSON-RPC line from stdin.
    ///
    /// Cancellation-safe: partial bytes read before cancellation remain in `self.line_buf`.
    pub async fn read_message(&mut self) -> Result<Option<serde_json::Value>> {
        read_message_buffered(&mut self.reader, &mut self.line_buf).await
    }

    pub async fn write_message(&mut self, value: &serde_json::Value) -> Result<()> {
        write_message_to(&mut self.writer, value).await
    }
}

pub async fn read_message_from<R>(reader: &mut R) -> Result<Option<serde_json::Value>>
where
    R: AsyncBufRead + Unpin,
{
    let mut line_buf = Vec::new();
    read_message_buffered(reader, &mut line_buf).await
}

/// Cancel-safe, size-bounded JSON-RPC line reader.
///
/// Only `fill_buf().await` yields; consuming from the reader and appending to `line_buf`
/// happen synchronously with no intervening `.await`.
pub async fn read_message_buffered<R>(
    reader: &mut R,
    line_buf: &mut Vec<u8>,
) -> Result<Option<serde_json::Value>>
where
    R: AsyncBufRead + Unpin,
{
    loop {
        let got_frame = read_raw_line_bounded(reader, line_buf, MAX_JSONRPC_LINE_BYTES).await?;
        if !got_frame {
            return Ok(None);
        }

        let raw = std::mem::take(line_buf);
        let mut line = String::from_utf8(raw).map_err(|error| {
            Error::InvalidResponse(format!("invalid UTF-8 JSON-RPC frame: {error}"))
        })?;
        while line.ends_with('\n') || line.ends_with('\r') {
            line.pop();
        }

        if line.trim().is_empty() {
            continue;
        }

        let value = serde_json::from_str(&line)?;
        return Ok(Some(value));
    }
}

async fn read_raw_line_bounded<R>(
    reader: &mut R,
    line_buf: &mut Vec<u8>,
    max_bytes: usize,
) -> Result<bool>
where
    R: AsyncBufRead + Unpin,
{
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            return Ok(!line_buf.is_empty());
        }

        if let Some(newline_pos) = available.iter().position(|&byte| byte == b'\n') {
            let take = newline_pos + 1;
            if line_buf.len().saturating_add(take) > max_bytes {
                reader.consume(take);
                line_buf.clear();
                return Err(Error::InvalidResponse(format!(
                    "JSON-RPC frame exceeds maximum size ({max_bytes} bytes)"
                )));
            }
            line_buf.extend_from_slice(&available[..take]);
            reader.consume(take);
            return Ok(true);
        }

        let len = available.len();
        if line_buf.len().saturating_add(len) > max_bytes {
            reader.consume(len);
            line_buf.clear();
            return Err(Error::InvalidResponse(format!(
                "JSON-RPC frame exceeds maximum size ({max_bytes} bytes)"
            )));
        }
        line_buf.extend_from_slice(available);
        reader.consume(len);
    }
}

pub async fn write_message_to<W>(writer: &mut W, value: &serde_json::Value) -> Result<()>
where
    W: AsyncWrite + Unpin,
{
    let mut serialized = serde_json::to_vec(value)?;
    serialized.push(b'\n');
    writer.write_all(&serialized).await?;
    writer.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use tokio::io::{AsyncWriteExt, BufReader};

    use crate::stdio::{read_message_buffered, read_message_from};

    #[tokio::test]
    async fn read_message_buffered_is_cancel_safe_across_partial_lines() {
        let (mut writer, reader) = tokio::io::duplex(64);
        let mut reader = BufReader::new(reader);
        let mut line_buf = Vec::new();

        writer
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":1,")
            .await
            .unwrap();
        writer.flush().await.unwrap();

        // Simulate tokio::select! cancelling the read after the first chunk arrives.
        let cancelled = tokio::select! {
            biased;
            res = read_message_buffered(&mut reader, &mut line_buf) => {
                panic!("unexpected completion before newline: {res:?}");
            }
            _ = tokio::time::sleep(std::time::Duration::from_millis(20)) => true,
        };
        assert!(cancelled);
        assert!(!line_buf.is_empty());

        writer.write_all(b"\"method\":\"ping\"}\n").await.unwrap();
        writer.flush().await.unwrap();

        let message = read_message_buffered(&mut reader, &mut line_buf)
            .await
            .unwrap()
            .expect("should recover full JSON-RPC frame after cancellation");
        assert_eq!(
            message,
            json!({"jsonrpc": "2.0", "id": 1, "method": "ping"})
        );
    }

    #[tokio::test]
    async fn skips_blank_lines_cleanly() {
        let data = b"\n  \r\n{\"jsonrpc\":\"2.0\",\"id\":1}\n";
        let mut reader = BufReader::new(&data[..]);
        let msg = read_message_from(&mut reader).await.unwrap();
        assert_eq!(msg, Some(json!({"jsonrpc": "2.0", "id": 1})));
    }
}
