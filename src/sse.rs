use std::mem;
use std::time::Duration;

use crate::error::{Error, Result};

const MAX_SSE_BUFFER_BYTES: usize = 64 * 1024 * 1024;
const UTF8_BOM: char = '\u{FEFF}';

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SseEvent {
    pub event: String,
    pub data: String,
    pub id: Option<String>,
    pub retry: Option<Duration>,
}

#[derive(Debug, Default)]
pub struct SseParser {
    buffer: Vec<u8>,
    cursor: usize,
    started: bool,
    current_event: Option<String>,
    current_data: String,
    current_id: Option<String>,
    current_retry: Option<Duration>,
    skip_leading_lf: bool,
}

impl SseParser {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn feed(&mut self, chunk: &[u8]) -> Result<Vec<SseEvent>> {
        let unread = self.buffer.len().saturating_sub(self.cursor);
        if unread.saturating_add(chunk.len()) > MAX_SSE_BUFFER_BYTES {
            self.buffer.clear();
            self.cursor = 0;
            return Err(Error::Message(format!(
                "SSE buffer exceeded maximum size ({MAX_SSE_BUFFER_BYTES} bytes)"
            )));
        }

        self.buffer.extend_from_slice(chunk);
        let mut events = Vec::new();

        while let Some((start, end)) = self.next_line_range() {
            let mut line = std::str::from_utf8(&self.buffer[start..end])
                .map_err(|error| Error::Message(format!("invalid SSE UTF-8: {error}")))?;

            if !self.started {
                self.started = true;
                if let Some(stripped) = line.strip_prefix(UTF8_BOM) {
                    line = stripped;
                }
            }

            if line.is_empty() {
                if let Some(event) = self.finish_event() {
                    events.push(event);
                }
                continue;
            }

            if line.starts_with(':') {
                continue;
            }

            let (field, value) = match line.split_once(':') {
                Some((field, value)) => (field, value.strip_prefix(' ').unwrap_or(value)),
                None => (line, ""),
            };

            match field {
                "event" => self.current_event = Some(value.to_string()),
                "data" => {
                    self.current_data.push_str(value);
                    self.current_data.push('\n');
                }
                "id" if !value.contains('\0') => {
                    self.current_id = Some(value.to_string());
                }
                "retry" => {
                    if let Ok(parsed) = value.parse::<u64>() {
                        self.current_retry = Some(Duration::from_millis(parsed));
                    }
                }
                "id" => {}
                _ => {}
            }
        }

        self.compact_buffer();
        Ok(events)
    }

    pub fn finish(&mut self) -> Option<SseEvent> {
        self.finish_event()
    }

    /// Returns the `(start, end)` byte range of the next line in `self.buffer`, accepting
    /// CRLF, LF, or a bare CR as the terminator, advancing `self.cursor` in O(1).
    fn next_line_range(&mut self) -> Option<(usize, usize)> {
        if self.skip_leading_lf && self.cursor < self.buffer.len() {
            self.skip_leading_lf = false;
            if self.buffer[self.cursor] == b'\n' {
                self.cursor += 1;
            }
        }

        let remaining = &self.buffer[self.cursor..];
        let rel_pos = remaining
            .iter()
            .position(|byte| *byte == b'\n' || *byte == b'\r')?;
        let start = self.cursor;
        let end = start + rel_pos;
        let terminator_len = match (self.buffer[end], self.buffer.get(end + 1)) {
            (b'\r', Some(b'\n')) => 2,
            (b'\r', None) => {
                // The matching LF of a CRLF may arrive with the next chunk.
                self.skip_leading_lf = true;
                1
            }
            _ => 1,
        };

        self.cursor = end + terminator_len;
        Some((start, end))
    }

    fn compact_buffer(&mut self) {
        if self.cursor == 0 {
            return;
        }
        if self.cursor >= self.buffer.len() {
            self.buffer.clear();
        } else {
            self.buffer.drain(..self.cursor);
        }
        self.cursor = 0;
    }

    fn finish_event(&mut self) -> Option<SseEvent> {
        if self.current_data.is_empty()
            && self.current_event.is_none()
            && self.current_id.is_none()
            && self.current_retry.is_none()
        {
            return None;
        }

        let mut data = mem::take(&mut self.current_data);
        if data.ends_with('\n') {
            data.pop();
        }

        let event = SseEvent {
            event: self
                .current_event
                .take()
                .unwrap_or_else(|| "message".to_string()),
            data,
            id: self.current_id.take(),
            retry: self.current_retry.take(),
        };

        Some(event)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::sse::{SseEvent, SseParser};

    #[test]
    fn parses_multiline_events_and_metadata() {
        let mut parser = SseParser::new();
        let events = parser
            .feed(b"event: endpoint\nid: 42\nretry: 1500\ndata: /messages\ndata: /next\n\n")
            .expect("parse");

        assert_eq!(
            events,
            vec![SseEvent {
                event: "endpoint".to_string(),
                data: "/messages\n/next".to_string(),
                id: Some("42".to_string()),
                retry: Some(Duration::from_millis(1_500)),
            }]
        );
    }

    #[test]
    fn accepts_cr_line_endings_across_chunks() {
        let mut parser = SseParser::new();
        let mut events = parser.feed(b"data: one\r").expect("parse");
        events.extend(parser.feed(b"\n\rdata: two\r\r").expect("parse"));

        let data = events
            .into_iter()
            .map(|event| event.data)
            .collect::<Vec<_>>();
        assert_eq!(data, vec!["one".to_string(), "two".to_string()]);
    }

    #[test]
    fn preserves_standalone_retry_events() {
        let mut parser = SseParser::new();
        let events = parser.feed(b"retry: 2500\n\n").expect("parse");

        assert_eq!(
            events,
            vec![SseEvent {
                event: "message".to_string(),
                data: String::new(),
                id: None,
                retry: Some(Duration::from_millis(2_500)),
            }]
        );
    }

    #[test]
    fn strips_leading_utf8_bom() {
        let mut parser = SseParser::new();
        let events = parser
            .feed("\u{FEFF}data: {\"ok\":true}\n\n".as_bytes())
            .expect("parse");

        assert_eq!(events.len(), 1);
        assert_eq!(events[0].data, "{\"ok\":true}");
    }
}
