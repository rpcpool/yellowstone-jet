//! Builds one request in a connection's request buffer: the head in the head area, the body
//! after it.

use {
    super::{Client, RequestId, connection::Exchange, error::SendError, response::ResponseParser},
    crate::response::is_token_byte,
    std::time::Instant,
};

/// The bytes that end a head: the empty line.
const HEAD_END: &[u8] = b"\r\n";

/// A request being built on a free connection, from [`Client::request`]. Add headers with
/// [`RequestWriter::header`], then send with [`RequestWriter::send`] or
/// [`RequestWriter::send_with`]. Dropping it unsent leaves the connection free.
///
/// The client writes `host` (the endpoint's authority) and `content-length` itself. A body
/// is never chunked. `content-length` is left out only for an empty `GET` or `HEAD`.
///
/// # Examples
///
/// ```ignore
/// let Some(writer) = client.request("POST", "/?query=INSERT%20INTO%20t%20FORMAT%20JSONEachRow")
/// else {
///     return; // every connection is busy: poll, then try again
/// };
/// let request_id = writer
///     .header("content-type", "application/x-ndjson")
///     .send_with(|body| encode_rows(&rows, body))?;
/// ```
pub struct RequestWriter<'c, 'm> {
    client: &'c mut Client<'m>,
    connection_index: usize,
    /// Head bytes written so far, from the buffer's start.
    head_len: usize,
    head_request: bool,
    /// Omit `content-length` for an empty body.
    bodyless_method: bool,
    /// The first problem found while building; [`RequestWriter::send`] returns it.
    error: Option<SendError>,
}

impl<'c, 'm> RequestWriter<'c, 'm> {
    /// Starts `method target HTTP/1.1` and the `host` header on the free connection at
    /// `connection_index`. An invalid method or target is reported by `send`.
    pub(crate) fn new(
        client: &'c mut Client<'m>,
        connection_index: usize,
        method: &str,
        target: &str,
    ) -> Self {
        let mut writer = Self {
            head_request: method == "HEAD",
            bodyless_method: method == "GET" || method == "HEAD",
            client,
            connection_index,
            head_len: 0,
            error: None,
        };
        if method.is_empty() || !method.bytes().all(is_token_byte) {
            writer.error = Some(SendError::InvalidMethod);
        } else if target.is_empty() || !target.bytes().all(|byte| byte.is_ascii_graphic()) {
            writer.error = Some(SendError::InvalidTarget);
        } else {
            let client = &mut *writer.client;
            let head = &mut client.memory.slots_mut()[connection_index].request
                [..client.config.max_head_bytes];
            // `Endpoint` built the authority from a checked host, so it is a valid `host` value.
            let parts: [&[u8]; 6] = [
                method.as_bytes(),
                b" ",
                target.as_bytes(),
                b" HTTP/1.1\r\nhost: ",
                client.endpoint.authority().as_bytes(),
                b"\r\n",
            ];
            writer.error = append(head, &mut writer.head_len, &parts).err();
        }
        writer
    }

    /// Adds the header `name: value`.
    ///
    /// `name` is an HTTP token; `value` holds no CR, LF or NUL. `host`, `content-length` and
    /// `transfer-encoding` are refused because the client writes them itself. A refused
    /// header, or one that does not fit
    /// [`ClientConfig::max_head_bytes`](super::ClientConfig::max_head_bytes), is reported by
    /// `send`.
    #[must_use]
    pub fn header(mut self, name: &str, value: impl AsRef<[u8]>) -> Self {
        if self.error.is_some() {
            return self;
        }
        let value = value.as_ref();
        if name.is_empty()
            || !name.bytes().all(is_token_byte)
            || value
                .iter()
                .any(|&byte| matches!(byte, b'\r' | b'\n' | b'\0'))
        {
            self.error = Some(SendError::InvalidHeader);
        } else if ["host", "content-length", "transfer-encoding"]
            .iter()
            .any(|reserved| name.eq_ignore_ascii_case(reserved))
        {
            self.error = Some(SendError::ReservedHeader);
        } else {
            self.append(&[name.as_bytes(), b": ", value, b"\r\n"]);
        }
        self
    }

    /// The largest body this request can carry:
    /// [`ClientParams::request_bytes`](super::ClientParams::request_bytes)` -
    /// `[`ClientConfig::max_head_bytes`](super::ClientConfig::max_head_bytes).
    pub const fn body_capacity(&self) -> usize {
        self.client.memory.params().request_bytes - self.client.config.max_head_bytes
    }

    /// Copies `body` into the request buffer and queues the request; the next
    /// [`Client::poll`] starts sending it. The [`RequestId`] returned is the one its
    /// [`Completion`](super::Completion) carries.
    ///
    /// # Errors
    ///
    /// The first [`SendError`] found while building, or [`SendError::BodyTooLarge`] when
    /// `body` is longer than [`RequestWriter::body_capacity`]. Nothing is sent, and the
    /// connection stays free.
    pub fn send(self, body: &[u8]) -> Result<RequestId, SendError> {
        let capacity = self.body_capacity();
        if self.error.is_none() && body.len() > capacity {
            return Err(SendError::BodyTooLarge {
                body_bytes: body.len(),
                capacity,
            });
        }
        self.send_with(|buffer| {
            buffer[..body.len()].copy_from_slice(body);
            body.len()
        })
    }

    /// Lets `fill` write the body straight into the request buffer, then queues the request
    /// like [`RequestWriter::send`]. `fill` gets [`RequestWriter::body_capacity`] bytes and
    /// returns how many it wrote. Use it to encode a large body without a copy.
    ///
    /// # Errors
    ///
    /// The first [`SendError`] found while building, before `fill` runs; or
    /// [`SendError::HeadTooLarge`] when the `content-length` header no longer fits, after it
    /// ran. Nothing is sent, and the connection stays free.
    ///
    /// # Panics
    ///
    /// Panics if `fill` returns more than the length of the slice it was given.
    pub fn send_with(
        mut self,
        fill: impl FnOnce(&mut [u8]) -> usize,
    ) -> Result<RequestId, SendError> {
        if let Some(error) = self.error {
            return Err(error);
        }
        let max_head_bytes = self.client.config.max_head_bytes;
        let slot = &mut self.client.memory.slots_mut()[self.connection_index];
        let body_area = &mut slot.request[max_head_bytes..];
        let body_len = fill(body_area);
        assert!(
            body_len <= body_area.len(),
            "`fill` wrote {body_len} bytes into a body area of {}",
            body_area.len()
        );
        if body_len > 0 || !self.bodyless_method {
            let mut digits = [0; 20];
            let digits = format_decimal(body_len, &mut digits);
            self.append(&[b"content-length: ", digits, b"\r\n"]);
        }
        self.append(&[HEAD_END]);
        if let Some(error) = self.error {
            return Err(error);
        }
        let client = self.client;
        let request_id = RequestId(client.next_request_id);
        client.next_request_id += 1;
        let deadline = Instant::now() + client.config.request_timeout;
        client.memory.slots_mut()[self.connection_index]
            .connection
            .begin(Exchange {
                request_id,
                head_len: self.head_len,
                body_start: max_head_bytes,
                body_len,
                sent: 0,
                deadline,
                received: 0,
                address_index: 0,
                parser: ResponseParser::new(self.head_request),
            });
        client.in_flight += 1;
        client.may_have_deadlines = true;
        client.memory.push_ready(self.connection_index);
        Ok(request_id)
    }

    /// Appends `parts` to the head, recording [`SendError::HeadTooLarge`] if they do not fit.
    fn append(&mut self, parts: &[&[u8]]) {
        let max_head_bytes = self.client.config.max_head_bytes;
        let head =
            &mut self.client.memory.slots_mut()[self.connection_index].request[..max_head_bytes];
        if let Err(error) = append(head, &mut self.head_len, parts) {
            self.error = Some(error);
        }
    }
}

/// Appends all of `parts` to `head[..*head_len]`, or none of them when they do not fit.
fn append(head: &mut [u8], head_len: &mut usize, parts: &[&[u8]]) -> Result<(), SendError> {
    let len: usize = parts.iter().map(|part| part.len()).sum();
    if *head_len + len > head.len() {
        return Err(SendError::HeadTooLarge);
    }
    for part in parts {
        head[*head_len..*head_len + part.len()].copy_from_slice(part);
        *head_len += part.len();
    }
    Ok(())
}

/// Writes `value` in decimal at the end of `buffer`, which fits any `usize`; returns the
/// digits.
fn format_decimal(mut value: usize, buffer: &mut [u8; 20]) -> &[u8] {
    let mut start = buffer.len();
    loop {
        start -= 1;
        // `value % 10` is a single digit, so the cast cannot truncate.
        buffer[start] = b'0' + (value % 10) as u8;
        value /= 10;
        if value == 0 {
            return &buffer[start..];
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_decimal_writes_every_digit() {
        for value in [0, 7, 10, 4096, 1 << 20, usize::MAX] {
            let mut buffer = [0; 20];
            assert_eq!(
                format_decimal(value, &mut buffer),
                value.to_string().as_bytes()
            );
        }
    }
}
