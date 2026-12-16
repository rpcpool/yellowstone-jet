//! Writing a response straight into the connection's send buffer.

use std::{io::Write, marker::PhantomData};

/// Header names the server writes itself; a handler may not set them.
const RESERVED_HEADERS: [&str; 3] = ["content-length", "connection", "transfer-encoding"];

/// Bytes kept free at the start of the send buffer for the status line, which is written
/// last (when the status is known) and ends exactly where the headers begin. The longest
/// line is `HTTP/1.1 431 Request Header Fields Too Large\r\n`, 46 bytes.
const STATUS_LINE_RESERVE: usize = 48;

/// Longest `content-length` and `connection` lines plus the blank line that ends the head.
const TRAILER_RESERVE: usize = "content-length: \r\nconnection: keep-alive\r\n\r\n".len() + 20;

/// Smallest send buffer: room for the status line, a `content-type`, the trailer and a
/// 64-byte body, which covers every response the server writes on its own.
pub(crate) const MIN_SEND_BYTES: usize = 512;

/// The body sent, with status 500, in place of a response that does not fit.
const TOO_LARGE_BODY: &[u8] = b"response too large for the send buffer";

/// What a [`Handler`](crate::Handler) answers with: headers are added with
/// [`ResponseWriter::header`], then [`ResponseWriter::send`] writes the status and body.
///
/// Everything is written in place, into the connection's send buffer
/// ([`ServerParams::send_bytes`](crate::ServerParams::send_bytes)); nothing is allocated.
/// The server adds `content-length` and `connection` itself. A response that does not fit is
/// replaced by `500 response too large for the send buffer`; check
/// [`ResponseWriter::body_capacity`] first when the body's size varies.
///
/// # Examples
///
/// ```ignore
/// fn handle<'r>(&mut self, request: &Request<'_>, response: ResponseWriter<'r>) -> Sent<'r> {
///     response
///         .header("content-type", "application/json")
///         .send(200, br#"{"ok":true}"#)
/// }
/// ```
pub struct ResponseWriter<'a> {
    buffer: &'a mut [u8],
    /// Where the next header goes.
    cursor: usize,
    /// A header did not fit; `send` will answer 500.
    overflowed: bool,
    keep_alive: bool,
    include_body: bool,
    /// Zero the request's bytes once it is answered: [`ResponseWriter::wipe_request`].
    wipe_request: bool,
}

/// Proof that a response was written, returned by [`ResponseWriter::send`] and handed back
/// to the server. Its lifetime ties it to the writer of the current request, so a handler
/// cannot return one from an earlier request.
#[must_use = "return it from `Handler::handle`"]
pub struct Sent<'a> {
    start: usize,
    end: usize,
    /// The handler asked for the request's bytes to be zeroed.
    wipe_request: bool,
    buffer: PhantomData<&'a mut [u8]>,
}

impl Sent<'_> {
    /// Where the written response starts in the send buffer.
    pub(crate) const fn start(&self) -> usize {
        self.start
    }

    /// Where the written response ends in the send buffer.
    pub(crate) const fn end(&self) -> usize {
        self.end
    }

    /// Whether the handler asked for the request's bytes to be zeroed.
    pub(crate) const fn wipes_request(&self) -> bool {
        self.wipe_request
    }
}

impl<'a> ResponseWriter<'a> {
    /// Starts a response in `buffer`.
    ///
    /// # Arguments
    ///
    /// * `buffer` - The whole send buffer, at least [`MIN_SEND_BYTES`] long.
    /// * `keep_alive` - Whether to announce `connection: keep-alive` or `connection: close`.
    /// * `include_body` - `false` answers a `HEAD` request: `content-length` still states the
    ///   body's length, but no body follows.
    pub(crate) fn new(buffer: &'a mut [u8], keep_alive: bool, include_body: bool) -> Self {
        debug_assert!(buffer.len() >= MIN_SEND_BYTES);
        Self {
            buffer,
            cursor: STATUS_LINE_RESERVE,
            overflowed: false,
            keep_alive,
            include_body,
            wipe_request: false,
        }
    }

    /// Asks the server to zero the request's bytes (its head and body) in the connection's
    /// receive buffer once this response is written, instead of leaving them there until
    /// later requests overwrite them. Call it when a request carries a secret, such as a
    /// private key. It costs a pass over the request's bytes, so requests that carry
    /// nothing secret should not ask.
    ///
    /// It covers the receive buffer only: copies the handler made, and the kernel's socket
    /// buffers, are not touched. Bytes the client pipelined after this request are kept for
    /// the next one.
    ///
    /// # Returns
    ///
    /// The writer.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// fn handle<'r>(&mut self, request: &Request<'_>, response: ResponseWriter<'r>) -> Sent<'r> {
    ///     let identity = load_keypair(request.body());
    ///     response.wipe_request().send(200, b"")
    /// }
    /// ```
    #[must_use = "the writer is consumed: send the response with the writer this returns"]
    pub const fn wipe_request(mut self) -> Self {
        self.wipe_request = true;
        self
    }

    /// Adds a header. Calling it twice with the same name sends the header twice.
    ///
    /// # Arguments
    ///
    /// * `name` - A header name: letters, digits and ``!#$%&'*+-.^_`|~``. Not
    ///   `content-length`, `connection` or `transfer-encoding`, which the server writes.
    /// * `value` - The header value: no control characters other than tab, so no `\r` or `\n`.
    ///
    /// # Returns
    ///
    /// The writer. If the header does not fit, the response becomes a 500 when sent.
    ///
    /// # Panics
    ///
    /// Panics if `name` is empty, has a character a header name may not have, or is one of the
    /// three reserved names; or if `value` has a control character. Letting a `\r\n` through
    /// would let a handler's data forge extra headers or a second response.
    pub fn header(mut self, name: &str, value: &str) -> Self {
        assert!(
            !name.is_empty() && name.bytes().all(is_token_byte),
            "invalid header name {name:?}"
        );
        assert!(
            !RESERVED_HEADERS
                .iter()
                .any(|reserved| name.eq_ignore_ascii_case(reserved)),
            "header {name:?} is written by the server"
        );
        assert!(
            value
                .bytes()
                .all(|byte| byte == b'\t' || (byte >= 0x20 && byte != 0x7f)),
            "invalid header value {value:?}"
        );
        self.append(&[name.as_bytes(), b": ", value.as_bytes(), b"\r\n"]);
        self
    }

    /// The largest body [`ResponseWriter::send`] can still write after the headers added so
    /// far.
    ///
    /// # Returns
    ///
    /// A size in bytes; 0 when a header already did not fit.
    pub const fn body_capacity(&self) -> usize {
        if self.overflowed {
            return 0;
        }
        self.buffer
            .len()
            .saturating_sub(self.cursor)
            .saturating_sub(TRAILER_RESERVE)
    }

    /// Writes the status and body and finishes the response.
    ///
    /// # Arguments
    ///
    /// * `status` - The status code, from 200 to 599. Interim `1xx` responses are sent by the
    ///   server itself.
    /// * `body` - The body bytes; may be empty.
    ///
    /// # Returns
    ///
    /// The [`Sent`] to return from [`Handler::handle`](crate::Handler::handle). If the
    /// response did not fit, a `500` was written instead.
    ///
    /// # Panics
    ///
    /// Panics if `status` is outside 200..=599.
    pub fn send(mut self, status: u16, body: &[u8]) -> Sent<'a> {
        assert!(
            (200..=599).contains(&status),
            "status {status} is outside 200..=599"
        );
        let mut status = status;
        if !self.finish(body) {
            tracing::warn!(
                status,
                body_len = body.len(),
                "response does not fit the send buffer; sending 500"
            );
            self.cursor = STATUS_LINE_RESERVE;
            self.overflowed = false;
            status = 500;
            let fits = self.finish(TOO_LARGE_BODY);
            debug_assert!(fits, "MIN_SEND_BYTES holds the fallback response");
        }
        let start = self.write_status_line(status);
        Sent {
            start,
            end: self.cursor,
            wipe_request: self.wipe_request,
            buffer: PhantomData,
        }
    }

    /// Sends `text` as `text/plain; charset=utf-8`.
    ///
    /// # Arguments
    ///
    /// * `status` - The status code, from 200 to 599.
    /// * `text` - The body.
    ///
    /// # Returns
    ///
    /// As [`ResponseWriter::send`].
    ///
    /// # Panics
    ///
    /// Panics if `status` is outside 200..=599.
    pub fn send_text(self, status: u16, text: &str) -> Sent<'a> {
        self.header("content-type", "text/plain; charset=utf-8")
            .send(status, text.as_bytes())
    }

    /// Writes `content-length`, `connection`, the blank line and the body after the headers.
    ///
    /// # Arguments
    ///
    /// * `body` - The body; its length is stated even when it is not included.
    ///
    /// # Returns
    ///
    /// `false` when it does not fit, or a header did not fit earlier.
    fn finish(&mut self, body: &[u8]) -> bool {
        let mut digits = [0u8; 20];
        let digits_len = {
            let mut window = &mut digits[..];
            // A usize has at most 20 decimal digits, so this cannot run out of room.
            let _ = write!(window, "{}", body.len());
            20 - window.len()
        };
        let connection: &[u8] = if self.keep_alive {
            b"keep-alive"
        } else {
            b"close"
        };
        let body = if self.include_body { body } else { &[] };
        self.append(&[
            b"content-length: ",
            &digits[..digits_len],
            b"\r\nconnection: ",
            connection,
            b"\r\n\r\n",
            body,
        ]);
        !self.overflowed
    }

    /// Writes the status line so that it ends where the headers begin.
    ///
    /// # Arguments
    ///
    /// * `status` - The status code.
    ///
    /// # Returns
    ///
    /// Where the response now starts in the buffer.
    fn write_status_line(&mut self, status: u16) -> usize {
        let mut line = [0u8; STATUS_LINE_RESERVE];
        let line_len = {
            let mut window = &mut line[..];
            // The longest status line fits `STATUS_LINE_RESERVE` (see its docs).
            let _ = write!(window, "HTTP/1.1 {status} {}\r\n", reason_phrase(status));
            STATUS_LINE_RESERVE - window.len()
        };
        let start = STATUS_LINE_RESERVE - line_len;
        self.buffer[start..STATUS_LINE_RESERVE].copy_from_slice(&line[..line_len]);
        start
    }

    /// Appends `parts` at the cursor, all or nothing.
    ///
    /// # Arguments
    ///
    /// * `parts` - Byte strings written one after another.
    ///
    /// Marks the writer overflowed, and writes nothing, when they do not all fit.
    fn append(&mut self, parts: &[&[u8]]) {
        if self.overflowed {
            return;
        }
        let total: usize = parts.iter().map(|part| part.len()).sum();
        if total > self.buffer.len() - self.cursor {
            self.overflowed = true;
            return;
        }
        for part in parts {
            self.buffer[self.cursor..self.cursor + part.len()].copy_from_slice(part);
            self.cursor += part.len();
        }
    }
}

/// Whether `byte` may appear in a header name (an RFC 9110 `tchar`).
///
/// # Arguments
///
/// * `byte` - The byte to test.
///
/// # Returns
///
/// `true` for ASCII letters, digits and ``!#$%&'*+-.^_`|~``.
pub(crate) fn is_token_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte)
}

/// The reason phrase that follows a status code on the status line.
///
/// # Arguments
///
/// * `status` - The status code.
///
/// # Returns
///
/// The standard phrase for the codes this server sends, and an empty string for others
/// (clients ignore the phrase).
const fn reason_phrase(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        202 => "Accepted",
        204 => "No Content",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        408 => "Request Timeout",
        411 => "Length Required",
        413 => "Content Too Large",
        415 => "Unsupported Media Type",
        417 => "Expectation Failed",
        429 => "Too Many Requests",
        431 => "Request Header Fields Too Large",
        500 => "Internal Server Error",
        501 => "Not Implemented",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        _ => "",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Runs `write` on a writer over a `len`-byte buffer and returns the bytes it sent.
    fn written_with(
        len: usize,
        keep_alive: bool,
        include_body: bool,
        write: impl for<'r> FnOnce(ResponseWriter<'r>) -> Sent<'r>,
    ) -> String {
        let mut buffer = vec![0xAAu8; len];
        let sent = write(ResponseWriter::new(&mut buffer, keep_alive, include_body));
        let (start, end) = (sent.start(), sent.end());
        String::from_utf8(buffer[start..end].to_vec()).unwrap()
    }

    fn written(write: impl for<'r> FnOnce(ResponseWriter<'r>) -> Sent<'r>) -> String {
        written_with(MIN_SEND_BYTES, true, true, write)
    }

    #[test]
    fn serializes_status_line_headers_length_connection_and_body() {
        assert_eq!(
            written(|response| response.header("X-A", "1").send(200, b"hi")),
            "HTTP/1.1 200 OK\r\nX-A: 1\r\ncontent-length: 2\r\nconnection: keep-alive\r\n\r\nhi"
        );
    }

    #[test]
    fn close_is_announced_when_not_keeping_alive() {
        let text = written_with(MIN_SEND_BYTES, false, true, |response| {
            response.send(204, b"")
        });
        assert!(text.contains("connection: close\r\n"), "{text}");
    }

    #[test]
    fn head_response_states_the_length_but_sends_no_body() {
        let text = written_with(MIN_SEND_BYTES, true, false, |response| {
            response.send(200, b"hello")
        });
        assert!(text.contains("content-length: 5\r\n"), "{text}");
        assert!(text.ends_with("\r\n\r\n"), "{text}");
    }

    #[test]
    fn empty_body_has_zero_length() {
        let text = written(|response| response.send(200, b""));
        assert!(text.contains("content-length: 0\r\n"), "{text}");
        assert!(text.ends_with("\r\n\r\n"), "{text}");
    }

    #[test]
    fn send_text_sets_a_plain_text_content_type() {
        let text = written(|response| response.send_text(404, "nope"));
        assert!(text.starts_with("HTTP/1.1 404 Not Found\r\n"), "{text}");
        assert!(
            text.contains("content-type: text/plain; charset=utf-8\r\n"),
            "{text}"
        );
        assert!(text.ends_with("nope"), "{text}");
    }

    #[test]
    fn unknown_status_has_an_empty_reason_phrase() {
        let text = written(|response| response.send(599, b""));
        assert!(text.starts_with("HTTP/1.1 599 \r\n"), "{text}");
    }

    #[test]
    fn longest_status_line_fits_the_reserve() {
        let text = written(|response| response.send(431, b""));
        assert!(
            text.starts_with("HTTP/1.1 431 Request Header Fields Too Large\r\n"),
            "{text}"
        );
    }

    #[test]
    fn same_header_name_twice_is_sent_twice() {
        let text = written(|response| {
            response
                .header("set-cookie", "a=1")
                .header("set-cookie", "b=2")
                .send(200, b"")
        });
        assert!(
            text.contains("set-cookie: a=1\r\nset-cookie: b=2\r\n"),
            "{text}"
        );
    }

    #[test]
    fn body_of_exactly_the_capacity_fits_and_one_more_byte_becomes_500() {
        let len = 1000;
        let capacity = {
            let mut buffer = vec![0u8; len];
            ResponseWriter::new(&mut buffer, true, true).body_capacity()
        };
        // The capacity assumes the longest content-length; a shorter one leaves slack, so
        // probe for the real edge from the capacity upwards.
        let fits = |body_len: usize| {
            let body = vec![b'x'; body_len];
            written_with(len, true, true, |response| response.send(200, &body))
                .starts_with("HTTP/1.1 200")
        };
        assert!(fits(capacity));
        let edge = (capacity..len)
            .take_while(|&body_len| fits(body_len))
            .last()
            .unwrap();
        let text = {
            let body = vec![b'x'; edge + 1];
            written_with(len, true, true, |response| response.send(200, &body))
        };
        assert!(
            text.starts_with("HTTP/1.1 500 Internal Server Error\r\n"),
            "{text}"
        );
        assert!(
            text.ends_with("response too large for the send buffer"),
            "{text}"
        );
    }

    #[test]
    fn header_that_does_not_fit_turns_the_response_into_500() {
        let text = written(|response| {
            let long = "v".repeat(MIN_SEND_BYTES);
            let response = response.header("x-long", &long);
            assert_eq!(response.body_capacity(), 0);
            response.header("x-after", "1").send(200, b"ok")
        });
        assert!(text.starts_with("HTTP/1.1 500"), "{text}");
        assert!(!text.contains("x-long"), "{text}");
        assert!(!text.contains("x-after"), "{text}");
    }

    #[test]
    fn fallback_keeps_the_connection_setting() {
        let text = written_with(MIN_SEND_BYTES, false, true, |response| {
            response.send(200, &[b'x'; MIN_SEND_BYTES])
        });
        assert!(text.starts_with("HTTP/1.1 500"), "{text}");
        assert!(text.contains("connection: close\r\n"), "{text}");
    }

    #[test]
    fn head_response_for_a_body_larger_than_the_buffer_still_fits() {
        // The body is never written for HEAD, so only its length has to fit.
        let text = written_with(MIN_SEND_BYTES, true, false, |response| {
            response.send(200, &[b'x'; 4 * MIN_SEND_BYTES])
        });
        assert!(text.starts_with("HTTP/1.1 200"), "{text}");
        assert!(text.contains("content-length: 2048\r\n"), "{text}");
        assert!(text.ends_with("\r\n\r\n"), "{text}");
    }

    #[test]
    fn smallest_send_buffer_holds_the_servers_own_largest_response() {
        // A refusal: content-type plus a 64-byte message, without keep-alive.
        let text = written_with(MIN_SEND_BYTES, true, true, |response| {
            response.send_text(431, &"m".repeat(64))
        });
        assert!(text.starts_with("HTTP/1.1 431"), "{text}");
    }

    #[test]
    fn body_capacity_shrinks_as_headers_are_added() {
        let mut buffer = vec![0u8; MIN_SEND_BYTES];
        let response = ResponseWriter::new(&mut buffer, true, true);
        let before = response.body_capacity();
        let response = response.header("a", "b");
        assert_eq!(response.body_capacity(), before - "a: b\r\n".len());
    }

    #[test]
    fn status_limits_are_inclusive() {
        assert!(written(|response| response.send(200, b"")).starts_with("HTTP/1.1 200"));
        assert!(written(|response| response.send(599, b"")).starts_with("HTTP/1.1 599"));
    }

    #[test]
    #[should_panic(expected = "outside 200..=599")]
    fn status_below_200_panics() {
        let _ = written(|response| response.send(199, b""));
    }

    #[test]
    #[should_panic(expected = "outside 200..=599")]
    fn status_above_599_panics() {
        let _ = written(|response| response.send(600, b""));
    }

    #[test]
    #[should_panic(expected = "invalid header value")]
    fn header_value_with_crlf_panics() {
        let _ = written(|response| response.header("x", "a\r\nset-cookie: evil").send(200, b""));
    }

    #[test]
    #[should_panic(expected = "invalid header value")]
    fn header_value_with_nul_panics() {
        let _ = written(|response| response.header("x", "a\0b").send(200, b""));
    }

    #[test]
    fn header_value_with_tab_is_allowed() {
        let text = written(|response| response.header("x", "a\tb").send(200, b""));
        assert!(text.contains("x: a\tb\r\n"), "{text}");
    }

    #[test]
    #[should_panic(expected = "invalid header name")]
    fn empty_header_name_panics() {
        let _ = written(|response| response.header("", "v").send(200, b""));
    }

    #[test]
    #[should_panic(expected = "invalid header name")]
    fn header_name_with_colon_panics() {
        let _ = written(|response| response.header("a:b", "v").send(200, b""));
    }

    #[test]
    #[should_panic(expected = "invalid header name")]
    fn header_name_with_space_panics() {
        let _ = written(|response| response.header("a b", "v").send(200, b""));
    }

    #[test]
    #[should_panic(expected = "written by the server")]
    fn reserved_content_length_panics() {
        let _ = written(|response| response.header("Content-Length", "1").send(200, b""));
    }

    #[test]
    #[should_panic(expected = "written by the server")]
    fn reserved_connection_panics() {
        let _ = written(|response| response.header("connection", "close").send(200, b""));
    }

    #[test]
    #[should_panic(expected = "written by the server")]
    fn reserved_transfer_encoding_panics() {
        let _ = written(|response| {
            response
                .header("TRANSFER-ENCODING", "chunked")
                .send(200, b"")
        });
    }
}
