//! Parses one HTTP/1.1 response out of a connection's receive buffer, without doing any I/O.
//!
//! The caller appends received bytes to the buffer and calls [`ResponseParser::advance`]
//! after each read. Interim (`1xx`) responses are dropped and chunked framing is removed in
//! place, so a finished response is always a head followed by a contiguous body.

use std::ops::Range;

/// Most header fields a response may carry.
pub(crate) const MAX_RESPONSE_HEADERS: usize = 64;

/// Longest chunk-size line (size, extensions and CRLF) accepted before the response is
/// refused.
const MAX_CHUNK_LINE_BYTES: usize = 1024;

/// Why a response could not be parsed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResponseError {
    /// The response does not fit the receive buffer.
    TooLarge,
    /// The bytes are not a valid HTTP/1.1 response; the text says what is wrong.
    Malformed(&'static str),
    /// The peer closed the connection partway through the response.
    Truncated,
    /// The peer closed the connection before sending any byte of a response.
    ClosedBeforeResponse,
}

/// A complete response in the receive buffer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Parsed {
    /// Bytes of the status line and headers, from the buffer's start.
    pub(crate) head_len: usize,
    /// Where the body is in the buffer.
    pub(crate) body: Range<usize>,
    /// The connection may carry another request: the server did not ask to close it, the
    /// body did not run to the end of the stream, and nothing followed the response.
    pub(crate) keep_alive: bool,
}

/// Parses the response to one request, across as many reads as it takes.
pub(crate) struct ResponseParser {
    /// The request was a `HEAD`, so the response has no body whatever its headers say.
    head_request: bool,
    stage: Stage,
}

enum Stage {
    Head,
    Body(Body),
}

/// What is known once the head is parsed.
struct Body {
    head_len: usize,
    /// The head allows keep-alive; the framing may still forbid it.
    keep_alive: bool,
    framing: Framing,
}

enum Framing {
    /// `HEAD`, `204` or `304`: the response ends with its head.
    Empty,
    /// `Content-Length`: the response ends at `end`.
    Length { end: usize },
    /// `Transfer-Encoding: chunked`.
    Chunked(Chunked),
    /// Neither: the body runs to the end of the stream.
    UntilClose,
}

/// Progress through a chunked body. Decoded bytes sit at `head_len..body_end`; raw bytes not
/// yet parsed start at `cursor`, which never falls behind `body_end`.
struct Chunked {
    body_end: usize,
    cursor: usize,
    state: ChunkState,
}

#[derive(Clone, Copy)]
enum ChunkState {
    /// Expecting a chunk-size line.
    Size,
    /// Copying chunk data; `remaining` bytes of this chunk are still to come.
    Data { remaining: u64 },
    /// Expecting the CRLF after a chunk's data.
    DataEnd,
    /// After the last chunk: skipping trailer fields up to the empty line.
    Trailers,
}

impl ResponseParser {
    /// A parser for the response to a request; `head_request` when that request is a `HEAD`.
    pub(crate) const fn new(head_request: bool) -> Self {
        Self {
            head_request,
            stage: Stage::Head,
        }
    }

    /// Parses what `buffer[..*filled]` holds so far.
    ///
    /// Call after every read, with `peer_closed` once a read returned 0. May move bytes within
    /// `buffer` and lower `*filled`: an interim response is removed, and chunked framing is
    /// stripped so the body is contiguous. Returns `None` while more bytes are needed; the
    /// buffer then has room for at least one more byte.
    ///
    /// # Errors
    ///
    /// [`ResponseError::TooLarge`] when the response cannot fit `buffer`,
    /// [`ResponseError::Malformed`] for invalid bytes, [`ResponseError::Truncated`] or
    /// [`ResponseError::ClosedBeforeResponse`] when `peer_closed` comes before the end.
    pub(crate) fn advance(
        &mut self,
        buffer: &mut [u8],
        filled: &mut usize,
        peer_closed: bool,
    ) -> Result<Option<Parsed>, ResponseError> {
        loop {
            match &mut self.stage {
                Stage::Head => match parse_head(&buffer[..*filled], self.head_request)? {
                    HeadProgress::Partial => {
                        return if *filled == 0 && peer_closed {
                            Err(ResponseError::ClosedBeforeResponse)
                        } else if peer_closed {
                            Err(ResponseError::Truncated)
                        } else if *filled == buffer.len() {
                            Err(ResponseError::TooLarge)
                        } else {
                            Ok(None)
                        };
                    }
                    HeadProgress::Interim { head_len } => {
                        // The final response follows the interim one: drop the interim head.
                        buffer.copy_within(head_len..*filled, 0);
                        *filled -= head_len;
                    }
                    HeadProgress::Final(head) => {
                        let framing = match head.framing {
                            FramingKind::Empty => Framing::Empty,
                            FramingKind::Length(length) => {
                                let end = head
                                    .head_len
                                    .checked_add(length)
                                    .filter(|end| *end <= buffer.len())
                                    .ok_or(ResponseError::TooLarge)?;
                                Framing::Length { end }
                            }
                            FramingKind::Chunked => Framing::Chunked(Chunked {
                                body_end: head.head_len,
                                cursor: head.head_len,
                                state: ChunkState::Size,
                            }),
                            FramingKind::UntilClose => Framing::UntilClose,
                        };
                        self.stage = Stage::Body(Body {
                            head_len: head.head_len,
                            keep_alive: head.keep_alive,
                            framing,
                        });
                    }
                },
                Stage::Body(body) => return body.advance(buffer, filled, peer_closed),
            }
        }
    }
}

impl Body {
    /// Continues with the body; see [`ResponseParser::advance`].
    fn advance(
        &mut self,
        buffer: &mut [u8],
        filled: &mut usize,
        peer_closed: bool,
    ) -> Result<Option<Parsed>, ResponseError> {
        let head_len = self.head_len;
        let (body_end, consumed) = match &mut self.framing {
            Framing::Empty => (head_len, head_len),
            Framing::Length { end } => {
                if *filled < *end {
                    return if peer_closed {
                        Err(ResponseError::Truncated)
                    } else {
                        // `end` fits the buffer, so there is room for the rest.
                        Ok(None)
                    };
                }
                (*end, *end)
            }
            Framing::UntilClose => {
                if !peer_closed {
                    return if *filled == buffer.len() {
                        Err(ResponseError::TooLarge)
                    } else {
                        Ok(None)
                    };
                }
                self.keep_alive = false;
                (*filled, *filled)
            }
            Framing::Chunked(chunked) => match chunked.advance(buffer, filled, peer_closed)? {
                Some(consumed) => (chunked.body_end, consumed),
                None => return Ok(None),
            },
        };
        Ok(Some(Parsed {
            head_len,
            body: head_len..body_end,
            // Bytes past the response were never asked for: the connection is out of step.
            keep_alive: self.keep_alive && *filled == consumed,
        }))
    }
}

impl Chunked {
    /// Decodes as much of the chunked body as `buffer[..*filled]` holds, moving chunk data
    /// down to `body_end` and the unparsed rest right after it.
    ///
    /// Returns the end of the raw response (past the trailers' empty line) once the last chunk
    /// and trailers are in, `None` while more bytes are needed.
    fn advance(
        &mut self,
        buffer: &mut [u8],
        filled: &mut usize,
        peer_closed: bool,
    ) -> Result<Option<usize>, ResponseError> {
        loop {
            let available = *filled - self.cursor;
            match self.state {
                ChunkState::Size => {
                    let Some(line_len) = find_crlf(&buffer[self.cursor..*filled]) else {
                        if available >= MAX_CHUNK_LINE_BYTES {
                            return Err(ResponseError::Malformed("chunk size line too long"));
                        }
                        break;
                    };
                    let size = parse_chunk_size(&buffer[self.cursor..self.cursor + line_len])?;
                    self.cursor += line_len + 2;
                    self.state = if size == 0 {
                        ChunkState::Trailers
                    } else {
                        ChunkState::Data { remaining: size }
                    };
                }
                ChunkState::Data { remaining } => {
                    if available == 0 {
                        break;
                    }
                    // `take` fits `available`, a `usize`, so the cast back cannot truncate.
                    let take = remaining.min(available as u64) as usize;
                    buffer.copy_within(self.cursor..self.cursor + take, self.body_end);
                    self.body_end += take;
                    self.cursor += take;
                    let remaining = remaining - take as u64;
                    self.state = if remaining == 0 {
                        ChunkState::DataEnd
                    } else {
                        ChunkState::Data { remaining }
                    };
                }
                ChunkState::DataEnd => {
                    // Each byte is checked as it arrives, so a wrong one is refused at once.
                    let received = &buffer[self.cursor..*filled];
                    if !b"\r\n".starts_with(&received[..received.len().min(2)]) {
                        return Err(ResponseError::Malformed("chunk data not followed by CRLF"));
                    }
                    if available < 2 {
                        break;
                    }
                    self.cursor += 2;
                    self.state = ChunkState::Size;
                }
                ChunkState::Trailers => {
                    let Some(line_len) = find_crlf(&buffer[self.cursor..*filled]) else {
                        break;
                    };
                    self.cursor += line_len + 2;
                    // Trailer fields are skipped; an empty line ends the response.
                    if line_len == 0 {
                        return Ok(Some(self.cursor));
                    }
                }
            }
        }
        // Reclaim the framing bytes already parsed: move the unparsed rest down to the body.
        buffer.copy_within(self.cursor..*filled, self.body_end);
        *filled -= self.cursor - self.body_end;
        self.cursor = self.body_end;
        if peer_closed {
            Err(ResponseError::Truncated)
        } else if *filled == buffer.len() {
            Err(ResponseError::TooLarge)
        } else {
            Ok(None)
        }
    }
}

/// How far [`parse_head`] got.
enum HeadProgress {
    Partial,
    /// A `1xx` response other than `101`, `head_len` bytes long.
    Interim {
        head_len: usize,
    },
    Final(Head),
}

/// A parsed final response head.
struct Head {
    head_len: usize,
    keep_alive: bool,
    framing: FramingKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FramingKind {
    Empty,
    Length(usize),
    Chunked,
    UntilClose,
}

/// Parses a response head at the start of `received` and decides how its body is framed
/// (RFC 9112, section 6.3).
fn parse_head(received: &[u8], head_request: bool) -> Result<HeadProgress, ResponseError> {
    let mut headers = [httparse::EMPTY_HEADER; MAX_RESPONSE_HEADERS];
    let mut response = httparse::Response::new(&mut headers);
    let head_len = match response.parse(received) {
        Ok(httparse::Status::Complete(head_len)) => head_len,
        Ok(httparse::Status::Partial) => return Ok(HeadProgress::Partial),
        Err(httparse::Error::TooManyHeaders) => {
            return Err(ResponseError::Malformed("too many header fields"));
        }
        Err(_) => return Err(ResponseError::Malformed("invalid response head")),
    };
    // A complete parse always sets the code and version.
    let status = response.code.unwrap_or_default();
    let version = response.version.unwrap_or_default();
    if status == 101 {
        return Err(ResponseError::Malformed(
            "unexpected 101 Switching Protocols",
        ));
    }
    if (100..200).contains(&status) {
        return Ok(HeadProgress::Interim { head_len });
    }
    let headers = response.headers;
    let mut keep_alive = if version == 0 {
        has_token(headers, "connection", "keep-alive")
    } else {
        !has_token(headers, "connection", "close")
    };
    let framing = if head_request || status == 204 || status == 304 {
        FramingKind::Empty
    } else if headers
        .iter()
        .any(|header| header.name.eq_ignore_ascii_case("transfer-encoding"))
    {
        // The client never asks for other transfer codings (it sends no `TE`), so only a
        // plain `chunked` is valid.
        // Transfer codings are case-insensitive (RFC 9112, section 7).
        let mut codings = header_tokens(headers, "transfer-encoding");
        let first_is_chunked = codings
            .next()
            .is_some_and(|coding| coding.eq_ignore_ascii_case(b"chunked"));
        if !first_is_chunked || codings.next().is_some() {
            return Err(ResponseError::Malformed("unsupported transfer-encoding"));
        }
        // A response with both framings must not be reused (RFC 9112, section 6.3).
        if headers
            .iter()
            .any(|header| header.name.eq_ignore_ascii_case("content-length"))
        {
            keep_alive = false;
        }
        FramingKind::Chunked
    } else if let Some(length) = content_length(headers)? {
        FramingKind::Length(length)
    } else {
        keep_alive = false;
        FramingKind::UntilClose
    };
    Ok(HeadProgress::Final(Head {
        head_len,
        keep_alive,
        framing,
    }))
}

/// The `Content-Length` of `headers`, `None` without one.
///
/// # Errors
///
/// [`ResponseError::Malformed`] for a value that is empty or not a decimal number, or values
/// that differ.
fn content_length(headers: &[httparse::Header<'_>]) -> Result<Option<usize>, ResponseError> {
    let mut length = None;
    // Unlike `header_tokens`, empty elements are kept: an empty length is invalid, not absent.
    let values = headers
        .iter()
        .filter(|header| header.name.eq_ignore_ascii_case("content-length"))
        .flat_map(|header| header.value.split(|byte| *byte == b','))
        .map(<[u8]>::trim_ascii);
    for value in values {
        let parsed =
            parse_decimal(value).ok_or(ResponseError::Malformed("invalid content-length"))?;
        if length.is_some_and(|length| length != parsed) {
            return Err(ResponseError::Malformed(
                "conflicting content-length values",
            ));
        }
        length = Some(parsed);
    }
    Ok(length)
}

/// Whether a comma-separated `name` header holds `token`, ignoring ASCII case.
fn has_token(headers: &[httparse::Header<'_>], name: &str, token: &str) -> bool {
    header_tokens(headers, name).any(|value| value.eq_ignore_ascii_case(token.as_bytes()))
}

/// The comma-separated, trimmed, non-empty elements of every `name` header, in order.
fn header_tokens<'h>(
    headers: &'h [httparse::Header<'_>],
    name: &'h str,
) -> impl Iterator<Item = &'h [u8]> + 'h {
    headers
        .iter()
        .filter(move |header| header.name.eq_ignore_ascii_case(name))
        .flat_map(|header| header.value.split(|byte| *byte == b','))
        .map(<[u8]>::trim_ascii)
        .filter(|token| !token.is_empty())
}

/// Parses ASCII decimal digits; `None` when empty, not all digits, or past `usize::MAX`.
fn parse_decimal(digits: &[u8]) -> Option<usize> {
    if digits.is_empty() {
        return None;
    }
    digits.iter().try_fold(0usize, |value, byte| {
        let digit = byte.checked_sub(b'0').filter(|digit| *digit <= 9)?;
        value.checked_mul(10)?.checked_add(usize::from(digit))
    })
}

/// Parses a chunk-size line without its CRLF: hex digits, then optional extensions after
/// `;` (with optional spaces or tabs before it), which are ignored.
///
/// # Errors
///
/// [`ResponseError::Malformed`] without a hex digit, with another character after the size,
/// or for a size past `u64::MAX`.
fn parse_chunk_size(line: &[u8]) -> Result<u64, ResponseError> {
    let digit_count = line
        .iter()
        .take_while(|byte| byte.is_ascii_hexdigit())
        .count();
    if digit_count == 0 {
        return Err(ResponseError::Malformed("invalid chunk size"));
    }
    let rest = line[digit_count..].trim_ascii_start();
    if !rest.is_empty() && rest[0] != b';' {
        return Err(ResponseError::Malformed("invalid chunk size"));
    }
    line[..digit_count]
        .iter()
        .try_fold(0u64, |size, byte| {
            // `is_ascii_hexdigit` above guarantees `to_digit` succeeds.
            let digit = u64::from(char::from(*byte).to_digit(16).unwrap_or_default());
            size.checked_mul(16)?.checked_add(digit)
        })
        .ok_or(ResponseError::Malformed("chunk size too large"))
}

/// Offset of the first CRLF in `bytes`.
fn find_crlf(bytes: &[u8]) -> Option<usize> {
    bytes.windows(2).position(|window| window == b"\r\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A buffer `capacity` bytes long holding nothing yet.
    struct Receive {
        buffer: Vec<u8>,
        filled: usize,
        parser: ResponseParser,
    }

    impl Receive {
        fn new(capacity: usize, head_request: bool) -> Self {
            Self {
                buffer: vec![0; capacity],
                filled: 0,
                parser: ResponseParser::new(head_request),
            }
        }

        /// Appends `bytes` (which must fit) and parses.
        fn feed(&mut self, bytes: &[u8]) -> Result<Option<Parsed>, ResponseError> {
            self.buffer[self.filled..self.filled + bytes.len()].copy_from_slice(bytes);
            self.filled += bytes.len();
            self.parser
                .advance(&mut self.buffer, &mut self.filled, false)
        }

        fn close(&mut self) -> Result<Option<Parsed>, ResponseError> {
            self.parser
                .advance(&mut self.buffer, &mut self.filled, true)
        }

        fn body(&self, parsed: &Parsed) -> &[u8] {
            &self.buffer[parsed.body.clone()]
        }
    }

    /// Parses `wire` in one piece into a 4 KiB buffer; returns the body and `keep_alive`.
    fn parse_whole(wire: &[u8]) -> (Vec<u8>, bool) {
        let mut receive = Receive::new(4096, false);
        let parsed = receive.feed(wire).unwrap().expect("complete");
        (receive.body(&parsed).to_vec(), parsed.keep_alive)
    }

    /// Feeds `wire` one byte at a time and checks it completes only on the last byte, with
    /// `expected` as its body.
    fn assert_byte_by_byte(wire: &[u8], expected: &[u8]) {
        let mut receive = Receive::new(4096, false);
        for (position, byte) in wire.iter().enumerate() {
            let result = receive.feed(&[*byte]).unwrap();
            if position + 1 < wire.len() {
                assert!(result.is_none(), "complete early at byte {position}");
            } else {
                let parsed = result.expect("complete on the last byte");
                assert_eq!(receive.body(&parsed), expected);
            }
        }
    }

    const CHUNKED: &[u8] = b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n\
        5\r\nhello\r\n7;ext=1\r\n, world\r\n0\r\nx-trailer: t\r\n\r\n";

    #[test]
    fn content_length_body() {
        let (body, keep_alive) = parse_whole(b"HTTP/1.1 200 OK\r\ncontent-length: 5\r\n\r\nhello");
        assert_eq!(body, b"hello");
        assert!(keep_alive);
    }

    #[test]
    fn content_length_zero_completes_with_the_head() {
        let (body, keep_alive) = parse_whole(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n");
        assert!(body.is_empty());
        assert!(keep_alive);
    }

    #[test]
    fn content_length_split_at_every_byte() {
        assert_byte_by_byte(
            b"HTTP/1.1 200 OK\r\ncontent-length: 5\r\n\r\nhello",
            b"hello",
        );
    }

    #[test]
    fn chunked_body_is_decoded_in_place() {
        let (body, keep_alive) = parse_whole(CHUNKED);
        assert_eq!(body, b"hello, world");
        assert!(keep_alive);
    }

    #[test]
    fn chunked_split_at_every_byte() {
        assert_byte_by_byte(CHUNKED, b"hello, world");
    }

    #[test]
    fn chunked_with_upper_case_hex_and_space_before_extension() {
        let (body, _) = parse_whole(
            b"HTTP/1.1 200 OK\r\ntransfer-encoding: Chunked\r\n\r\nA ;x\r\n0123456789\r\n0\r\n\r\n",
        );
        assert_eq!(body, b"0123456789");
    }

    #[test]
    fn chunked_without_chunks_is_an_empty_body() {
        let (body, keep_alive) =
            parse_whole(b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n0\r\n\r\n");
        assert!(body.is_empty());
        assert!(keep_alive);
    }

    #[test]
    fn chunked_framing_is_reclaimed_so_a_body_near_the_buffer_size_fits() {
        // 40 one-byte chunks: 240 raw bytes of chunks for 40 bytes of body.
        let head = b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n";
        let mut receive = Receive::new(head.len() + 40 + 16, false);
        assert!(receive.feed(head).unwrap().is_none());
        for _ in 0..40 {
            assert!(receive.feed(b"1\r\nx\r\n").unwrap().is_none());
        }
        let parsed = receive.feed(b"0\r\n\r\n").unwrap().expect("complete");
        assert_eq!(receive.body(&parsed), [b'x'; 40]);
    }

    #[test]
    fn invalid_chunk_sizes_are_malformed() {
        for line in [&b"g\r\n"[..], b"\r\n", b"5x\r\n", b"11111111111111111\r\n"] {
            let mut receive = Receive::new(4096, false);
            receive
                .feed(b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n")
                .unwrap();
            assert!(
                matches!(receive.feed(line), Err(ResponseError::Malformed(_))),
                "{line:?}"
            );
        }
    }

    #[test]
    fn chunk_size_line_without_end_is_refused_at_the_limit() {
        let mut receive = Receive::new(4096, false);
        receive
            .feed(b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n1;")
            .unwrap();
        let extension = vec![b'a'; MAX_CHUNK_LINE_BYTES];
        assert_eq!(
            receive.feed(&extension),
            Err(ResponseError::Malformed("chunk size line too long"))
        );
    }

    #[test]
    fn chunk_data_without_crlf_is_malformed() {
        let mut receive = Receive::new(4096, false);
        let result = receive.feed(b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n1\r\nxy");
        assert_eq!(
            result,
            Err(ResponseError::Malformed("chunk data not followed by CRLF"))
        );
    }

    #[test]
    fn chunk_data_end_split_across_reads_is_checked_byte_by_byte() {
        let mut receive = Receive::new(4096, false);
        let head = b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n1\r\nx\r";
        assert_eq!(receive.feed(head), Ok(None));
        assert_eq!(
            receive.feed(b"y"),
            Err(ResponseError::Malformed("chunk data not followed by CRLF"))
        );
    }

    #[test]
    fn other_transfer_codings_are_refused() {
        for coding in ["gzip", "gzip, chunked", "chunked, chunked"] {
            let wire = format!("HTTP/1.1 200 OK\r\ntransfer-encoding: {coding}\r\n\r\n");
            let mut receive = Receive::new(4096, false);
            assert_eq!(
                receive.feed(wire.as_bytes()),
                Err(ResponseError::Malformed("unsupported transfer-encoding")),
                "{coding}"
            );
        }
    }

    #[test]
    fn chunked_with_content_length_is_decoded_but_not_reused() {
        let (body, keep_alive) = parse_whole(
            b"HTTP/1.1 200 OK\r\ncontent-length: 3\r\ntransfer-encoding: chunked\r\n\r\n2\r\nok\r\n0\r\n\r\n",
        );
        assert_eq!(body, b"ok");
        assert!(!keep_alive);
    }

    #[test]
    fn body_until_close_ends_at_the_close_and_is_not_reused() {
        let mut receive = Receive::new(4096, false);
        assert!(
            receive
                .feed(b"HTTP/1.1 200 OK\r\n\r\nall of it")
                .unwrap()
                .is_none()
        );
        let parsed = receive.close().unwrap().expect("complete at the close");
        assert_eq!(receive.body(&parsed), b"all of it");
        assert!(!parsed.keep_alive);
    }

    #[test]
    fn responses_without_a_body_end_with_their_head() {
        for status in [204, 304] {
            let wire = format!("HTTP/1.1 {status} X\r\ncontent-length: 10\r\n\r\n");
            let (body, keep_alive) = parse_whole(wire.as_bytes());
            assert!(body.is_empty(), "{status}");
            assert!(keep_alive, "{status}");
        }
        let mut receive = Receive::new(4096, true);
        let parsed = receive
            .feed(b"HTTP/1.1 200 OK\r\ncontent-length: 10\r\n\r\n")
            .unwrap()
            .expect("a HEAD response ends with its head");
        assert!(parsed.body.is_empty());
    }

    #[test]
    fn interim_responses_are_skipped() {
        let (body, _) = parse_whole(
            b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 103 Early Hints\r\nlink: x\r\n\r\n\
              HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok",
        );
        assert_eq!(body, b"ok");
    }

    #[test]
    fn switching_protocols_is_refused() {
        let mut receive = Receive::new(4096, false);
        assert!(matches!(
            receive.feed(b"HTTP/1.1 101 Switching Protocols\r\n\r\n"),
            Err(ResponseError::Malformed(_))
        ));
    }

    #[test]
    fn connection_close_and_http_1_0_are_not_reused() {
        let (_, keep_alive) =
            parse_whole(b"HTTP/1.1 200 OK\r\nconnection: Close\r\ncontent-length: 0\r\n\r\n");
        assert!(!keep_alive);
        let (_, keep_alive) = parse_whole(b"HTTP/1.0 200 OK\r\ncontent-length: 0\r\n\r\n");
        assert!(!keep_alive);
        let (_, keep_alive) =
            parse_whole(b"HTTP/1.0 200 OK\r\nconnection: keep-alive\r\ncontent-length: 0\r\n\r\n");
        assert!(keep_alive);
    }

    #[test]
    fn bytes_after_the_response_forbid_reuse() {
        let (body, keep_alive) =
            parse_whole(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nokEXTRA");
        assert_eq!(body, b"ok");
        assert!(!keep_alive);
    }

    #[test]
    fn content_length_values_must_agree_and_be_decimal() {
        let (body, _) =
            parse_whole(b"HTTP/1.1 200 OK\r\ncontent-length: 2, 2\r\ncontent-length: 2\r\n\r\nok");
        assert_eq!(body, b"ok");
        for value in ["2, 3", "-1", "0x2", "", "99999999999999999999999"] {
            let wire = format!("HTTP/1.1 200 OK\r\ncontent-length: {value}\r\n\r\n");
            let mut receive = Receive::new(4096, false);
            assert!(
                matches!(
                    receive.feed(wire.as_bytes()),
                    Err(ResponseError::Malformed(_))
                ),
                "{value:?}"
            );
        }
    }

    #[test]
    fn content_length_past_the_buffer_is_too_large_at_once() {
        let mut receive = Receive::new(64, false);
        assert_eq!(
            receive.feed(b"HTTP/1.1 200 OK\r\ncontent-length: 64\r\n\r\n"),
            Err(ResponseError::TooLarge)
        );
    }

    #[test]
    fn content_length_exactly_filling_the_buffer_fits() {
        let head = b"HTTP/1.1 200 OK\r\ncontent-length: 10\r\n\r\n";
        let mut receive = Receive::new(head.len() + 10, false);
        assert!(receive.feed(head).unwrap().is_none());
        let parsed = receive.feed(b"0123456789").unwrap().expect("complete");
        assert_eq!(receive.body(&parsed), b"0123456789");
    }

    #[test]
    fn head_filling_the_buffer_unfinished_is_too_large() {
        let mut receive = Receive::new(32, false);
        assert_eq!(
            // 32 bytes exactly, with no end of head.
            receive.feed(b"HTTP/1.1 200 OK\r\nx-long: aaaaaaa"),
            Err(ResponseError::TooLarge)
        );
    }

    #[test]
    fn body_until_close_filling_the_buffer_is_too_large() {
        let head = b"HTTP/1.1 200 OK\r\n\r\n";
        let mut receive = Receive::new(head.len() + 4, false);
        assert!(receive.feed(head).unwrap().is_none());
        assert_eq!(receive.feed(b"abcd"), Err(ResponseError::TooLarge));
    }

    #[test]
    fn chunked_body_past_the_buffer_is_too_large() {
        let head = b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n";
        let mut receive = Receive::new(head.len() + 8, false);
        assert!(receive.feed(head).unwrap().is_none());
        assert!(receive.feed(b"10\r\n").unwrap().is_none());
        // 4 decoded bytes plus 4 raw bytes fill the buffer before the 16-byte chunk ends.
        assert_eq!(receive.feed(b"abcdefgh"), Err(ResponseError::TooLarge));
    }

    #[test]
    fn close_before_any_byte_is_reported_as_such() {
        let mut receive = Receive::new(64, false);
        assert_eq!(receive.close(), Err(ResponseError::ClosedBeforeResponse));
    }

    #[test]
    fn close_partway_is_truncated_in_every_stage() {
        let wires: [&[u8]; 4] = [
            b"HTTP/1.1 200",
            b"HTTP/1.1 200 OK\r\ncontent-length: 5\r\n\r\nhel",
            b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n5\r\nhe",
            b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n0\r\nx-trailer: t\r\n",
        ];
        for wire in wires {
            let mut receive = Receive::new(4096, false);
            assert!(receive.feed(wire).unwrap().is_none(), "{wire:?}");
            assert_eq!(receive.close(), Err(ResponseError::Truncated), "{wire:?}");
        }
    }

    #[test]
    fn garbage_and_too_many_headers_are_malformed() {
        let mut receive = Receive::new(4096, false);
        assert!(matches!(
            receive.feed(b"HTTP/9 OK\r\n\r\n"),
            Err(ResponseError::Malformed(_))
        ));
        let mut wire = String::from("HTTP/1.1 200 OK\r\n");
        for field in 0..=MAX_RESPONSE_HEADERS {
            wire.push_str(&format!("x-{field}: v\r\n"));
        }
        wire.push_str("\r\n");
        let mut receive = Receive::new(4096, false);
        assert_eq!(
            receive.feed(wire.as_bytes()),
            Err(ResponseError::Malformed("too many header fields"))
        );
    }
}
