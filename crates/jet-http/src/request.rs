//! HTTP/1.1 request parsing, with no I/O.
//!
//! [`parse_head`] looks at the bytes received so far and says whether they hold a whole
//! request head, how long the body is, and whether the connection stays open. It never reads
//! a socket, so every rule here is tested by handing it bytes.

use {
    httparse::{Header, Status},
    thiserror::Error,
};

/// Most headers a request may carry. A request with more is answered with `431`.
pub(crate) const MAX_HEADERS: usize = 64;

/// Size limits the parser enforces, taken from [`Config`](crate::Config).
#[derive(Debug, Clone, Copy)]
pub(crate) struct Limits {
    /// Most bytes the request line and headers may take, counting the final blank line.
    pub max_head_bytes: usize,
    /// Largest `Content-Length` accepted.
    pub max_body_bytes: usize,
}

/// Why a request head was refused. Each variant maps to the status the client is sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub(crate) enum HeadError {
    /// The head is not valid HTTP/1.x, or a header the server relies on is invalid.
    #[error("malformed request: {0}")]
    Malformed(&'static str),
    /// The head, or its header count, exceeds the configured limit.
    #[error("request head too large")]
    HeadTooLarge,
    /// `Content-Length` exceeds the configured limit.
    #[error("request body too large")]
    BodyTooLarge,
    /// The request uses `Transfer-Encoding`, which this server does not decode.
    #[error("transfer-encoding is not supported, send a content-length")]
    TransferEncodingUnsupported,
    /// The request has an `Expect` value other than `100-continue`.
    #[error("unsupported expectation")]
    ExpectationUnsupported,
}

impl HeadError {
    /// The text sent to the client in the error response's body.
    ///
    /// # Returns
    ///
    /// A fixed message; never longer than 64 bytes, so it fits the smallest send buffer.
    pub(crate) const fn message(self) -> &'static str {
        match self {
            Self::Malformed(reason) => reason,
            Self::HeadTooLarge => "request head too large",
            Self::BodyTooLarge => "request body too large",
            Self::TransferEncodingUnsupported => {
                "transfer-encoding is not supported, send a content-length"
            }
            Self::ExpectationUnsupported => "unsupported expectation",
        }
    }

    /// The HTTP status code to answer this error with.
    ///
    /// # Returns
    ///
    /// `400`, `413`, `417`, `431` or `501`.
    pub(crate) const fn status(self) -> u16 {
        match self {
            Self::Malformed(_) => 400,
            Self::HeadTooLarge => 431,
            Self::BodyTooLarge => 413,
            Self::TransferEncodingUnsupported => 501,
            Self::ExpectationUnsupported => 417,
        }
    }
}

/// A request head that is complete and passed every check.
#[derive(Debug)]
pub(crate) struct Head<'headers, 'buf> {
    /// The request method, such as `GET`.
    pub method: &'buf str,
    /// The request target, such as `/path?query`.
    pub target: &'buf str,
    /// The `y` of `HTTP/1.y`: 0 or 1.
    pub minor_version: u8,
    /// The headers, in the order received.
    pub headers: &'headers [Header<'buf>],
    /// Bytes the head takes at the start of the buffer. The body follows.
    pub head_len: usize,
    /// Bytes of body that follow the head; 0 when the request has no `Content-Length`.
    pub content_length: usize,
    /// Whether the connection stays open after the response.
    pub keep_alive: bool,
    /// Whether the client sent `Expect: 100-continue` and waits for the interim response.
    pub expect_continue: bool,
}

/// Parses the request head at the start of `buf`.
///
/// Call it each time more bytes arrive, with all bytes received for the current request so
/// far. It only reads `buf`, so calling it again with a longer buffer is safe.
///
/// # Arguments
///
/// * `buf` - Every byte received for the current request so far, starting at its first byte.
/// * `headers` - Scratch space for the parsed headers: [`MAX_HEADERS`] entries of
///   [`httparse::EMPTY_HEADER`]. The returned [`Head`] borrows it.
/// * `limits` - The size limits to enforce.
///
/// # Returns
///
/// `Ok(None)` when `buf` does not yet hold a whole head: read more and call again.
/// `Ok(Some(head))` once it does; the body, if any, is `buf[head.head_len..][..head.content_length]`
/// once `buf` is long enough.
///
/// # Errors
///
/// Returns a [`HeadError`] for a request that must be refused; the caller answers with
/// [`HeadError::status`] and closes the connection. Reading more bytes cannot help.
pub(crate) fn parse_head<'headers, 'buf>(
    buf: &'buf [u8],
    headers: &'headers mut [Header<'buf>],
    limits: &Limits,
) -> Result<Option<Head<'headers, 'buf>>, HeadError> {
    let mut parsed = httparse::Request::new(headers);
    let head_len = match parsed.parse(buf) {
        Ok(Status::Complete(head_len)) => head_len,
        Ok(Status::Partial) => {
            // A head that has not ended by the limit cannot end within it.
            return if buf.len() >= limits.max_head_bytes {
                Err(HeadError::HeadTooLarge)
            } else {
                Ok(None)
            };
        }
        Err(httparse::Error::TooManyHeaders) => return Err(HeadError::HeadTooLarge),
        Err(_) => return Err(HeadError::Malformed("invalid request syntax")),
    };
    if head_len > limits.max_head_bytes {
        return Err(HeadError::HeadTooLarge);
    }
    // After `Complete`, httparse has filled in all three.
    let (Some(method), Some(target), Some(minor_version)) =
        (parsed.method, parsed.path, parsed.version)
    else {
        return Err(HeadError::Malformed("invalid request line"));
    };
    let headers: &'headers [Header<'buf>] = parsed.headers;
    let framing = scan_headers(headers, minor_version, limits)?;
    Ok(Some(Head {
        method,
        target,
        minor_version,
        headers,
        head_len,
        content_length: framing.content_length,
        keep_alive: framing.keep_alive,
        expect_continue: framing.expect_continue,
    }))
}

/// What the headers say about the body and the connection.
struct Framing {
    content_length: usize,
    keep_alive: bool,
    expect_continue: bool,
}

/// Reads `Content-Length`, `Transfer-Encoding`, `Connection` and `Expect` from `headers`.
///
/// # Arguments
///
/// * `headers` - The parsed headers.
/// * `minor_version` - 0 or 1, from the request line; HTTP/1.0 closes by default and
///   HTTP/1.1 keeps the connection open by default.
/// * `limits` - Supplies the largest `Content-Length` accepted.
///
/// # Returns
///
/// The body length, the keep-alive decision and whether `100-continue` was requested.
///
/// # Errors
///
/// Returns a [`HeadError`] for an invalid, conflicting or oversized `Content-Length`, for any
/// `Transfer-Encoding`, and for an `Expect` other than `100-continue`.
fn scan_headers(
    headers: &[Header<'_>],
    minor_version: u8,
    limits: &Limits,
) -> Result<Framing, HeadError> {
    let mut content_length: Option<usize> = None;
    let mut has_transfer_encoding = false;
    let mut connection_close = false;
    let mut connection_keep_alive = false;
    let mut expect_continue = false;

    for header in headers {
        if header.name.eq_ignore_ascii_case("content-length") {
            let value = parse_content_length(header.value)?;
            // Repeated headers must agree: two different lengths are how request smuggling works.
            if content_length.is_some_and(|previous| previous != value) {
                return Err(HeadError::Malformed("conflicting content-length"));
            }
            content_length = Some(value);
        } else if header.name.eq_ignore_ascii_case("transfer-encoding") {
            has_transfer_encoding = true;
        } else if header.name.eq_ignore_ascii_case("connection") {
            for token in header.value.split(|&byte| byte == b',') {
                let token = token.trim_ascii();
                if token.eq_ignore_ascii_case(b"close") {
                    connection_close = true;
                } else if token.eq_ignore_ascii_case(b"keep-alive") {
                    connection_keep_alive = true;
                }
            }
        } else if header.name.eq_ignore_ascii_case("expect") {
            if header
                .value
                .trim_ascii()
                .eq_ignore_ascii_case(b"100-continue")
            {
                expect_continue = true;
            } else {
                return Err(HeadError::ExpectationUnsupported);
            }
        }
    }

    if has_transfer_encoding {
        return Err(if content_length.is_some() {
            HeadError::Malformed("both content-length and transfer-encoding")
        } else {
            HeadError::TransferEncodingUnsupported
        });
    }
    let content_length = content_length.unwrap_or(0);
    if content_length > limits.max_body_bytes {
        return Err(HeadError::BodyTooLarge);
    }
    let keep_alive = if minor_version >= 1 {
        !connection_close
    } else {
        connection_keep_alive && !connection_close
    };
    Ok(Framing {
        content_length,
        keep_alive,
        // HTTP/1.0 clients do not wait for an interim response.
        expect_continue: expect_continue && minor_version >= 1,
    })
}

/// Parses one `Content-Length` value.
///
/// # Arguments
///
/// * `value` - The header value, surrounding spaces allowed.
///
/// # Returns
///
/// The length in bytes.
///
/// # Errors
///
/// Returns [`HeadError::Malformed`] unless the value is one or more ASCII digits that fit a
/// `usize`. A sign, a list such as `5, 5`, or an empty value is refused.
fn parse_content_length(value: &[u8]) -> Result<usize, HeadError> {
    let value = value.trim_ascii();
    // `usize::from_str` accepts a leading `+`, which HTTP does not.
    if value.is_empty() || !value.iter().all(u8::is_ascii_digit) {
        return Err(HeadError::Malformed("invalid content-length"));
    }
    // All bytes are ASCII digits, so the value is valid UTF-8.
    let digits =
        std::str::from_utf8(value).map_err(|_| HeadError::Malformed("invalid content-length"))?;
    digits
        .parse()
        .map_err(|_| HeadError::Malformed("content-length overflows"))
}

#[cfg(test)]
mod tests {
    use {super::*, httparse::EMPTY_HEADER};

    const LIMITS: Limits = Limits {
        max_head_bytes: 256,
        max_body_bytes: 100,
    };

    /// Parses `bytes` with [`LIMITS`] and returns the outcome, keeping only plain values.
    fn parse(bytes: &[u8]) -> Result<Option<Summary>, HeadError> {
        parse_with(bytes, &LIMITS)
    }

    #[derive(Debug, PartialEq, Eq)]
    struct Summary {
        method: String,
        target: String,
        minor_version: u8,
        header_count: usize,
        head_len: usize,
        content_length: usize,
        keep_alive: bool,
        expect_continue: bool,
    }

    fn parse_with(bytes: &[u8], limits: &Limits) -> Result<Option<Summary>, HeadError> {
        let mut headers = [EMPTY_HEADER; MAX_HEADERS];
        Ok(
            parse_head(bytes, &mut headers, limits)?.map(|head| Summary {
                method: head.method.to_owned(),
                target: head.target.to_owned(),
                minor_version: head.minor_version,
                header_count: head.headers.len(),
                head_len: head.head_len,
                content_length: head.content_length,
                keep_alive: head.keep_alive,
                expect_continue: head.expect_continue,
            }),
        )
    }

    fn complete(bytes: &[u8]) -> Summary {
        parse(bytes).unwrap().expect("head should be complete")
    }

    #[test]
    fn simple_get_is_complete_with_no_body() {
        let request = b"GET /a?b=c HTTP/1.1\r\nHost: x\r\n\r\n";
        let summary = complete(request);
        assert_eq!(summary.method, "GET");
        assert_eq!(summary.target, "/a?b=c");
        assert_eq!(summary.minor_version, 1);
        assert_eq!(summary.header_count, 1);
        assert_eq!(summary.head_len, request.len());
        assert_eq!(summary.content_length, 0);
        assert!(summary.keep_alive);
        assert!(!summary.expect_continue);
    }

    #[test]
    fn post_reports_content_length_and_head_len_excludes_body() {
        let head = b"POST /x HTTP/1.1\r\nContent-Length: 5\r\n\r\n";
        let mut request = head.to_vec();
        request.extend_from_slice(b"hello");
        let summary = complete(&request);
        assert_eq!(summary.head_len, head.len());
        assert_eq!(summary.content_length, 5);
    }

    #[test]
    fn pipelined_request_bytes_after_the_head_are_left_alone() {
        let first = b"GET /1 HTTP/1.1\r\n\r\n";
        let mut bytes = first.to_vec();
        bytes.extend_from_slice(b"GET /2 HTTP/1.1\r\n\r\n");
        assert_eq!(complete(&bytes).head_len, first.len());
    }

    #[test]
    fn every_strict_prefix_of_a_head_is_partial_and_the_whole_is_complete() {
        let request = b"POST /x HTTP/1.1\r\nHost: example\r\nContent-Length: 3\r\n\r\n";
        for cut in 0..request.len() {
            assert_eq!(parse(&request[..cut]), Ok(None), "prefix of {cut} bytes");
        }
        assert!(parse(request).unwrap().is_some());
    }

    #[test]
    fn overwriting_any_byte_never_panics() {
        let request = b"POST /x?q=1 HTTP/1.1\r\nHost: example\r\nContent-Length: 3\r\n\r\nabc";
        for position in 0..request.len() {
            for replacement in [0x00, 0xff, b'\r', b'\n', b':', b' '] {
                let mut mutated = request.to_vec();
                mutated[position] = replacement;
                let _ = parse(&mutated);
            }
            let mut flipped = request.to_vec();
            flipped[position] ^= 0x01;
            let _ = parse(&flipped);
        }
    }

    #[test]
    fn garbage_request_line_is_malformed() {
        assert!(matches!(
            parse(b"\x00\x01\x02 / HTTP/1.1\r\n\r\n"),
            Err(HeadError::Malformed(_))
        ));
        assert!(matches!(
            parse(b"GET / SPDY/3\r\n\r\n"),
            Err(HeadError::Malformed(_))
        ));
    }

    #[test]
    fn head_of_exactly_the_limit_is_accepted_and_one_more_byte_is_refused() {
        let base = b"GET / HTTP/1.1\r\nX: ".len() + b"\r\n\r\n".len();
        let limits = |max_head_bytes| Limits {
            max_head_bytes,
            max_body_bytes: 0,
        };
        let head_with_padding = |padding: usize| {
            let mut request = b"GET / HTTP/1.1\r\nX: ".to_vec();
            request.extend(std::iter::repeat_n(b'a', padding));
            request.extend_from_slice(b"\r\n\r\n");
            request
        };
        let exact = head_with_padding(40);
        assert_eq!(exact.len(), base + 40);
        assert!(parse_with(&exact, &limits(exact.len())).unwrap().is_some());
        assert_eq!(
            parse_with(&exact, &limits(exact.len() - 1)),
            Err(HeadError::HeadTooLarge)
        );
    }

    #[test]
    fn partial_head_that_reaches_the_limit_is_refused_without_waiting() {
        let limits = Limits {
            max_head_bytes: 32,
            max_body_bytes: 0,
        };
        // No blank line yet, and already as long as the limit allows.
        let mut request = b"GET / HTTP/1.1\r\nX: ".to_vec();
        request.resize(32, b'a');
        assert_eq!(parse_with(&request, &limits), Err(HeadError::HeadTooLarge));
        // One byte shorter might still end in time.
        assert_eq!(parse_with(&request[..31], &limits), Ok(None));
    }

    #[test]
    fn more_than_max_headers_is_refused_as_too_large() {
        let mut request = b"GET / HTTP/1.1\r\n".to_vec();
        for header_number in 0..=MAX_HEADERS {
            request.extend_from_slice(format!("X-{header_number}: v\r\n").as_bytes());
        }
        request.extend_from_slice(b"\r\n");
        let limits = Limits {
            max_head_bytes: 1 << 20,
            max_body_bytes: 0,
        };
        assert_eq!(parse_with(&request, &limits), Err(HeadError::HeadTooLarge));
        // Exactly MAX_HEADERS is fine.
        let mut ok = b"GET / HTTP/1.1\r\n".to_vec();
        for header_number in 0..MAX_HEADERS {
            ok.extend_from_slice(format!("X-{header_number}: v\r\n").as_bytes());
        }
        ok.extend_from_slice(b"\r\n");
        assert_eq!(
            parse_with(&ok, &limits).unwrap().unwrap().header_count,
            MAX_HEADERS
        );
    }

    #[test]
    fn content_length_at_the_limit_is_accepted_and_one_past_is_refused() {
        assert_eq!(
            complete(b"POST / HTTP/1.1\r\nContent-Length: 100\r\n\r\n").content_length,
            100
        );
        assert_eq!(
            parse(b"POST / HTTP/1.1\r\nContent-Length: 101\r\n\r\n"),
            Err(HeadError::BodyTooLarge)
        );
    }

    #[test]
    fn content_length_zero_is_accepted() {
        assert_eq!(
            complete(b"POST / HTTP/1.1\r\nContent-Length: 0\r\n\r\n").content_length,
            0
        );
    }

    #[test]
    fn content_length_name_is_case_insensitive_and_value_may_be_padded() {
        assert_eq!(
            complete(b"POST / HTTP/1.1\r\ncontent-LENGTH:   7  \r\n\r\n").content_length,
            7
        );
    }

    #[test]
    fn invalid_content_length_values_are_malformed() {
        for value in ["abc", "+5", "-5", "5, 5", "0x10", "1.5", "", "5 5"] {
            let request = format!("POST / HTTP/1.1\r\nContent-Length: {value}\r\n\r\n");
            assert!(
                matches!(parse(request.as_bytes()), Err(HeadError::Malformed(_))),
                "content-length {value:?}"
            );
        }
    }

    #[test]
    fn content_length_larger_than_usize_is_malformed_not_a_panic() {
        let request = format!("POST / HTTP/1.1\r\nContent-Length: {}0\r\n\r\n", usize::MAX);
        assert!(matches!(
            parse(request.as_bytes()),
            Err(HeadError::Malformed(_))
        ));
    }

    #[test]
    fn repeated_content_length_must_agree() {
        assert_eq!(
            complete(b"POST / HTTP/1.1\r\nContent-Length: 4\r\nContent-Length: 4\r\n\r\n")
                .content_length,
            4
        );
        assert!(matches!(
            parse(b"POST / HTTP/1.1\r\nContent-Length: 4\r\nContent-Length: 5\r\n\r\n"),
            Err(HeadError::Malformed(_))
        ));
    }

    #[test]
    fn transfer_encoding_is_not_implemented() {
        assert_eq!(
            parse(b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n"),
            Err(HeadError::TransferEncodingUnsupported)
        );
        assert_eq!(HeadError::TransferEncodingUnsupported.status(), 501);
    }

    #[test]
    fn transfer_encoding_with_content_length_is_malformed() {
        assert!(matches!(
            parse(b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\nContent-Length: 3\r\n\r\n"),
            Err(HeadError::Malformed(_))
        ));
    }

    #[test]
    fn keep_alive_follows_the_version_and_connection_header() {
        let keep_alive = |request: &[u8]| complete(request).keep_alive;
        assert!(keep_alive(b"GET / HTTP/1.1\r\n\r\n"));
        assert!(!keep_alive(b"GET / HTTP/1.1\r\nConnection: close\r\n\r\n"));
        assert!(!keep_alive(b"GET / HTTP/1.1\r\nconnection: Close\r\n\r\n"));
        assert!(!keep_alive(
            b"GET / HTTP/1.1\r\nConnection: keep-alive, close\r\n\r\n"
        ));
        assert!(!keep_alive(b"GET / HTTP/1.0\r\n\r\n"));
        assert!(keep_alive(
            b"GET / HTTP/1.0\r\nConnection: keep-alive\r\n\r\n"
        ));
        assert!(keep_alive(
            b"GET / HTTP/1.0\r\nConnection: Upgrade, Keep-Alive\r\n\r\n"
        ));
        assert!(!keep_alive(
            b"GET / HTTP/1.0\r\nConnection: keep-alive, close\r\n\r\n"
        ));
    }

    #[test]
    fn expect_100_continue_is_noted_on_http_1_1_only() {
        assert!(
            complete(b"POST / HTTP/1.1\r\nContent-Length: 1\r\nExpect: 100-Continue\r\n\r\n")
                .expect_continue
        );
        assert!(
            !complete(b"POST / HTTP/1.0\r\nContent-Length: 1\r\nExpect: 100-continue\r\n\r\n")
                .expect_continue
        );
    }

    #[test]
    fn other_expectations_are_refused() {
        assert_eq!(
            parse(b"POST / HTTP/1.1\r\nExpect: 200-ok\r\n\r\n"),
            Err(HeadError::ExpectationUnsupported)
        );
        assert_eq!(HeadError::ExpectationUnsupported.status(), 417);
    }

    #[test]
    fn every_message_is_at_most_64_bytes() {
        let reasons = [
            "invalid request syntax",
            "invalid request line",
            "conflicting content-length",
            "both content-length and transfer-encoding",
            "invalid content-length",
            "content-length overflows",
        ];
        let mut errors: Vec<HeadError> = reasons.into_iter().map(HeadError::Malformed).collect();
        errors.extend([
            HeadError::HeadTooLarge,
            HeadError::BodyTooLarge,
            HeadError::TransferEncodingUnsupported,
            HeadError::ExpectationUnsupported,
        ]);
        for error in errors {
            assert!(error.message().len() <= 64, "{error:?}");
        }
    }

    #[test]
    fn error_statuses_match_http_semantics() {
        assert_eq!(HeadError::Malformed("x").status(), 400);
        assert_eq!(HeadError::HeadTooLarge.status(), 431);
        assert_eq!(HeadError::BodyTooLarge.status(), 413);
    }
}
