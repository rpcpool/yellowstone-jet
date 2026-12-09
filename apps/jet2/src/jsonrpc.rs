//! JSON-RPC 2.0 over [`jet_http`], for the ingress and admin threads: requests parsed by
//! borrowing from the receive buffer, responses written into a buffer formatted at startup.
//! Neither allocates.
//!
//! ```
//! use jet2::jsonrpc::{self, JsonBuf};
//!
//! let request = jsonrpc::parse_request(br#"{"jsonrpc":"2.0","id":7,"method":"getVersion"}"#).unwrap();
//! assert_eq!(request.method, "getVersion");
//!
//! let mut scratch = [0u8; 256];
//! let mut json = JsonBuf::new(&mut scratch);
//! jsonrpc::write_result_str(&mut json, request.id, "sig");
//! assert_eq!(json.as_bytes(), Some(&br#"{"jsonrpc":"2.0","result":"sig","id":7}"#[..]));
//! ```
//!
//! Batches (a JSON array) are refused with [`INVALID_REQUEST`]; jet never needed them.

use {
    jet_http::{ResponseWriter, Sent},
    serde::Deserialize,
    serde_json::value::RawValue,
    std::fmt,
};

/// Invalid JSON.
pub const PARSE_ERROR: i64 = -32700;
/// Valid JSON but not a request object (or a batch).
pub const INVALID_REQUEST: i64 = -32600;
/// No such method.
pub const METHOD_NOT_FOUND: i64 = -32601;
/// The parameters are wrong, or the transaction is invalid (as jet answers).
pub const INVALID_PARAMS: i64 = -32602;
/// Our fault.
pub const INTERNAL_ERROR: i64 = -32603;
/// The server is busy: the thread that takes the request has not caught up. Retry later.
/// Sent with HTTP 503.
pub const SERVER_BUSY: i64 = -32000;

/// The `content-type` of every JSON-RPC answer: jsonrpsee's, so clients see what jet sent.
pub const CONTENT_TYPE: &str = "application/json; charset=utf-8";

/// The response a request gets when nothing else fits the response buffer.
const TOO_LARGE: &[u8] =
    br#"{"jsonrpc":"2.0","error":{"code":-32603,"message":"response too large"},"id":null}"#;

/// One JSON-RPC request, borrowed from the body.
#[derive(Debug, Deserialize)]
pub struct Request<'r> {
    /// The id to echo, as raw JSON; absent for a notification (answered anyway, with
    /// `null`).
    #[serde(borrow, default)]
    pub id: Option<&'r RawValue>,
    /// The method name. A name with JSON escapes is refused.
    #[serde(borrow)]
    pub method: &'r str,
    /// The parameters, as raw JSON, to parse per method.
    #[serde(borrow, default)]
    pub params: Option<&'r RawValue>,
}

/// Why a body is not a request we take.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RequestError {
    /// Not JSON, or not a request object.
    #[error("invalid JSON-RPC request")]
    Invalid,
    /// A JSON array: batches are not supported.
    #[error("batch requests are not supported")]
    Batch,
}

impl RequestError {
    /// The JSON-RPC error code to answer with.
    pub const fn code(self) -> i64 {
        match self {
            Self::Invalid => PARSE_ERROR,
            Self::Batch => INVALID_REQUEST,
        }
    }
}

/// Parses a request body.
///
/// # Arguments
///
/// * `body` - The HTTP body.
///
/// # Returns
///
/// The request, borrowing from `body`.
///
/// # Errors
///
/// [`RequestError::Batch`] for an array, [`RequestError::Invalid`] for anything else that
/// is not a request object.
pub fn parse_request(body: &[u8]) -> Result<Request<'_>, RequestError> {
    if body.trim_ascii_start().first() == Some(&b'[') {
        return Err(RequestError::Batch);
    }
    serde_json::from_slice(body).map_err(|_| RequestError::Invalid)
}

/// A JSON response being written into a fixed buffer. Overflow is remembered, not
/// reported per write: check [`JsonBuf::as_bytes`] at the end.
pub struct JsonBuf<'b> {
    buf: &'b mut [u8],
    len: usize,
    overflowed: bool,
}

impl<'b> JsonBuf<'b> {
    /// Starts an empty response in `buf`.
    pub const fn new(buf: &'b mut [u8]) -> Self {
        Self {
            buf,
            len: 0,
            overflowed: false,
        }
    }

    /// Appends bytes as they are.
    pub fn push(&mut self, bytes: &[u8]) {
        if self.overflowed {
            return;
        }
        let Some(end) = self
            .len
            .checked_add(bytes.len())
            .filter(|end| *end <= self.buf.len())
        else {
            self.overflowed = true;
            return;
        };
        self.buf[self.len..end].copy_from_slice(bytes);
        self.len = end;
    }

    /// Appends `text` as a JSON string, quotes included, escaping what JSON requires.
    pub fn push_string(&mut self, text: &str) {
        self.push(b"\"");
        let bytes = text.as_bytes();
        let mut start = 0;
        for (index, &byte) in bytes.iter().enumerate() {
            let escape: Option<&[u8]> = match byte {
                b'"' => Some(b"\\\""),
                b'\\' => Some(b"\\\\"),
                b'\n' => Some(b"\\n"),
                b'\r' => Some(b"\\r"),
                b'\t' => Some(b"\\t"),
                0..=0x1f => None,
                _ => continue,
            };
            self.push(&bytes[start..index]);
            match escape {
                Some(escaped) => self.push(escaped),
                None => {
                    const HEX: &[u8; 16] = b"0123456789abcdef";
                    self.push(&[
                        b'\\',
                        b'u',
                        b'0',
                        b'0',
                        HEX[usize::from(byte >> 4)],
                        HEX[usize::from(byte & 0xf)],
                    ]);
                }
            }
            start = index + 1;
        }
        self.push(&bytes[start..]);
        self.push(b"\"");
    }

    /// The response written so far.
    ///
    /// # Returns
    ///
    /// The bytes, or `None` if something did not fit.
    pub fn as_bytes(&self) -> Option<&[u8]> {
        (!self.overflowed).then(|| &self.buf[..self.len])
    }
}

impl fmt::Write for JsonBuf<'_> {
    /// Appends `text` as is: for numbers through `write!`. Never fails; see
    /// [`JsonBuf::as_bytes`].
    fn write_str(&mut self, text: &str) -> fmt::Result {
        self.push(text.as_bytes());
        Ok(())
    }
}

/// Writes the `"id":...}` tail every response ends with.
fn push_id(json: &mut JsonBuf<'_>, id: Option<&RawValue>) {
    json.push(br#","id":"#);
    json.push(id.map_or("null", RawValue::get).as_bytes());
    json.push(b"}");
}

/// Writes a response whose result is a string.
///
/// # Arguments
///
/// * `json` - An empty buffer.
/// * `id` - The request's id.
/// * `result` - The string, escaped here.
pub fn write_result_str(json: &mut JsonBuf<'_>, id: Option<&RawValue>, result: &str) {
    json.push(br#"{"jsonrpc":"2.0","result":"#);
    json.push_string(result);
    push_id(json, id);
}

/// Writes a response whose result is literal JSON: a number, `null`, `true`, an object
/// already serialized.
///
/// # Arguments
///
/// * `json` - An empty buffer.
/// * `id` - The request's id.
/// * `result` - Valid JSON, copied as is.
pub fn write_result_raw(json: &mut JsonBuf<'_>, id: Option<&RawValue>, result: &str) {
    json.push(br#"{"jsonrpc":"2.0","result":"#);
    json.push(result.as_bytes());
    push_id(json, id);
}

/// Writes an error response.
///
/// # Arguments
///
/// * `json` - An empty buffer.
/// * `id` - The request's id, or `None` when it could not be read.
/// * `code` - The JSON-RPC error code.
/// * `message` - Human-readable text, escaped here.
pub fn write_error(json: &mut JsonBuf<'_>, id: Option<&RawValue>, code: i64, message: &str) {
    json.push(br#"{"jsonrpc":"2.0","error":{"code":"#);
    let _ = fmt::Write::write_fmt(json, format_args!("{code}"));
    json.push(br#","message":"#);
    json.push_string(message);
    json.push(b"}");
    push_id(json, id);
}

/// Sends a JSON response, or a fixed "response too large" error if it overflowed.
///
/// # Arguments
///
/// * `response` - The handler's writer.
/// * `status` - The HTTP status: 200 for results and JSON-RPC errors, 503 for
///   [`SERVER_BUSY`].
/// * `json` - The response buffer.
///
/// # Returns
///
/// The [`Sent`] to return from the handler.
pub fn send<'r>(response: ResponseWriter<'r>, status: u16, json: &JsonBuf<'_>) -> Sent<'r> {
    let response = response.header("content-type", CONTENT_TYPE);
    match json.as_bytes() {
        Some(body) => response.send(status, body),
        None => response.send(500, TOO_LARGE),
    }
}

#[cfg(test)]
mod tests {
    use {super::*, std::fmt::Write as _};

    fn written(fill: impl FnOnce(&mut JsonBuf<'_>)) -> Option<Vec<u8>> {
        let mut scratch = [0u8; 256];
        let mut json = JsonBuf::new(&mut scratch);
        fill(&mut json);
        json.as_bytes().map(<[u8]>::to_vec)
    }

    #[test]
    fn request_fields_borrow_from_the_body() {
        let body = br#"{"jsonrpc":"2.0","id":"abc","method":"sendTransaction","params":["tx",{"encoding":"base64"}]}"#;
        let request = parse_request(body).unwrap();
        assert_eq!(request.method, "sendTransaction");
        assert_eq!(request.id.unwrap().get(), r#""abc""#);
        assert_eq!(
            request.params.unwrap().get(),
            r#"["tx",{"encoding":"base64"}]"#
        );
    }

    #[test]
    fn missing_id_and_params_are_none() {
        let request = parse_request(br#"{"method":"getVersion"}"#).unwrap();
        assert!(request.id.is_none());
        assert!(request.params.is_none());
    }

    #[test]
    fn batches_and_garbage_are_refused_with_their_codes() {
        assert_eq!(parse_request(b"  [{}]").unwrap_err(), RequestError::Batch);
        assert_eq!(RequestError::Batch.code(), INVALID_REQUEST);
        assert_eq!(parse_request(b"{").unwrap_err(), RequestError::Invalid);
        assert_eq!(
            parse_request(br#"{"id":1}"#).unwrap_err(),
            RequestError::Invalid
        );
        assert_eq!(parse_request(b"").unwrap_err(), RequestError::Invalid);
        assert_eq!(RequestError::Invalid.code(), PARSE_ERROR);
    }

    #[test]
    fn result_string_echoes_the_id() {
        let id = RawValue::from_string("42".to_owned()).unwrap();
        let bytes = written(|json| write_result_str(json, Some(&id), "5x")).unwrap();
        assert_eq!(bytes, br#"{"jsonrpc":"2.0","result":"5x","id":42}"#);
    }

    #[test]
    fn missing_id_is_null_and_raw_results_are_copied() {
        let bytes = written(|json| write_result_raw(json, None, "123")).unwrap();
        assert_eq!(bytes, br#"{"jsonrpc":"2.0","result":123,"id":null}"#);
    }

    #[test]
    fn error_message_is_escaped_and_valid_json() {
        let bytes =
            written(|json| write_error(json, None, INVALID_PARAMS, "bad \"x\"\n\\ \u{1}")).unwrap();
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["error"]["code"], INVALID_PARAMS);
        assert_eq!(value["error"]["message"], "bad \"x\"\n\\ \u{1}");
        assert!(value["id"].is_null());
    }

    #[test]
    fn unicode_passes_through_unescaped() {
        let bytes = written(|json| json.push_string("é✓")).unwrap();
        assert_eq!(bytes, "\"é✓\"".as_bytes());
    }

    #[test]
    fn overflow_is_reported_at_the_end_and_exact_fit_is_not() {
        let mut scratch = [0u8; 4];
        let mut json = JsonBuf::new(&mut scratch);
        json.push(b"abcd");
        assert_eq!(json.as_bytes(), Some(&b"abcd"[..]));
        json.push(b"e");
        assert_eq!(json.as_bytes(), None);
        let _ = write!(json, "{}", 1);
        assert_eq!(json.as_bytes(), None);
    }
}
