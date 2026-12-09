//! What both APIs read from a request and how they write an answer: the client's ids,
//! header text, and `text/plain`, JSON-RPC and signature answers written without the heap.

use {
    crate::jsonrpc::{self, JsonBuf},
    jet_http::{Request, ResponseWriter, Sent},
    solana_signature::Signature,
    std::fmt,
    uuid::Uuid,
};

/// Characters of a base58 signature at most: 64 bytes encode to at most 88 digits.
const SIGNATURE_BASE58_BYTES: usize = 88;

/// The client's ids, from its headers: each is kept only if it is a valid UUID.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ClientIds {
    /// `x-request-id`.
    pub(super) x_request_id: Option<Uuid>,
    /// `x-subscription-id`.
    pub(super) x_subscription_id: Option<Uuid>,
}

impl ClientIds {
    /// Reads the ids as jet's `HttpTxMiddleware`.
    ///
    /// # Arguments
    ///
    /// * `request` - The HTTP request.
    /// * `read_subscription_id` - `false` leaves `x_subscription_id` empty whatever the
    ///   header says.
    ///
    /// # Returns
    ///
    /// The ids found.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// let ids = ClientIds::read(request, route.reads_subscription_id());
    /// ```
    pub(super) fn read(request: &Request<'_>, read_subscription_id: bool) -> Self {
        let uuid = |name| {
            request
                .header(name)
                .and_then(header_text)
                .and_then(|text| Uuid::try_parse(text).ok())
        };
        Self {
            x_request_id: uuid("x-request-id"),
            x_subscription_id: if read_subscription_id {
                uuid("x-subscription-id")
            } else {
                None
            },
        }
    }
}

/// An `x-request-id` as jet logs it: the UUID, or `unknown`.
pub(super) struct LoggedRequestId(pub(super) Option<Uuid>);

impl fmt::Display for LoggedRequestId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Some(request_id) => fmt::Display::fmt(&request_id, formatter),
            None => formatter.write_str("unknown"),
        }
    }
}

/// A header value as text, as `hyper`'s `HeaderValue::to_str`: only visible ASCII and tabs.
///
/// # Arguments
///
/// * `value` - The raw header value.
///
/// # Returns
///
/// The value, or `None` if a byte is outside visible ASCII and tab.
pub(super) fn header_text(value: &[u8]) -> Option<&str> {
    if value
        .iter()
        .all(|&byte| byte == b'\t' || (0x20..0x7f).contains(&byte))
    {
        // Visible ASCII is valid UTF-8.
        std::str::from_utf8(value).ok()
    } else {
        None
    }
}

/// Sends a `text/plain` answer, the content type jet's plain API uses.
///
/// # Arguments
///
/// * `response` - Where the answer goes.
/// * `status` - The HTTP status.
/// * `text` - The body.
///
/// # Returns
///
/// The [`Sent`] to return from the handler.
pub(super) fn send_plain<'r>(response: ResponseWriter<'r>, status: u16, text: &str) -> Sent<'r> {
    response
        .header("content-type", "text/plain")
        .send(status, text.as_bytes())
}

/// Writes a JSON-RPC answer into the response scratch and sends it.
///
/// # Arguments
///
/// * `scratch` - The handler's response scratch.
/// * `response` - Where the answer goes.
/// * `status` - The HTTP status.
/// * `write` - Writes the answer.
///
/// # Returns
///
/// The [`Sent`] to return from the handler; a fixed `500` if the answer did not fit.
pub(super) fn send_json<'r>(
    scratch: &mut [u8],
    response: ResponseWriter<'r>,
    status: u16,
    write: impl FnOnce(&mut JsonBuf<'_>),
) -> Sent<'r> {
    let mut json = JsonBuf::new(scratch);
    write(&mut json);
    jsonrpc::send(response, status, &json)
}

/// A base58 signature, encoded on the stack.
///
/// # Examples
///
/// ```ignore
/// let text = Base58Signature::new(&signature);
/// response.send(200, text.as_str().as_bytes())
/// ```
pub(super) struct Base58Signature {
    bytes: [u8; SIGNATURE_BASE58_BYTES],
    len: usize,
}

impl Base58Signature {
    /// Encodes `signature`.
    ///
    /// # Arguments
    ///
    /// * `signature` - The signature.
    ///
    /// # Returns
    ///
    /// Its base58 text.
    pub(super) fn new(signature: &Signature) -> Self {
        let mut bytes = [0; SIGNATURE_BASE58_BYTES];
        let len = bs58::encode(signature.as_ref())
            .onto(&mut bytes[..])
            .expect("64 bytes encode to at most 88 base58 digits");
        Self { bytes, len }
    }

    /// The text.
    ///
    /// # Returns
    ///
    /// The base58 digits.
    pub(super) fn as_str(&self) -> &str {
        std::str::from_utf8(&self.bytes[..self.len]).expect("the base58 alphabet is ASCII")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_text_accepts_only_visible_ascii_and_tabs() {
        assert_eq!(header_text(b"a b\t~"), Some("a b\t~"));
        assert_eq!(header_text(b""), Some(""));
        assert_eq!(header_text(b"\x7f"), None);
        assert_eq!(header_text(b"\x1f"), None);
        assert_eq!(header_text("é".as_bytes()), None);
    }

    #[test]
    fn base58_signature_matches_display() {
        let signature = Signature::from([7u8; 64]);
        assert_eq!(
            Base58Signature::new(&signature).as_str(),
            signature.to_string()
        );
        let zero = Signature::from([0u8; 64]);
        assert_eq!(Base58Signature::new(&zero).as_str(), zero.to_string());
    }

    #[test]
    fn logged_request_id_is_the_uuid_or_unknown() {
        let request_id = Uuid::new_v4();
        assert_eq!(
            LoggedRequestId(Some(request_id)).to_string(),
            request_id.to_string()
        );
        assert_eq!(LoggedRequestId(None).to_string(), "unknown");
    }
}
