# Test TLS fixtures

These certificates and keys are for the client tests in `../client.rs` only. They protect nothing, and the private key is public on purpose. Do not use them anywhere else.

- `ca.der`: a self-signed P-256 CA certificate.
- `server.der`: a P-256 server certificate signed by the CA, for `DNS:localhost` and `IP:127.0.0.1`.
- `server.key.der`: the server's private key, PKCS#8.

All three are DER and valid until 2126. To make new ones:

```sh
openssl ecparam -name prime256v1 -genkey -noout -out ca.key
openssl req -x509 -new -key ca.key -subj "/CN=jet-http test CA" -days 36500 \
  -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign" \
  -outform DER -out ca.der
openssl ecparam -name prime256v1 -genkey -noout -out server.key
openssl pkcs8 -topk8 -nocrypt -in server.key -outform DER -out server.key.der
openssl req -new -key server.key -subj "/CN=localhost" -out server.csr
openssl x509 -req -in server.csr -CA ca.der -CAform DER -CAkey ca.key -days 36500 \
  -extfile <(printf "subjectAltName=DNS:localhost,IP:127.0.0.1\nbasicConstraints=CA:FALSE\nextendedKeyUsage=serverAuth") \
  -outform DER -out server.der
rm ca.key server.key server.csr
```
