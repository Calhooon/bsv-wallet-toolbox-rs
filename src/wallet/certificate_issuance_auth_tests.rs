//! #315: the issuance channel is BRC-104 mutual auth, as the reference's
//! `AuthFetch` speaks it (ts-stack@edf6e03 `Wallet.ts:773-795`): the certifier
//! is a peer that signed, not a header a server wrote. The witnesses of the
//! design's section 3.3 (`docs/design/issuance-mutual-auth.md`).

use super::*;
use mockito::{Matcher, Mock, Request, ServerGuard};

/// A body the header check would pass and the envelope check refuses.
const NO_CERTIFICATE: &str = r#"{"serverNonce":"fixture","certificate":null}"#;

/// The prefix of every refusal bsv-rs's Peer or transport answers.
const SEND_REFUSED: &str = "wallet error: Network error: Failed to send request: ";

fn key(n: u8) -> PrivateKey {
    PrivateKey::from_hex(&format!("{n:064x}")).unwrap()
}

fn no_certificate(_: &Request) -> Vec<u8> {
    NO_CERTIFICATE.as_bytes().to_vec()
}

async fn issue(server: &ServerGuard) -> bsv_rs::Result<WalletCertificate> {
    let wallet = wallet().await;
    acquire_from_fixture(&wallet, args(certifier(), server.url())).await
}

/// The refusal's text, which must be bsv-rs's and carry `words`.
async fn refused_in_send(server: &ServerGuard, words: &str) {
    let error = issue(server).await.unwrap_err().to_string();
    assert!(
        error.starts_with(SEND_REFUSED) && error.contains(words),
        "{error}"
    );
}

/// The complete SDK refusal, including the toolbox's existing envelope.
async fn refused_exact(server: &ServerGuard, detail: &str) {
    assert_eq!(
        issue(server).await.unwrap_err().to_string(),
        format!("{SEND_REFUSED}{detail}")
    );
}

/// The SDK refusal by its class, the toolbox's existing envelope and the
/// SDK's fixed words in their order: `opens` opens the detail and the last
/// of `then` closes it. What the SDK writes of the refused input between
/// them (a sample of it, a position, a length) is its own to change.
async fn refused_in_order(server: &ServerGuard, opens: &str, then: &[&str]) {
    let error = issue(server).await.unwrap_err();
    assert!(
        matches!(&error, bsv_rs::Error::WalletFault(fault)
            if fault.family == bsv_rs::WalletFaultFamily::Transport),
        "expected a transport fault, got {error:?}"
    );
    let text = error.to_string();
    let opening = format!("{SEND_REFUSED}{opens}");
    let mut rest = text.strip_prefix(opening.as_str());
    for word in then {
        rest = rest
            .and_then(|rest| rest.split_once(word))
            .map(|(_, after)| after);
    }
    assert_eq!(
        rest,
        Some(""),
        "{opening:?}, then {then:?} in order: {text}"
    );
}

/// `certifier`'s answer on `/signCertificate`, expected once.
async fn answered(
    server: &mut ServerGuard,
    certifier: &PeerCertifier,
    status: u16,
    answer: Answer,
    body: impl Fn(&Request) -> Vec<u8> + Send + Sync + 'static,
) -> Mock {
    certifier
        .general(server, SIGN, status, answer, body)
        .expect(1)
        .create_async()
        .await
}

/// A plain answer on `path` (its `location` read on a redirect status),
/// expected `hits` times.
async fn plain(server: &mut ServerGuard, path: &str, status: usize, hits: usize) -> Mock {
    let location = format!("{}/elsewhere", server.url());
    server
        .mock("POST", path)
        .with_status(status)
        .with_header("location", &location)
        .with_header("x-bsv-auth-identity-key", &certifier())
        .with_body(NO_CERTIFICATE)
        .expect(hits)
        .create_async()
        .await
}

#[tokio::test]
async fn a_signing_certifier_is_answered_and_its_certificate_stored() {
    // A server nonce the certifier made for the subject (`verifyNonce.ts:26-57`);
    // `response_run_with` checks the stored row when the call succeeds.
    let data = vec![b'a'; 16];
    let hmac = ProtoWallet::new(Some(key(31)))
        .create_hmac(CreateHmacArgs {
            data: data.clone(),
            protocol_id: Protocol::new(SecurityLevel::Counterparty, "server hmac"),
            key_id: "a".repeat(16),
            counterparty: Some(Counterparty::Other(key(37).public_key())),
            ..Default::default()
        })
        .unwrap()
        .hmac;
    let observer = ObservedWallet::default();
    let nonce = [data, hmac.to_vec()].concat();
    let (result, _) = response_run(&observer, BASE64.encode([7; 32]), nonce, |_| {}).await;
    assert!(result.is_ok(), "{result:?}");
}

#[tokio::test]
async fn a_signing_server_with_another_key_is_refused_with_the_reference_text() {
    let mut server = mockito::Server::new_async().await;
    let impostor = PeerCertifier::new(key(41));
    impostor.handshake(&mut server).await;
    let request = answered(&mut server, &impostor, 200, Answer::Signed, no_certificate).await;
    // Wallet.ts:789-791, the received key the session's signed sender.
    assert_invalid_parameter(
        issue(&server).await,
        &format!(
            "Validation error: Invalid certifier! Expected: {}, Received: {}",
            certifier(),
            impostor.identity()
        ),
    );
    request.assert_async().await;
}

#[tokio::test]
async fn a_plain_server_writing_the_identity_header_is_refused_before_the_body() {
    let mut server = mockito::Server::new_async().await;
    let handshake = plain(&mut server, "/.well-known/auth", 200, 1).await;
    // No keyring is sent past the handshake.
    let request = plain(&mut server, SIGN, 200, 0).await;
    refused_in_send(&server, "authentication error:").await;
    handshake.assert_async().await;
    request.assert_async().await;
}

#[tokio::test]
async fn an_unsigned_answer_to_the_signed_request_is_refused_before_the_body() {
    let mut server = mockito::Server::new_async().await;
    signing_certifier(&mut server).await;
    let request = plain(&mut server, SIGN, 200, 1).await;
    // SimplifiedFetchTransport.ts:220-232, bsv-rs #354's words.
    refused_in_send(
        &server,
        "without valid BSV authentication (missing headers: x-bsv-auth-version, x-bsv-auth-signature)",
    )
    .await;
    request.assert_async().await;
}

#[tokio::test]
async fn a_bad_response_signature_is_refused_with_the_body_unread() {
    let mut server = mockito::Server::new_async().await;
    let certifier = signing_certifier(&mut server).await;
    let request = answered(
        &mut server,
        &certifier,
        200,
        Answer::BadSignature,
        no_certificate,
    )
    .await;
    // Peer.ts:1303-1305; bsv-rs's verifier errs rather than answer false.
    match issue(&server).await {
        Err(bsv_rs::Error::WalletFault(fault)) => assert_eq!(
            (fault.family, fault.message.as_str()),
            (
                bsv_rs::WalletFaultFamily::Transport,
                "Network error: Failed to send request: wallet error: Signature is not valid"
            )
        ),
        other => panic!("expected a signature transport fault, got {other:?}"),
    }
    request.assert_async().await;
}

#[tokio::test]
async fn a_handshake_answered_404_is_refused_with_no_general_request() {
    let mut server = mockito::Server::new_async().await;
    let handshake = plain(&mut server, "/.well-known/auth", 404, 1).await;
    let request = plain(&mut server, SIGN, 200, 0).await;
    refused_exact(&server, &format!(
        "authentication error: Received HTTP 404 Not Found from {}/.well-known/auth without valid BSV authentication (response lacked required BSV auth headers) - body preview: {NO_CERTIFICATE}", server.url()
    )).await;
    handshake.assert_async().await;
    request.assert_async().await;
}

#[tokio::test]
async fn the_request_carries_no_caller_bsv_header() {
    let mut server = mockito::Server::new_async().await;
    let certifier = signing_certifier(&mut server).await;
    let request = certifier
        .general(&mut server, SIGN, 200, Answer::Signed, no_certificate)
        .match_header("x-bsv-identity-key", Matcher::Missing)
        .match_header("content-type", "application/json")
        .expect(1)
        .create_async()
        .await;
    assert_invalid_parameter(
        issue(&server).await,
        "Validation error: No certificate received from certifier!",
    );
    request.assert_async().await;
    // AuthFetch.ts:582-601: the transport's six, nothing of the caller's,
    // and the request signed by the wallet's key.
    let mut auth_headers = vec![
        "x-bsv-auth-identity-key",
        "x-bsv-auth-nonce",
        "x-bsv-auth-request-id",
        "x-bsv-auth-signature",
        "x-bsv-auth-version",
        "x-bsv-auth-your-nonce",
    ];
    auth_headers.sort_unstable();
    assert_eq!(certifier.request_headers(), vec![auth_headers]);
    assert_eq!(certifier.client_signatures(), vec![true]);
}

#[tokio::test]
async fn a_signed_400_with_an_error_body_reaches_the_envelope_check() {
    let mut server = mockito::Server::new_async().await;
    let certifier = signing_certifier(&mut server).await;
    let request = answered(&mut server, &certifier, 400, Answer::Signed, |_| {
        br#"{"status":"error","code":"ERR_BAD_REQUEST","description":"no"}"#.to_vec()
    })
    .await;
    // Wallet.ts:779-795 has no status gate.
    assert_invalid_parameter(
        issue(&server).await,
        "Validation error: No certificate received from certifier!",
    );
    request.assert_async().await;
}

#[tokio::test]
async fn a_redirect_on_the_handshake_is_refused() {
    let mut server = mockito::Server::new_async().await;
    let handshake = plain(&mut server, "/.well-known/auth", 307, 1).await;
    let hop = plain(&mut server, "/elsewhere", 200, 0).await;
    let request = plain(&mut server, SIGN, 200, 0).await;
    refused_exact(&server, &format!(
        "authentication error: Network error while sending authenticated request to {}/.well-known/auth: fetch failed", server.url()
    )).await;
    handshake.assert_async().await;
    hop.assert_async().await;
    request.assert_async().await;
}

#[tokio::test]
async fn a_redirect_on_the_signed_request_is_refused() {
    let mut server = mockito::Server::new_async().await;
    signing_certifier(&mut server).await;
    let request = plain(&mut server, SIGN, 307, 1).await;
    let hop = plain(&mut server, "/elsewhere", 200, 0).await;
    refused_exact(&server, &format!(
        "authentication error: Network error while sending authenticated request to {}/signCertificate: fetch failed", server.url()
    )).await;
    request.assert_async().await;
    hop.assert_async().await;
}

#[tokio::test]
async fn malformed_handshake_json_is_refused_with_no_general_request() {
    let mut server = mockito::Server::new_async().await;
    let handshake = server
        .mock("POST", "/.well-known/auth")
        .with_body("not auth")
        .expect(1)
        .create_async()
        .await;
    let request = plain(&mut server, SIGN, 200, 0).await;
    // The syntax refusal names the token; the sample of the body, or its
    // position and length, is bsv-rs's between the two.
    refused_in_order(
        &server,
        "authentication error: Unexpected token 'o'",
        &[" is not valid JSON"],
    )
    .await;
    handshake.assert_async().await;
    request.assert_async().await;
}

#[tokio::test]
async fn malformed_requested_certificates_are_refused_before_the_issuance_body() {
    let mut server = mockito::Server::new_async().await;
    let certifier = signing_certifier(&mut server).await;
    let request = certifier
        .general(&mut server, SIGN, 200, Answer::Signed, no_certificate)
        .with_header("x-bsv-auth-requested-certificates", "not auth")
        .expect(1)
        .create_async()
        .await;
    // The header is named with its URL, then the syntax refusal; the header's
    // value, or its length, is bsv-rs's between them.
    let named = format!(
        "authentication error: Failed to parse x-bsv-auth-requested-certificates returned by {}/signCertificate: ",
        server.url()
    );
    refused_in_order(
        &server,
        &named,
        &[". Unexpected token 'o'", " is not valid JSON"],
    )
    .await;
    request.assert_async().await;
}

/// #332: the certifier is reached at `<certifierUrl>/signCertificate`, as
/// ts-stack@edf6e03 `Wallet.ts:772` resolves it; a URL with a path keeps it.
#[tokio::test]
async fn the_certifier_is_reached_at_sign_certificate_under_its_url() {
    for base in ["", "/api"] {
        let mut server = mockito::Server::new_async().await;
        let peer = signing_certifier(&mut server).await;
        let path = format!("{base}/signCertificate");
        let request = peer
            .general(&mut server, &path, 200, Answer::Signed, no_certificate)
            .expect(1)
            .create_async()
            .await;
        let url = format!("{}{base}", server.url());
        assert_invalid_parameter(
            acquire_from_fixture(&wallet().await, args(certifier(), url)).await,
            "Validation error: No certificate received from certifier!",
        );
        request.assert_async().await;
    }
}
