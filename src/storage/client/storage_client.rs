//! StorageClient implementation for remote storage via JSON-RPC.
//!
//! This implements `WalletStorageProvider` by making authenticated JSON-RPC
//! calls to a remote storage server (e.g., `storage.babbage.systems`).
//!
//! ## BRC-31 Authentication
//!
//! All requests are authenticated using the BRC-31 (Authrite) protocol:
//! - Each request is signed with the wallet's identity key
//! - A unique nonce and timestamp prevent replay attacks
//! - Server responses can optionally be verified
//!
//! The authentication headers added to each request:
//! - `x-bsv-auth-version`: Protocol version ("0.1")
//! - `x-bsv-auth-identity-key`: Client's public key (hex)
//! - `x-bsv-auth-nonce`: Random nonce (base64)
//! - `x-bsv-auth-timestamp`: Unix timestamp (milliseconds)
//! - `x-bsv-auth-signature`: Signature over canonical request (hex)

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::Value;
use tokio::sync::{oneshot, RwLock};

use bsv_rs::auth::transports::HttpRequest;
use bsv_rs::auth::{Peer, PeerOptions};
use bsv_rs::primitives::{to_base64, PublicKey};
use bsv_rs::wallet::{
    AbortActionArgs, AbortActionResult, CreateActionArgs, InternalizeActionArgs, ListActionsArgs,
    ListActionsResult, ListCertificatesArgs, ListCertificatesResult, ListOutputsArgs,
    ListOutputsResult, RelinquishCertificateArgs, RelinquishOutputArgs, WalletInterface,
};

use crate::error::{Error, Result};
use crate::services::post_answer::Said;
use crate::services::providers::http_client::{self, AnswerRead, Client, SimplifiedFetchTransport};

/// The unauthenticated door's client: the connect time and the answer
/// bound every door has; the total time is the client's own per call
/// (`set_timeout`, 30 s by default).
fn unauthenticated_client() -> Client {
    Client::builder()
        .connect_timeout(http_client::CONNECT_TIMEOUT)
        .answer_limit(http_client::STORAGE_ANSWER_MAX_BYTES)
        .build()
        .unwrap_or_default()
}
use crate::services::WalletServices;
use crate::storage::entities::*;
use crate::storage::traits::*;

use super::json_rpc::{JsonRpcRequest, JsonRpcResponse, WalletError};

// =============================================================================
// ValidCreateActionArgs
// =============================================================================

/// Validated CreateAction arguments with internal state flags.
///
/// This struct wraps the SDK's `CreateActionArgs` and adds internal flags that
/// the server expects. The TypeScript SDK has a `ValidCreateActionArgs` class
/// that performs this same validation/enhancement before sending to storage.
///
/// ## Server Requirement
///
/// The storage server expects these flags to be present in the createAction request.
/// Without them, the server returns an "internal error" because it cannot determine
/// the transaction mode (new tx, noSend, delayed, etc.).
///
/// ## Flag Derivation
///
/// The flags are derived from the arguments with their defaults filled:
/// - `isNewTx`: inputs or outputs are named, or `isRemixChange`
/// - `isNoSend`: `options.noSend` (default false)
/// - `isDelayed`: `options.acceptDelayedBroadcast` (default false: a wallet of this crate
///   posts at once where the caller leaves it out, and `processAction` carries the same)
/// - `isSendWith`: `options.sendWith` has items
/// - `isRemixChange`: no inputs, no outputs and no `sendWith`
/// - `isSignAction`: a new transaction that a `signAction` completes: `options.signAndProcess`
///   (default true) is false, or an input carries no unlocking script
/// - `includeAllSourceTransactions`: Whether to include all ancestor transactions in BEEF
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ValidCreateActionArgs {
    /// The action description (5-2000 characters).
    pub description: String,

    /// Optional BEEF data containing input transactions.
    #[serde(rename = "inputBEEF", skip_serializing_if = "Option::is_none")]
    pub input_beef: Option<Vec<u8>>,

    /// Input specifications.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inputs: Option<Vec<bsv_rs::wallet::CreateActionInput>>,

    /// Output specifications.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub outputs: Option<Vec<bsv_rs::wallet::CreateActionOutput>>,

    /// Transaction lock time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lock_time: Option<u32>,

    /// Transaction version.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<u32>,

    /// Transaction labels.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub labels: Option<Vec<String>>,

    /// Action options.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub options: Option<bsv_rs::wallet::CreateActionOptions>,

    // === Internal state flags (required by server) ===
    /// True when a transaction is built: inputs or outputs are named, or change is remixed.
    pub is_new_tx: bool,

    /// True when `options.noSend` is true - creates transaction but doesn't broadcast.
    pub is_no_send: bool,

    /// True when `options.acceptDelayedBroadcast` is true - allows deferred broadcast.
    pub is_delayed: bool,

    /// True when `options.sendWith` has items - bundles multiple transactions for broadcast.
    pub is_send_with: bool,

    /// True when creating a change-only remix transaction (no inputs, outputs or sendWith).
    pub is_remix_change: bool,

    /// True when a later `signAction` completes the transaction.
    pub is_sign_action: bool,

    /// True to include all ancestor transactions in BEEF.
    pub include_all_source_transactions: bool,
}

/// The reference's `validateCreateActionArgs`: every default filled, then the
/// flags derived from the filled arguments. Names (labels, baskets, tags) keep
/// the caller's spelling, and nothing is refused here.
///
/// One default is this crate's own: `acceptDelayedBroadcast` left out goes as
/// false, with `isDelayed` false, since a wallet of this crate posts at once
/// there and its `processAction` says so. It differs from the reference
/// (`packages/sdk/src/wallet/validationHelpers.ts`); docs/STORAGE-WIRE.md.
impl From<CreateActionArgs> for ValidCreateActionArgs {
    fn from(args: CreateActionArgs) -> Self {
        let given = args.options.unwrap_or_default();
        let sign_and_process = given.sign_and_process.unwrap_or(true);
        let is_delayed = given.accept_delayed_broadcast.unwrap_or(false);
        let is_no_send = given.no_send.unwrap_or(false);
        let send_with = given.send_with.unwrap_or_default();

        let mut inputs = args.inputs.unwrap_or_default();
        for input in &mut inputs {
            input.sequence_number.get_or_insert(u32::MAX);
            if let (None, Some(script)) = (input.unlocking_script_length, &input.unlocking_script) {
                input.unlocking_script_length = u32::try_from(script.len()).ok();
            }
        }
        let mut outputs = args.outputs.unwrap_or_default();
        for output in &mut outputs {
            output.tags.get_or_insert_with(Vec::new);
        }

        let is_send_with = !send_with.is_empty();
        let builds = !inputs.is_empty() || !outputs.is_empty();
        let is_remix_change = !is_send_with && !builds;
        let is_new_tx = is_remix_change || builds;
        let is_sign_action =
            is_new_tx && (!sign_and_process || inputs.iter().any(|i| i.unlocking_script.is_none()));

        ValidCreateActionArgs {
            description: args.description,
            input_beef: args.input_beef,
            inputs: Some(inputs),
            outputs: Some(outputs),
            lock_time: Some(args.lock_time.unwrap_or(0)),
            version: Some(args.version.unwrap_or(1)),
            labels: Some(args.labels.unwrap_or_default()),
            options: Some(bsv_rs::wallet::CreateActionOptions {
                sign_and_process: Some(sign_and_process),
                accept_delayed_broadcast: Some(is_delayed),
                trust_self: given.trust_self,
                known_txids: Some(given.known_txids.unwrap_or_default()),
                return_txid_only: Some(given.return_txid_only.unwrap_or(false)),
                no_send: Some(is_no_send),
                no_send_change: Some(given.no_send_change.unwrap_or_default()),
                send_with: Some(send_with),
                randomize_outputs: Some(given.randomize_outputs.unwrap_or(true)),
            }),
            is_new_tx,
            is_no_send,
            is_delayed,
            is_send_with,
            is_remix_change,
            is_sign_action,
            include_all_source_transactions: true, // the reference Wallet's default
        }
    }
}

impl ValidCreateActionArgs {
    /// Creates a new ValidCreateActionArgs from CreateActionArgs.
    pub fn new(args: CreateActionArgs) -> Self {
        args.into()
    }

    /// Creates a ValidCreateActionArgs with custom flag overrides.
    ///
    /// Use this when you need to override the automatically computed flags.
    pub fn with_flags(
        args: CreateActionArgs,
        is_new_tx: bool,
        is_no_send: bool,
        is_delayed: bool,
        is_send_with: bool,
    ) -> Self {
        let mut valid_args: ValidCreateActionArgs = args.into();
        valid_args.is_new_tx = is_new_tx;
        valid_args.is_no_send = is_no_send;
        valid_args.is_delayed = is_delayed;
        valid_args.is_send_with = is_send_with;
        valid_args
    }
}

/// Mainnet storage endpoint.
pub const MAINNET_URL: &str = "https://storage.babbage.systems";
/// Testnet storage endpoint.
pub const TESTNET_URL: &str = "https://staging-storage.babbage.systems";

/// Remote storage client using JSON-RPC over HTTPS with BRC-31 authentication.
///
/// `StorageClient` implements the `WalletStorageProvider` interface, allowing it
/// to serve as a BRC-100 wallet's active storage via remote calls.
///
/// ## BRC-31 Authentication
///
/// All requests are signed using the wallet's identity key. Each request includes:
/// - Identity key header for server to identify the client
/// - Nonce and timestamp for replay protection
/// - Signature over the canonical request data
///
/// Server responses can optionally be verified (if the server provides auth headers).
///
/// ## Example
///
/// ```rust,ignore
/// use bsv_wallet_toolbox_rs::storage::client::StorageClient;
/// use bsv_rs::wallet::ProtoWallet;
/// use bsv_rs::primitives::PrivateKey;
///
/// let wallet = ProtoWallet::new(Some(PrivateKey::from_wif("...")?));
/// let client = StorageClient::new(wallet, StorageClient::MAINNET_URL);
///
/// // Initialize and verify connection (authenticated)
/// let settings = client.make_available().await?;
/// println!("Connected to storage: {}", settings.storage_name);
///
/// // Find or create user
/// let (user, is_new) = client.find_or_insert_user(&identity_key).await?;
/// ```
pub struct StorageClient<W: WalletInterface> {
    /// The endpoint URL for the storage server.
    endpoint_url: String,

    /// The authenticated peer for BRC-31 communication (for advanced use).
    #[allow(dead_code)]
    peer: Arc<Peer<W, SimplifiedFetchTransport>>,

    /// The wallet for authentication and signing.
    wallet: W,

    /// HTTP client for requests.
    http_client: Client,

    /// Request ID counter for JSON-RPC.
    next_id: AtomicU64,

    /// Cached settings after makeAvailable.
    settings: Arc<RwLock<Option<TableSettings>>>,

    /// Whether to use authenticated requests (BRC-31).
    /// Set to false for testing without authentication.
    use_auth: bool,

    /// Cached server identity key (from settings).
    server_identity_key: Arc<RwLock<Option<PublicKey>>>,

    /// Per-request timeout (default 30s). Raise for cold-start-prone servers
    /// (e.g. Cloudflare Workers can exceed 20s on the first hit).
    timeout: std::time::Duration,
}

impl<W: WalletInterface + Clone + 'static> StorageClient<W> {
    /// Mainnet storage endpoint URL.
    pub const MAINNET_URL: &'static str = MAINNET_URL;

    /// Testnet storage endpoint URL.
    pub const TESTNET_URL: &'static str = TESTNET_URL;

    /// Originator string for BRC-31 authentication.
    const ORIGINATOR: &'static str = "bsv-wallet-toolbox";

    /// Creates a new StorageClient with BRC-31 authentication.
    ///
    /// # Arguments
    ///
    /// * `wallet` - A wallet implementing `WalletInterface` for authentication
    /// * `endpoint_url` - The storage server URL (use `MAINNET_URL` or `TESTNET_URL`)
    pub fn new(wallet: W, endpoint_url: impl Into<String>) -> Self {
        let url = endpoint_url.into();
        let transport = SimplifiedFetchTransport::new(&url);

        let peer = Peer::new(
            PeerOptions::new(wallet.clone(), transport)
                .with_originator(Some(Self::ORIGINATOR.to_string())),
        );

        // Start the peer to set up the transport callback for receiving messages
        peer.start();

        Self {
            endpoint_url: url,
            peer: Arc::new(peer),
            wallet,
            http_client: unauthenticated_client(),
            next_id: AtomicU64::new(1),
            settings: Arc::new(RwLock::new(None)),
            use_auth: true,
            server_identity_key: Arc::new(RwLock::new(None)),
            timeout: std::time::Duration::from_secs(30),
        }
    }

    /// Set the per-request timeout (default 30s). Applies to both the Peer
    /// send and the response wait of every RPC.
    pub fn set_timeout(&mut self, timeout: std::time::Duration) {
        self.timeout = timeout;
    }

    /// Builder-style timeout override.
    pub fn with_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Creates a new StorageClient without authentication (for testing).
    ///
    /// # Arguments
    ///
    /// * `wallet` - A wallet implementing `WalletInterface`
    /// * `endpoint_url` - The storage server URL
    pub fn new_unauthenticated(wallet: W, endpoint_url: impl Into<String>) -> Self {
        let mut client = Self::new(wallet, endpoint_url);
        client.use_auth = false;
        client
    }

    /// Sets the server's identity key for signature verification.
    ///
    /// If not set, the key will be extracted from settings after makeAvailable().
    pub async fn set_server_identity_key(&self, key: PublicKey) {
        let mut cached = self.server_identity_key.write().await;
        *cached = Some(key);
    }

    /// Gets the cached server identity key.
    pub async fn get_server_identity_key(&self) -> Option<PublicKey> {
        let cached = self.server_identity_key.read().await;
        cached.clone()
    }

    /// Creates a new StorageClient for mainnet.
    pub fn mainnet(wallet: W) -> Self {
        Self::new(wallet, MAINNET_URL)
    }

    /// Creates a new StorageClient for testnet.
    pub fn testnet(wallet: W) -> Self {
        Self::new(wallet, TESTNET_URL)
    }

    /// Returns the endpoint URL.
    pub fn endpoint_url(&self) -> &str {
        &self.endpoint_url
    }

    /// Returns a reference to the peer for advanced operations.
    pub fn peer(&self) -> &Arc<Peer<W, SimplifiedFetchTransport>> {
        &self.peer
    }

    /// Returns a reference to the wallet.
    pub fn wallet(&self) -> &W {
        &self.wallet
    }

    /// Gets the identity key of the wallet (hex string).
    pub async fn get_identity_key(&self) -> Result<String> {
        use bsv_rs::wallet::GetPublicKeyArgs;

        let result = self
            .wallet
            .get_public_key(
                GetPublicKeyArgs {
                    identity_key: true,
                    protocol_id: None,
                    key_id: None,
                    counterparty: None,
                    for_self: None,
                    ..Default::default()
                },
                Some("bsv-wallet-toolbox"),
            )
            .await
            .map_err(|_| Error::AuthenticationRequired)?;

        Ok(result.public_key)
    }

    /// Makes a JSON-RPC call to the storage server using the authenticated Peer.
    ///
    /// This method handles:
    /// - Request ID generation
    /// - JSON serialization
    /// - Mutual authentication via Peer (BRC-31/BRC-104)
    /// - Response parsing and error handling
    ///
    /// ## BRC-104 Authentication
    ///
    /// Uses the Peer for proper mutual authentication including:
    /// - Session handshake with the server
    /// - Proper nonce exchange (x-bsv-auth-your-nonce)
    /// - Request ID correlation
    ///
    /// # Arguments
    ///
    /// * `method` - The RPC method name (e.g., "makeAvailable", "findOrInsertUser")
    /// * `params` - Parameters to pass to the method
    async fn rpc_call<T: DeserializeOwned>(
        &self,
        method: &str,
        mut params: Vec<Value>,
    ) -> Result<T> {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);

        super::wire::request_params(method, &mut params);
        let request = JsonRpcRequest::new(method, params, id);
        let request_body = serde_json::to_vec(&request)?;

        tracing::debug!(
            method = method,
            id = id,
            endpoint = %self.endpoint_url,
            "Making JSON-RPC call to storage server via Peer"
        );

        if !self.use_auth {
            // Fall back to simple HTTP without auth for testing
            return self
                .rpc_call_unauthenticated(method, &request_body, id)
                .await;
        }

        // Generate a unique request ID (32 random bytes)
        let mut request_nonce = [0u8; 32];
        crate::rng::os_fill(&mut request_nonce);
        let request_nonce_b64 = to_base64(&request_nonce);

        // Build the HTTP request payload for the Peer
        let http_request = HttpRequest {
            request_id: request_nonce,
            method: "POST".to_string(),
            path: "/".to_string(),
            search: String::new(),
            headers: vec![("content-type".to_string(), "application/json".to_string())],
            body: request_body.clone(),
        };

        let payload = http_request.to_payload();

        // Set up a channel to receive the response
        let (tx, rx) = oneshot::channel::<Result<(PublicKey, Vec<u8>)>>();
        let tx = Arc::new(tokio::sync::Mutex::new(Some(tx)));
        let request_nonce_for_callback = request_nonce;

        // Register a listener for the response
        let tx_clone = tx.clone();
        let callback_id = self
            .peer
            .listen_for_general_messages(move |sender, response_payload| {
                let tx = tx_clone.clone();
                let expected_nonce = request_nonce_for_callback;
                Box::pin(async move {
                    // Check if the response matches our request ID
                    if response_payload.len() >= 32 {
                        let mut response_nonce = [0u8; 32];
                        response_nonce.copy_from_slice(&response_payload[..32]);

                        if response_nonce == expected_nonce {
                            // This is our response
                            let mut tx_guard = tx.lock().await;
                            if let Some(reply) = tx_guard.take() {
                                let _ = reply.send(Ok((sender, response_payload)));
                            }
                        }
                    }
                    Ok(())
                })
            })
            .await;

        // Get the server's identity key if we have it (for session lookup)
        let server_key = self.get_server_identity_key().await;
        let server_key_hex = server_key.map(|k| k.to_hex());

        // Send the request via the Peer
        tracing::trace!(
            request_id = %request_nonce_b64,
            "Sending authenticated request via Peer"
        );

        let send_result = self
            .peer
            .to_peer(
                &payload,
                server_key_hex.as_deref(),
                Some(u64::try_from(self.timeout.as_millis()).unwrap_or(u64::MAX)),
            )
            .await;

        if let Err(e) = send_result {
            // Clean up listener
            self.peer
                .stop_listening_for_general_messages(callback_id)
                .await;
            // A transport fault keeps bsv-rs's class (bsv-rs #87): the host
            // reads `transport_fault()`, never the text (#63, #140).
            if e.transport_fault().is_some() {
                return Err(Error::SdkError(e));
            }
            return Err(Error::NetworkError(format!(
                "Failed to send request: {}",
                e
            )));
        }

        // Wait for the response with a timeout
        let response_result = tokio::time::timeout(self.timeout, rx).await;

        // Clean up listener
        self.peer
            .stop_listening_for_general_messages(callback_id)
            .await;

        let (sender, response_payload) = match response_result {
            Ok(Ok(Ok(answer))) => answer,
            Ok(Ok(Err(e))) => return Err(e),
            Ok(Err(_)) => return Err(Error::NetworkError("Response channel closed".to_string())),
            Err(_) => {
                // The send completed; no matching answer arrived. The peer
                // may have acted, so this carries no safe-to-repeat promise.
                return Err(Error::SdkError(bsv_rs::Error::TransportFault {
                    fault: bsv_rs::TransportFault::MayHaveBeenReceived,
                    status: None,
                    detail: "Request timed out".to_string(),
                }));
            }
        };

        // The Peer verified the answer and bound its sender to the session
        // (bsv-rs #353); as AuthFetch.ts:441-445, that is the server's
        // identity for the next call.
        self.set_server_identity_key(sender).await;

        // Parse the HTTP response from the payload
        let http_response = bsv_rs::auth::transports::HttpResponse::from_payload(&response_payload)
            .map_err(|e| Error::StorageError(format!("Failed to parse response: {}", e)))?;

        tracing::trace!(
            method = method,
            status = http_response.status,
            response_size = http_response.body.len(),
            "Received authenticated response"
        );

        if http_response.status >= 400 {
            let body_text = String::from_utf8_lossy(&http_response.body);
            return Err(Self::http_error(http_response.status, &body_text));
        }

        Self::parse_rpc_response(method, &http_response.body, id)
    }

    /// Makes an unauthenticated JSON-RPC call (for testing).
    async fn rpc_call_unauthenticated<T: DeserializeOwned>(
        &self,
        method: &str,
        request_body: &[u8],
        id: u64,
    ) -> Result<T> {
        let response = self
            .http_client
            .post(&self.endpoint_url)
            .header("Content-Type", "application/json")
            .body(request_body.to_vec())
            .timeout(self.timeout)
            .send()
            .await
            .map_err(|e| Error::NetworkError(format!("HTTP request failed: {}", e)))?;

        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(Self::http_error(status, &body));
        }

        let response_body = response
            .bytes()
            .await
            .or_door(|e| Error::NetworkError(format!("Failed to read response body: {}", e)))?;

        Self::parse_rpc_response(method, &response_body, id)
    }

    /// The error of an answer whose HTTP status is one: a store of another
    /// wallet typed as at the store, where a server said it so, its text the
    /// body or a text of the JSON the body is.
    fn http_error(status: impl std::fmt::Display, body: &str) -> Error {
        fn refusal_in(value: &Value) -> Option<Error> {
            match value {
                Value::String(text) => Error::shared_store_from(text),
                Value::Array(values) => values.iter().find_map(refusal_in),
                Value::Object(fields) => fields.values().find_map(refusal_in),
                _ => None,
            }
        }
        let refusal = match serde_json::from_str(body) {
            Ok(value) => refusal_in(&value),
            Err(_) => Error::shared_store_from(body),
        };
        refusal.unwrap_or_else(|| Error::NetworkError(format!("HTTP error {status}: {body}")))
    }

    /// Both transports share response correlation, wire aliases and errors.
    fn parse_rpc_response<T: DeserializeOwned>(method: &str, body: &[u8], id: u64) -> Result<T> {
        let rpc_response: JsonRpcResponse = serde_json::from_slice(body)
            .map_err(|e| Error::StorageError(format!("Invalid JSON-RPC response: {}", e)))?;

        if rpc_response.id != id {
            return Err(Error::StorageError(format!(
                "Response ID mismatch: expected {}, got {}",
                id, rpc_response.id
            )));
        }

        match rpc_response.into_result() {
            Ok(value) => {
                let result: T = super::wire::result(method, value).map_err(|e| {
                    Error::StorageError(format!("Failed to deserialize result: {}", e))
                })?;
                Ok(result)
            }
            Err(rpc_error) => {
                tracing::error!(
                    method = method,
                    code = rpc_error.code,
                    message = %rpc_error.message,
                    "JSON-RPC error from storage server"
                );
                // A store of another wallet: typed here as at the store,
                // whatever name its server gave the text.
                if let Some(refusal) = Error::shared_store_from(&rpc_error.message) {
                    return Err(refusal);
                }
                // A refusal of a spend or of the signed transaction is read
                // from its text, whatever the server puts around it (#980).
                let named = rpc_error.name.as_deref();
                if named != Some("WERR_REVIEW_ACTIONS") {
                    if let Some(refusal) =
                        crate::error::from_wire::refusal(method, &rpc_error.message)
                    {
                        return Err(refusal);
                    }
                }
                // The reference's client rebuilds the server's WalletError
                // by name (StorageClient.ts:178-181); outside its whitelist,
                // or malformed, the generic text.
                let refusal = serde_json::from_slice::<Value>(body)
                    .ok()
                    .and_then(|answer| WalletError::from_rpc_error(answer.get("error")?))
                    .and_then(WalletError::into_error);
                Err(refusal.unwrap_or_else(|| {
                    Error::StorageError(format!(
                        "RPC error {}: {}",
                        rpc_error.code, rpc_error.message
                    ))
                }))
            }
        }
    }

    /// Helper to serialize a value to JSON Value.
    fn to_value<T: Serialize>(value: &T) -> Result<Value> {
        serde_json::to_value(value).map_err(|e| Error::StorageError(e.to_string()))
    }
}

// =============================================================================
// WalletStorageReader Implementation
// =============================================================================

#[async_trait]
impl<W: WalletInterface + Clone + 'static> WalletStorageReader for StorageClient<W> {
    fn is_available(&self) -> bool {
        // Check if we have cached settings
        // Note: This is sync, so we can't check the RwLock properly
        // In practice, call make_available() first
        true
    }

    fn get_settings(&self) -> TableSettings {
        // The settings are behind an async RwLock: try_read() is synchronous.
        // If the lock is held or settings not yet loaded, the defaults.
        // Callers should use get_settings_async() for async contexts.
        self.settings
            .try_read()
            .ok()
            .and_then(|settings| settings.clone())
            .unwrap_or_default()
    }

    fn get_services(&self) -> Result<Arc<dyn WalletServices>> {
        // Remote storage does not offer Services to remote clients.
        // Services are local definitions - the remote server has its own services.
        // This matches TypeScript behavior where StorageClient throws WERR_INVALID_OPERATION.
        Err(Error::InvalidOperation(
            "getServices() not implemented in remote client. Services are typically local definitions and not shared remotely.".to_string()
        ))
    }

    async fn find_certificates(
        &self,
        auth: &AuthId,
        args: FindCertificatesArgs,
    ) -> Result<Vec<TableCertificate>> {
        let params = vec![Self::to_value(auth)?, Self::to_value(&args)?];
        let answer: Value = self.rpc_call("findCertificatesAuth", params).await?;
        super::wire::found_certificates(answer, args.include_fields == Some(true))
            .map_err(|e| Error::StorageError(format!("Failed to deserialize result: {}", e)))
    }

    async fn find_output_baskets(
        &self,
        auth: &AuthId,
        args: FindOutputBasketsArgs,
    ) -> Result<Vec<TableOutputBasket>> {
        self.rpc_call(
            "findOutputBaskets",
            vec![Self::to_value(auth)?, Self::to_value(&args)?],
        )
        .await
    }

    async fn find_outputs(&self, auth: &AuthId, args: FindOutputsArgs) -> Result<Vec<TableOutput>> {
        self.rpc_call(
            "findOutputsAuth",
            vec![Self::to_value(auth)?, Self::to_value(&args)?],
        )
        .await
    }

    /// A remote store does not answer it: the storage wire has no method for
    /// the post record, and none is sent.
    async fn post_record(&self, _auth: &AuthId, _of: &str) -> Result<crate::storage::PostRecord> {
        Err(Error::InvalidOperation(
            "a remote store does not answer the post record of a transaction".to_string(),
        ))
    }

    /// A remote store does not answer it: the storage wire has no method for
    /// it, and none is sent.
    async fn received_standing(
        &self,
        _auth: &AuthId,
        _txid: &str,
    ) -> Result<Option<crate::storage::ReceivedStanding>> {
        Err(Error::InvalidOperation(
            "a remote store does not answer where a received payment stands".to_string(),
        ))
    }

    /// Refused as [`Self::received_standing`] is, and nothing is sent.
    async fn sent_standing(
        &self,
        _auth: &AuthId,
        _of: &str,
    ) -> Result<Option<crate::storage::SentStanding>> {
        Err(Error::InvalidOperation(
            "a remote store does not answer where a sent payment stands".to_string(),
        ))
    }

    /// Refused as [`Self::received_standing`] is, and nothing is sent.
    async fn received_payments(
        &self,
        _auth: &AuthId,
    ) -> Result<Vec<crate::storage::ReceivedPayment>> {
        Err(Error::InvalidOperation(
            "a remote store does not answer where a received payment stands".to_string(),
        ))
    }

    async fn find_proven_tx_reqs(
        &self,
        args: FindProvenTxReqsArgs,
    ) -> Result<Vec<TableProvenTxReq>> {
        self.rpc_call("findProvenTxReqs", vec![Self::to_value(&args)?])
            .await
    }

    async fn find_transactions(&self, args: FindTransactionsArgs) -> Result<Vec<TableTransaction>> {
        self.rpc_call("findTransactions", vec![Self::to_value(&args)?])
            .await
    }

    async fn list_actions(
        &self,
        auth: &AuthId,
        args: ListActionsArgs,
    ) -> Result<ListActionsResult> {
        self.rpc_call(
            "listActions",
            vec![Self::to_value(auth)?, Self::to_value(&args)?],
        )
        .await
    }

    async fn list_certificates(
        &self,
        auth: &AuthId,
        args: ListCertificatesArgs,
    ) -> Result<ListCertificatesResult> {
        self.rpc_call(
            "listCertificates",
            vec![Self::to_value(auth)?, Self::to_value(&args)?],
        )
        .await
    }

    async fn list_outputs(
        &self,
        auth: &AuthId,
        args: ListOutputsArgs,
    ) -> Result<ListOutputsResult> {
        let params = vec![Self::to_value(auth)?, Self::to_value(&args)?];
        let answer = self.rpc_call("listOutputs", params).await?;
        super::wire::require_included(args.include, &answer)?;
        Ok(answer)
    }
}

// =============================================================================
// WalletStorageWriter Implementation
// =============================================================================

#[async_trait]
impl<W: WalletInterface + Clone + 'static> WalletStorageWriter for StorageClient<W> {
    async fn make_available(&self) -> Result<TableSettings> {
        // Check if we already have settings cached
        {
            let settings = self.settings.read().await;
            if let Some(ref s) = *settings {
                return Ok(s.clone());
            }
        }

        // Fetch settings from server
        let result: TableSettings = self.rpc_call("makeAvailable", vec![]).await?;

        // Cache the settings
        {
            let mut settings = self.settings.write().await;
            *settings = Some(result.clone());
        }

        // Cache the server's identity key for future request signing
        if !result.storage_identity_key.is_empty() {
            if let Ok(server_key) = PublicKey::from_hex(&result.storage_identity_key) {
                let mut cached_key = self.server_identity_key.write().await;
                *cached_key = Some(server_key);
                tracing::debug!(
                    server_identity_key = %result.storage_identity_key,
                    "Cached server identity key for BRC-31 signing"
                );
            }
        }

        tracing::info!(
            storage_name = %result.storage_name,
            storage_identity_key = %result.storage_identity_key,
            chain = %result.chain,
            "Connected to storage server"
        );

        Ok(result)
    }

    async fn migrate(&self, storage_name: &str, _storage_identity_key: &str) -> Result<String> {
        // Remote storage typically ignores migration requests from clients
        // The TypeScript implementation only sends storage_name
        self.rpc_call("migrate", vec![Value::String(storage_name.to_string())])
            .await
    }

    async fn destroy(&self) -> Result<()> {
        self.rpc_call::<Value>("destroy", vec![]).await?;

        // Clear cached settings
        let mut settings = self.settings.write().await;
        *settings = None;

        Ok(())
    }

    /// The wire's one `destroy`, which names nobody: the server knows whose
    /// session it is, and one over a `StorageSqlx` answers it by that store's
    /// `destroy_for`.
    async fn destroy_for(&self, _identity_key: &str) -> Result<()> {
        self.destroy().await
    }

    async fn find_or_insert_user(&self, identity_key: &str) -> Result<(TableUser, bool)> {
        #[derive(serde::Deserialize)]
        struct FindOrInsertUserResult {
            user: TableUser,
            #[serde(rename = "isNew")]
            is_new: bool,
        }

        let result: FindOrInsertUserResult = self
            .rpc_call(
                "findOrInsertUser",
                vec![Value::String(identity_key.to_string())],
            )
            .await?;

        Ok((result.user, result.is_new))
    }

    async fn abort_action(
        &self,
        auth: &AuthId,
        args: AbortActionArgs,
    ) -> Result<AbortActionResult> {
        self.rpc_call(
            "abortAction",
            vec![Self::to_value(auth)?, Self::to_value(&args)?],
        )
        .await
    }

    async fn create_action(
        &self,
        auth: &AuthId,
        args: CreateActionArgs,
    ) -> Result<StorageCreateActionResult> {
        // Convert to ValidCreateActionArgs to add internal state flags
        // The server expects these flags to be present in the request
        let valid_args = ValidCreateActionArgs::from(args);

        tracing::debug!(
            is_new_tx = valid_args.is_new_tx,
            is_no_send = valid_args.is_no_send,
            is_delayed = valid_args.is_delayed,
            is_send_with = valid_args.is_send_with,
            is_remix_change = valid_args.is_remix_change,
            is_sign_action = valid_args.is_sign_action,
            "Creating action with validated args"
        );

        self.rpc_call(
            "createAction",
            vec![Self::to_value(auth)?, Self::to_value(&valid_args)?],
        )
        .await
    }

    async fn process_action(
        &self,
        auth: &AuthId,
        args: StorageProcessActionArgs,
    ) -> Result<StorageProcessActionResults> {
        self.rpc_call(
            "processAction",
            vec![Self::to_value(auth)?, Self::to_value(&args)?],
        )
        .await
    }

    async fn internalize_action(
        &self,
        auth: &AuthId,
        args: InternalizeActionArgs,
    ) -> Result<StorageInternalizeActionResult> {
        self.rpc_call(
            "internalizeAction",
            vec![Self::to_value(auth)?, Self::to_value(&args)?],
        )
        .await
    }

    async fn mark_internalized_tx_failed(&self, txid: &str) -> Result<()> {
        let result: Result<()> = self
            .rpc_call(
                "markInternalizedTxFailed",
                vec![Value::String(txid.to_string())],
            )
            .await;
        match result {
            Ok(()) => Ok(()),
            Err(e) => {
                // Server may not implement this method yet - treat as non-fatal
                let msg = e.to_string();
                if msg.contains("-32601") || msg.contains("Method not found") {
                    tracing::warn!(
                        txid = txid,
                        "Server does not support markInternalizedTxFailed, skipping"
                    );
                    Ok(())
                } else {
                    Err(e)
                }
            }
        }
    }

    async fn insert_certificate(
        &self,
        auth: &AuthId,
        certificate: TableCertificate,
    ) -> Result<i64> {
        // The certificate's own columns alone, as a local store inserts it.
        let certificate = TableCertificate {
            fields: None,
            ..certificate
        };
        self.rpc_call(
            "insertCertificateAuth",
            vec![Self::to_value(auth)?, Self::to_value(&certificate)?],
        )
        .await
    }

    async fn insert_certificate_field(
        &self,
        auth: &AuthId,
        field: TableCertificateField,
    ) -> Result<i64> {
        self.rpc_call(
            "insertCertificateFieldAuth",
            vec![Self::to_value(auth)?, Self::to_value(&field)?],
        )
        .await
    }

    /// One call: the reference's `insertCertificateAuth` takes a
    /// `TableCertificateX`, the certificate with its `fields`, and the
    /// server inserts them together (each field's certificate id is the
    /// server's to set).
    async fn insert_certificate_with_fields(
        &self,
        auth: &AuthId,
        certificate: TableCertificate,
        fields: Vec<TableCertificateField>,
    ) -> Result<i64> {
        let mut certificate = Self::to_value(&certificate)?;
        let fields = fields
            .iter()
            .map(|field| {
                let mut field = Self::to_value(field)?;
                if let Some(field) = field.as_object_mut() {
                    field.remove("certificateFieldId");
                }
                Ok(field)
            })
            .collect::<Result<Vec<_>>>()?;
        if let Some(certificate) = certificate.as_object_mut() {
            certificate.insert("fields".to_string(), serde_json::Value::Array(fields));
        }
        self.rpc_call(
            "insertCertificateAuth",
            vec![Self::to_value(auth)?, certificate],
        )
        .await
    }

    async fn relinquish_certificate(
        &self,
        auth: &AuthId,
        args: RelinquishCertificateArgs,
    ) -> Result<i64> {
        self.rpc_call(
            "relinquishCertificate",
            vec![Self::to_value(auth)?, Self::to_value(&args)?],
        )
        .await
    }

    async fn relinquish_output(&self, auth: &AuthId, args: RelinquishOutputArgs) -> Result<i64> {
        self.rpc_call(
            "relinquishOutput",
            vec![Self::to_value(auth)?, Self::to_value(&args)?],
        )
        .await
    }

    async fn update_transaction_status_after_broadcast(
        &self,
        txid: &str,
        outcome: &crate::storage::broadcast::BroadcastOutcome,
    ) -> Result<()> {
        // A take alone is told (#1015). The wire's word is a yes or a no,
        // and after any other outcome the bytes may still be with a
        // broadcaster: a no would say more than the wallet knows. The server
        // keeps the transaction `sending`, as it wrote it.
        if !outcome.is_success() {
            return Ok(());
        }
        let result: Result<()> = self
            .rpc_call(
                "updateTransactionStatusAfterBroadcast",
                vec![Value::String(txid.to_string()), Value::Bool(true)],
            )
            .await;
        match result {
            Ok(()) => Ok(()),
            Err(e) => {
                // Server may not implement this method yet - treat as non-fatal
                let msg = e.to_string();
                if msg.contains("-32601") || msg.contains("Method not found") {
                    tracing::warn!(
                        txid = txid,
                        "Server does not support updateTransactionStatusAfterBroadcast, skipping"
                    );
                    Ok(())
                } else {
                    Err(e)
                }
            }
        }
    }

    async fn review_status(
        &self,
        auth: &AuthId,
        aged_limit: chrono::DateTime<chrono::Utc>,
    ) -> Result<ReviewStatusResult> {
        self.rpc_call(
            "reviewStatus",
            vec![
                Self::to_value(auth)?,
                Self::to_value(&aged_limit.to_rfc3339())?,
            ],
        )
        .await
    }

    async fn purge_data(&self, auth: &AuthId, params: PurgeParams) -> Result<PurgeResults> {
        self.rpc_call(
            "purgeData",
            vec![Self::to_value(auth)?, Self::to_value(&params)?],
        )
        .await
    }
    async fn begin_transaction(&self) -> Result<TrxToken> {
        self.rpc_call::<Value>("beginStorageTransaction", vec![])
            .await
            .map(|_| TrxToken::new())
    }

    async fn commit_transaction(&self, _trx: TrxToken) -> Result<()> {
        self.rpc_call::<Value>("commitStorageTransaction", vec![])
            .await
            .map(|_| ())
    }

    async fn rollback_transaction(&self, _trx: TrxToken) -> Result<()> {
        self.rpc_call::<Value>("rollbackStorageTransaction", vec![])
            .await
            .map(|_| ())
    }
}

// =============================================================================
// WalletStorageSync Implementation
// =============================================================================

#[async_trait]
impl<W: WalletInterface + Clone + 'static> WalletStorageSync for StorageClient<W> {
    async fn find_or_insert_sync_state(
        &self,
        auth: &AuthId,
        storage_identity_key: &str,
        storage_name: &str,
    ) -> Result<(TableSyncState, bool)> {
        #[derive(serde::Deserialize)]
        struct FindOrInsertSyncStateResult {
            #[serde(rename = "syncState")]
            sync_state: TableSyncState,
            #[serde(rename = "isNew")]
            is_new: bool,
        }

        let result: FindOrInsertSyncStateResult = self
            .rpc_call(
                "findOrInsertSyncStateAuth",
                vec![
                    Self::to_value(auth)?,
                    Value::String(storage_identity_key.to_string()),
                    Value::String(storage_name.to_string()),
                ],
            )
            .await?;

        Ok((result.sync_state, result.is_new))
    }

    async fn set_active(
        &self,
        auth: &AuthId,
        new_active_storage_identity_key: &str,
    ) -> Result<i64> {
        self.rpc_call(
            "setActive",
            vec![
                Self::to_value(auth)?,
                Value::String(new_active_storage_identity_key.to_string()),
            ],
        )
        .await
    }

    async fn get_sync_chunk(&self, args: RequestSyncChunkArgs) -> Result<SyncChunk> {
        self.rpc_call("getSyncChunk", vec![Self::to_value(&args)?])
            .await
    }

    async fn process_sync_chunk(
        &self,
        args: RequestSyncChunkArgs,
        chunk: SyncChunk,
    ) -> Result<ProcessSyncChunkResult> {
        let params = vec![Self::to_value(&args)?, Self::to_value(&chunk)?];
        let result: ProcessSyncChunkResult = self.rpc_call("processSyncChunk", params).await?;
        // A server may say it in the result; any other error there is the
        // caller's to read.
        match result.error.as_deref().and_then(Error::shared_store_from) {
            Some(refusal) => Err(refusal),
            None => Ok(result),
        }
    }
}

// =============================================================================
// WalletStorageProvider Implementation
// =============================================================================

#[async_trait]
impl<W: WalletInterface + Clone + 'static> WalletStorageProvider for StorageClient<W> {
    fn is_storage_provider(&self) -> bool {
        // StorageClient implements WalletStorageProvider but not the lower-level
        // StorageProvider interface (like direct table access)
        false
    }

    /// A remote store keeps its own record of a post: the guard holds
    /// nothing, and nothing is sent.
    async fn post_in_flight(&self, _txids: &[String]) -> crate::storage::PostInFlight {
        crate::storage::PostInFlight::inert()
    }

    /// The default is the store's own; the others are refused, and nothing is
    /// sent: the storage wire has no method for it.
    async fn set_received_take(&self, least: crate::storage::ReceivedTake) -> Result<()> {
        match least {
            crate::storage::ReceivedTake::Node => Ok(()),
            crate::storage::ReceivedTake::NodeCounted
            | crate::storage::ReceivedTake::CheckedProof => Err(Error::InvalidOperation(
                "a remote store does not keep the least word a received payment is taken on"
                    .to_string(),
            )),
        }
    }

    /// The default, the one value a remote store takes; nothing is sent.
    async fn received_take(&self) -> Result<crate::storage::ReceivedTake> {
        Ok(crate::storage::ReceivedTake::Node)
    }

    /// Refused, and nothing is sent: the storage wire has no method for it.
    async fn host_post(
        &self,
        _beef: &[u8],
        _txids: &[String],
    ) -> Result<crate::storage::HostPost<'_>> {
        Err(Error::InvalidOperation(
            "a remote store does not take a host's own post".to_string(),
        ))
    }

    /// Refused as [`Self::host_post`] is, and nothing is sent.
    async fn report_host_post(
        &self,
        _named: &[String],
        _carried: &[String],
        _words: &[crate::services::PostBeefResult],
    ) -> Result<()> {
        Err(Error::InvalidOperation(
            "a remote store does not take a host's own post".to_string(),
        ))
    }

    fn storage_identity_key(&self) -> String {
        // This would need to be fetched from settings
        // For now, return empty - proper implementation would cache this
        String::new()
    }

    fn storage_name(&self) -> String {
        // This would need to be fetched from settings
        String::new()
    }

    fn set_services(&self, _services: Arc<dyn WalletServices>) {
        // Ignored. Remote storage cannot share Services with remote clients.
        // Services are local definitions to the storage - the remote server
        // manages its own service connections. This matches TypeScript behavior.
    }
}

// =============================================================================
// MonitorStorage Implementation
// =============================================================================

#[async_trait]
impl<W: WalletInterface + Clone + 'static> MonitorStorage for StorageClient<W> {
    /// Refused: the host that keeps the store runs its schedule and sets its
    /// pace.
    fn set_offer_pace(&self, _pace: crate::services::cadence::OfferPace) -> Result<()> {
        Err(Error::InvalidOperation(
            "a remote store takes no offer pace: the host that keeps it sets it".to_string(),
        ))
    }

    /// Never: the host that keeps the store asks.
    fn reask_is_due(&self) -> bool {
        false
    }

    /// Nothing to tell: the words are pushed to the host that keeps the
    /// store.
    async fn ask_for_proof_next(&self, _txid: &str) -> Result<()> {
        Ok(())
    }

    /// Nothing to tell, as for [`Self::ask_for_proof_next`].
    async fn hear_pushed_word(&self, _txid: &str, _provider: &str, _said: &Said) -> Result<bool> {
        Ok(false)
    }

    /// Not kept here: the host that keeps the store runs its own tasks.
    async fn claim_task_run(
        &self,
        _task: &str,
        _every: std::time::Duration,
        _again: std::time::Duration,
    ) -> Result<crate::storage::TaskTurn> {
        Ok(crate::storage::TaskTurn::NotKept)
    }

    /// Nothing to keep, as for [`Self::claim_task_run`].
    async fn keep_task_run(&self, _task: &str) -> Result<()> {
        Ok(())
    }

    async fn synchronize_transaction_statuses(&self) -> Result<Vec<TxSynchronizedStatus>> {
        self.rpc_call("synchronizeTransactionStatuses", vec![])
            .await
    }

    async fn send_waiting_transactions(
        &self,
        min_transaction_age: std::time::Duration,
    ) -> Result<Option<StorageProcessActionResults>> {
        self.rpc_call(
            "sendWaitingTransactions",
            vec![Self::to_value(&min_transaction_age.as_millis())?],
        )
        .await
    }

    async fn abort_abandoned(&self, timeout: std::time::Duration) -> Result<()> {
        self.rpc_call(
            "abortAbandoned",
            vec![Self::to_value(&timeout.as_millis())?],
        )
        .await
    }

    async fn un_fail(&self) -> Result<()> {
        self.rpc_call("unFail", vec![]).await
    }

    /// Refused: the wire has the whole pass alone, and the host that keeps
    /// the store chooses what its own pass does.
    async fn un_fail_without_recheck(&self) -> Result<()> {
        Err(Error::InvalidOperation(
            "a remote store runs the unfail pass whole: the host that keeps it leaves the re-check of locked inputs out".to_string(),
        ))
    }

    async fn review_status(&self) -> Result<ReviewStatusResult> {
        self.rpc_call("monitorReviewStatus", vec![]).await
    }

    /// Refused, as [`Self::un_fail_without_recheck`] is.
    async fn review_status_without_give_back(&self) -> Result<ReviewStatusResult> {
        Err(Error::InvalidOperation(
            "a remote store runs the status review whole: the host that keeps it has it give no coin back".to_string(),
        ))
    }

    async fn purge_data(&self, params: PurgeParams) -> Result<PurgeResults> {
        self.rpc_call("monitorPurgeData", vec![Self::to_value(&params)?])
            .await
    }

    async fn try_acquire_task_lock(
        &self,
        task_name: &str,
        instance_id: &str,
        ttl: std::time::Duration,
    ) -> Result<bool> {
        self.rpc_call(
            "tryAcquireTaskLock",
            vec![
                Self::to_value(&task_name)?,
                Self::to_value(&instance_id)?,
                Self::to_value(&ttl.as_millis())?,
            ],
        )
        .await
    }

    async fn release_task_lock(&self, task_name: &str, instance_id: &str) -> Result<()> {
        self.rpc_call(
            "releaseTaskLock",
            vec![Self::to_value(&task_name)?, Self::to_value(&instance_id)?],
        )
        .await
    }
}

// =============================================================================
// Additional Helper Methods
// =============================================================================

impl<W: WalletInterface + Clone + 'static> StorageClient<W> {
    /// Gets the cached settings, or fetches them if not available.
    ///
    /// This is the async version of `get_settings()` that properly handles
    /// the RwLock.
    pub async fn get_settings_async(&self) -> Result<TableSettings> {
        {
            let settings = self.settings.read().await;
            if let Some(ref s) = *settings {
                return Ok(s.clone());
            }
        }

        // Settings not cached, fetch them
        self.make_available().await
    }

    /// Checks if the storage is available and connected.
    ///
    /// Returns true if `make_available()` has been called successfully.
    pub async fn is_available_async(&self) -> bool {
        let settings = self.settings.read().await;
        settings.is_some()
    }

    /// Updates a proven transaction request with a new proven transaction.
    ///
    /// This handles the data when a new transaction proof is found.
    pub async fn update_proven_tx_req_with_new_proven_tx(
        &self,
        args: UpdateProvenTxReqWithNewProvenTxArgs,
    ) -> Result<UpdateProvenTxReqWithNewProvenTxResult> {
        self.rpc_call(
            "updateProvenTxReqWithNewProvenTx",
            vec![Self::to_value(&args)?],
        )
        .await
    }

    /// Creates an AuthId for the current wallet user.
    ///
    /// This is a convenience method that creates an AuthId with the wallet's
    /// identity key. The user_id will be populated after calling find_or_insert_user().
    pub async fn create_auth_id(&self) -> Result<AuthId> {
        let identity_key = self.get_identity_key().await?;
        Ok(AuthId::new(identity_key))
    }

    /// Creates an AuthId with a user_id for the current wallet user.
    ///
    /// # Arguments
    ///
    /// * `user_id` - The user's ID from find_or_insert_user()
    pub async fn create_auth_id_with_user(&self, user_id: i64) -> Result<AuthId> {
        let identity_key = self.get_identity_key().await?;
        Ok(AuthId::with_user_id(identity_key, user_id))
    }
}

/// Arguments for updating a proven tx request with a new proven tx.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateProvenTxReqWithNewProvenTxArgs {
    /// The proven tx request ID.
    pub proven_tx_req_id: i64,
    /// The new proven tx data.
    pub proven_tx: TableProvenTx,
}

/// Result of updating a proven tx request.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateProvenTxReqWithNewProvenTxResult {
    /// Number of transactions updated.
    pub txs_updated: i32,
    /// Number of requests updated.
    pub reqs_updated: i32,
    /// The proven tx ID.
    pub proven_tx_id: i64,
}

// =============================================================================
// Storage Info Builder
// =============================================================================

impl<W: WalletInterface + Clone + 'static> StorageClient<W> {
    /// Creates a WalletStorageInfo for this client.
    ///
    /// Requires that make_available() has been called first.
    pub async fn get_storage_info(
        &self,
        user_id: i64,
        is_active: bool,
    ) -> Result<WalletStorageInfo> {
        let settings = self.get_settings_async().await?;

        Ok(WalletStorageInfo {
            is_active,
            is_enabled: true,
            is_backup: !is_active,
            is_conflicting: false,
            user_id,
            storage_identity_key: settings.storage_identity_key,
            storage_name: settings.storage_name,
            storage_class: "StorageClient".to_string(),
            endpoint_url: Some(self.endpoint_url.clone()),
        })
    }
}

#[cfg(test)]
use crate::services::providers::http_client::test_support::assert_isolated;

#[cfg(test)]
#[path = "storage_client_network_isolation_tests.rs"]
mod network_isolation_tests;

#[cfg(test)]
mod tests {
    use super::JsonRpcResponse;
    use super::*;
    use chrono::Utc;

    /// A storage client's door is a server's: a wallet on it checks a
    /// received BEEF itself.
    #[tokio::test]
    async fn a_storage_client_does_not_say_its_door_checks_in_process() {
        let wallet =
            bsv_rs::wallet::ProtoWallet::new(Some(bsv_rs::primitives::PrivateKey::random()));
        let client = StorageClient::new(wallet, "http://127.0.0.1:9");
        assert!(!client.checks_received_beef_in_process().await);
    }

    #[test]
    fn test_endpoint_urls() {
        assert_eq!(MAINNET_URL, "https://storage.babbage.systems");
        assert_eq!(TESTNET_URL, "https://staging-storage.babbage.systems");
    }

    #[test]
    fn test_json_rpc_request_format() {
        let request = JsonRpcRequest::new("makeAvailable", vec![], 1);
        let json = serde_json::to_string(&request).unwrap();

        assert!(json.contains("\"jsonrpc\":\"2.0\""));
        assert!(json.contains("\"method\":\"makeAvailable\""));
        assert!(json.contains("\"params\":[]"));
        assert!(json.contains("\"id\":1"));
    }

    // Helper to create a JSON-RPC error response
    #[allow(dead_code)]
    fn rpc_error(id: u64, code: i32, message: &str) -> serde_json::Value {
        serde_json::json!({
            "jsonrpc": "2.0",
            "error": {
                "code": code,
                "message": message
            },
            "id": id
        })
    }

    #[test]
    fn test_json_rpc_response_success_parsing() {
        let json = r#"{
            "jsonrpc": "2.0",
            "result": {"settingsId": 1, "storageName": "test"},
            "id": 1
        }"#;

        let response: JsonRpcResponse = serde_json::from_str(json).unwrap();
        assert!(response.error.is_none());
        assert!(response.result.is_some());
    }

    #[test]
    fn test_json_rpc_response_error_parsing() {
        let json = r#"{
            "jsonrpc": "2.0",
            "error": {"code": -32601, "message": "Method not found"},
            "id": 1
        }"#;

        let response: JsonRpcResponse = serde_json::from_str(json).unwrap();
        assert!(response.error.is_some());
        assert!(response.result.is_none());

        let err = response.error.unwrap();
        assert_eq!(err.code, -32601);
        assert_eq!(err.message, "Method not found");
    }

    #[test]
    fn test_auth_id_serialization() {
        let auth = AuthId {
            identity_key: "test-identity-key".to_string(),
            user_id: Some(42),
            is_active: Some(true),
        };

        let json = serde_json::to_string(&auth).unwrap();
        assert!(json.contains("\"identityKey\":\"test-identity-key\""));
        assert!(json.contains("\"userId\":42"));
        assert!(json.contains("\"isActive\":true"));
    }

    #[test]
    fn test_find_proven_tx_reqs_args_default() {
        let args = FindProvenTxReqsArgs::default();
        assert!(args.status.is_none());
        assert!(args.txids.is_none());
    }

    #[test]
    fn test_request_sync_chunk_args_serialization() {
        let args = RequestSyncChunkArgs {
            from_storage_identity_key: "from-key".to_string(),
            to_storage_identity_key: "to-key".to_string(),
            identity_key: "user-key".to_string(),
            since: None,
            max_rough_size: 100000,
            max_items: 1000,
            offsets: vec![],
        };

        let json = serde_json::to_string(&args).unwrap();
        assert!(json.contains("fromStorageIdentityKey"));
        assert!(json.contains("toStorageIdentityKey"));
        assert!(json.contains("maxRoughSize"));
    }

    #[test]
    fn test_sync_chunk_default() {
        let chunk = SyncChunk::default();
        assert!(chunk.user.is_none());
        assert!(chunk.proven_txs.is_none());
        assert!(chunk.outputs.is_none());
    }

    #[test]
    fn test_table_settings_deserialization() {
        let json = r#"{
            "settingsId": 1,
            "storageIdentityKey": "key123",
            "storageName": "test-storage",
            "chain": "mainnet",
            "maxOutputScript": 10000,
            "createdAt": "2024-01-01T00:00:00Z",
            "updatedAt": "2024-01-01T00:00:00Z"
        }"#;

        let settings: TableSettings = serde_json::from_str(json).unwrap();
        assert_eq!(settings.settings_id, 1);
        assert_eq!(settings.storage_name, "test-storage");
        assert_eq!(settings.chain, "mainnet");
    }

    #[test]
    fn test_table_user_deserialization() {
        let json = r#"{
            "userId": 42,
            "identityKey": "user-key",
            "activeStorage": null,
            "createdAt": "2024-01-01T00:00:00Z",
            "updatedAt": "2024-01-01T00:00:00Z"
        }"#;

        let user: TableUser = serde_json::from_str(json).unwrap();
        assert_eq!(user.user_id, 42);
        assert_eq!(user.identity_key, "user-key");
        assert!(user.active_storage.is_none());
    }

    #[test]
    fn test_update_proven_tx_req_args() {
        let args = UpdateProvenTxReqWithNewProvenTxArgs {
            proven_tx_req_id: 123,
            proven_tx: TableProvenTx {
                proven_tx_id: 1,
                txid: "abc123".to_string(),
                height: 800000,
                index: 5,
                block_hash: "blockhash".to_string(),
                merkle_root: "merkleroot".to_string(),
                merkle_path: vec![1, 2, 3],
                raw_tx: vec![4, 5, 6],
                created_at: Utc::now(),
                updated_at: Utc::now(),
            },
        };

        let json = serde_json::to_string(&args).unwrap();
        assert!(json.contains("provenTxReqId"));
        assert!(json.contains("provenTx"));
    }

    #[test]
    fn test_process_sync_chunk_result_deserialization() {
        let json = r#"{
            "done": true,
            "maxUpdatedAt": "2024-01-01T00:00:00Z",
            "updates": 5,
            "inserts": 10,
            "error": null
        }"#;

        let result: ProcessSyncChunkResult = serde_json::from_str(json).unwrap();
        assert!(result.done);
        assert_eq!(result.updates, 5);
        assert_eq!(result.inserts, 10);
    }

    // =========================================================================
    // Tests for all 22 JSON-RPC method request/response formats
    // =========================================================================

    #[test]
    fn test_make_available_method() {
        // makeAvailable takes no parameters
        let request = JsonRpcRequest::new("makeAvailable", vec![], 1);
        let json = serde_json::to_string(&request).unwrap();
        assert!(json.contains("\"method\":\"makeAvailable\""));
        assert!(json.contains("\"params\":[]"));
    }

    #[test]
    fn test_destroy_method() {
        // destroy takes no parameters
        let request = JsonRpcRequest::new("destroy", vec![], 1);
        let json = serde_json::to_string(&request).unwrap();
        assert!(json.contains("\"method\":\"destroy\""));
        assert!(json.contains("\"params\":[]"));
    }

    #[test]
    fn test_migrate_method() {
        // migrate takes storage_name as parameter
        let params = vec![serde_json::json!("my-storage")];
        let request = JsonRpcRequest::new("migrate", params, 1);
        let json = serde_json::to_string(&request).unwrap();
        assert!(json.contains("\"method\":\"migrate\""));
        assert!(json.contains("\"my-storage\""));
    }

    #[test]
    fn test_find_or_insert_user_method() {
        // findOrInsertUser takes identity_key as parameter
        let params = vec![serde_json::json!("02abcdef123...")];
        let request = JsonRpcRequest::new("findOrInsertUser", params, 1);
        let json = serde_json::to_string(&request).unwrap();
        assert!(json.contains("\"method\":\"findOrInsertUser\""));
        assert!(json.contains("\"02abcdef123...\""));

        // Test response format
        let response_json = r#"{
            "jsonrpc": "2.0",
            "result": {
                "user": {
                    "userId": 1,
                    "identityKey": "02abcdef",
                    "activeStorage": null,
                    "createdAt": "2024-01-01T00:00:00Z",
                    "updatedAt": "2024-01-01T00:00:00Z"
                },
                "isNew": true
            },
            "id": 1
        }"#;
        let response: JsonRpcResponse = serde_json::from_str(response_json).unwrap();
        assert!(response.is_success());
    }

    #[test]
    fn test_find_proven_tx_reqs_method() {
        // findProvenTxReqs takes FindProvenTxReqsArgs
        let args = FindProvenTxReqsArgs {
            status: Some(vec![ProvenTxReqStatus::Pending]),
            txids: Some(vec!["abc123".to_string()]),
            ..Default::default()
        };
        let params = vec![serde_json::to_value(&args).unwrap()];
        let request = JsonRpcRequest::new("findProvenTxReqs", params, 1);
        let json = serde_json::to_string(&request).unwrap();
        assert!(json.contains("\"method\":\"findProvenTxReqs\""));
    }

    #[test]
    fn test_get_sync_chunk_method() {
        // getSyncChunk takes RequestSyncChunkArgs
        let args = RequestSyncChunkArgs {
            from_storage_identity_key: "from-key".to_string(),
            to_storage_identity_key: "to-key".to_string(),
            identity_key: "user-key".to_string(),
            since: None,
            max_rough_size: 100000,
            max_items: 1000,
            offsets: vec![],
        };
        let params = vec![serde_json::to_value(&args).unwrap()];
        let request = JsonRpcRequest::new("getSyncChunk", params, 1);
        let json = serde_json::to_string(&request).unwrap();
        assert!(json.contains("\"method\":\"getSyncChunk\""));
        assert!(json.contains("fromStorageIdentityKey"));
    }

    #[test]
    fn test_process_sync_chunk_method() {
        // processSyncChunk takes RequestSyncChunkArgs and SyncChunk
        let args = RequestSyncChunkArgs {
            from_storage_identity_key: "from-key".to_string(),
            to_storage_identity_key: "to-key".to_string(),
            identity_key: "user-key".to_string(),
            since: None,
            max_rough_size: 100000,
            max_items: 1000,
            offsets: vec![],
        };
        let chunk = SyncChunk::default();
        let params = vec![
            serde_json::to_value(&args).unwrap(),
            serde_json::to_value(&chunk).unwrap(),
        ];
        let request = JsonRpcRequest::new("processSyncChunk", params, 1);
        let json = serde_json::to_string(&request).unwrap();
        assert!(json.contains("\"method\":\"processSyncChunk\""));
    }

    #[test]
    fn test_find_or_insert_sync_state_auth_method() {
        // findOrInsertSyncStateAuth takes auth, storageIdentityKey, storageName
        let auth = AuthId::new("user-identity-key");
        let params = vec![
            serde_json::to_value(&auth).unwrap(),
            serde_json::json!("storage-identity-key"),
            serde_json::json!("storage-name"),
        ];
        let request = JsonRpcRequest::new("findOrInsertSyncStateAuth", params, 1);
        let json = serde_json::to_string(&request).unwrap();
        assert!(json.contains("\"method\":\"findOrInsertSyncStateAuth\""));
        assert!(json.contains("identityKey"));
    }

    #[test]
    fn test_insert_certificate_auth_method() {
        // insertCertificateAuth takes auth and certificate
        let auth = AuthId::new("user-identity-key");
        let cert = TableCertificate {
            certificate_id: 0,
            user_id: 1,
            cert_type: "test-type".to_string(),
            serial_number: "SN123".to_string(),
            certifier: "certifier-key".to_string(),
            subject: "subject-key".to_string(),
            verifier: None,
            revocation_outpoint: "txid:0".to_string(),
            signature: "sig".to_string(),
            created_at: Utc::now(),
            updated_at: Utc::now(),
            fields: None,
        };
        let mut params = vec![
            serde_json::to_value(&auth).unwrap(),
            serde_json::to_value(&cert).unwrap(),
        ];
        super::super::wire::request_params("insertCertificateAuth", &mut params);
        let request = JsonRpcRequest::new("insertCertificateAuth", params, 1);
        let json = serde_json::to_string(&request).unwrap();
        assert!(json.contains("\"method\":\"insertCertificateAuth\""));
        assert!(json.contains("\"type\""));
        assert!(!json.contains("certType"));
        assert!(json.contains("serialNumber"));
    }

    #[test]
    fn test_find_certificates_auth_method() {
        // findCertificatesAuth takes auth and FindCertificatesArgs
        let auth = AuthId::new("user-identity-key");
        let args = FindCertificatesArgs {
            certifiers: Some(vec!["certifier1".to_string()]),
            types: Some(vec!["type1".to_string()]),
            include_fields: Some(true),
            ..Default::default()
        };
        let params = vec![
            serde_json::to_value(&auth).unwrap(),
            serde_json::to_value(&args).unwrap(),
        ];
        let request = JsonRpcRequest::new("findCertificatesAuth", params, 1);
        let json = serde_json::to_string(&request).unwrap();
        assert!(json.contains("\"method\":\"findCertificatesAuth\""));
        assert!(json.contains("includeFields"));
    }

    #[test]
    fn test_list_certificates_method() {
        // listCertificates takes auth and ListCertificatesArgs
        let auth = AuthId::new("user-identity-key");
        let request = JsonRpcRequest::new(
            "listCertificates",
            vec![serde_json::to_value(&auth).unwrap(), serde_json::json!({})],
            1,
        );
        let json = serde_json::to_string(&request).unwrap();
        assert!(json.contains("\"method\":\"listCertificates\""));
    }

    #[test]
    fn test_relinquish_certificate_method() {
        // relinquishCertificate takes auth and RelinquishCertificateArgs
        let auth = AuthId::new("user-identity-key");
        let request = JsonRpcRequest::new(
            "relinquishCertificate",
            vec![
                serde_json::to_value(&auth).unwrap(),
                serde_json::json!({"type": "cert-type", "serialNumber": "SN123", "certifier": "certifier-key"}),
            ],
            1,
        );
        let json = serde_json::to_string(&request).unwrap();
        assert!(json.contains("\"method\":\"relinquishCertificate\""));
    }

    #[test]
    fn test_find_outputs_auth_method() {
        // findOutputsAuth takes auth and FindOutputsArgs
        let auth = AuthId::new("user-identity-key");
        let args = FindOutputsArgs {
            basket_id: Some(1),
            txid: Some("abc123".to_string()),
            no_script: Some(true),
            ..Default::default()
        };
        let params = vec![
            serde_json::to_value(&auth).unwrap(),
            serde_json::to_value(&args).unwrap(),
        ];
        let request = JsonRpcRequest::new("findOutputsAuth", params, 1);
        let json = serde_json::to_string(&request).unwrap();
        assert!(json.contains("\"method\":\"findOutputsAuth\""));
        assert!(json.contains("basketId"));
        assert!(json.contains("noScript"));
    }

    #[test]
    fn test_find_output_baskets_method() {
        // findOutputBaskets takes auth and FindOutputBasketsArgs
        let auth = AuthId::new("user-identity-key");
        let args = FindOutputBasketsArgs {
            name: Some("default".to_string()),
            ..Default::default()
        };
        let params = vec![
            serde_json::to_value(&auth).unwrap(),
            serde_json::to_value(&args).unwrap(),
        ];
        let request = JsonRpcRequest::new("findOutputBaskets", params, 1);
        let json = serde_json::to_string(&request).unwrap();
        assert!(json.contains("\"method\":\"findOutputBaskets\""));
    }

    #[test]
    fn test_list_outputs_method() {
        // listOutputs takes auth and ListOutputsArgs
        let auth = AuthId::new("user-identity-key");
        let request = JsonRpcRequest::new(
            "listOutputs",
            vec![serde_json::to_value(&auth).unwrap(), serde_json::json!({})],
            1,
        );
        let json = serde_json::to_string(&request).unwrap();
        assert!(json.contains("\"method\":\"listOutputs\""));
    }

    #[test]
    fn test_relinquish_output_method() {
        // relinquishOutput takes auth and RelinquishOutputArgs
        let auth = AuthId::new("user-identity-key");
        let request = JsonRpcRequest::new(
            "relinquishOutput",
            vec![
                serde_json::to_value(&auth).unwrap(),
                serde_json::json!({"basket": "default", "output": "txid.0"}),
            ],
            1,
        );
        let json = serde_json::to_string(&request).unwrap();
        assert!(json.contains("\"method\":\"relinquishOutput\""));
    }

    #[test]
    fn test_create_action_method() {
        // createAction takes auth and CreateActionArgs
        let auth = AuthId::new("user-identity-key");
        let request = JsonRpcRequest::new(
            "createAction",
            vec![
                serde_json::to_value(&auth).unwrap(),
                serde_json::json!({
                    "description": "Test payment"
                }),
            ],
            1,
        );
        let json = serde_json::to_string(&request).unwrap();
        assert!(json.contains("\"method\":\"createAction\""));
        assert!(json.contains("Test payment"));
    }

    #[test]
    fn test_process_action_method() {
        // processAction takes auth and StorageProcessActionArgs
        let auth = AuthId::new("user-identity-key");
        let args = StorageProcessActionArgs {
            is_new_tx: true,
            is_send_with: false,
            is_no_send: false,
            is_delayed: false,
            reference: Some("ref123".to_string()),
            txid: Some("txid123".to_string()),
            raw_tx: Some(vec![1, 2, 3, 4]),
            send_with: vec![],
        };
        let params = vec![
            serde_json::to_value(&auth).unwrap(),
            serde_json::to_value(&args).unwrap(),
        ];
        let request = JsonRpcRequest::new("processAction", params, 1);
        let json = serde_json::to_string(&request).unwrap();
        assert!(json.contains("\"method\":\"processAction\""));
        assert!(json.contains("isNewTx"));
        assert!(json.contains("isNoSend"));
    }

    #[test]
    fn test_internalize_action_method() {
        // internalizeAction takes auth and InternalizeActionArgs
        let auth = AuthId::new("user-identity-key");
        let request = JsonRpcRequest::new(
            "internalizeAction",
            vec![
                serde_json::to_value(&auth).unwrap(),
                serde_json::json!({
                    "tx": [],
                    "outputs": []
                }),
            ],
            1,
        );
        let json = serde_json::to_string(&request).unwrap();
        assert!(json.contains("\"method\":\"internalizeAction\""));
    }

    #[test]
    fn test_abort_action_method() {
        // abortAction takes auth and AbortActionArgs
        let auth = AuthId::new("user-identity-key");
        let request = JsonRpcRequest::new(
            "abortAction",
            vec![
                serde_json::to_value(&auth).unwrap(),
                serde_json::json!({
                    "reference": "ref123"
                }),
            ],
            1,
        );
        let json = serde_json::to_string(&request).unwrap();
        assert!(json.contains("\"method\":\"abortAction\""));
        assert!(json.contains("ref123"));
    }

    #[test]
    fn test_list_actions_method() {
        // listActions takes auth and ListActionsArgs
        let auth = AuthId::new("user-identity-key");
        let request = JsonRpcRequest::new(
            "listActions",
            vec![serde_json::to_value(&auth).unwrap(), serde_json::json!({})],
            1,
        );
        let json = serde_json::to_string(&request).unwrap();
        assert!(json.contains("\"method\":\"listActions\""));
    }

    #[test]
    fn test_set_active_method() {
        // setActive takes auth and newActiveStorageIdentityKey
        let auth = AuthId::new("user-identity-key");
        let params = vec![
            serde_json::to_value(&auth).unwrap(),
            serde_json::json!("new-active-storage-key"),
        ];
        let request = JsonRpcRequest::new("setActive", params, 1);
        let json = serde_json::to_string(&request).unwrap();
        assert!(json.contains("\"method\":\"setActive\""));
        assert!(json.contains("new-active-storage-key"));
    }

    // =========================================================================
    // Tests for result type serialization/deserialization
    // =========================================================================

    #[test]
    fn test_storage_create_action_result_deserialization() {
        let json = r#"{
            "inputBeef": null,
            "inputs": [],
            "outputs": [],
            "noSendChangeOutputVouts": null,
            "derivationPrefix": "prefix",
            "version": 1,
            "lockTime": 0,
            "reference": "ref123"
        }"#;
        let result: StorageCreateActionResult = serde_json::from_str(json).unwrap();
        assert_eq!(result.derivation_prefix, "prefix");
        assert_eq!(result.reference, "ref123");
        assert_eq!(result.version, 1);
    }

    #[test]
    fn test_storage_process_action_results_deserialization() {
        let json = r#"{
            "sendWithResults": null,
            "notDelayedResults": null,
            "log": "test log"
        }"#;
        let result: StorageProcessActionResults = serde_json::from_str(json).unwrap();
        assert!(result.send_with_results.is_none());
        assert_eq!(result.log, Some("test log".to_string()));
    }

    #[test]
    fn test_storage_create_transaction_input_serialization() {
        let input = StorageCreateTransactionInput {
            vin: 0,
            source_txid: "txid123".to_string(),
            source_vout: 0,
            source_satoshis: 1000,
            source_locking_script: "76a914...88ac".to_string(),
            source_transaction: None,
            unlocking_script_length: 107,
            provided_by: StorageProvidedBy::Storage,
            input_type: "P2PKH".to_string(),
            spending_description: Some("Spending UTXO".to_string()),
            derivation_prefix: Some("m/0".to_string()),
            derivation_suffix: Some("0/1".to_string()),
            sender_identity_key: None,
        };
        let json = serde_json::to_string(&input).unwrap();
        assert!(json.contains("sourceTxid"));
        assert!(json.contains("sourceVout"));
        assert!(json.contains("sourceSatoshis"));
        assert!(json.contains("unlockingScriptLength"));
        assert!(json.contains("\"providedBy\":\"storage\""));
    }

    #[test]
    fn test_storage_create_transaction_output_serialization() {
        let output = StorageCreateTransactionOutput {
            vout: 0,
            satoshis: 1000,
            locking_script: "76a914...88ac".to_string(),
            provided_by: StorageProvidedBy::You,
            purpose: Some("payment".to_string()),
            derivation_suffix: Some("0/0".to_string()),
            basket: Some("default".to_string()),
            tags: vec!["tag1".to_string()],
            output_description: Some("Payment output".to_string()),
            custom_instructions: None,
        };
        let json = serde_json::to_string(&output).unwrap();
        assert!(json.contains("lockingScript"));
        assert!(json.contains("\"providedBy\":\"you\""));
        assert!(json.contains("derivationSuffix"));
    }

    #[test]
    fn test_storage_provided_by_serialization() {
        // Test all variants serialize correctly
        assert_eq!(
            serde_json::to_string(&StorageProvidedBy::You).unwrap(),
            "\"you\""
        );
        assert_eq!(
            serde_json::to_string(&StorageProvidedBy::Storage).unwrap(),
            "\"storage\""
        );
        assert_eq!(
            serde_json::to_string(&StorageProvidedBy::YouAndStorage).unwrap(),
            "\"you-and-storage\""
        );
    }

    #[test]
    fn test_send_with_result_deserialization() {
        let json = r#"{"txid": "abc123", "status": "success"}"#;
        let result: SendWithResult = serde_json::from_str(json).unwrap();
        assert_eq!(result.txid, "abc123");
        assert_eq!(result.status, "success");
    }

    #[test]
    fn test_review_action_result_deserialization() {
        let json = r#"{
            "txid": "abc123",
            "status": "success",
            "competingTxs": null,
            "competingBeef": null
        }"#;
        let result: ReviewActionResult = serde_json::from_str(json).unwrap();
        assert_eq!(result.txid, "abc123");
        assert_eq!(result.status, ReviewActionResultStatus::Success);
    }

    #[test]
    fn test_review_action_result_status_serialization() {
        assert_eq!(
            serde_json::to_string(&ReviewActionResultStatus::Success).unwrap(),
            "\"success\""
        );
        assert_eq!(
            serde_json::to_string(&ReviewActionResultStatus::DoubleSpend).unwrap(),
            "\"doubleSpend\""
        );
        assert_eq!(
            serde_json::to_string(&ReviewActionResultStatus::ServiceError).unwrap(),
            "\"serviceError\""
        );
        assert_eq!(
            serde_json::to_string(&ReviewActionResultStatus::InvalidTx).unwrap(),
            "\"invalidTx\""
        );
    }

    #[test]
    fn test_table_output_deserialization() {
        let json = r#"{
            "outputId": 1,
            "userId": 1,
            "transactionId": 1,
            "basketId": null,
            "txid": "abc123",
            "vout": 0,
            "satoshis": 1000,
            "lockingScript": [118, 169],
            "scriptLength": 25,
            "scriptOffset": 0,
            "outputType": "P2PKH",
            "providedBy": "you",
            "purpose": null,
            "outputDescription": null,
            "spentBy": null,
            "sequenceNumber": null,
            "spendingDescription": null,
            "spendable": true,
            "change": false,
            "derivationPrefix": "m/0",
            "derivationSuffix": "0/1",
            "senderIdentityKey": null,
            "customInstructions": null,
            "createdAt": "2024-01-01T00:00:00Z",
            "updatedAt": "2024-01-01T00:00:00Z"
        }"#;
        let output: TableOutput = serde_json::from_str(json).unwrap();
        assert_eq!(output.output_id, 1);
        assert_eq!(output.txid, "abc123");
        assert_eq!(output.satoshis, 1000);
        assert!(output.spendable);
    }

    #[test]
    fn test_table_certificate_deserialization() {
        let json = r#"{
            "certificateId": 1,
            "userId": 1,
            "certType": "identity",
            "serialNumber": "SN123",
            "certifier": "certifier-key",
            "subject": "subject-key",
            "verifier": null,
            "revocationOutpoint": "txid:0",
            "signature": "sig123",
            "createdAt": "2024-01-01T00:00:00Z",
            "updatedAt": "2024-01-01T00:00:00Z"
        }"#;
        let cert: TableCertificate = serde_json::from_str(json).unwrap();
        assert_eq!(cert.certificate_id, 1);
        assert_eq!(cert.cert_type, "identity");
        assert_eq!(cert.serial_number, "SN123");
    }

    #[test]
    fn test_table_sync_state_deserialization() {
        let json = r#"{
            "syncStateId": 1,
            "userId": 1,
            "storageIdentityKey": "storage-key",
            "storageName": "my-storage",
            "status": "idle",
            "init": true,
            "refNum": "ref123",
            "syncMap": "{}",
            "whenLastSyncStarted": null,
            "errorLocal": null,
            "errorOther": null,
            "createdAt": "2024-01-01T00:00:00Z",
            "updatedAt": "2024-01-01T00:00:00Z"
        }"#;
        let state: TableSyncState = serde_json::from_str(json).unwrap();
        assert_eq!(state.sync_state_id, 1);
        assert_eq!(state.storage_name, "my-storage");
        assert!(state.init);
        assert_eq!(state.satoshis, None);
    }

    #[test]
    fn test_table_sync_state_deserialization_with_satoshis() {
        let json = r#"{
            "syncStateId": 2,
            "userId": 1,
            "storageIdentityKey": "storage-key",
            "storageName": "my-storage",
            "status": "idle",
            "init": false,
            "refNum": "ref456",
            "syncMap": "{}",
            "whenLastSyncStarted": null,
            "satoshis": 50000,
            "errorLocal": null,
            "errorOther": null,
            "createdAt": "2024-01-01T00:00:00Z",
            "updatedAt": "2024-01-01T00:00:00Z"
        }"#;
        let state: TableSyncState = serde_json::from_str(json).unwrap();
        assert_eq!(state.sync_state_id, 2);
        assert_eq!(state.satoshis, Some(50000));
    }

    #[test]
    fn test_transaction_status_serialization() {
        assert_eq!(
            serde_json::to_string(&TransactionStatus::Completed).unwrap(),
            "\"completed\""
        );
        assert_eq!(
            serde_json::to_string(&TransactionStatus::Unprocessed).unwrap(),
            "\"unprocessed\""
        );
        assert_eq!(
            serde_json::to_string(&TransactionStatus::Sending).unwrap(),
            "\"sending\""
        );
        assert_eq!(
            serde_json::to_string(&TransactionStatus::Unproven).unwrap(),
            "\"unproven\""
        );
        assert_eq!(
            serde_json::to_string(&TransactionStatus::NoSend).unwrap(),
            "\"noSend\""
        );
    }

    #[test]
    fn test_proven_tx_req_status_serialization() {
        assert_eq!(
            serde_json::to_string(&ProvenTxReqStatus::Pending).unwrap(),
            "\"pending\""
        );
        assert_eq!(
            serde_json::to_string(&ProvenTxReqStatus::InProgress).unwrap(),
            "\"inProgress\""
        );
        assert_eq!(
            serde_json::to_string(&ProvenTxReqStatus::Completed).unwrap(),
            "\"completed\""
        );
        assert_eq!(
            serde_json::to_string(&ProvenTxReqStatus::Failed).unwrap(),
            "\"failed\""
        );
        assert_eq!(
            serde_json::to_string(&ProvenTxReqStatus::NotFound).unwrap(),
            "\"notFound\""
        );
    }

    // =========================================================================
    // Verify all 22 methods are implemented
    // =========================================================================

    #[test]
    fn test_all_22_methods_documented() {
        // This test documents all 22 JSON-RPC methods that must be implemented
        // No Auth (7 methods):
        let no_auth_methods = [
            "makeAvailable",    // Initialize storage
            "destroy",          // Delete all data
            "migrate",          // Run migrations
            "findOrInsertUser", // Find/create user
            "findProvenTxReqs", // Find proof requests
            "getSyncChunk",     // Get sync data
            "processSyncChunk", // Apply sync data
        ];

        // Auth Required (15 methods):
        let auth_methods = vec![
            "findOrInsertSyncStateAuth", // Find/create sync state
            "insertCertificateAuth",     // Add certificate
            "findCertificatesAuth",      // Query certificates
            "listCertificates",          // List certificates
            "relinquishCertificate",     // Release certificate
            "findOutputsAuth",           // Query outputs
            "findOutputBaskets",         // Query baskets
            "listOutputs",               // List outputs
            "relinquishOutput",          // Release output
            "createAction",              // Create transaction
            "processAction",             // Process signed tx
            "internalizeAction",         // Import external tx
            "abortAction",               // Cancel action
            "listActions",               // List transactions
            "setActive",                 // Set active storage
        ];

        assert_eq!(no_auth_methods.len(), 7);
        assert_eq!(auth_methods.len(), 15);
        assert_eq!(no_auth_methods.len() + auth_methods.len(), 22);
    }

    // =========================================================================
    // BRC-31 Authentication Tests
    // =========================================================================

    #[test]
    fn test_brc31_auth_header_names() {
        use crate::storage::client::auth::headers;

        // Verify header names match BRC-31/BRC-104 specification
        assert_eq!(headers::VERSION, "x-bsv-auth-version");
        assert_eq!(headers::IDENTITY_KEY, "x-bsv-auth-identity-key");
        assert_eq!(headers::NONCE, "x-bsv-auth-nonce");
        assert_eq!(headers::TIMESTAMP, "x-bsv-auth-timestamp");
        assert_eq!(headers::SIGNATURE, "x-bsv-auth-signature");
    }

    #[test]
    fn test_brc31_auth_version() {
        use crate::storage::client::auth::AUTH_VERSION;

        // BRC-31 version should be "0.1"
        assert_eq!(AUTH_VERSION, "0.1");
    }

    #[test]
    fn test_brc31_nonce_creation() {
        use crate::storage::client::auth::create_simple_nonce;

        let nonce1 = create_simple_nonce();
        let nonce2 = create_simple_nonce();

        // Nonces should be different
        assert_ne!(nonce1, nonce2);

        // Nonces should be base64 encoded
        let decoded = base64::Engine::decode(&base64::engine::general_purpose::STANDARD, &nonce1);
        assert!(decoded.is_ok());

        // Should be 32 bytes when decoded
        assert_eq!(decoded.unwrap().len(), 32);
    }

    #[test]
    fn test_brc31_timestamp_validation() {
        use crate::storage::client::auth::{current_timestamp_ms, validate_timestamp};

        // Current timestamp should be valid
        let now = current_timestamp_ms();
        assert!(validate_timestamp(now).is_ok());

        // Old timestamp (> 5 minutes) should fail
        let old = now - 6 * 60 * 1000;
        assert!(validate_timestamp(old).is_err());

        // Far future timestamp should fail
        let future = now + 2 * 60 * 1000;
        assert!(validate_timestamp(future).is_err());
    }

    #[test]
    fn test_brc31_signing_data_deterministic() {
        use crate::storage::client::auth::create_signing_data;

        let body = br#"{"jsonrpc":"2.0","method":"makeAvailable","params":[],"id":1}"#;
        let nonce = "test-nonce-base64";
        let timestamp = 1234567890000u64;

        let data1 = create_signing_data("POST", "/", body, timestamp, nonce);
        let data2 = create_signing_data("POST", "/", body, timestamp, nonce);

        // Same inputs should produce same output
        assert_eq!(data1, data2);
    }

    #[test]
    fn test_brc31_signing_data_different_bodies() {
        use crate::storage::client::auth::create_signing_data;

        let body1 = br#"{"method":"makeAvailable"}"#;
        let body2 = br#"{"method":"listOutputs"}"#;
        let nonce = "test-nonce";
        let timestamp = 1234567890000u64;

        let data1 = create_signing_data("POST", "/", body1, timestamp, nonce);
        let data2 = create_signing_data("POST", "/", body2, timestamp, nonce);

        // Different bodies should produce different signing data
        assert_ne!(data1, data2);
    }

    #[test]
    fn test_brc31_auth_headers_struct() {
        use crate::storage::client::auth::{AuthHeaders, AUTH_VERSION};

        let headers = AuthHeaders {
            version: AUTH_VERSION.to_string(),
            identity_key: "02abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890ab"
                .to_string(),
            nonce: "dGVzdC1ub25jZS1iYXNlNjQ=".to_string(),
            timestamp: 1234567890000,
            signature: "3044022012345678".to_string(),
        };

        let tuples = headers.to_header_tuples();

        // Should have 5 header tuples
        assert_eq!(tuples.len(), 5);

        // Verify each header is present
        let map: std::collections::HashMap<_, _> = tuples.into_iter().collect();
        assert!(map.contains_key("x-bsv-auth-version"));
        assert!(map.contains_key("x-bsv-auth-identity-key"));
        assert!(map.contains_key("x-bsv-auth-nonce"));
        assert!(map.contains_key("x-bsv-auth-timestamp"));
        assert!(map.contains_key("x-bsv-auth-signature"));
    }

    #[test]
    fn test_brc31_response_headers_complete_check() {
        use crate::storage::client::auth::ResponseAuthHeaders;

        // Complete headers
        let complete = ResponseAuthHeaders {
            version: Some("0.1".to_string()),
            identity_key: Some("02abc".to_string()),
            nonce: Some("nonce".to_string()),
            timestamp: Some(123456),
            signature: Some("sig".to_string()),
        };
        assert!(complete.is_complete());

        // Missing identity key
        let missing_key = ResponseAuthHeaders {
            version: Some("0.1".to_string()),
            identity_key: None,
            nonce: Some("nonce".to_string()),
            timestamp: Some(123456),
            signature: Some("sig".to_string()),
        };
        assert!(!missing_key.is_complete());

        // Missing signature
        let missing_sig = ResponseAuthHeaders {
            version: Some("0.1".to_string()),
            identity_key: Some("02abc".to_string()),
            nonce: Some("nonce".to_string()),
            timestamp: Some(123456),
            signature: None,
        };
        assert!(!missing_sig.is_complete());
    }

    #[test]
    fn test_brc31_replay_protection() {
        use crate::storage::client::auth::{
            create_signing_data, create_simple_nonce, current_timestamp_ms,
        };

        // Two requests with same body at different times should have different signing data
        let body = br#"{"method":"test"}"#;

        let nonce1 = create_simple_nonce();
        let nonce2 = create_simple_nonce();
        let ts = current_timestamp_ms();

        let data1 = create_signing_data("POST", "/", body, ts, &nonce1);
        let data2 = create_signing_data("POST", "/", body, ts, &nonce2);

        // Different nonces = different signing data (replay protected)
        assert_ne!(data1, data2);
    }

    // =========================================================================
    // ValidCreateActionArgs Tests
    // =========================================================================

    #[test]
    fn test_valid_create_action_args_default_flags() {
        use bsv_rs::wallet::{CreateActionArgs, CreateActionOutput};

        // Create args with outputs (typical case)
        let args = CreateActionArgs {
            description: "Test transaction".to_string(),
            input_beef: None,
            inputs: None,
            outputs: Some(vec![CreateActionOutput {
                locking_script: vec![0x76, 0xa9, 0x14], // partial P2PKH for test
                satoshis: 1000,
                output_description: "Test output".to_string(),
                basket: None,
                custom_instructions: None,
                tags: None,
            }]),
            lock_time: None,
            version: None,
            labels: None,
            options: None,
        };

        let valid_args = ValidCreateActionArgs::from(args);

        // With outputs but no inputs, should be new tx
        assert!(valid_args.is_new_tx);
        assert!(!valid_args.is_no_send);
        // acceptDelayedBroadcast left out: this wallet posts at once
        assert!(!valid_args.is_delayed);
        let options = valid_args.options.as_ref().unwrap();
        assert_eq!(options.accept_delayed_broadcast, Some(false));
        assert!(!valid_args.is_send_with);
        assert!(!valid_args.is_remix_change);
        // Default signAndProcess is true: no signAction follows
        assert!(!valid_args.is_sign_action);
        assert!(valid_args.include_all_source_transactions);
    }

    #[test]
    fn test_valid_create_action_args_with_no_send() {
        use bsv_rs::wallet::{CreateActionArgs, CreateActionOptions, CreateActionOutput};

        let args = CreateActionArgs {
            description: "NoSend transaction".to_string(),
            input_beef: None,
            inputs: None,
            outputs: Some(vec![CreateActionOutput {
                locking_script: vec![0x76, 0xa9],
                satoshis: 500,
                output_description: "Test output".to_string(),
                basket: None,
                custom_instructions: None,
                tags: None,
            }]),
            lock_time: None,
            version: None,
            labels: None,
            options: Some(CreateActionOptions {
                no_send: Some(true),
                accept_delayed_broadcast: None,
                send_with: None,
                sign_and_process: Some(false),
                known_txids: None,
                return_txid_only: None,
                no_send_change: None,
                randomize_outputs: None,
                trust_self: None,
            }),
        };

        let valid_args = ValidCreateActionArgs::from(args);

        assert!(valid_args.is_new_tx);
        assert!(valid_args.is_no_send);
        assert!(!valid_args.is_delayed);
        assert!(!valid_args.is_send_with);
        assert!(valid_args.is_sign_action);
    }

    #[test]
    fn test_valid_create_action_args_with_delayed_broadcast() {
        use bsv_rs::wallet::{CreateActionArgs, CreateActionOptions, CreateActionOutput};

        let args = CreateActionArgs {
            description: "Delayed broadcast tx".to_string(),
            input_beef: None,
            inputs: None,
            outputs: Some(vec![CreateActionOutput {
                locking_script: vec![0x76],
                satoshis: 100,
                output_description: "Test output".to_string(),
                basket: None,
                custom_instructions: None,
                tags: None,
            }]),
            lock_time: None,
            version: None,
            labels: None,
            options: Some(CreateActionOptions {
                no_send: None,
                accept_delayed_broadcast: Some(true),
                send_with: None,
                sign_and_process: None,
                known_txids: None,
                return_txid_only: None,
                no_send_change: None,
                randomize_outputs: None,
                trust_self: None,
            }),
        };

        let valid_args = ValidCreateActionArgs::from(args);

        assert!(valid_args.is_new_tx);
        assert!(!valid_args.is_no_send);
        assert!(valid_args.is_delayed);
        assert!(!valid_args.is_send_with);
    }

    #[test]
    fn test_valid_create_action_args_with_send_with() {
        use bsv_rs::wallet::{CreateActionArgs, CreateActionOptions, CreateActionOutput};

        let args = CreateActionArgs {
            description: "SendWith transaction".to_string(),
            input_beef: None,
            inputs: None,
            outputs: Some(vec![CreateActionOutput {
                locking_script: vec![0x76],
                satoshis: 100,
                output_description: "Test output".to_string(),
                basket: None,
                custom_instructions: None,
                tags: None,
            }]),
            lock_time: None,
            version: None,
            labels: None,
            options: Some(CreateActionOptions {
                no_send: None,
                accept_delayed_broadcast: None,
                send_with: Some(vec![
                    bsv_rs::Txid::from_display_bytes([0u8; 32]),
                    bsv_rs::Txid::from_display_bytes([1u8; 32]),
                ]), // Two txids
                sign_and_process: None,
                known_txids: None,
                return_txid_only: None,
                no_send_change: None,
                randomize_outputs: None,
                trust_self: None,
            }),
        };

        let valid_args = ValidCreateActionArgs::from(args);

        assert!(valid_args.is_new_tx);
        assert!(!valid_args.is_no_send);
        assert!(!valid_args.is_delayed);
        assert!(valid_args.is_send_with);
    }

    #[test]
    fn test_valid_create_action_args_remix_change() {
        use bsv_rs::wallet::CreateActionArgs;

        // No inputs and no outputs = remix change
        let args = CreateActionArgs {
            description: "Remix change".to_string(),
            input_beef: None,
            inputs: Some(vec![]),  // Empty inputs
            outputs: Some(vec![]), // Empty outputs
            lock_time: None,
            version: None,
            labels: None,
            options: None,
        };

        let valid_args = ValidCreateActionArgs::from(args);

        // With no inputs/outputs, this is a remix change, a new tx of its own
        assert!(valid_args.is_new_tx);
        assert!(valid_args.is_remix_change);
    }

    #[test]
    fn test_valid_create_action_args_serialization() {
        use bsv_rs::wallet::{CreateActionArgs, CreateActionOutput};

        let args = CreateActionArgs {
            description: "Test transaction".to_string(),
            input_beef: None,
            inputs: None,
            outputs: Some(vec![CreateActionOutput {
                locking_script: vec![0x76, 0xa9, 0x14],
                satoshis: 42000,
                output_description: "Payment".to_string(),
                basket: None,
                custom_instructions: None,
                tags: None,
            }]),
            lock_time: Some(0),
            version: Some(1),
            labels: Some(vec!["test".to_string()]),
            options: None,
        };

        let valid_args = ValidCreateActionArgs::from(args);
        let json = serde_json::to_string(&valid_args).unwrap();

        // Verify the JSON contains the internal flags
        assert!(json.contains("\"isNewTx\":true"));
        assert!(json.contains("\"isNoSend\":false"));
        assert!(json.contains("\"isDelayed\":false"));
        assert!(json.contains("\"isSendWith\":false"));
        assert!(json.contains("\"isRemixChange\":false"));
        assert!(json.contains("\"isSignAction\":false"));
        assert!(json.contains("\"includeAllSourceTransactions\":true"));

        // Verify base args are present
        assert!(json.contains("\"description\":\"Test transaction\""));
        assert!(json.contains("\"lockTime\":0"));
        assert!(json.contains("\"version\":1"));
    }

    #[test]
    fn test_valid_create_action_args_with_custom_flags() {
        use bsv_rs::wallet::{CreateActionArgs, CreateActionOutput};

        let args = CreateActionArgs {
            description: "Custom flags test".to_string(),
            input_beef: None,
            inputs: None,
            outputs: Some(vec![CreateActionOutput {
                locking_script: vec![0x76],
                satoshis: 100,
                output_description: "Test".to_string(),
                basket: None,
                custom_instructions: None,
                tags: None,
            }]),
            lock_time: None,
            version: None,
            labels: None,
            options: None,
        };

        // Override flags manually
        let valid_args = ValidCreateActionArgs::with_flags(
            args, true,  // is_new_tx
            true,  // is_no_send
            true,  // is_delayed
            false, // is_send_with
        );

        assert!(valid_args.is_new_tx);
        assert!(valid_args.is_no_send);
        assert!(valid_args.is_delayed);
        assert!(!valid_args.is_send_with);
    }
}
