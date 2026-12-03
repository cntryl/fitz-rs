use super::*;
use azure_core::credentials::{AccessToken, TokenRequestOptions};
use cntryl_fitz::{Client, ReconnectPolicy, TokenProvider};
use futures_util::{SinkExt, StreamExt};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;

const AUDIENCE: &str = "https://fitz.example.com/worker";
const SCOPE: &str = "api://fitz/.default";

#[derive(Debug)]
struct Entra {
    responses: Vec<Option<(&'static str, i64)>>,
    calls: AtomicUsize,
}

#[async_trait::async_trait]
impl TokenCredential for Entra {
    async fn get_token(
        &self,
        scopes: &[&str],
        _: Option<TokenRequestOptions<'_>>,
    ) -> azure_core::Result<AccessToken> {
        assert_eq!(scopes, [SCOPE]);
        let index = self.calls.fetch_add(1, Ordering::Relaxed);
        self.responses[index].map_or_else(
            || {
                Err(azure_core::Error::with_message(
                    azure_core::error::ErrorKind::Credential,
                    "unavailable",
                ))
            },
            |(token, duration)| {
                Ok(AccessToken::new(
                    token,
                    OffsetDateTime::now_utc() + time::Duration::seconds(duration),
                ))
            },
        )
    }
}

async fn aws_double(
    responses: Vec<Option<(&'static str, i64)>>,
) -> (aws_sdk_sts::Client, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let config = aws_sdk_sts::Config::builder()
        .behavior_version(aws_config::BehaviorVersion::latest())
        .region(aws_sdk_sts::config::Region::new("us-east-1"))
        .credentials_provider(aws_sdk_sts::config::Credentials::new(
            "test-access-key",
            "test-secret-key",
            None,
            None,
            "offline fixture",
        ))
        .endpoint_url(format!("http://{address}"))
        .build();
    let task = tokio::spawn(async move {
        for response in responses {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut headers = Vec::new();
            while !headers.ends_with(b"\r\n\r\n") {
                headers.push(socket.read_u8().await.unwrap());
                assert!(headers.len() < 16 * 1024);
            }
            let headers = String::from_utf8(headers).unwrap().to_ascii_lowercase();
            let length: usize = headers
                .lines()
                .find_map(|line| line.strip_prefix("content-length: "))
                .unwrap()
                .parse()
                .unwrap();
            let mut form = vec![0; length];
            socket.read_exact(&mut form).await.unwrap();
            let fields = url::form_urlencoded::parse(&form)
                .into_owned()
                .collect::<std::collections::HashMap<_, _>>();
            assert_eq!(fields["Action"], "GetWebIdentityToken");
            assert_eq!(fields["Audience.member.1"], AUDIENCE);
            assert_eq!(fields["SigningAlgorithm"], "RS256");
            assert_eq!(fields["DurationSeconds"], "300");

            let (status, body) = match response {
                Some((token, expires_in)) => {
                    let expiration = (OffsetDateTime::now_utc() + time::Duration::seconds(expires_in))
                        .format(&Rfc3339)
                        .unwrap();
                    ("200 OK", format!(
                        "<GetWebIdentityTokenResponse><GetWebIdentityTokenResult><WebIdentityToken>{token}</WebIdentityToken><Expiration>{expiration}</Expiration></GetWebIdentityTokenResult></GetWebIdentityTokenResponse>"
                    ))
                }
                None => (
                    "403 Forbidden",
                    "<ErrorResponse><Error><Code>AccessDenied</Code><Message>denied</Message></Error></ErrorResponse>".into(),
                ),
            };
            socket.write_all(format!(
                "HTTP/1.1 {status}\r\nContent-Type: text/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            ).as_bytes()).await.unwrap();
        }
    });
    (aws_sdk_sts::Client::from_conf(config), task)
}

async fn read_tcp(stream: &mut TcpStream) -> Option<Vec<u8>> {
    let length = stream.read_u32().await.ok()?;
    assert!(length < 1 << 20);
    let mut frame = vec![0; usize::try_from(length).unwrap()];
    stream.read_exact(&mut frame).await.unwrap();
    Some(frame)
}

fn hello(id: u64) -> Vec<u8> {
    let mut frame = vec![0; 57];
    frame[1] = 2; // HELLO
    frame[2] = 4; // extensions present
    frame[11..15].copy_from_slice(&42u32.to_be_bytes());
    frame[15..19].copy_from_slice(&22u32.to_be_bytes());
    frame[19..21].copy_from_slice(&3u16.to_be_bytes());
    frame[25..29].copy_from_slice(&(1u32 << 20).to_be_bytes());
    frame[29..33].copy_from_slice(&64u32.to_be_bytes());
    frame[33..41].copy_from_slice(&id.to_be_bytes());
    frame[41..].copy_from_slice(&[0, 1, 0, 0, 0, 10, 0, 2, 0, 0, 0, 1, 0, 0, 0, 2]);
    frame
}

fn read_token(frame: &[u8]) -> String {
    assert_eq!(frame[..3], [0, 1, 4]);
    let size = u32::from_be_bytes(frame[27..31].try_into().unwrap());
    String::from_utf8(frame[31..31 + usize::try_from(size).unwrap()].to_vec()).unwrap()
}

async fn read_ws(socket: &mut tokio_tungstenite::WebSocketStream<TcpStream>) -> Option<Vec<u8>> {
    loop {
        match socket.next().await?.ok()? {
            Message::Binary(bytes) => return Some(bytes.to_vec()),
            Message::Close(_) => return None,
            _ => {}
        }
    }
}

async fn exchange_tokens(protocol: &str, provider: impl TokenProvider) -> [String; 2] {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (frames, mut tokens) = mpsc::channel(2);
    let (disconnect, first_closed) = oneshot::channel();
    let websocket = protocol == "ws";
    let peer = tokio::spawn(async move {
        let mut first_closed = Some(first_closed);
        for session in 1..=2 {
            let (mut stream, _) = listener.accept().await.unwrap();
            if websocket {
                let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
                let frame = read_ws(&mut ws).await.unwrap();
                frames.send(read_token(&frame)).await.unwrap();
                ws.send(Message::Binary(hello(session).into()))
                    .await
                    .unwrap();
                if let Some(wait) = first_closed.take() {
                    wait.await.unwrap();
                } else {
                    assert!(read_ws(&mut ws).await.is_none());
                }
            } else {
                let frame = read_tcp(&mut stream).await.unwrap();
                frames.send(read_token(&frame)).await.unwrap();
                let hello = hello(session);
                stream
                    .write_u32(u32::try_from(hello.len()).unwrap())
                    .await
                    .unwrap();
                stream.write_all(&hello).await.unwrap();
                if let Some(wait) = first_closed.take() {
                    wait.await.unwrap();
                } else {
                    assert!(read_tcp(&mut stream).await.is_none());
                }
            }
        }
    });

    let endpoint = format!("{protocol}://{address}");
    let client = Client::builder(endpoint, provider)
        .reconnect_policy(ReconnectPolicy {
            base_delay: Duration::from_millis(5),
            maximum_attempts: 1,
            ..ReconnectPolicy::default()
        })
        .build()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(6), async {
        client.connect().await.unwrap();
        let first = tokens.recv().await.unwrap();
        disconnect.send(()).unwrap();
        let next = tokens.recv().await.unwrap();
        client.close().await.unwrap();
        peer.await.unwrap();
        [first, next]
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn should_send_fresh_aws_tokens_over_tcp_and_websocket() {
    // Arrange
    for protocol in ["tcp", "ws"] {
        let (client, issuer) =
            aws_double(vec![Some(("first-token", 300)), Some(("next-token", 300))]).await;

        // Act
        let tokens = exchange_tokens(protocol, move || {
            let client = client.clone();
            async move { aws_token(&client, AUDIENCE).await }
        })
        .await;

        // Assert
        assert_eq!(tokens, ["first-token", "next-token"]);
        issuer.await.unwrap();
    }
}

#[tokio::test]
async fn should_send_fresh_entra_tokens_over_tcp_and_websocket() {
    // Arrange
    for protocol in ["tcp", "ws"] {
        let credential = Arc::new(Entra {
            responses: vec![Some(("first-token", 300)), Some(("next-token", 300))],
            calls: AtomicUsize::new(0),
        });

        // Act
        let tokens = exchange_tokens(protocol, move || {
            let credential = Arc::clone(&credential);
            async move { azure_token(credential.as_ref(), SCOPE).await }
        })
        .await;

        // Assert
        assert_eq!(tokens, ["first-token", "next-token"]);
    }
}

#[tokio::test]
async fn should_reject_near_expiry_tokens_from_both_providers() {
    // Arrange
    let (client, issuer) = aws_double(vec![Some(("near-expiry", 15))]).await;
    let credential = Entra {
        responses: vec![Some(("near-expiry", 15))],
        calls: AtomicUsize::new(0),
    };

    // Act
    let (aws, entra) = tokio::join!(
        aws_token(&client, AUDIENCE),
        azure_token(&credential, SCOPE)
    );

    // Assert
    assert!(aws.unwrap_err().to_string().contains("no usable token"));
    assert!(entra.unwrap_err().to_string().contains("no usable token"));
    issuer.await.unwrap();
}

#[tokio::test]
async fn should_omit_connect_when_acquisition_fails() {
    // Arrange
    let (sts, issuer) = aws_double(vec![None]).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("tcp://{}", listener.local_addr().unwrap());
    let client = Client::builder(endpoint, move || {
        let sts = sts.clone();
        async move { aws_token(&sts, AUDIENCE).await }
    })
    .request_timeout(Duration::from_secs(2))
    .build()
    .unwrap();

    // Act
    let result = client.connect().await;
    client.close().await.unwrap();

    // Assert
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("STS token acquisition failed")
    );
    if let Ok(Ok((mut stream, _))) =
        tokio::time::timeout(Duration::from_millis(500), listener.accept()).await
    {
        assert!(read_tcp(&mut stream).await.is_none());
    }
    issuer.await.unwrap();
}

#[tokio::test]
async fn should_read_the_replaced_projected_file() {
    // Arrange
    let dir = tempfile::tempdir().unwrap();
    let token = dir.path().join("token");
    let replacement = dir.path().join("replacement");
    tokio::fs::write(&token, "first\n").await.unwrap();

    // Act
    let first = projected_token(&token).await.unwrap();
    tokio::fs::write(&replacement, "next").await.unwrap();
    tokio::fs::rename(replacement, &token).await.unwrap();
    let next = projected_token(&token).await.unwrap();

    // Assert
    assert_eq!([first, next], ["first", "next"]);
}
