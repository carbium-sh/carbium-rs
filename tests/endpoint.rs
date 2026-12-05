//! An http:// or ws:// endpoint is refused unless its host is loopback, before any request leaves, at every place a
//! key, a token or a secret is then sent: the JSON-RPC client, the account API, DCA, tokens, the socket and the stream.
mod common;

use std::time::Duration;

use carbium::account::AccountOptions;
use carbium::dca::DcaOptions;
use carbium::tokens::TokensOptions;
use carbium::{Carbium, CarbiumAccount, CarbiumDca, CarbiumTokens, ClientOptions, ErrorKind};
use common::{Planted, account_key, key, rpc_ok};
use serde_json::json;

const REFUSED: &[&str] = &[
    "http://example.com",
    "ws://example.com",
    "http://203.0.113.10:8899",
    "http://localhost.example.com",
    "http://127.0.0.1.example.com",
    "http://user@127.0.0.1@example.com",
    "http://127.0.0.1@example.com",
    "http://user@127.0.0.1",
    "http://localhost.",
    "http://foo.localhost",
    "http://0.0.0.0",
    "http://[::]",
    "http://[::ffff:127.0.0.1]",
    "services.carbium.sh",
    "localhost:8899",
    "ftp://127.0.0.1",
];

/// Loopback hosts. The url crate reads 127.1 as 127.0.0.1, and the connection then dials 127.0.0.1.
const LOOPBACK: &[&str] = &[
    "127.0.0.1",
    "127.9.9.9",
    "localhost",
    "LOCALHOST",
    "[::1]",
    "127.1",
];

/// Every HTTP client built against one endpoint; the error each gives, if any.
fn http_clients(endpoint: &str) -> Vec<(&'static str, Option<carbium::Error>)> {
    vec![
        (
            "Carbium",
            Carbium::new(ClientOptions {
                api_key: Some(key()),
                endpoint: endpoint.into(),
                ..Default::default()
            })
            .err(),
        ),
        (
            "CarbiumAccount",
            CarbiumAccount::new(AccountOptions {
                base_url: endpoint.into(),
                ..AccountOptions::new(account_key())
            })
            .err(),
        ),
        (
            "CarbiumDca",
            CarbiumDca::new(DcaOptions {
                base_url: endpoint.into(),
                api_key: Some("dca-key".into()),
                ..Default::default()
            })
            .err(),
        ),
        (
            "CarbiumTokens",
            CarbiumTokens::new(TokensOptions {
                base_url: endpoint.into(),
                ..Default::default()
            })
            .err(),
        ),
    ]
}

fn refused_as_request(what: &str, endpoint: &str, e: Option<carbium::Error>) {
    let e = e.unwrap_or_else(|| panic!("{what} accepted {endpoint}"));
    assert_eq!(e.kind(), ErrorKind::Request, "{what} {endpoint}: {e}");
    assert!(
        !e.to_string().contains(endpoint),
        "{what} echoed {endpoint}: {e}"
    );
}

#[test]
fn a_cleartext_endpoint_on_a_host_that_is_not_loopback_is_refused_when_the_client_is_built() {
    for endpoint in REFUSED {
        for (what, e) in http_clients(endpoint) {
            refused_as_request(what, endpoint, e);
        }
    }
    let e = http_clients("http://example.com")
        .remove(0)
        .1
        .unwrap()
        .to_string();
    assert!(
        e.contains("use https or wss") && e.contains("loopback host"),
        "the refusal says what to do: {e}"
    );
}

#[tokio::test]
async fn a_loopback_cleartext_endpoint_is_accepted_and_answers() {
    let s = Planted::start(vec![rpc_ok(json!(42)).into(), rpc_ok(json!(42)).into()]).await;
    let port = s.url.rsplit(':').next().unwrap().to_string();
    for host in LOOPBACK {
        for (what, e) in http_clients(&format!("http://{host}:{port}")) {
            assert!(e.is_none(), "{what} refused http://{host}:{port}: {e:?}");
        }
    }
    for (what, e) in http_clients("https://example.com") {
        assert!(e.is_none(), "{what} refused https://example.com: {e:?}");
    }
    for host in ["127.0.0.1", "localhost"] {
        let c = Carbium::new(ClientOptions {
            api_key: Some(key()),
            endpoint: format!("http://{host}:{port}"),
            retry: None,
            ..Default::default()
        })
        .unwrap();
        assert_eq!(c.get_slot(None).await.unwrap().as_u64(), Some(42), "{host}");
    }
    assert_eq!(s.count(), 2, "both calls reached the loopback stand-in");
}

#[cfg(feature = "ws")]
#[tokio::test]
async fn the_socket_refuses_a_cleartext_url_unless_its_host_is_loopback() {
    use carbium::ws::{CarbiumSocket, SocketOptions};
    let build = |url: &str| {
        CarbiumSocket::new(SocketOptions {
            api_key: Some(key()),
            url: url.into(),
            ..Default::default()
        })
        .err()
    };
    for endpoint in REFUSED {
        refused_as_request("CarbiumSocket", endpoint, build(endpoint));
    }
    for host in LOOPBACK {
        for scheme in ["ws", "http"] {
            let url = format!("{scheme}://{host}:9");
            assert!(build(&url).is_none(), "CarbiumSocket refused {url}");
        }
    }
    assert!(build("wss://example.com").is_none());
}

#[cfg(feature = "stream")]
#[tokio::test]
async fn the_stream_refuses_a_cleartext_endpoint_unless_its_host_is_loopback_before_it_dials() {
    use carbium::stream::{CarbiumStream, StreamOptions};
    for endpoint in REFUSED {
        // A dial to any of these would outlast the timeout; the refusal comes first.
        let r = tokio::time::timeout(
            Duration::from_millis(500),
            CarbiumStream::connect(StreamOptions {
                endpoint: endpoint.to_string(),
                ..StreamOptions::new(key())
            }),
        )
        .await
        .unwrap_or_else(|_| panic!("the stream dialled {endpoint}"));
        refused_as_request("CarbiumStream", endpoint, r.err());
    }
    let closed = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    for host in ["127.0.0.1", "localhost"] {
        let r = CarbiumStream::connect(StreamOptions {
            endpoint: format!("http://{host}:{closed}"),
            ..StreamOptions::new(key())
        })
        .await;
        let e = r.expect_err("nothing listens on that port");
        assert_ne!(
            e.kind(),
            ErrorKind::Request,
            "{host} passed the check and was dialled: {e}"
        );
    }
}

/// HTTP and stream clients take https (or http on loopback); the socket takes wss (or ws on loopback) and still maps an
/// http or https URL to ws or wss, as before.
#[tokio::test]
async fn each_client_takes_only_its_own_scheme_family() {
    for endpoint in ["wss://example.com", "ws://127.0.0.1:9"] {
        for (what, e) in http_clients(endpoint) {
            refused_as_request(what, endpoint, e);
        }
        #[cfg(feature = "stream")]
        {
            use carbium::stream::{CarbiumStream, StreamOptions};
            let r = tokio::time::timeout(
                Duration::from_millis(500),
                CarbiumStream::connect(StreamOptions {
                    endpoint: endpoint.to_string(),
                    ..StreamOptions::new(key())
                }),
            )
            .await
            .unwrap_or_else(|_| panic!("the stream dialled {endpoint}"));
            refused_as_request("CarbiumStream", endpoint, r.err());
        }
    }
    #[cfg(feature = "ws")]
    {
        use carbium::ws::{CarbiumSocket, SocketOptions};
        for (given, used) in [
            ("https://example.com", "wss://example.com"),
            ("http://127.0.0.1:9", "ws://127.0.0.1:9"),
            // The socket keeps the URL as parsed, the host it dials: the raw text would differ.
            ("http://127.1:9", "ws://127.0.0.1:9"),
            ("http://127.0.0.1.:9", "ws://127.0.0.1:9"),
            ("ws://LOCALHOST:9", "ws://localhost:9"),
        ] {
            let (socket, _events) = CarbiumSocket::new(SocketOptions {
                api_key: Some(key()),
                url: given.into(),
                ..Default::default()
            })
            .unwrap();
            assert_eq!(socket.url(), used);
        }
    }
}

/// The stream dials the endpoint as parsed: 127.0.0.1. (trailing dot) is 127.0.0.1 to the check, and the raw text would
/// go to a name lookup instead of the loopback listener.
#[cfg(feature = "stream")]
#[tokio::test]
async fn the_stream_dials_the_host_that_was_checked() {
    use carbium::stream::{CarbiumStream, StreamOptions};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let accepted = tokio::spawn(async move { listener.accept().await.is_ok() });
    let _ = tokio::time::timeout(
        Duration::from_secs(3),
        CarbiumStream::connect(StreamOptions {
            endpoint: format!("http://127.0.0.1.:{port}"),
            ..StreamOptions::new(key())
        }),
    )
    .await;
    let reached = tokio::time::timeout(Duration::from_secs(1), accepted).await;
    assert!(
        matches!(reached, Ok(Ok(true))),
        "the stream did not reach 127.0.0.1:{port}"
    );
}
