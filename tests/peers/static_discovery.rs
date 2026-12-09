use super::*;
use std::future::ready;

#[tokio::test]
async fn static_discovery_excludes_the_listener_and_preserves_other_ports() {
    let configured =
        parse_static_peers("127.0.0.1:8080,localhost:8080,https://localhost:8443,192.0.2.4:8080")
            .unwrap();
    let listener: SocketAddr = "0.0.0.0:8080".parse().unwrap();
    let (peers, interest_addresses) = inspect_static_peers(
        &configured,
        listener,
        |ip| ip.is_loopback().then_some(ip),
        |peer| {
            assert_eq!(peer.host, "localhost");
            assert_eq!(peer.port, 8080);
            ready(vec!["127.0.0.1:8080".parse().unwrap()])
        },
    )
    .await;
    assert_eq!(peers, configured[2..]);
    assert!(interest_addresses.is_empty());
}

#[tokio::test]
async fn specific_bind_keeps_other_listener_addresses_on_the_same_port() {
    let configured = parse_static_peers(
        "127.0.0.1:8080,http://[::ffff:127.0.0.1]:8080,127.0.0.2:8080,https://localhost:8443",
    )
    .unwrap();
    let listener: SocketAddr = "127.0.0.1:8080".parse().unwrap();
    let (peers, interest_addresses) =
        inspect_static_peers(&configured, listener, Some, |_| async {
            panic!("IP literals and other ports do not need hostname lookups")
        })
        .await;
    assert_eq!(peers, configured[2..]);
    assert!(interest_addresses.is_empty());
}

#[tokio::test]
async fn mixed_static_hostname_remains_eligible_for_selective_relay() {
    let configured = parse_static_peers(
        "https://local.example:8080,https://mixed.example:8080,https://unresolved.example:8080,https://remote.example:8080",
    )
    .unwrap();
    let listener: SocketAddr = "127.0.0.1:8080".parse().unwrap();
    let remote: SocketAddr = "192.0.2.4:8080".parse().unwrap();
    let (peers, interest_addresses) = inspect_static_peers(
        &configured,
        listener,
        |_| None,
        |peer| {
            ready(match peer.host.as_str() {
                "local.example" => vec![listener],
                "mixed.example" => vec![listener, remote],
                "unresolved.example" => vec![],
                "remote.example" => vec![remote, remote],
                _ => unreachable!(),
            })
        },
    )
    .await;
    assert_eq!(peers, configured[1..]);
    assert!(!interest_addresses.contains_key(&configured[0]));
    assert_eq!(interest_addresses[&configured[1]], None);
    assert_eq!(interest_addresses[&configured[2]], None);
    assert_eq!(interest_addresses[&configured[3]], Some(remote));
}
