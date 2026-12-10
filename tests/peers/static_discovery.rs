use super::*;
use std::future::ready;

async fn resolve_static_interest_addresses<'a, F>(
    configured: &'a [PeerUrl],
    listener: impl Into<ListenerScope>,
    probe: impl Fn(IpAddr) -> Option<IpAddr>,
    resolve: impl Fn(&'a PeerUrl) -> F,
) -> StaticInterestAddresses
where
    F: std::future::Future<Output = Vec<SocketAddr>>,
{
    let listener = listener.into();
    let mut addresses = HashMap::new();
    for peer in configured {
        if let Some(address) = static_interest_address(peer, listener, &probe, &resolve).await {
            addresses.insert(peer.clone(), address);
        }
    }
    addresses
}

#[tokio::test]
async fn ipv6_wildcard_does_not_exclude_a_same_port_ipv4_peer() {
    let listener: SocketAddr = "[::]:8080".parse().unwrap();
    let remote: SocketAddr = "127.0.0.1:8080".parse().unwrap();
    let configured = parse_static_peers("http://127.0.0.1:8080,https://ipv4.test:8080").unwrap();
    let addresses =
        resolve_static_interest_addresses(&configured, listener, Some, |_| ready(vec![remote]))
            .await;
    assert_eq!(
        addresses[&configured[1]],
        StaticInterestAddress::Remote(remote)
    );
    assert!(!static_peer_is_listener(&configured[0], listener.into()));
}

#[tokio::test]
async fn ipv6_wildcard_scope_matches_the_bound_sockets_ipv4_coverage() {
    let listener = tokio::net::TcpListener::bind("[::]:0").await.unwrap();
    let scope = ListenerScope::from_listener(&listener).unwrap();
    let ipv4 = SocketAddr::from(([127, 0, 0, 1], scope.address.port()));
    let connection = tokio::net::TcpStream::connect(ipv4).await;
    let peer = parse_peer_url(&format!("http://{ipv4}")).unwrap();
    assert_eq!(static_peer_is_listener(&peer, scope), connection.is_ok());
}

#[tokio::test]
async fn static_interest_discovery_only_checks_same_port_https_hostnames() {
    let configured = parse_static_peers(
        "127.0.0.1:8080,localhost:8080,https://localhost:8443,https://local.example:8080",
    )
    .unwrap();
    let listener: SocketAddr = "0.0.0.0:8080".parse().unwrap();
    let interest_addresses = resolve_static_interest_addresses(
        &configured,
        listener,
        |ip| ip.is_loopback().then_some(ip),
        |peer| {
            assert_eq!(peer, &configured[3]);
            ready(vec!["127.0.0.1:8080".parse().unwrap()])
        },
    )
    .await;
    assert_eq!(
        interest_addresses,
        [(configured[3].clone(), StaticInterestAddress::Listener)].into()
    );
}

#[tokio::test]
async fn static_interest_discovery_distinguishes_listener_and_remote_literals() {
    let configured = parse_static_peers(
        "https://127.0.0.1:8080,https://[::ffff:127.0.0.1]:8080,https://127.0.0.2:8080,http://127.0.0.1:8080,https://localhost:8443",
    )
    .unwrap();
    let listener: SocketAddr = "127.0.0.1:8080".parse().unwrap();
    let addresses = resolve_static_interest_addresses(
        &configured,
        listener,
        |_| None,
        |_| async { panic!("IP literals do not require DNS") },
    )
    .await;
    assert_eq!(addresses[&configured[0]], StaticInterestAddress::Listener);
    assert_eq!(addresses[&configured[1]], StaticInterestAddress::Listener);
    assert_ne!(
        addresses.get(&configured[2]),
        Some(&StaticInterestAddress::Listener)
    );
    assert!(!addresses.contains_key(&configured[3]));
    assert!(!addresses.contains_key(&configured[4]));
}

#[tokio::test]
async fn interest_discovery_recognizes_bracketed_listener_literals() {
    let listener: SocketAddr = "[::1]:8080".parse().unwrap();
    let peer = PeerUrl {
        scheme: Scheme::Https,
        host: "[::1]".into(),
        port: listener.port(),
    };
    let addresses = resolve_static_interest_addresses(
        std::slice::from_ref(&peer),
        listener,
        |_| None,
        |_| async { panic!("IP literals do not require DNS") },
    )
    .await;
    assert_eq!(addresses[&peer], StaticInterestAddress::Listener);
}

#[tokio::test]
async fn only_single_remote_addresses_can_supply_static_interest() {
    let configured = parse_static_peers(
        "https://local.example:8080,https://mixed.example:8080,https://unresolved.example:8080,https://remote.example:8080",
    )
    .unwrap();
    let listener: SocketAddr = "127.0.0.1:8080".parse().unwrap();
    let remote: SocketAddr = "192.0.2.4:8080".parse().unwrap();
    let interest_addresses = resolve_static_interest_addresses(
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
    assert_eq!(
        interest_addresses[&configured[0]],
        StaticInterestAddress::Listener
    );
    assert_eq!(
        interest_addresses[&configured[1]],
        StaticInterestAddress::Unpinnable
    );
    assert_eq!(
        interest_addresses[&configured[2]],
        StaticInterestAddress::Unpinnable
    );
    assert_eq!(
        interest_addresses[&configured[3]],
        StaticInterestAddress::Remote(remote)
    );
}
