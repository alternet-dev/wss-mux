"""Exercise the production interest refresher through a loopback TLS peer."""

import argparse
from contextlib import closing
import http.client
import http.server
import json
import queue
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
from collections import Counter
from pathlib import Path


class Peer(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        received = self.rfile.read(int(self.headers["Content-Length"]))
        if self.path == "/internal/interest":
            self.server.interest_hosts.put(self.headers["Host"])
            if self.headers.get("Authorization") != "Bearer test-interest":
                self.send_error(401)
                return
            if self.server.redirect.is_set():
                self.send_response(307)
                self.send_header("Location", "/redirected")
                self.end_headers()
                return
            # Exact interest in messages with unsorted keys, broadcast opt-out in mixed.
            body = (b"\xa1\x67streams\x82\xa3\x66stream\x68messages"
                    b"\x68all_keys\xf4\x64keys\x83\x64room\x61a\x61b"
                    b"\xa4\x66stream\x65mixed\x68all_keys\xf5\x64keys\x80\x69broadcast\xf5")
            if self.server.trailing_data.is_set():
                body = b"\xa1\x67streams\x80\xff"
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif self.path == "/internal/relay":
            if b"slow-first-run" in received:
                self.server.stalled.set()
                self.server.release_stalled.wait(timeout=3)
                return
            if self.server.relay_redirect.is_set():
                self.send_response(307)
                self.send_header("Location", "/relayed")
                self.end_headers()
                return
            self.send_response(204)
            self.end_headers()
            self.server.relayed.put(received)
        elif self.path == "/relayed":
            self.send_response(204)
            self.end_headers()
            self.server.relayed.put(received)
        else:
            self.server.followed_redirect.set()
            self.send_error(404)


class InterestProxy(http.server.BaseHTTPRequestHandler):
    """Forward the TLS request over the receiver's loopback-only listener."""

    def log_message(self, *args):
        pass

    def do_POST(self):
        assert isinstance(self.connection, ssl.SSLSocket)
        backend = http.client.HTTPConnection("127.0.0.1", self.server.backend_port, timeout=2)
        try:
            body = self.rfile.read(int(self.headers["Content-Length"]))
            backend.request("POST", self.path, body=body, headers={
                "Authorization": self.headers.get("Authorization", ""),
                "X-Forwarded-Proto": "https",
            })
            response = backend.getresponse()
            self.send_response(response.status)
            self.end_headers()
            self.wfile.write(response.read())
        finally:
            backend.close()


def check_receiver(directory, port, tls):
    subscription = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
    subscription.request("GET", "/events/messages?key=receiver-test-key",
                         headers={"Authorization": "Bearer test-read"})
    with closing(subscription), subscription.getresponse() as events:
        assert events.status == 200, events.status
        query = b"\xa1\x67streams\x81\x68messages"
        with http.server.ThreadingHTTPServer(("127.0.0.1", 0), InterestProxy) as proxy:
            proxy.socket = tls.wrap_socket(proxy.socket, server_side=True)
            proxy.backend_port = port
            threading.Thread(target=proxy.serve_forever, daemon=True).start()
            try:
                trust = ssl.create_default_context(cafile=str(directory / "ca.pem"))
                for bearer, status in [("test-push", 401), ("test-interest", 200)]:
                    conn = http.client.HTTPSConnection("127.0.0.1", proxy.server_port,
                                                       context=trust, timeout=2)
                    try:
                        conn.request("POST", "/internal/interest", body=query,
                                     headers={"Authorization": f"Bearer {bearer}"})
                        with conn.getresponse() as response:
                            assert response.status == status, response.status
                            if status == 200:
                                assert b"receiver-test-key" in response.read()
                    finally:
                        conn.close()
            finally:
                proxy.shutdown()


def certificate(directory, identities="IP:127.0.0.1,DNS:localhost", mutual_tls=False):
    def openssl(*args):
        subprocess.run(["openssl", *args], check=True, cwd=directory, capture_output=True)

    (directory / "ca.cnf").write_text(
        "[req]\nprompt = no\ndistinguished_name = dn\nx509_extensions = ca\n"
        "[dn]\nCN = Loopback Test CA\n[ca]\nbasicConstraints = critical,CA:TRUE\n"
        "keyUsage = critical,keyCertSign,cRLSign\nsubjectKeyIdentifier = hash\n"
    )
    openssl("req", "-sha256", "-config", "ca.cnf", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
            "-subj", "/CN=Test CA", "-keyout", "ca.key", "-out", "ca.pem")
    openssl("req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=localhost",
            "-keyout", "peer.key", "-out", "peer.csr")
    (directory / "extensions").write_text(
        f"basicConstraints=CA:FALSE\nsubjectAltName={identities}\nextendedKeyUsage=serverAuth\n"
    )
    openssl("x509", "-sha256", "-req", "-in", "peer.csr", "-CA", "ca.pem", "-CAkey", "ca.key",
            "-CAcreateserial", "-days", "1", "-extfile", "extensions", "-out", "peer.pem")
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(directory / "peer.pem", directory / "peer.key")
    if mutual_tls:
        openssl("req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=peer-client",
                "-keyout", "client.key", "-out", "client.csr")
        (directory / "client.extensions").write_text("extendedKeyUsage=clientAuth\n")
        openssl("x509", "-sha256", "-req", "-in", "client.csr", "-CA", "ca.pem", "-CAkey", "ca.key",
                "-days", "1", "-extfile", "client.extensions", "-out", "client.pem")
        context.load_verify_locations(cafile=str(directory / "ca.pem"))
        context.verify_mode = ssl.CERT_REQUIRED
    return context


def request(port, path, event=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
    try:
        if event is None:
            conn.request("GET", path)
        else:
            conn.request("POST", path, body=json.dumps(event),
                         headers={"Authorization": "Bearer test-push", "Content-Type": "application/json"})
        response = conn.getresponse()
        assert 200 <= response.status < 300, (path, response.status)
        return response.read().decode()
    finally:
        conn.close()


def metric(port, name):
    for line in request(port, "/metrics").splitlines():
        if line.startswith(name + " "):
            return float(line.split()[-1])
    return 0


def wait_metric(port, name, minimum=1):
    deadline = time.monotonic() + 6
    while time.monotonic() < deadline:
        try:
            value = metric(port, name)
            if value >= minimum:
                return value
        except ConnectionRefusedError:
            pass
        time.sleep(0.02)
    raise AssertionError(f"{name} did not reach {minimum}")


def run(binary, directory, peer, coalesce_ms, tls):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    manifest = directory / "streams.yaml"
    streams = ("version: 1\nstreams:\n  - stream: broadcast\n    subscribe: [member]\n"
               "  - stream: mixed\n    subscribe: [member]\n")
    messages = "  - stream: messages\n    subscribe: [member]\n"
    opt_in = "    selective_relay: true\n"
    manifest.write_text(streams + messages)
    env = {
        "WSS_MUX_READ_AUTH_TOKEN": "test-read",
        "WSS_MUX_LISTEN_ADDR": f"127.0.0.1:{port}",
        "WSS_MUX_PUSH_AUTH_TOKEN": "test-push",
        "WSS_MUX_PEER_INTEREST_AUTH_TOKEN": "test-interest",
        "WSS_MUX_HANDSHAKE_SIGNING_KEY": "test-key",
        "WSS_MUX_STREAMS_MANIFEST_PATH": str(manifest),
        "WSS_MUX_PEER_CA_FILE": str(directory / "ca.pem"),
        "WSS_MUX_PEERS": f"https://127.0.0.1:{peer.server_port}",
        "WSS_MUX_PEER_DNS_REFRESH_SECS": "1",
        "WSS_MUX_RELAY_COALESCE_MS": str(coalesce_ms),
        "WSS_MUX_RELAY_COALESCE_MAX_EVENTS": "2",
    }
    with subprocess.Popen([binary], env=env) as server:
        try:
            wait_metric(port, "wss_mux_peers_known")
            mixed = {"stream": "mixed", "payload": "receiver-kept-broadcast"}
            peer.relay_redirect.set()
            try:
                request(port, "/events", mixed)
                assert b"receiver-kept-broadcast" in peer.relayed.get(timeout=3)
            finally:
                peer.relay_redirect.clear()
            manifest.write_text(streams + opt_in + messages + opt_in)
            server.send_signal(signal.SIGHUP)
            wait_metric(port, 'wss_mux_relay_interest_refresh_total{result="ok"}')
            assert "wss_mux_peers_known 1" in request(port, "/metrics").splitlines(), (
                "opting in must preserve the static peer set"
            )
            check_receiver(directory, port, tls)
            event = {"stream": "messages", "key": "missing", "payload": "unwanted"}
            request(port, "/events", event)
            wait_metric(port, "wss_mux_relay_events_skipped_total")
            batch = [event, {"stream": "messages", "key": "room", "payload": "wanted-key"},
                     {"stream": "broadcast", "payload": "wanted-broadcast"}]
            request(port, "/events/batch", {"events": batch})
            # Payload markers are unique CBOR text strings. The selected key
            # and the broadcast event arrive in order across chunk boundaries.
            received = peer.relayed.get(timeout=3)
            if b"wanted-broadcast" not in received:
                received += peer.relayed.get(timeout=3)
            assert b"unwanted" not in received
            assert 0 <= received.find(b"wanted-key") < received.find(b"wanted-broadcast")
            assert "wss_mux_relay_events_unwanted_total 0" in request(port, "/metrics").splitlines()
            assert "wss_mux_relay_events_skipped_total 2" in request(port, "/metrics").splitlines()

            peer.relay_redirect.set()
            try:
                broadcast = {"stream": "broadcast", "payload": "redirected-broadcast"}
                request(port, "/events", broadcast)
                assert b"redirected-broadcast" in peer.relayed.get(timeout=3)
                request(port, "/events/batch", {"events": [event, broadcast]})
                received = peer.relayed.get(timeout=3)
                assert b"redirected-broadcast" in received and b"unwanted" not in received
                retained = {"stream": "messages", "key": "room",
                            "payload": "pinned-selective"}
                request(port, "/events/batch", {"events": [retained, broadcast]})
                received = peer.relayed.get(timeout=3)
                assert b"redirected-broadcast" in received and b"pinned-selective" not in received
                assert peer.relayed.empty(), "the pinned selective POST must not follow the redirect"
                request(port, "/events/batch", {"events": [retained, mixed]})
                try:
                    received = peer.relayed.get(timeout=3)
                except queue.Empty:
                    raise AssertionError("receiver opt-out must preserve relay redirects") from None
                assert b"receiver-kept-broadcast" in received and b"pinned-selective" not in received
            finally:
                peer.relay_redirect.clear()

            later_broadcast = {**broadcast, "payload": "later-broadcast"}
            for events, expect_later_broadcast in (
                ([retained, broadcast], False),
                ([retained, retained, later_broadcast], True),
                ([broadcast, broadcast, retained], False),
                ([broadcast, broadcast, retained, later_broadcast], True),
            ):
                peer.stalled.clear()
                peer.release_stalled.clear()
                timeout_metric = 'wss_mux_relay_failed_total{reason="timeout"}'
                previous_timeouts = metric(port, timeout_metric)
                request(port, "/events/batch", {"events": [
                    {**events[0], "payload": "slow-first-run"}, *events[1:],
                ]})
                assert peer.stalled.wait(timeout=3), "the first POST never reached the peer"
                try:
                    wait_metric(port, timeout_metric, previous_timeouts + 1)
                    if coalesce_ms and expect_later_broadcast:
                        try:
                            received = peer.relayed.get(timeout=2)
                        except queue.Empty:
                            raise AssertionError("a timed-out run suppressed a later broadcast") from None
                        assert b"later-broadcast" in received and b"pinned-selective" not in received
                    try:
                        unexpected = peer.relayed.get(timeout=0.75)
                    except queue.Empty:
                        pass
                    else:
                        raise AssertionError(f"an unexpected POST followed the timed-out run: {unexpected!r}")
                finally:
                    peer.release_stalled.set()

            if coalesce_ms:
                peer.stalled.clear()
                peer.release_stalled.clear()
                previous_timeouts = metric(port, timeout_metric)
                request(port, "/events/batch", {"events": [
                    {**mixed, "payload": "slow-first-run"},
                    mixed,
                    {**broadcast, "payload": "broadcast-after-timeout"},
                ]})
                assert peer.stalled.wait(timeout=3), "the ordinary POST never reached the peer"
                try:
                    wait_metric(port, timeout_metric, previous_timeouts + 1)
                    assert b"broadcast-after-timeout" in peer.relayed.get(timeout=3)
                except queue.Empty:
                    raise AssertionError("a receiver opt-out must preserve later broadcast chunks") from None
                finally:
                    peer.release_stalled.set()

            refresh_errors = 'wss_mux_relay_interest_refresh_total{result="error"}'
            previous_errors = metric(port, refresh_errors)
            peer.trailing_data.set()
            try:
                wait_metric(port, refresh_errors, previous_errors + 1)
                request(port, "/events", event)
                assert b"unwanted" in peer.relayed.get(timeout=3), (
                    "trailing CBOR data must restore broadcast"
                )
            finally:
                peer.trailing_data.clear()

            previous_errors = metric(port, refresh_errors)
            peer.redirect.set()
            wait_metric(port, refresh_errors, previous_errors + 1)
            request(port, "/events", event)
            assert b"unwanted" in peer.relayed.get(timeout=3), "failed refresh should restore broadcast"
            assert not peer.followed_redirect.is_set()

            # Restore interest and prove it is filtering before testing the opt-out.
            refreshed = 'wss_mux_relay_interest_refresh_total{result="ok"}'
            previous_refreshes = wait_metric(port, refreshed)
            peer.redirect.clear()
            wait_metric(port, refreshed, previous_refreshes + 1)
            skipped = "wss_mux_relay_events_skipped_total"
            previous_skips = wait_metric(port, skipped)
            payload = "active-interest-before-opt-out"
            request(port, "/events", {**event, "payload": payload})
            wait_metric(port, skipped, previous_skips + 1)

            manifest.write_text(streams + messages)
            server.send_signal(signal.SIGHUP)
            wait_metric(port, 'wss_mux_manifest_reloads_total{result="ok"}', 2)
            payload = "broadcast-after-opt-out"
            request(port, "/events", {**event, "payload": payload})
            assert payload.encode() in peer.relayed.get(timeout=3)
            assert "wss_mux_peers_known 1" in request(port, "/metrics").splitlines()
            assert "wss_mux_relay_events_unwanted_total 0" in request(port, "/metrics").splitlines()
        finally:
            server.terminate()


def check_ambiguous_hostname(binary, directory, peer):
    hosts = socket.getaddrinfo("localhost", peer.server_port, type=socket.SOCK_STREAM)
    if len({host[4][0] for host in hosts}) < 2:
        return
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    manifest = directory / "streams.yaml"
    manifest.write_text("version: 1\nstreams:\n  - stream: messages\n"
                        "    subscribe: [member]\n    selective_relay: true\n")
    env = {
        "WSS_MUX_LISTEN_ADDR": f"127.0.0.1:{port}",
        "WSS_MUX_PUSH_AUTH_TOKEN": "test-push",
        "WSS_MUX_PEER_INTEREST_AUTH_TOKEN": "test-interest",
        "WSS_MUX_HANDSHAKE_SIGNING_KEY": "test-key",
        "WSS_MUX_STREAMS_MANIFEST_PATH": str(manifest),
        "WSS_MUX_PEER_CA_FILE": str(directory / "ca.pem"),
        "WSS_MUX_PEERS": f"https://localhost:{peer.server_port},https://127.0.0.1:{peer.server_port}",
        "WSS_MUX_PEER_DNS_REFRESH_SECS": "1",
    }
    peer.redirect.clear()
    peer.interest_hosts = queue.Queue()
    with subprocess.Popen([binary], env=env) as server:
        try:
            wait_metric(port, 'wss_mux_relay_interest_refresh_total{result="ok"}', 2)
            hosts = Counter(peer.interest_hosts.get(timeout=2) for _ in range(2))
            assert hosts == {f"127.0.0.1:{peer.server_port}": 2}, hosts
            event = {"stream": "messages", "key": "missing", "payload": "ambiguous-peer"}
            request(port, "/events", event)
            assert b"ambiguous-peer" in peer.relayed.get(timeout=3)
            wait_metric(port, "wss_mux_relay_events_skipped_total")
        finally:
            server.terminate()


def serve_hostname_fixture():
    class HostnamePeer(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            if self.path == "/internal/interest":
                snapshot = (b"\xa1\x67streams\x81\xa3\x66stream\x61s"
                            b"\x68all_keys\xf4\x64keys\x81\x64room")
                self.send_response(200)
                self.send_header("Content-Length", str(len(snapshot)))
                self.end_headers()
                self.wfile.write(snapshot)
            elif (self.path == "/internal/relay"
                    and self.headers["Host"] == f"peer.invalid:{self.server.server_port}"
                    and b"wanted-at-pin" in body and b"unwanted-at-pin" not in body):
                self.send_response(204)
                self.end_headers()
            else:
                self.send_error(400)

        def log_message(self, *args):
            pass

    with tempfile.TemporaryDirectory() as tmp, http.server.ThreadingHTTPServer(
        ("127.0.0.1", 0), HostnamePeer
    ) as peer:
        directory = Path(tmp)
        tls = certificate(directory, "DNS:peer.invalid,IP:127.0.0.1", mutual_tls=True)
        peer.socket = tls.wrap_socket(peer.socket, server_side=True)
        threading.Thread(target=peer.serve_forever, daemon=True).start()
        print(peer.server_port, flush=True)
        print(directory, flush=True)
        try:
            sys.stdin.buffer.read()
        finally:
            peer.shutdown()


if __name__ == "__main__":
    if sys.argv[1:] == ["--hostname-fixture"]:
        serve_hostname_fixture()
        sys.exit()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path, help="path to the built wss-mux binary")
    binary = parser.parse_args().binary.resolve()
    with tempfile.TemporaryDirectory() as tmp, http.server.ThreadingHTTPServer(("127.0.0.1", 0), Peer) as peer:
        directory = Path(tmp)
        tls = certificate(directory)
        peer.socket = tls.wrap_socket(peer.socket, server_side=True)
        peer.redirect = threading.Event()
        peer.relay_redirect = threading.Event()
        peer.followed_redirect = threading.Event()
        peer.trailing_data = threading.Event()
        peer.stalled = threading.Event()
        peer.release_stalled = threading.Event()
        peer.interest_hosts = queue.Queue()
        peer.relayed = queue.Queue()
        threading.Thread(target=peer.serve_forever, daemon=True).start()
        try:
            for coalesce_ms in (0, 10):
                peer.redirect.clear()
                run(binary, directory, peer, coalesce_ms, tls)
            check_ambiguous_hostname(binary, directory, peer)
        finally:
            peer.shutdown()
    print("Verified HTTPS interest refresh, selective delivery, and redirect fallback.")
