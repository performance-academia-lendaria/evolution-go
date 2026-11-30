package nats_producer

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/nats-io/nats.go"
)

func TestLogoutPublishesToCoreServerWithoutHeaders(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	checkLogoutCorePublish(t, listener, &natsProducer{url: "nats://" + listener.Addr().String()})
}

func TestLogoutUsesDefaultCoreServer(t *testing.T) {
	address := strings.TrimPrefix(nats.DefaultURL, "nats://")
	listener, err := net.Listen("tcp", address)
	if errors.Is(err, syscall.EADDRINUSE) {
		t.Skip("the NATS default port is already in use")
	}
	if err != nil {
		t.Fatal(err)
	}
	checkLogoutCorePublish(t, listener, &natsProducer{})
}

func TestLogoutUsesTheConnectedPeerAfterFailover(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	published := make(chan string, 1)
	authenticated := make(chan bool, 2)
	go func() {
		for range 2 {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer connection.Close()
				_ = connection.SetDeadline(time.Now().Add(4 * time.Second))
				_, _ = io.WriteString(connection, "INFO {\"server_id\":\"cluster-peer\",\"version\":\"2.11.0\",\"proto\":1,\"auth_required\":true,\"headers\":false,\"max_payload\":1048576}\r\n")
				lines := bufio.NewScanner(connection)
				for lines.Scan() {
					command := lines.Text()
					switch {
					case strings.HasPrefix(command, "CONNECT "):
						var login struct {
							User string
							Pass string
						}
						err := json.Unmarshal([]byte(strings.TrimPrefix(command, "CONNECT ")), &login)
						authenticated <- err == nil && login.User == "fixture" && login.Pass == "fixture-only"
					case command == "PING":
						_, _ = io.WriteString(connection, "PONG\r\n")
					case command == "PUB fixture.loggedout 7" && lines.Scan():
						published <- lines.Text()
					}
				}
			}()
		}
	}()
	legacy, err := nats.Connect("nats://fixture:fixture-only@" + listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer legacy.Close()
	producer := &natsProducer{url: "nats://fixture:fixture-only@127.0.0.1:0", conn: legacy}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := producer.PublishLogout(ctx, "fixture.loggedout", []byte("fixture"), "event"); err != nil {
		t.Fatalf("logout could not reach the peer with its configured bootstrap unavailable: %v", err)
	}
	select {
	case payload := <-published:
		if payload != "fixture" {
			t.Fatal("the peer received the wrong payload")
		}
	default:
		t.Fatal("the bounded connection did not reach the peer")
	}
	for range 2 {
		select {
		case valid := <-authenticated:
			if !valid {
				t.Fatal("the bounded connection lost the peer's credentials")
			}
		default:
			t.Fatal("the peer did not receive both authentications")
		}
	}
}

func TestLogoutReservesTimeForTheConfiguredServer(t *testing.T) {
	peer, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	configured, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serveLegacyPeerFixture(peer, configured.Addr().String())
	urls := "nats://" + peer.Addr().String() + ",nats://" + configured.Addr().String()
	legacy, err := nats.Connect(urls, nats.DontRandomize())
	if err != nil {
		t.Fatal(err)
	}
	defer legacy.Close()
	if hasNATSEndpoint(legacy.DiscoveredServers(), "nats://"+configured.Addr().String()) {
		t.Fatal("the fallback must be known through configuration only")
	}
	go func() {
		stalled, err := peer.Accept()
		if err != nil {
			return
		}
		defer stalled.Close()
		// This new socket stalls before the INFO handshake.
		_ = stalled.SetDeadline(time.Now().Add(4 * time.Second))
		_, _ = io.Copy(io.Discard, stalled)
	}()
	checkLogoutCorePublish(t, configured, &natsProducer{url: urls, conn: legacy}, "fixture", peer.Addr().String())
}

func TestLogoutContinuesCheckingConfiguredBrokers(t *testing.T) {
	active, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer active.Close()
	sameCluster, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer sameCluster.Close()
	legacy := connectLegacyPeerFixture(t, active, sameCluster.Addr().String())
	defer legacy.Close()
	go func() {
		conn, err := active.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
		_, _ = io.Copy(io.Discard, conn)
	}()
	stalled, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer stalled.Close()
	go func() {
		conn, err := stalled.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
		_, _ = io.Copy(io.Discard, conn)
	}()
	otherAccount, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer otherAccount.Close()
	unwanted := serveLogoutCoreFixture(otherAccount)
	producer := &natsProducer{
		url: strings.Join([]string{
			"nats://" + active.Addr().String(),
			"nats://" + stalled.Addr().String(),
			"nats://" + otherAccount.Addr().String(),
			"nats://" + sameCluster.Addr().String(),
		}, ","),
		conn: legacy,
	}
	// Both servers advertise the same cluster name, but only one was
	// discovered through the active server.
	checkLogoutCorePublish(t, slowNATSHandshakeListener{Listener: sameCluster}, producer, "fixture", active.Addr().String())
	select {
	case <-unwanted:
		t.Fatal("the unrelated account received the logout")
	default:
	}
}

func TestLogoutRejectsStalePeerDiscoveryAfterFailover(t *testing.T) {
	oldPeer, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer oldPeer.Close()
	serveLogoutCoreFixture(oldPeer, "old-peer", "127.0.0.1:3001")
	oldURL := "nats://" + oldPeer.Addr().String()
	active := natsPeer{
		endpoint: "nats://127.0.0.1:3002", serverID: "new-active",
		discovered: []string{oldURL},
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	err = withNATSConnection(ctx, oldURL, nil, func(conn *nats.Conn) error {
		if active.sameRoute(conn) {
			t.Error("the stale peer was accepted after changing routes")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestLogoutRecoversWhenBrokersAreUnavailableAtStartup(t *testing.T) {
	reserved, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := reserved.Addr().String()
	reserved.Close()
	publisher := NewNatsProducer("nats://"+address+",nats://127.0.0.1:0", false, nil, nil).(*natsProducer)
	if publisher.conn == nil {
		t.Fatal("producer abandoned the configured routes after startup")
	}
	defer publisher.conn.Close()
	listener, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ordinary := serveLogoutCoreFixture(listener)
	bounded := serveLogoutCoreFixture(listener)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for !publisher.conn.IsConnected() {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal("ordinary NATS connection did not recover")
		}
	}
	if err := publisher.PublishLogout(ctx, "fixture.loggedout", []byte("fixture"), "event"); err != nil {
		t.Fatalf("logout delivery did not recover: %v", err)
	}
	var accepted bool
	select {
	case accepted = <-ordinary:
	case accepted = <-bounded:
	default:
		t.Fatal("the recovered route did not receive the logout")
	}
	if !accepted {
		t.Fatal("the recovered route got the wrong logout")
	}
}

func TestLogoutKeepsDistinctCredentialsOnTheSameEndpoint(t *testing.T) {
	active := natsPeer{endpoint: "nats://old:fixture@127.0.0.1:4222"}
	configured := "old:fixture@127.0.0.1:4222/,nats://new:fixture@127.0.0.1:4222"
	targets := natsFallback(configured, active, nil)
	if len(targets) != 1 || targets[0].url != "nats://new:fixture@127.0.0.1:4222" {
		t.Fatal("the previously configured alternate login was discarded")
	}
}

func TestLogoutRecoversClosedOrdinaryConnection(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	legacy := connectLegacyPeerFixture(t, listener)
	legacy.Close()
	checkLogoutCorePublish(t, listener, &natsProducer{
		url: listener.Addr().String() + "/,", conn: legacy,
	})
}

func TestLogoutKeepsTheFullDeadlineForOneServer(t *testing.T) {
	for _, suffix := range []string{"", "/", ","} {
		t.Run("endpoint"+suffix, func(t *testing.T) {
			t.Parallel()
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			legacy := connectLegacyPeerFixture(t, listener)
			defer legacy.Close()
			checkLogoutCorePublish(t, slowNATSHandshakeListener{Listener: listener}, &natsProducer{
				url: listener.Addr().String() + suffix, conn: legacy,
			}, "legacy-peer")
		})
	}
}

func TestLogoutKeepsThePeerHandshakeAliveDuringFallback(t *testing.T) {
	peer, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	legacy := connectLegacyPeerFixture(t, peer)
	defer legacy.Close()
	checkLogoutCorePublish(t, slowNATSHandshakeListener{Listener: peer}, &natsProducer{
		url: "nats://127.0.0.1:0", conn: legacy,
	}, "legacy-peer")
}

func TestLogoutPrefersHealthyPeerAcrossNATSAccounts(t *testing.T) {
	peer, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	other, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	legacy := connectLegacyPeerFixture(t, peer, other.Addr().String())
	defer legacy.Close()
	wrongAccount := serveLogoutCoreFixture(other)
	checkLogoutCorePublish(t, slowNATSHandshakeListener{Listener: peer}, &natsProducer{
		url: "nats://other-account:fixture-only@" + other.Addr().String(), conn: legacy,
	}, "legacy-peer")
	select {
	case <-wrongAccount:
		t.Fatal("logout was published to a different NATS account")
	default:
	}
}

func TestLogoutRejectsAnotherAccountWhenActiveDialFails(t *testing.T) {
	peer, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	legacy := connectLegacyPeerFixture(t, peer)
	defer legacy.Close()
	go func() {
		replacement, err := peer.Accept()
		if err == nil {
			_ = replacement.Close()
		}
	}()

	other, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	published := serveLogoutCoreFixture(other)
	producer := &natsProducer{url: "nats://other-account:fixture@" + other.Addr().String(), conn: legacy}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := producer.PublishLogout(ctx, "fixture.loggedout", []byte("fixture"), "event"); err == nil {
		t.Fatal("logout was confirmed through a different account")
	}
	if !legacy.IsConnected() {
		t.Fatal("the fixture did not keep the active account connected")
	}
	select {
	case <-published:
		t.Fatal("the different account received the logout")
	default:
	}
}

func TestLogoutRecoveryDefersAnAmbiguousRoute(t *testing.T) {
	var configured []string
	var received []<-chan bool
	for range 2 {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer listener.Close()
		configured = append(configured, "nats://"+listener.Addr().String())
		received = append(received, serveLogoutCoreFixture(listener))
	}
	publisher := &natsProducer{url: strings.Join(configured, ",")}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := publisher.PublishLogout(ctx, "fixture.loggedout", []byte("fixture"), "notice"); err == nil {
		t.Fatal("recovery confirmed a logout without a verified NATS route")
	}
	for _, broker := range received {
		select {
		case <-broker:
			t.Fatal("an unverified route received the logout")
		default:
		}
	}
}

func TestLogoutFallbackFollowsConfiguredTransport(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		// The first connection probes whether this nats:// listener
		// supports TLS. It must close without a plaintext CONNECT.
		socket, err := listener.Accept()
		if err != nil {
			return
		}
		_, _ = io.WriteString(socket, "INFO {\"server_id\":\"fixture\",\"max_payload\":1048576}\r\n")
		_ = socket.SetDeadline(time.Now().Add(2 * time.Second))
		_, _ = io.Copy(io.Discard, socket)
		_ = socket.Close()
		serveLogoutCoreFixture(listener)
	}()
	producer := &natsProducer{url: "nats://" + listener.Addr().String()}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	err = producer.withBoundedConnection(ctx, natsPeer{endpoint: "nats://127.0.0.1:0", tls: &tls.Config{ServerName: "peer.fixture"}}, func(conn *nats.Conn) error {
		if conn.ConnectedUrl() != producer.url {
			t.Fatal("fallback selected an unexpected endpoint")
		}
		return conn.FlushWithContext(ctx)
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestLogoutKeepsTLSForTheSameEndpoint(t *testing.T) {
	checkLogoutRetainsTLS(t, false)
}

func TestLogoutKeepsTLSForOptionalEncryptedFallback(t *testing.T) {
	checkLogoutRetainsTLS(t, true)
}

func checkLogoutRetainsTLS(t *testing.T, distinct bool) {
	t.Helper()
	certificate := httptest.NewTLSServer(http.NotFoundHandler())
	defer certificate.Close()
	trust := x509.NewCertPool()
	trust.AddCert(certificate.Certificate())

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	encrypted := serveTLSFixture(listener, certificate.TLS, false)
	endpoint := "nats://" + listener.Addr().String()
	producer := &natsProducer{url: endpoint}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	peer := natsPeer{endpoint: endpoint, tls: &tls.Config{RootCAs: trust}}
	if distinct {
		peer.endpoint = "nats://127.0.0.1:0"
	}
	err = producer.withBoundedConnection(ctx, peer, func(*nats.Conn) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if !<-encrypted {
		t.Fatal("the replacement connection sent the NATS handshake in plaintext")
	}
}

func TestLogoutKeepsTLSAfterOrdinaryConnectionCloses(t *testing.T) {
	t.Run("nats scheme", func(t *testing.T) { checkLogoutKeepsTLSAfterClose(t, "nats://") })
	t.Run("scheme-less seed", func(t *testing.T) { checkLogoutKeepsTLSAfterClose(t, "") })
}

func checkLogoutKeepsTLSAfterClose(t *testing.T, scheme string) {
	t.Helper()
	certificate := httptest.NewTLSServer(http.NotFoundHandler())
	defer certificate.Close()
	trust := x509.NewCertPool()
	trust.AddCert(certificate.Certificate())

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	endpoint := scheme + listener.Addr().String()
	oldEncrypted := serveTLSFixture(listener, certificate.TLS, true)
	ordinary, err := nats.Connect(endpoint, func(options *nats.Options) error {
		options.TLSConfig = &tls.Config{RootCAs: trust}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	producer := &natsProducer{url: endpoint, conn: ordinary}
	producer.rememberTLS(ordinary)
	ordinary.Close()
	if ordinary.Opts.Secure {
		t.Fatal("the fixture configured TLS on the client instead of negotiating it")
	}
	if !<-oldEncrypted {
		t.Fatal("the ordinary connection did not negotiate TLS")
	}

	encrypted := serveTLSFixture(listener, certificate.TLS, false)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	err = producer.withBoundedConnection(ctx, producer.logoutPeer(), func(conn *nats.Conn) error {
		return conn.FlushWithContext(ctx)
	})
	if err != nil {
		t.Fatal(err)
	}
	if !<-encrypted {
		t.Fatal("closing the ordinary connection downgraded the replacement to plaintext")
	}
}

func TestLogoutRecoversPlaintextAfterFailedTLSReconnect(t *testing.T) {
	certificate := httptest.NewTLSServer(http.NotFoundHandler())
	defer certificate.Close()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	endpoint := "nats://" + listener.Addr().String()
	serveLogoutCoreFixture(listener)
	producer := &natsProducer{url: endpoint}
	closed := make(chan struct{})
	ordinary, err := nats.Connect(endpoint, nats.MaxReconnects(1), nats.ReconnectWait(time.Millisecond),
		nats.ReconnectHandler(producer.rememberTLS), nats.ClosedHandler(func(*nats.Conn) { close(closed) }))
	if err != nil {
		t.Fatal(err)
	}
	defer ordinary.Close()
	producer.conn = ordinary
	producer.rememberTLS(ordinary)
	rejected := serveTLSFixture(listener, certificate.TLS, true)
	if err := ordinary.ForceReconnect(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("the ordinary connection did not close after the failed handshake")
	}
	select {
	case usedTLS := <-rejected:
		if !usedTLS {
			t.Fatal("the broker did not induce the failed TLS reconnect")
		}
	default:
		t.Fatal("the broker did not receive the attempted TLS handshake")
	}
	checkLogoutCorePublish(t, listener, producer)
}

func TestLogoutUsesVerifiedTLSNameOfDiscoveredPeerWithMultipleSeeds(t *testing.T) {
	for _, scheme := range []string{"tls", "nats"} {
		t.Run(scheme, func(t *testing.T) {
			checkDiscoveredPeerTLSName(t, scheme)
		})
	}
}

func checkDiscoveredPeerTLSName(t *testing.T, scheme string) {
	t.Helper()
	serverTLS, certificate := dnsOnlyTLSFixture(t)
	trust := x509.NewCertPool()
	trust.AddCert(certificate)

	seed, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer seed.Close()
	discovered, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer discovered.Close()
	serveTLSFixture(seed, serverTLS, true, discovered.Addr().String())
	producer := &natsProducer{url: scheme + "://localhost:" + strconv.Itoa(seed.Addr().(*net.TCPAddr).Port) + "," + scheme + "://127.0.0.1:0"}
	err = producer.connect(nats.DontRandomize(), nats.ReconnectWait(time.Millisecond),
		func(options *nats.Options) error {
			options.TLSConfig = &tls.Config{RootCAs: trust}
			return nil
		})
	if err != nil {
		t.Fatal(err)
	}
	ordinary := producer.conn
	defer ordinary.Close()
	if !ordinary.IsConnected() {
		t.Fatal("ordinary connection did not reach the first TLS seed")
	}
	serveTLSFixture(discovered, serverTLS, true)
	reconnectToTLSFixture(t, ordinary, seed, discovered)

	serveTLSFixture(discovered, serverTLS, true)
	verifiedName := producer.verifiedServerName.Swap(nil)
	ctxWithoutName, cancelWithoutName := context.WithTimeout(t.Context(), time.Second)
	defer cancelWithoutName()
	if err := producer.PublishLogout(ctxWithoutName, "fixture.logout", []byte("test"), "fixture"); err == nil {
		t.Fatal("certificate without an IP SAN was accepted without the verified hostname")
	}
	producer.verifiedServerName.Store(verifiedName)
	checkLogoutWithDiscoveredTLSName(t, producer, discovered, serverTLS)
}

func dnsOnlyTLSFixture(t *testing.T) (*tls.Config, *x509.Certificate) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), DNSNames: []string{"localhost"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	certificate, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}}, certificate
}

func reconnectToTLSFixture(t *testing.T, ordinary *nats.Conn, seed, discovered net.Listener) {
	t.Helper()
	reconnected := ordinary.StatusChanged(nats.CONNECTED)
	_ = seed.Close()
	if err := ordinary.ForceReconnect(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-reconnected:
	case <-time.After(4 * time.Second):
		t.Fatal("ordinary connection did not reach the discovered TLS peer")
	}
	if current, err := parseNATSEndpoint(ordinary.ConnectedUrl()); err != nil || current.Port() != strconv.Itoa(discovered.Addr().(*net.TCPAddr).Port) {
		t.Fatal("ordinary connection did not fail over to the discovered peer")
	}
}

func checkLogoutWithDiscoveredTLSName(t *testing.T, producer *natsProducer, discovered net.Listener, serverTLS *tls.Config) {
	t.Helper()
	serveTLSFixture(discovered, serverTLS, true)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := producer.PublishLogout(ctx, "fixture.logout", []byte("test"), "fixture"); err != nil {
		t.Fatalf("logout publisher did not reuse the verified hostname: %v", err)
	}
}

func TestLogoutUsesVerifiedTLSNameOfPeerDiscoveredThroughSingleSeed(t *testing.T) {
	ip := httptest.NewTLSServer(http.NotFoundHandler())
	defer ip.Close()
	dnsTLS, dnsCertificate := dnsOnlyTLSFixture(t)
	trust := x509.NewCertPool()
	trust.AddCert(ip.Certificate())
	trust.AddCert(dnsCertificate)
	var listeners []net.Listener
	for range 3 {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = listener.Close() })
		listeners = append(listeners, listener)
	}
	seed, named, discovered := listeners[0], listeners[1], listeners[2]
	serveTLSFixture(seed, ip.TLS, true, net.JoinHostPort("localhost", strconv.Itoa(named.Addr().(*net.TCPAddr).Port)))
	producer := &natsProducer{url: "tls://" + seed.Addr().String()}
	if err := producer.connect(nats.DontRandomize(), nats.ReconnectWait(time.Millisecond), func(options *nats.Options) error {
		options.TLSConfig = &tls.Config{RootCAs: trust}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	defer producer.conn.Close()
	serveTLSFixture(named, dnsTLS, true, discovered.Addr().String())
	reconnectToTLSFixture(t, producer.conn, seed, named)
	serveTLSFixture(discovered, dnsTLS, true)
	reconnectToTLSFixture(t, producer.conn, named, discovered)
	checkLogoutWithDiscoveredTLSName(t, producer, discovered, dnsTLS)
}

func TestMultiSeedObserverDoesNotForceTLSOnPlaintextBroker(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	encrypted := serveTLSFixture(listener, &tls.Config{}, false)
	producer := &natsProducer{url: "nats://" + listener.Addr().String() + ",nats://127.0.0.1:0"}
	conn, err := nats.Connect(producer.url, nats.DontRandomize(), producer.observeTLS)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if <-encrypted {
		t.Fatal("the observer forced TLS on a plaintext connection")
	}
}

func TestMultiSeedObserverKeepsPlaintextWebSocket(t *testing.T) {
	upgrader := websocket.Upgrader{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.SetReadDeadline(time.Now().Add(time.Second))
		info := "INFO {\"server_id\":\"fixture\",\"proto\":1,\"max_payload\":1024}\r\n"
		if err := conn.WriteMessage(websocket.BinaryMessage, []byte(info)); err != nil {
			return
		}
		for {
			_, message, err := conn.ReadMessage()
			if err != nil {
				return
			}
			if strings.Contains(string(message), "PING\r\n") {
				if err := conn.WriteMessage(websocket.BinaryMessage, []byte("PONG\r\n")); err != nil {
					return
				}
			}
		}
	}))
	defer server.Close()

	producer := &natsProducer{url: "ws" + strings.TrimPrefix(server.URL, "http") + ",ws://127.0.0.1:0"}
	conn, err := nats.Connect(producer.url, nats.DontRandomize(), nats.Timeout(time.Second), producer.observeTLS)
	if err != nil {
		t.Fatalf("the plaintext WebSocket should still connect: %v", err)
	}
	conn.Close()
}

func serveTLSFixture(listener net.Listener, certificate *tls.Config, required bool, discovered ...string) <-chan bool {
	encrypted := make(chan bool, 1)
	go func() {
		socket, err := listener.Accept()
		if err != nil {
			return
		}
		defer socket.Close()
		_ = socket.SetDeadline(time.Now().Add(2 * time.Second))
		info := map[string]any{"server_id": "fixture", "proto": 1, "max_payload": 1024, "tls_available": true, "tls_required": required}
		if len(discovered) > 0 {
			info["connect_urls"] = discovered
		}
		encoded, _ := json.Marshal(info)
		_, _ = io.WriteString(socket, "INFO "+string(encoded)+"\r\n")
		input := bufio.NewReader(socket)
		firstByte, err := input.Peek(1)
		if err != nil {
			return
		}
		encrypted <- firstByte[0] == 0x16 // TLS handshake record.
		stream := net.Conn(&pendingNATSInput{Conn: socket, reader: input})
		if firstByte[0] == 0x16 {
			stream = tls.Server(stream, certificate)
		}
		lines := bufio.NewScanner(stream)
		for lines.Scan() {
			if lines.Text() == "PING" {
				_, _ = io.WriteString(stream, "PONG\r\n")
			}
		}
	}()
	return encrypted
}

type pendingNATSInput struct {
	net.Conn
	reader *bufio.Reader
}

func (conn *pendingNATSInput) Read(out []byte) (int, error) {
	return conn.reader.Read(out)
}

type slowNATSHandshakeListener struct{ net.Listener }

func (listener slowNATSHandshakeListener) Accept() (net.Conn, error) {
	conn, err := listener.Listener.Accept()
	if err == nil {
		time.Sleep(1200 * time.Millisecond)
	}
	return conn, err
}

func connectLegacyPeerFixture(t *testing.T, peer net.Listener, advertised ...string) *nats.Conn {
	t.Helper()
	serveLegacyPeerFixture(peer, advertised...)
	legacy, err := nats.Connect("nats://" + peer.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	return legacy
}

func serveLegacyPeerFixture(peer net.Listener, advertised ...string) {
	go func() {
		legacy, err := peer.Accept()
		if err != nil {
			return
		}
		defer legacy.Close()
		_ = legacy.SetDeadline(time.Now().Add(4 * time.Second))
		info, _ := json.Marshal(map[string]any{
			"server_id": "legacy-peer", "cluster": "fixture-cluster", "version": "2.11.0",
			"proto": 1, "max_payload": 1048576, "connect_urls": advertised,
		})
		_, _ = io.WriteString(legacy, "INFO "+string(info)+"\r\n")
		lines := bufio.NewScanner(legacy)
		for lines.Scan() {
			if lines.Text() == "PING" {
				_, _ = io.WriteString(legacy, "PONG\r\n")
			}
		}
	}()
}

func checkLogoutCorePublish(t *testing.T, listener net.Listener, producer *natsProducer, serverInfo ...string) {
	t.Helper()
	defer listener.Close()
	published := serveLogoutCoreFixture(listener, serverInfo...)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := producer.PublishLogout(ctx, "fixture.loggedout", []byte("fixture"), "event"); err != nil {
		t.Fatal(err)
	}
	select {
	case accepted := <-published:
		if !accepted {
			t.Fatal("logout did not use the expected headerless PUB")
		}
	default:
		t.Fatal("logout was confirmed before receiving PUB")
	}
}

func serveLogoutCoreFixture(listener net.Listener, serverInfo ...string) <-chan bool {
	id := "fixture"
	var advertised []string
	if len(serverInfo) != 0 {
		id = serverInfo[0]
		advertised = serverInfo[1:]
	}
	published := make(chan bool, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
		info, _ := json.Marshal(map[string]any{
			"server_id": id, "cluster": "fixture-cluster", "version": "2.1.9",
			"proto": 1, "headers": false, "max_payload": 1048576, "connect_urls": advertised,
		})
		_, _ = io.WriteString(conn, "INFO "+string(info)+"\r\n")
		lines := bufio.NewScanner(conn)
		for lines.Scan() {
			command := lines.Text()
			switch {
			case command == "PING":
				if _, err := io.WriteString(conn, "PONG\r\n"); err != nil {
					return
				}
			case strings.HasPrefix(command, "PUB "):
				published <- command == "PUB fixture.loggedout 7" && lines.Scan() && lines.Text() == "fixture"
			}
		}
	}()
	return published
}

func TestHistoryConnectionCancellationInterruptsHandshake(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	peer := make(chan net.Conn, 1)
	go func() {
		connection, _ := listener.Accept()
		peer <- connection
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	publisher := natsProducer{url: "nats://" + listener.Addr().String()}
	done := make(chan error, 1)
	go func() { done <- publisher.PublishHistory(ctx, "historysync", []byte("fixture"), "message") }()
	select {
	case connection := <-peer:
		if connection == nil {
			t.Fatal("the fixture never accepted the TCP connection")
		}
		defer connection.Close()
	case <-time.After(time.Second):
		t.Fatal("history publisher never started a handshake")
	}
	// The peer intentionally sends no INFO frame.
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a cancelled handshake confirmed history publication")
		}
	case <-time.After(time.Second):
		t.Fatal("a cancelled NATS handshake still held the worker")
	}
}

func TestHistoryUsesDedicatedConnection(t *testing.T) {
	target := os.Getenv("EVOLUTION_QR_TEST_NATS_URL")
	if target == "" {
		t.Skip("set the disposable NATS URL on loopback")
	}
	parsed, err := url.Parse(target)
	if err != nil || parsed.Hostname() != "127.0.0.1" || parsed.Port() == "" {
		t.Fatal("NATS fixture requires a disposable loopback listener")
	}
	legacy, err := nats.Connect(target)
	if err != nil {
		t.Fatal(err)
	}
	defer legacy.Close()
	js, err := legacy.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	stream := "dedicated-" + uuid.NewString()
	subject := stream + ".historysync"
	if _, err := js.AddStream(&nats.StreamConfig{Name: stream, Subjects: []string{subject}}); err != nil {
		t.Fatal(err)
	}
	// Open a new connection to the active peer with an unreachable seed
	// and with the implicit default endpoint.
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	before := legacy.Stats().OutMsgs
	for _, seed := range []string{"nats://127.0.0.1:0", ""} {
		publisher := natsProducer{url: seed, conn: legacy}
		if err := publisher.ValidateHistory(ctx, subject); err != nil {
			t.Fatalf("history validation could not reach the active peer with seed %q: %v", seed, err)
		}
		if err := publisher.PublishHistory(ctx, subject, []byte("fixture"), "history-"+seed); err != nil {
			t.Fatalf("history could not reach the active peer with seed %q: %v", seed, err)
		}
	}
	if legacy.Stats().OutMsgs != before {
		t.Fatal("history used the shared reconnecting connection")
	}
	info, err := js.StreamInfo(stream, nats.Context(ctx))
	if err != nil || info.State.Msgs != 2 {
		t.Fatalf("the active peer did not receive history: %v", err)
	}
}

func TestHistoryRejectsAStreamOnADifferentBroker(t *testing.T) {
	target := os.Getenv("EVOLUTION_QR_TEST_NATS_URL")
	if target == "" {
		t.Skip("set the disposable NATS URL on loopback")
	}
	parsed, err := url.Parse(target)
	if err != nil || parsed.Hostname() != "127.0.0.1" || parsed.Port() == "" {
		t.Fatal("NATS fixture requires a disposable loopback listener")
	}
	fixture, err := nats.Connect(target)
	if err != nil {
		t.Fatal(err)
	}
	defer fixture.Close()
	js, err := fixture.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	stream := "foreign-" + uuid.NewString()
	subject := stream + ".historysync"
	if _, err := js.AddStream(&nats.StreamConfig{Name: stream, Subjects: []string{subject}}); err != nil {
		t.Fatal(err)
	}
	defer js.DeleteStream(stream)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	active := connectLegacyPeerFixture(t, listener)
	defer active.Close()
	listener.Close()
	publisher := &natsProducer{url: target, conn: active}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := publisher.PublishHistory(ctx, subject, []byte("fixture"), "history"); err == nil {
		t.Error("history was confirmed by an unrelated broker")
	}
	if err := publisher.ValidateHistory(ctx, subject); err == nil {
		t.Error("history validation accepted an unrelated broker")
	}
	if info, err := js.StreamInfo(stream, nats.Context(ctx)); err != nil || info.State.Msgs != 0 {
		t.Fatalf("an unrelated broker received history: %v", err)
	}
}
