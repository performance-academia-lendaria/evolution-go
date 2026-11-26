package webhook_producer

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptrace"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/net/http2"
)

func TestLogoutHTTP2SettingsAckPrecedesRequestWrites(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	cert := &x509.Certificate{
		SerialNumber: big.NewInt(1), DNSNames: []string{"fixture.test"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	root, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(root)
	plainClient, plainServer := net.Pipe()
	defer plainClient.Close()
	defer plainServer.Close()
	server := tls.Server(plainServer, &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}, NextProtos: []string{"h2"}})
	gotConn, acked := make(chan struct{}), make(chan struct{})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var ackCountedAsRequest atomic.Bool
	var readyWrites atomic.Int32
	serverDone := make(chan error, 1)
	go func() {
		defer plainServer.Close()
		run := func() error {
			fr := http2.NewFramer(server, server)
			preface := make([]byte, len(http2.ClientPreface))
			if _, e := io.ReadFull(server, preface); e != nil {
				return e
			}
			for range 2 {
				if _, e := fr.ReadFrame(); e != nil {
					return e
				}
			}
			select {
			case <-gotConn:
			case <-ctx.Done():
				return ctx.Err()
			}
			if e := fr.WriteSettings(); e != nil {
				return e
			}
			frame, e := fr.ReadFrame()
			if e != nil {
				return e
			}
			if sf, ok := frame.(*http2.SettingsFrame); !ok || !sf.IsAck() {
				return errors.New("expected settings ACK before the request")
			}
			ackCountedAsRequest.Store(readyWrites.Load() > 0)
			close(acked)
			frame, e = fr.ReadFrame()
			if e != nil {
				return e
			}
			if _, ok := frame.(*http2.HeadersFrame); !ok || readyWrites.Load() == 0 {
				return errors.New("expected the request headers to be classified as a request write")
			}
			return nil
		}
		serverDone <- run()
	}()
	// Hold the request at GotConn until the HTTP/2 read loop has responded to the peer's SETTINGS.
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) {
		close(gotConn)
		select {
		case <-acked:
		case <-ctx.Done():
		}
	}})
	base := http.DefaultTransport
	http.DefaultTransport = &http.Transport{
		DialContext:       func(context.Context, string, string) (net.Conn, error) { return plainClient, nil },
		ForceAttemptHTTP2: true, TLSClientConfig: &tls.Config{RootCAs: roots},
	}
	defer func() { http.DefaultTransport = base }()
	p := &webhookProducer{}
	_ = p.DeliverLogoutWithRequestFence(ctx, []byte("payload"), "https://fixture.test/", "event", func(requestWrite bool, send func() error) error {
		if requestWrite {
			readyWrites.Add(1)
		}
		return send()
	})
	if err := <-serverDone; err != nil {
		t.Fatal(err)
	}
	if ackCountedAsRequest.Load() {
		t.Fatal("SETTINGS ACK was classified as a request write before the POST was started")
	}
}
