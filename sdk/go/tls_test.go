package ironbus

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ELares/IronBus/sdk/go/internal/wire"
)

// authority signs certificates for a test.
type authority struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func newKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("make a key: %v", err)
	}
	return key
}

func newAuthority(t *testing.T) *authority {
	t.Helper()
	key := newKey(t)
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("make a CA: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("read the CA: %v", err)
	}
	return &authority{cert: cert, key: key}
}

// pool is what somebody who trusts the authority puts into RootCAs.
func (a *authority) pool() *x509.CertPool {
	pool := x509.NewCertPool()
	pool.AddCert(a.cert)
	return pool
}

func (a *authority) sign(t *testing.T, template *x509.Certificate) tls.Certificate {
	t.Helper()
	key := newKey(t)
	template.SerialNumber = big.NewInt(2)
	template.NotBefore = time.Now().Add(-time.Hour)
	template.NotAfter = time.Now().Add(time.Hour)
	der, err := x509.CreateCertificate(rand.Reader, template, a.cert, &key.PublicKey, a.key)
	if err != nil {
		t.Fatalf("sign a certificate: %v", err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// forBroker is a certificate for the address of the tests, and for a name.
func (a *authority) forBroker(t *testing.T) tls.Certificate {
	return a.sign(t, &x509.Certificate{
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
		DNSNames:    []string{"broker.example"},
	})
}

const clientName = "spiffe://ironbus/go-client"

func (a *authority) forClient(t *testing.T) tls.Certificate {
	name, err := url.Parse(clientName)
	if err != nil {
		t.Fatal(err)
	}
	return a.sign(t, &x509.Certificate{URIs: []*url.URL{name}})
}

// login is what a client has sent to a broker of these tests.
type login struct {
	connect []byte
	peers   []*x509.Certificate
}

// startTLSBroker answers a Connect, and then each request with a Pong.
func startTLSBroker(t *testing.T, config *tls.Config) (string, <-chan login) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	logins := make(chan login, 1)
	go func() {
		for {
			tcp, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				conn := tls.Server(tcp, config)
				defer conn.Close()
				_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
				for reply := byte(wire.TagInfo); ; reply = wire.TagPong {
					var size [4]byte
					if _, err := io.ReadFull(conn, size[:]); err != nil {
						return
					}
					frame := make([]byte, binary.LittleEndian.Uint32(size[:]))
					if _, err := io.ReadFull(conn, frame); err != nil {
						return
					}
					if reply == wire.TagInfo {
						logins <- login{connect: frame[1:], peers: conn.ConnectionState().PeerCertificates}
					}
					answer, _ := wire.AppendFrame(nil, reply, nil)
					if _, err := conn.Write(answer); err != nil {
						return
					}
				}
			}()
		}
	}()
	return listener.Addr().String(), logins
}

// TestTLSChecksTheBroker makes sure that nothing gets to a broker, not even a
// login, before it has shown a certificate that the client trusts.
func TestTLSChecksTheBroker(t *testing.T) {
	ca := newAuthority(t)
	addr, logins := startTLSBroker(t, &tls.Config{Certificates: []tls.Certificate{ca.forBroker(t)}})
	refused := errors.New("refused by the check")
	check := func(err error) func(tls.ConnectionState) error {
		return func(tls.ConnectionState) error { return err }
	}
	isUnknown := func(err error) bool {
		var unknown x509.UnknownAuthorityError
		return errors.As(err, &unknown)
	}
	isOther := func(err error) bool {
		var other x509.HostnameError
		return errors.As(err, &other)
	}
	is := func(want error) func(error) bool {
		return func(err error) bool { return errors.Is(err, want) }
	}
	for name, tc := range map[string]struct {
		config *tls.Config
		fails  func(error) bool
	}{
		"address":         {&tls.Config{RootCAs: ca.pool()}, nil},
		"name":            {&tls.Config{RootCAs: ca.pool(), ServerName: "broker.example"}, nil},
		"other name":      {&tls.Config{RootCAs: ca.pool(), ServerName: "other.example"}, isOther},
		"other authority": {&tls.Config{RootCAs: newAuthority(t).pool()}, isUnknown},
		"nobody":          {&tls.Config{RootCAs: x509.NewCertPool()}, isUnknown},
		"own check":       {&tls.Config{InsecureSkipVerify: true, VerifyConnection: check(nil)}, nil},
		"own check fails": {&tls.Config{InsecureSkipVerify: true, VerifyConnection: check(refused)}, is(refused)},
		"no check":        {&tls.Config{InsecureSkipVerify: true}, is(ErrUnverified)},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			token, err := Bearer("secret")
			if err != nil {
				t.Fatal(err)
			}
			client, err := Connect(ctx, Config{Addr: addr, Credential: token, TLS: tc.config})
			if tc.fails != nil {
				if err == nil || !tc.fails(err) {
					t.Fatalf("connect: %v", err)
				}
				// The broker would have noticed before the client gave up.
				if len(logins) > 0 {
					t.Fatal("the broker has got the login")
				}
				return
			}
			if err != nil {
				t.Fatalf("connect: %v", err)
			}
			defer client.Close()
			if got := <-logins; !bytes.Contains(got.connect, []byte("secret")) {
				t.Fatalf("the broker has not got the login: %q", got.connect)
			}
			if err := client.Ping(ctx); err != nil {
				t.Fatalf("ping: %v", err)
			}
			if version := client.conn.(*tls.Conn).ConnectionState().Version; version != tls.VersionTLS13 {
				t.Fatalf("TLS version %x", version)
			}
		})
	}
}

// TestTLSIsNeverOlder makes sure that nobody can talk the client into an older
// version, and that it leaves the caller's settings alone.
func TestTLSIsNeverOlder(t *testing.T) {
	ca := newAuthority(t)
	addr, _ := startTLSBroker(t, &tls.Config{
		Certificates: []tls.Certificate{ca.forBroker(t)},
		MaxVersion:   tls.VersionTLS12,
	})
	config := &tls.Config{RootCAs: ca.pool(), MinVersion: tls.VersionTLS12}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := Connect(ctx, Config{Addr: addr, TLS: config}); err == nil || !strings.Contains(err.Error(), "version") {
		t.Fatalf("connect: %v", err)
	}
	if config.MinVersion != tls.VersionTLS12 {
		t.Fatal("the caller's settings have changed")
	}
}

// TestClientCertificateLogin makes sure that the client shows its certificate,
// and says that it logs in with it.
func TestClientCertificateLogin(t *testing.T) {
	ca := newAuthority(t)
	addr, logins := startTLSBroker(t, &tls.Config{
		Certificates: []tls.Certificate{ca.forBroker(t)},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    ca.pool(),
	})
	certificate := ca.forClient(t)
	get := func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &certificate, nil }
	for name, config := range map[string]*tls.Config{
		"certificate": {RootCAs: ca.pool(), Certificates: []tls.Certificate{certificate}},
		"function":    {RootCAs: ca.pool(), GetClientCertificate: get},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			client, err := Connect(ctx, Config{Addr: addr, Credential: ClientCertificate(), TLS: config})
			if err != nil {
				t.Fatalf("connect: %v", err)
			}
			defer client.Close()
			got := <-logins
			mechanism, material, err := wire.ParseConnectAuth(got.connect)
			if err != nil || mechanism != wire.AuthMechanismMtls || len(material) != 0 {
				t.Fatalf("login: %d %q %v", mechanism, material, err)
			}
			if len(got.peers) != 1 || got.peers[0].URIs[0].String() != clientName {
				t.Fatalf("certificates: %v", got.peers)
			}
		})
	}
	// These would only hear from the broker that something is wrong.
	for _, config := range []*tls.Config{nil, {RootCAs: ca.pool()}} {
		_, err := Connect(context.Background(), Config{Addr: addr, Credential: ClientCertificate(), TLS: config})
		if !errors.Is(err, ErrNoClientCertificate) {
			t.Fatalf("connect without a certificate: %v", err)
		}
	}
}

// TestLiveTLS logs in to a real broker with a certificate. A build without TLS
// skips it, except in CI.
func TestLiveTLS(t *testing.T) {
	ca := newAuthority(t)
	dir := t.TempDir()
	write := func(name string, content []byte) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, content, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	encode := func(kind string, der []byte) []byte {
		return pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der})
	}
	server := ca.forBroker(t)
	key, err := x509.MarshalPKCS8PrivateKey(server.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	flags := []string{
		"--tls-cert", write("server.pem", encode("CERTIFICATE", server.Certificate[0])),
		"--tls-key", write("server.key", encode("PRIVATE KEY", key)),
		"--tls-client-ca", write("ca.pem", encode("CERTIFICATE", ca.cert.Raw)),
		"--auth-config", write("users.toml", []byte(fmt.Sprintf(
			"[[identity]]\nname = \"go\"\nscopes = [\"publish\", \"subscribe\"]\nmtls_san = [%q]\n", clientName))),
	}
	check := append([]string{"serve", "--check-only", "--data-dir", t.TempDir()}, flags...)
	if out, err := exec.Command(brokerBinary(t), check...).CombinedOutput(); err != nil {
		if os.Getenv("CI") != "" {
			t.Fatalf("the broker refuses to start: %s", out)
		}
		t.Skipf("the broker needs a build with --features tls: %s", out)
	}
	addr := startBroker(t, flags...)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	client, err := Connect(ctx, Config{
		Addr:       addr,
		Credential: ClientCertificate(),
		TLS:        &tls.Config{RootCAs: ca.pool(), Certificates: []tls.Certificate{ca.forClient(t)}},
	})
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Close()
	// More than the buffers between the two can hold.
	window := make([]*Message, 64)
	for i := range window {
		window[i] = &Message{Payload: bytes.Repeat([]byte{byte(i)}, 100_000)}
	}
	if _, err := client.ProduceWindow(ctx, window); err != nil {
		t.Fatalf("produce: %v", err)
	}
	if err := client.Subscribe(ctx, "workers"); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	for i, message := range fetchAll(t, ctx, client, len(window)) {
		if !bytes.Equal(message.Payload, window[i].Payload) {
			t.Fatalf("message %d is not what was sent", i)
		}
	}

	// Without a certificate, the broker does not even hear the login.
	if _, err := Connect(ctx, Config{Addr: addr, TLS: &tls.Config{RootCAs: ca.pool()}}); err == nil {
		t.Fatal("the broker has let in a client without a certificate")
	}
}
