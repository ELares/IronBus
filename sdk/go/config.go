package ironbus

import (
	"context"
	"crypto/tls"
	"net"

	"github.com/ELares/IronBus/sdk/go/internal/wire"
)

// DefaultAddr is the broker's default client listen address.
const DefaultAddr = "127.0.0.1:7777"

// Config configures a Connect. The zero value is usable: it dials DefaultAddr,
// requests no specific credit, and advertises the MVP capability set
// (gap markers and named-stream/subject addressing on; the Tier-S streaming
// and DeliverBatch capabilities are deliberately OFF in this SDK, so the
// server never sends a DeliverBatch frame).
type Config struct {
	// Addr is the broker address (host:port). Empty uses DefaultAddr. It can be
	// several ones with commas between them, such as those of the nodes of a
	// cluster, so that one of them can be down. Connect also asks again then if
	// a node ends the connection, because nodes do that when they begin or stop
	// to lead.
	Addr string

	// RequestedCredit is the per-consumer message credit to request in the
	// Connect handshake, or nil to defer to the server default. The server
	// negotiates min(request, server cap); see Client.NegotiatedCredit.
	RequestedCredit *uint32

	// RequestedCreditBytes is the per-consumer byte budget to request, or nil
	// to defer to the server default.
	RequestedCreditBytes *uint64

	// DefaultAckLevel is the connection-wide default produce ack level to
	// request (0 = no ack, 1 = server ack, 2 = server+client ack), or nil to
	// defer to the server default.
	DefaultAckLevel *uint8

	// NoGapMarker opts OUT of the GapMarker capability: the connection then
	// receives the legacy Truncated advisory across skipped spans. The default
	// (false) advertises gap-marker support.
	NoGapMarker bool

	// NoStreams opts OUT of the named-stream and subject addressing verbs
	// (StreamDeclare/StreamInfo/PubTo/SubTo and BindSubject/PubSubject/
	// SubSubject). The default (false) advertises them.
	NoStreams bool

	// Credential is the optional connection-scoped auth credential (see
	// Bearer, Password and ClientCertificate). The zero value sends no auth
	// section. Without TLS, everybody who can read the connection can read it.
	Credential Credential

	// TLS encrypts the connection, or nil for plain text. RootCAs says whose
	// certificates to trust (nil means those that the system trusts), and
	// ServerName is the name in the broker's certificate (empty means the host
	// in Addr). Certificates is for a broker that wants one from its clients,
	// too.
	//
	// The version is always TLS 1.3, because the broker speaks nothing older.
	// Connect returns ErrUnverified if InsecureSkipVerify is set without a
	// function that checks the certificate instead.
	TLS *tls.Config
}

// checkTLS finds settings that would only seem to be secure, or that the broker
// would refuse without saying why.
func (cfg *Config) checkTLS() error {
	if cfg.Credential.mechanism == wire.AuthMechanismMtls {
		t := cfg.TLS
		if t == nil || (len(t.Certificates) == 0 && t.GetClientCertificate == nil) {
			return ErrNoClientCertificate
		}
	}
	if t := cfg.TLS; t != nil && t.InsecureSkipVerify &&
		t.VerifyConnection == nil && t.VerifyPeerCertificate == nil {
		return ErrUnverified
	}
	return nil
}

// dial opens the connection to the broker. With TLS, the broker has shown its
// certificate when this returns. The timeout of d does not count for that.
func (cfg *Config) dial(ctx context.Context, d net.Dialer, addr string) (net.Conn, error) {
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil || cfg.TLS == nil {
		return conn, err
	}
	t := cfg.TLS.Clone()
	t.MinVersion = max(t.MinVersion, tls.VersionTLS13)
	if t.ServerName == "" {
		t.ServerName, _, _ = net.SplitHostPort(addr)
	}
	secure := tls.Client(conn, t)
	if err := secure.HandshakeContext(ctx); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return secure, nil
}
