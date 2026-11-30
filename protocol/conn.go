package protocol

import (
	"bufio"
	"fmt"
	"net"
	"sync/atomic"
	"time"
)

type Conn struct {
	buffer   *bufio.Reader
	conn     net.Conn
	clientID string
	idgen    int32
	versions atomic.Value // map[ApiKey]VersionRange
}

func NewConn(conn net.Conn, clientID string) *Conn {
	return &Conn{
		buffer:   bufio.NewReader(conn),
		conn:     conn,
		clientID: clientID,
	}
}

func (c *Conn) String() string {
	return fmt.Sprintf("kafka://%s@%s->%s", c.clientID, c.LocalAddr(), c.RemoteAddr())
}

func (c *Conn) Close() error {
	return c.conn.Close()
}

func (c *Conn) Discard(n int) (int, error) {
	return c.buffer.Discard(n)
}

func (c *Conn) Peek(n int) ([]byte, error) {
	return c.buffer.Peek(n)
}

func (c *Conn) Read(b []byte) (int, error) {
	return c.buffer.Read(b)
}

func (c *Conn) Write(b []byte) (int, error) {
	return c.conn.Write(b)
}

func (c *Conn) LocalAddr() net.Addr {
	return c.conn.LocalAddr()
}

func (c *Conn) RemoteAddr() net.Addr {
	return c.conn.RemoteAddr()
}

func (c *Conn) SetDeadline(t time.Time) error {
	return c.conn.SetDeadline(t)
}

func (c *Conn) SetReadDeadline(t time.Time) error {
	return c.conn.SetReadDeadline(t)
}

func (c *Conn) SetWriteDeadline(t time.Time) error {
	return c.conn.SetWriteDeadline(t)
}

// SetVersions configures the version ranges that were negotiated with the
// kafka broker for each API (see the ApiVersions API). Each request sent
// through the connection is then encoded with the highest version supported
// by both this package and the negotiated range of its API.
//
// Requests for APIs that the broker did not advertise, or whose advertised
// version range does not overlap with the versions supported by this
// package, are rejected with an error instead of being encoded with a
// version that the broker would not be able to decode.
func (c *Conn) SetVersions(versions map[ApiKey]VersionRange) {
	connVersions := make(map[ApiKey]VersionRange, len(versions))

	for k, v := range versions {
		connVersions[k] = v
	}

	c.versions.Store(connVersions)
}

func (c *Conn) RoundTrip(msg Message) (Message, error) {
	correlationID := atomic.AddInt32(&c.idgen, +1)
	versions, _ := c.versions.Load().(map[ApiKey]VersionRange)

	apiVersion, err := selectVersion(msg.ApiKey(), versions)
	if err != nil {
		return nil, err
	}

	if p, _ := msg.(PreparedMessage); p != nil {
		p.Prepare(apiVersion)
	}

	if raw, ok := msg.(RawExchanger); ok && raw.Required(versions) {
		return raw.RawExchange(c)
	}

	return RoundTrip(c, apiVersion, correlationID, c.clientID, msg)
}

// selectVersion picks the version of an API to encode a request with, given
// the version ranges negotiated with the broker.
//
// When versions is nil, the connection has not performed API version
// negotiation (for example because it is being established, or the program
// uses the connection directly without negotiating); version zero is used
// to remain compatible with brokers which predate the ApiVersions API.
func selectVersion(apiKey ApiKey, versions map[ApiKey]VersionRange) (int16, error) {
	if versions == nil {
		return 0, nil
	}

	r, ok := versions[apiKey]
	if !ok {
		return 0, fmt.Errorf("no negotiated version for %s: the broker did not advertise support for the API", apiKey)
	}

	v, ok := apiKey.SelectVersion(r.MinVersion, r.MaxVersion)
	if !ok {
		return 0, fmt.Errorf(
			"no compatible version for %s: the client supports v%d-v%d but the broker supports v%d-v%d",
			apiKey, apiKey.MinVersion(), apiKey.MaxVersion(), r.MinVersion, r.MaxVersion,
		)
	}

	return v, nil
}

var (
	_ net.Conn       = (*Conn)(nil)
	_ bufferedReader = (*Conn)(nil)
)
