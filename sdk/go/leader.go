package ironbus

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"time"
)

// Only one node of a cluster runs the broker. Each of the others tells a
// client that connects where the leader is.

const (
	// leaderTime is how long Connect looks for the leader, if its context does
	// not say it.
	leaderTime = 10 * time.Second
	// firstPause is how long it waits before it asks all nodes again. This
	// doubles each time, up to longestPause.
	firstPause   = 100 * time.Millisecond
	longestPause = 500 * time.Millisecond
	// dialTime is how long a node can take to accept a connection, if there is
	// something else to try after it. A machine that is gone gives no answer at
	// all, and the other nodes only find out after a while that it does not lead
	// any more.
	dialTime = 2 * time.Second
)

// answerTime is how long a node can take to answer the first request, if there
// is something else to try after it. This does not take long, but many clients
// come at the same time if there is a new leader.
var answerTime = 10 * time.Second

// findLeader connects to the first of the addresses in Config.Addr that
// accepts. If this is a node of a cluster that does not lead, it goes on to the
// leader. If there is none at the moment, it asks all of them again. If there
// are several addresses, it also does that if a node ends the connection.
func (cfg *Config) findLeader(ctx context.Context, connectBody []byte) (*Client, error) {
	addrs := strings.Split(cfg.Addr, ",")
	if cfg.Addr == "" {
		addrs = []string{DefaultAddr}
	}
	end := time.Now().Add(leaderTime)
	isCluster := false
	for pause := firstPause; ; pause = min(2*pause, longestPause) {
		var last error
		for i, addr := range addrs {
			isLast := i == len(addrs)-1 && !isCluster
			c, err := cfg.open(ctx, isLast, strings.TrimSpace(addr), connectBody)
			if err == nil {
				return c, nil
			}
			var notLeader *NotLeaderError
			if errors.As(err, &notLeader) {
				isCluster = true
				// Only once. Two nodes that do not know the latest could send the
				// client back and forth, without a pause.
				if leader := notLeader.LeaderHint; leader != "" {
					c, err = cfg.open(ctx, false, leader, connectBody)
					if err == nil {
						return c, nil
					}
				}
			}
			if !canGoOn(err) {
				return nil, err
			}
			// All nodes can close their connections at the same moment.
			if len(addrs) > 1 && wasConnected(err) {
				isCluster = true
			}
			last = err
		}
		_, hasDeadline := ctx.Deadline()
		if !isCluster || (!hasDeadline && time.Now().After(end)) {
			return nil, last
		}
		select {
		case <-ctx.Done():
			return nil, last
		case <-time.After(pause):
		}
	}
}

// canGoOn returns whether another address could help after this error.
func canGoOn(err error) bool {
	var notLeader *NotLeaderError
	var dial *dialError
	var network net.Error
	// A node also closes its connections when it begins or stops to lead.
	return errors.As(err, &notLeader) || errors.As(err, &dial) ||
		errors.As(err, &network) || wasConnected(err)
}

// wasConnected returns whether there was a connection, and the other side has
// ended it.
func wasConnected(err error) bool {
	var op *net.OpError
	if errors.As(err, &op) {
		return op.Op != "dial" && !op.Timeout()
	}
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

// dialError is an address to which there is no connection.
type dialError struct {
	addr string
	err  error
}

func (e *dialError) Error() string {
	return fmt.Sprintf("ironbus: dial %s: %v", e.addr, e.err)
}

func (e *dialError) Unwrap() error { return e.err }

// open connects to addr and says hello there. If this is not the last address
// to try, the node must not take too long.
func (cfg *Config) open(ctx context.Context, isLast bool, addr string, connectBody []byte) (*Client, error) {
	var d net.Dialer
	if !isLast {
		d.Timeout = dialTime
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, dialTime+answerTime)
		defer cancel()
	}
	conn, err := cfg.dial(ctx, d, addr)
	if err != nil {
		return nil, &dialError{addr: addr, err: err}
	}
	c := &Client{conn: conn}
	if err := c.sayHello(ctx, connectBody); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return c, nil
}
