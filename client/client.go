// Package client provides a Go client for talking to a raft-kv cluster.
//
// The interesting part isn't the wire protocol (it's the same plain text
// protocol from milestone 1) — it's that this client hides the fact that
// writes only succeed against the current leader, which node that is can
// change at any moment, and callers shouldn't have to care. Point it at
// ANY node's client address, and it transparently follows "not the
// leader, try X" redirects until it finds the right one, then remembers
// that guess for next time.
package client

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"
)

// Client talks to a raft-kv cluster over its plain-text protocol.
type Client struct {
	mu sync.Mutex

	// addrs maps each node's ID to its CLIENT address (the -client-addr
	// each server was started with, not its raft-addr).
	addrs map[string]string

	// lastLeader caches the most recent node we successfully talked to,
	// so repeated calls don't have to rediscover the leader every time.
	lastLeader string

	dialTimeout    time.Duration
	requestTimeout time.Duration
}

// New creates a Client. addrs maps each node's ID to its client address,
// e.g. {"node0": "localhost:8001", "node1": "localhost:8002", ...} — the
// same information you'd pass as -peers (plus the node's own entry) when
// starting the servers.
func New(addrs map[string]string) *Client {
	return &Client{
		addrs:          addrs,
		dialTimeout:    2 * time.Second,
		requestTimeout: 3 * time.Second,
	}
}

// Set durably writes key=value. Blocks until the write is committed
// (replicated to a majority) or returns an error.
func (c *Client) Set(key, value string) error {
	_, err := c.doWithRetry(fmt.Sprintf("SET %s %s", key, value))
	return err
}

// Delete durably removes key.
func (c *Client) Delete(key string) error {
	_, err := c.doWithRetry(fmt.Sprintf("DEL %s", key))
	return err
}

// Get reads key. found is false if the key doesn't exist. Note: reads are
// served from whichever node actually answers, which may be a follower —
// see the "eventually consistent read" note in cmd/server/main.go. For a
// benchmark or demo this is fine; a system requiring strict consistency
// on reads would need this to always route through the leader too.
func (c *Client) Get(key string) (value string, found bool, err error) {
	resp, err := c.doWithRetry(fmt.Sprintf("GET %s", key))
	if err != nil {
		return "", false, err
	}
	if resp == "NOT_FOUND" {
		return "", false, nil
	}
	if strings.HasPrefix(resp, "VALUE ") {
		return strings.TrimPrefix(resp, "VALUE "), true, nil
	}
	return "", false, fmt.Errorf("client: unexpected response %q", resp)
}

// doWithRetry sends cmd, following "not the leader" redirects and
// retrying against other nodes on connection failure, until it succeeds
// or exhausts a generous retry budget (generous on purpose: a cluster
// mid-election is a normal, temporary state, not a failure).
func (c *Client) doWithRetry(cmd string) (string, error) {
	c.mu.Lock()
	target := c.lastLeader
	c.mu.Unlock()

	tried := make(map[string]bool)
	maxAttempts := len(c.addrs)*3 + 3
	var lastErr error

	for attempt := 0; attempt < maxAttempts; attempt++ {
		addr, id := c.pickTarget(target, tried)
		if addr == "" {
			// Tried every known node this round with no luck — likely an
			// election in progress. Back off briefly and give everyone
			// another chance rather than failing immediately.
			time.Sleep(50 * time.Millisecond)
			tried = make(map[string]bool)
			target = ""
			continue
		}
		tried[id] = true

		resp, err := c.send(addr, cmd)
		if err != nil {
			lastErr = fmt.Errorf("%s: %w", id, err)
			target = ""
			continue
		}

		if strings.HasPrefix(resp, "ERR NOT_LEADER") {
			if leader := parseLeaderHint(resp); leader != "" && leader != "unknown" {
				c.mu.Lock()
				c.lastLeader = leader
				c.mu.Unlock()
				target = leader
			} else {
				target = ""
			}
			continue
		}

		if strings.HasPrefix(resp, "ERR TIMEOUT") {
			lastErr = fmt.Errorf("%s: %s", id, resp)
			target = "" // don't hammer the same possibly-struggling node
			continue
		}

		if strings.HasPrefix(resp, "ERR ") {
			return "", fmt.Errorf("client: %s", resp) // a real error, not worth retrying (e.g. bad usage)
		}

		// Success: remember this node as a good guess for next time.
		c.mu.Lock()
		c.lastLeader = id
		c.mu.Unlock()
		return resp, nil
	}

	if lastErr == nil {
		lastErr = fmt.Errorf("exhausted retries with no successful response")
	}
	return "", fmt.Errorf("client: %w", lastErr)
}

// pickTarget returns the address/ID to try next: prefer target if it's
// valid and untried, otherwise any untried known node.
func (c *Client) pickTarget(target string, tried map[string]bool) (addr, id string) {
	if target != "" && !tried[target] {
		if a, ok := c.addrs[target]; ok {
			return a, target
		}
	}
	for nodeID, a := range c.addrs {
		if !tried[nodeID] {
			return a, nodeID
		}
	}
	return "", ""
}

// send opens a fresh TCP connection, sends one command, and reads one
// line of response. The protocol is simple enough that a connection per
// request is fine at this project's scale; a v2 optimizing for
// throughput would keep persistent connections per node instead.
func (c *Client) send(addr, cmd string) (string, error) {
	conn, err := net.DialTimeout("tcp", addr, c.dialTimeout)
	if err != nil {
		return "", err
	}
	defer conn.Close()

	if err := conn.SetDeadline(time.Now().Add(c.requestTimeout)); err != nil {
		return "", err
	}
	if _, err := fmt.Fprintln(conn, cmd); err != nil {
		return "", err
	}

	line, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(line), nil
}

// parseLeaderHint extracts the leader ID from a response like
// "ERR NOT_LEADER leader=node1", or "" if it can't find one.
func parseLeaderHint(resp string) string {
	const marker = "leader="
	idx := strings.Index(resp, marker)
	if idx == -1 {
		return ""
	}
	return strings.TrimSpace(resp[idx+len(marker):])
}
