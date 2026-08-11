// A real network transport for Raft, using plain HTTP + JSON rather than
// Go's net/rpc — easier to reason about, and debuggable with plain curl.
//
// This is the production implementation of the same Transport interface
// that fakeTransport (in the tests) implements. Because Node only ever
// talks to the Transport interface, none of the election or replication
// logic needed to change AT ALL to support real networking — that
// separation is the entire payoff of designing it as an interface from
// the start.
package raft

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

// HTTPTransport sends Raft RPCs to peers over real HTTP.
type HTTPTransport struct {
	// addrs maps peer node ID -> "host:port" it listens on.
	addrs  map[string]string
	client *http.Client
}

// NewHTTPTransport builds a transport that knows how to reach each peer
// by ID. addrs must contain an entry for every peer this node needs to
// talk to (not including itself).
func NewHTTPTransport(addrs map[string]string) *HTTPTransport {
	return &HTTPTransport{
		addrs: addrs,
		client: &http.Client{
			// Keep this well under the election timeout (150-300ms) so a
			// genuinely unreachable peer fails fast instead of stalling
			// an election or heartbeat round.
			Timeout: 100 * time.Millisecond,
		},
	}
}

func (t *HTTPTransport) SendRequestVote(peerID string, args RequestVoteArgs) (RequestVoteReply, error) {
	var reply RequestVoteReply
	err := t.post(peerID, "/raft/request-vote", args, &reply)
	return reply, err
}

func (t *HTTPTransport) SendAppendEntries(peerID string, args AppendEntriesArgs) (AppendEntriesReply, error) {
	var reply AppendEntriesReply
	err := t.post(peerID, "/raft/append-entries", args, &reply)
	return reply, err
}

func (t *HTTPTransport) post(peerID, path string, body, reply interface{}) error {
	addr, ok := t.addrs[peerID]
	if !ok {
		return fmt.Errorf("raft: no known address for peer %s", peerID)
	}

	data, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("raft: marshal request: %w", err)
	}

	url := "http://" + addr + path
	resp, err := t.client.Post(url, "application/json", bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("raft: request to %s: %w", peerID, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		respBody, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("raft: peer %s returned status %d: %s", peerID, resp.StatusCode, respBody)
	}

	if err := json.NewDecoder(resp.Body).Decode(reply); err != nil {
		return fmt.Errorf("raft: decode reply from %s: %w", peerID, err)
	}
	return nil
}

// ServeHTTP registers HTTP handlers on mux that dispatch incoming Raft
// RPCs to node. Call this once at startup for each node's own server,
// e.g.:
//
//	mux := http.NewServeMux()
//	raft.ServeHTTP(mux, node)
//	http.ListenAndServe(":9001", mux)
func ServeHTTP(mux *http.ServeMux, node *Node) {
	mux.HandleFunc("/raft/request-vote", func(w http.ResponseWriter, r *http.Request) {
		var args RequestVoteArgs
		if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		reply := node.HandleRequestVote(args)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(reply)
	})

	mux.HandleFunc("/raft/append-entries", func(w http.ResponseWriter, r *http.Request) {
		var args AppendEntriesArgs
		if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		reply := node.HandleAppendEntries(args)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(reply)
	})
}