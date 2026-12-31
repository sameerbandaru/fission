package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type Role string

const (
	RoleFollower  Role = "follower"
	RoleCandidate Role = "candidate"
	RoleLeader    Role = "leader"
)

type Mode string

const (
	ModeSafe          Mode = "safe"
	ModeStaleRead     Mode = "stale-read"
	ModeNoDedup       Mode = "no-dedup"
	ModeFigure8       Mode = "figure8"
	ModeNoPersistVote Mode = "no-persist-vote"
)

type Command struct {
	Kind     string `json:"kind"` // "set", "incr", "noop"
	Key      string `json:"key"`
	Value    int64  `json:"value"`
	ClientID string `json:"clientId"`
	Seq      int64  `json:"seq"`
	OpID     string `json:"opId"`
}

type LogEntry struct {
	Index   int     `json:"index"`
	Term    int     `json:"term"`
	Command Command `json:"command"`
}

type PersistedState struct {
	CurrentTerm int        `json:"currentTerm"`
	VotedFor    string     `json:"votedFor"`
	Log         []LogEntry `json:"log"`
}

type DedupEntry struct {
	Seq    int64 `json:"seq"`
	Result int64 `json:"result"`
}

type RPCMessage struct {
	Type         string     `json:"type"` // RequestVote, RequestVoteReply, AppendEntries, AppendEntriesReply
	From         string     `json:"from"`
	To           string     `json:"to"`
	Term         int        `json:"term"`
	CandidateID  string     `json:"candidateId,omitempty"`
	LastLogIndex int        `json:"lastLogIndex,omitempty"`
	LastLogTerm  int        `json:"lastLogTerm,omitempty"`
	VoteGranted  bool       `json:"voteGranted,omitempty"`
	LeaderID     string     `json:"leaderId,omitempty"`
	PrevLogIndex int        `json:"prevLogIndex,omitempty"`
	PrevLogTerm  int        `json:"prevLogTerm,omitempty"`
	Entries      []LogEntry `json:"entries,omitempty"`
	LeaderCommit int        `json:"leaderCommit,omitempty"`
	Success      bool       `json:"success,omitempty"`
	MatchIndex   int        `json:"matchIndex,omitempty"`
	ReadID       string     `json:"readId,omitempty"`
}

type Status struct {
	ID            string           `json:"id"`
	Mode          Mode             `json:"mode"`
	Role          Role             `json:"role"`
	Term          int              `json:"term"`
	VotedFor      string           `json:"votedFor"`
	LeaderID      string           `json:"leaderId"`
	CommitIndex   int              `json:"commitIndex"`
	LastApplied   int              `json:"lastApplied"`
	LastLogIndex  int              `json:"lastLogIndex"`
	LastLogTerm   int              `json:"lastLogTerm"`
	LogDigest     string           `json:"logDigest"`
	Log           []LogEntry       `json:"log"`
	KV            map[string]int64 `json:"kv"`
	Quiesced      bool             `json:"quiesced"`
	WALFsyncCount int64            `json:"walFsyncCount"`
	NextIndex     map[string]int   `json:"nextIndex,omitempty"`
	MatchIndex    map[string]int   `json:"matchIndex,omitempty"`
	AckedOps      []AckedOp        `json:"ackedOps"`
}

type AckedOp struct {
	OpID   string `json:"opId"`
	Index  int    `json:"index"`
	Term   int    `json:"term"`
	Key    string `json:"key"`
	Kind   string `json:"kind"`
	Value  int64  `json:"value"`
	Result int64  `json:"result"`
}

type pendingClient struct {
	index  int
	term   int
	opID   string
	ch     chan clientReply
}

type clientReply struct {
	ok     bool
	result int64
	term   int
	index  int
	err    string
}

type pendingRead struct {
	id        string
	key       string
	term      int
	readIndex int
	acks      map[string]bool
	ch        chan clientReply
}

type Transport func(msg RPCMessage) error

type RaftNode struct {
	mu sync.Mutex

	id      string
	peers   []string
	mode    Mode
	walPath string
	send    Transport

	// Persistent state
	currentTerm int
	votedFor    string
	log         []LogEntry // 1-indexed via entry.Index; log[0] is sentinel {Index:0, Term:0}

	// Volatile state
	role        Role
	leaderID    string
	commitIndex int
	lastApplied int
	kv          map[string]int64
	dedup       map[string]DedupEntry
	ackedOps    []AckedOp

	// Leader state
	nextIndex  map[string]int
	matchIndex map[string]int

	// Candidate state
	votes map[string]bool

	// Pending client requests and ReadIndex reads
	waiters map[int][]*pendingClient
	reads   map[string]*pendingRead
	readSeq int

	// Control / quiescence
	quiesced      bool
	walFsyncCount int64
	bootNonce     string
}

func NewRaftNode(id string, peers []string, mode Mode, dataDir string, send Transport) (*RaftNode, error) {
	if mode != ModeSafe && mode != ModeStaleRead && mode != ModeNoDedup &&
		mode != ModeFigure8 && mode != ModeNoPersistVote {
		return nil, fmt.Errorf("invalid mode: %s", mode)
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, err
	}
	nonceSum := sha256.Sum256([]byte(fmt.Sprintf("%s-%d", id, time.Now().UnixNano())))
	n := &RaftNode{
		id:         id,
		peers:      append([]string(nil), peers...),
		mode:       mode,
		walPath:    filepath.Join(dataDir, "raft-wal.json"),
		send:       send,
		log:        []LogEntry{{Index: 0, Term: 0}},
		role:       RoleFollower,
		kv:         map[string]int64{},
		dedup:      map[string]DedupEntry{},
		nextIndex:  map[string]int{},
		matchIndex: map[string]int{},
		votes:      map[string]bool{},
		waiters:    map[int][]*pendingClient{},
		reads:      map[string]*pendingRead{},
		bootNonce:  hex.EncodeToString(nonceSum[:8]),
	}
	if err := n.loadWAL(); err != nil {
		return nil, err
	}
	return n, nil
}

func (n *RaftNode) clusterSize() int {
	return len(n.peers) + 1
}

func (n *RaftNode) quorum() int {
	return n.clusterSize()/2 + 1
}

func (n *RaftNode) lastLogIndexLocked() int {
	return n.log[len(n.log)-1].Index
}

func (n *RaftNode) lastLogTermLocked() int {
	return n.log[len(n.log)-1].Term
}

func (n *RaftNode) logDigestLocked() string {
	b, _ := json.Marshal(n.log)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:16])
}

func (n *RaftNode) loadWAL() error {
	raw, err := os.ReadFile(n.walPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var st PersistedState
	if err := json.Unmarshal(raw, &st); err != nil {
		return fmt.Errorf("corrupt WAL: %w", err)
	}
	n.currentTerm = st.CurrentTerm
	n.votedFor = st.VotedFor
	if len(st.Log) > 0 {
		n.log = st.Log
	}
	return nil
}

func (n *RaftNode) persistLocked() error {
	voted := n.votedFor
	if n.mode == ModeNoPersistVote {
		// Classic Raft crash bug: persisting currentTerm/log but forgetting to
		// fsync votedFor allows a restarted node to vote twice in the same term
		// -> REAL Election Safety split-brain (two leaders in one term!).
		voted = ""
	}
	st := PersistedState{
		CurrentTerm: n.currentTerm,
		VotedFor:    voted,
		Log:         n.log,
	}
	raw, err := json.Marshal(st)
	if err != nil {
		return err
	}
	tmp := n.walPath + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(raw); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, n.walPath); err != nil {
		return err
	}
	// fsync parent directory so rename is durable across power cuts
	if df, err := os.Open(filepath.Dir(n.walPath)); err == nil {
		_ = df.Sync()
		_ = df.Close()
	}
	n.walFsyncCount++
	return nil
}

func (n *RaftNode) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	kvCopy := make(map[string]int64, len(n.kv))
	for k, v := range n.kv {
		kvCopy[k] = v
	}
	logCopy := make([]LogEntry, len(n.log))
	copy(logCopy, n.log)
	ackedCopy := make([]AckedOp, len(n.ackedOps))
	copy(ackedCopy, n.ackedOps)
	var nextCopy, matchCopy map[string]int
	if n.role == RoleLeader {
		nextCopy = make(map[string]int, len(n.nextIndex))
		matchCopy = make(map[string]int, len(n.matchIndex))
		for k, v := range n.nextIndex {
			nextCopy[k] = v
		}
		for k, v := range n.matchIndex {
			matchCopy[k] = v
		}
	}
	return Status{
		ID:            n.id,
		Mode:          n.mode,
		Role:          n.role,
		Term:          n.currentTerm,
		VotedFor:      n.votedFor,
		LeaderID:      n.leaderID,
		CommitIndex:   n.commitIndex,
		LastApplied:   n.lastApplied,
		LastLogIndex:  n.lastLogIndexLocked(),
		LastLogTerm:   n.lastLogTermLocked(),
		LogDigest:     n.logDigestLocked(),
		Log:           logCopy,
		KV:            kvCopy,
		Quiesced:      n.quiesced,
		WALFsyncCount: n.walFsyncCount,
		NextIndex:     nextCopy,
		MatchIndex:    matchCopy,
		AckedOps:      ackedCopy,
	}
}

func (n *RaftNode) SetQuiesced(q bool) Status {
	n.mu.Lock()
	if q {
		_ = n.persistLocked()
	}
	n.quiesced = q
	n.mu.Unlock()
	return n.Status()
}

func (n *RaftNode) becomeFollowerLocked(term int, leaderID string) {
	changed := term > n.currentTerm
	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = ""
	}
	n.role = RoleFollower
	n.leaderID = leaderID
	n.votes = map[string]bool{}
	if changed {
		_ = n.persistLocked()
	}
	n.failWaitersLocked("stepped down")
}

func (n *RaftNode) failWaitersLocked(reason string) {
	for idx, list := range n.waiters {
		for _, w := range list {
			w.ch <- clientReply{ok: false, term: n.currentTerm, index: idx, err: reason}
		}
		delete(n.waiters, idx)
	}
	for id, r := range n.reads {
		r.ch <- clientReply{ok: false, term: n.currentTerm, err: reason}
		delete(n.reads, id)
	}
}

func (n *RaftNode) applyCommittedLocked() {
	for n.lastApplied < n.commitIndex {
		n.lastApplied++
		entry := n.log[n.lastApplied]
		cmd := entry.Command
		var result int64
		switch cmd.Kind {
		case "set":
			if n.mode != ModeNoDedup && cmd.ClientID != "" {
				if prev, ok := n.dedup[cmd.ClientID]; ok && prev.Seq == cmd.Seq {
					result = prev.Result
				} else {
					n.kv[cmd.Key] = cmd.Value
					result = cmd.Value
					n.dedup[cmd.ClientID] = DedupEntry{Seq: cmd.Seq, Result: result}
				}
			} else {
				n.kv[cmd.Key] = cmd.Value
				result = cmd.Value
			}
		case "incr":
			if n.mode != ModeNoDedup && cmd.ClientID != "" {
				if prev, ok := n.dedup[cmd.ClientID]; ok && prev.Seq == cmd.Seq {
					result = prev.Result
				} else {
					n.kv[cmd.Key] += cmd.Value
					result = n.kv[cmd.Key]
					n.dedup[cmd.ClientID] = DedupEntry{Seq: cmd.Seq, Result: result}
				}
			} else {
				n.kv[cmd.Key] += cmd.Value
				result = n.kv[cmd.Key]
			}
		case "noop":
			result = 0
		}
		if cmd.Kind != "noop" && cmd.OpID != "" {
			n.ackedOps = append(n.ackedOps, AckedOp{
				OpID: cmd.OpID, Index: entry.Index, Term: entry.Term,
				Key: cmd.Key, Kind: cmd.Kind, Value: cmd.Value, Result: result,
			})
		}
		if list, ok := n.waiters[entry.Index]; ok {
			for _, w := range list {
				if w.term == entry.Term {
					w.ch <- clientReply{ok: true, result: result, term: entry.Term, index: entry.Index}
				} else {
					w.ch <- clientReply{ok: false, term: n.currentTerm, index: entry.Index, err: "entry overwritten"}
				}
			}
			delete(n.waiters, entry.Index)
		}
	}
	// Resolve any safe ReadIndex reads once commitIndex reached readIndex.
	for id, r := range n.reads {
		if len(r.acks) >= n.quorum() && n.lastApplied >= r.readIndex {
			val := n.kv[r.key]
			r.ch <- clientReply{ok: true, result: val, term: n.currentTerm, index: r.readIndex}
			delete(n.reads, id)
		}
	}
}

func (n *RaftNode) maybeAdvanceCommitLocked() {
	if n.role != RoleLeader {
		return
	}
	last := n.lastLogIndexLocked()
	for idx := last; idx > n.commitIndex; idx-- {
		entry := n.log[idx]
		// Classic Raft §5.4.2 Figure 8 safety rule:
		// Safe mode ONLY commits entries from currentTerm by counting replicas.
		// ModeFigure8 intentionally omits this check (classic Raft paper bug).
		if n.mode != ModeFigure8 && entry.Term != n.currentTerm {
			continue
		}
		count := 1 // self
		for _, p := range n.peers {
			if n.matchIndex[p] >= idx {
				count++
			}
		}
		if count >= n.quorum() {
			n.commitIndex = idx
			n.applyCommittedLocked()
			break
		}
	}
}

func (n *RaftNode) StartElection() ([]RPCMessage, error) {
	n.mu.Lock()
	if n.quiesced {
		n.mu.Unlock()
		return nil, errors.New("node is quiesced")
	}
	n.currentTerm++
	n.role = RoleCandidate
	n.votedFor = n.id
	n.leaderID = ""
	n.votes = map[string]bool{n.id: true}
	if err := n.persistLocked(); err != nil {
		n.mu.Unlock()
		return nil, err
	}
	term := n.currentTerm
	lastIdx := n.lastLogIndexLocked()
	lastTerm := n.lastLogTermLocked()
	var msgs []RPCMessage
	for _, p := range n.peers {
		msgs = append(msgs, RPCMessage{
			Type:         "RequestVote",
			From:         n.id,
			To:           p,
			Term:         term,
			CandidateID:  n.id,
			LastLogIndex: lastIdx,
			LastLogTerm:  lastTerm,
		})
	}
	n.mu.Unlock()
	for _, m := range msgs {
		_ = n.send(m)
	}
	return msgs, nil
}

func (n *RaftNode) buildAppendEntriesLocked(peer string, readID string) RPCMessage {
	ni := n.nextIndex[peer]
	if ni < 1 {
		ni = 1
	}
	prevIdx := ni - 1
	prevTerm := n.log[prevIdx].Term
	var entries []LogEntry
	if ni <= n.lastLogIndexLocked() {
		entries = append([]LogEntry(nil), n.log[ni:]...)
	}
	return RPCMessage{
		Type:         "AppendEntries",
		From:         n.id,
		To:           peer,
		Term:         n.currentTerm,
		LeaderID:     n.id,
		PrevLogIndex: prevIdx,
		PrevLogTerm:  prevTerm,
		Entries:      entries,
		LeaderCommit: n.commitIndex,
		ReadID:       readID,
	}
}

func (n *RaftNode) SendHeartbeats() ([]RPCMessage, error) {
	n.mu.Lock()
	if n.quiesced {
		n.mu.Unlock()
		return nil, errors.New("node is quiesced")
	}
	if n.role != RoleLeader {
		n.mu.Unlock()
		return nil, errors.New("not leader")
	}
	var msgs []RPCMessage
	for _, p := range n.peers {
		msgs = append(msgs, n.buildAppendEntriesLocked(p, ""))
	}
	n.mu.Unlock()
	for _, m := range msgs {
		_ = n.send(m)
	}
	return msgs, nil
}

func (n *RaftNode) isUpToDateLocked(lastIdx, lastTerm int) bool {
	myTerm := n.lastLogTermLocked()
	myIdx := n.lastLogIndexLocked()
	if lastTerm != myTerm {
		return lastTerm > myTerm
	}
	return lastIdx >= myIdx
}

func (n *RaftNode) HandleRPC(msg RPCMessage) ([]RPCMessage, error) {
	n.mu.Lock()
	if n.quiesced {
		n.mu.Unlock()
		return nil, errors.New("node is quiesced")
	}
	var out []RPCMessage

	switch msg.Type {
	case "RequestVote":
		if msg.Term > n.currentTerm {
			n.becomeFollowerLocked(msg.Term, "")
		}
		grant := false
		if msg.Term == n.currentTerm &&
			(n.votedFor == "" || n.votedFor == msg.CandidateID) &&
			n.isUpToDateLocked(msg.LastLogIndex, msg.LastLogTerm) {
			n.votedFor = msg.CandidateID
			grant = true
			_ = n.persistLocked()
		}
		out = append(out, RPCMessage{
			Type:        "RequestVoteReply",
			From:        n.id,
			To:          msg.From,
			Term:        n.currentTerm,
			VoteGranted: grant,
		})

	case "RequestVoteReply":
		if msg.Term > n.currentTerm {
			n.becomeFollowerLocked(msg.Term, "")
		} else if n.role == RoleCandidate && msg.Term == n.currentTerm && msg.VoteGranted {
			n.votes[msg.From] = true
			if len(n.votes) >= n.quorum() {
				n.role = RoleLeader
				n.leaderID = n.id
				last := n.lastLogIndexLocked()
				for _, p := range n.peers {
					n.nextIndex[p] = last + 1
					n.matchIndex[p] = 0
				}
				// Safe mode appends no-op on becoming leader? Note: for Figure 8
				// experiments we let callers explicitly append/replicate commands so
				// we can reproduce exact §5.4.2 interleavings cleanly, while safe mode
				// still refuses to commit prior-term entries until a current-term entry
				// reaches quorum.
				for _, p := range n.peers {
					out = append(out, n.buildAppendEntriesLocked(p, ""))
				}
			}
		}

	case "AppendEntries":
		if msg.Term < n.currentTerm {
			out = append(out, RPCMessage{
				Type:       "AppendEntriesReply",
				From:       n.id,
				To:         msg.From,
				Term:       n.currentTerm,
				Success:    false,
				MatchIndex: 0,
				ReadID:     msg.ReadID,
			})
			break
		}
		if msg.Term > n.currentTerm || n.role != RoleFollower || n.leaderID != msg.LeaderID {
			n.becomeFollowerLocked(msg.Term, msg.LeaderID)
		}
		if msg.PrevLogIndex > n.lastLogIndexLocked() ||
			n.log[msg.PrevLogIndex].Term != msg.PrevLogTerm {
			out = append(out, RPCMessage{
				Type:       "AppendEntriesReply",
				From:       n.id,
				To:         msg.From,
				Term:       n.currentTerm,
				Success:    false,
				MatchIndex: 0,
				ReadID:     msg.ReadID,
			})
			break
		}
		changed := false
		for i, entry := range msg.Entries {
			idx := msg.PrevLogIndex + 1 + i
			if idx <= n.lastLogIndexLocked() {
				if n.log[idx].Term != entry.Term {
					n.log = n.log[:idx]
					n.log = append(n.log, msg.Entries[i:]...)
					changed = true
					break
				}
			} else {
				n.log = append(n.log, msg.Entries[i:]...)
				changed = true
				break
			}
		}
		if changed {
			_ = n.persistLocked()
		}
		lastNew := msg.PrevLogIndex + len(msg.Entries)
		if msg.LeaderCommit > n.commitIndex {
			target := msg.LeaderCommit
			if lastNew < target {
				target = lastNew
			}
			// Do not move commitIndex past our own log
			if n.lastLogIndexLocked() < target {
				target = n.lastLogIndexLocked()
			}
			if target > n.commitIndex {
				n.commitIndex = target
				n.applyCommittedLocked()
			}
		}
		out = append(out, RPCMessage{
			Type:       "AppendEntriesReply",
			From:       n.id,
			To:         msg.From,
			Term:       n.currentTerm,
			Success:    true,
			MatchIndex: lastNew,
			ReadID:     msg.ReadID,
		})

	case "AppendEntriesReply":
		if msg.Term > n.currentTerm {
			n.becomeFollowerLocked(msg.Term, "")
			break
		}
		if n.role != RoleLeader || msg.Term != n.currentTerm {
			break
		}
		if msg.Success {
			if msg.MatchIndex > n.matchIndex[msg.From] {
				n.matchIndex[msg.From] = msg.MatchIndex
				n.nextIndex[msg.From] = msg.MatchIndex + 1
			}
			n.maybeAdvanceCommitLocked()
			if msg.ReadID != "" {
				if r, ok := n.reads[msg.ReadID]; ok && r.term == n.currentTerm {
					r.acks[msg.From] = true
					if len(r.acks) >= n.quorum() && n.lastApplied >= r.readIndex {
						val := n.kv[r.key]
						r.ch <- clientReply{ok: true, result: val, term: n.currentTerm, index: r.readIndex}
						delete(n.reads, msg.ReadID)
					}
				}
			}
		} else {
			if n.nextIndex[msg.From] > 1 {
				n.nextIndex[msg.From]--
			}
			out = append(out, n.buildAppendEntriesLocked(msg.From, msg.ReadID))
		}
	default:
		n.mu.Unlock()
		return nil, fmt.Errorf("unknown rpc type: %s", msg.Type)
	}

	n.mu.Unlock()
	for _, m := range out {
		_ = n.send(m)
	}
	return out, nil
}

// SubmitAsync appends a command to the leader's WAL and sends AppendEntries
// WITHOUT blocking on commit (used by fault explorer to cut mid-replication!).
func (n *RaftNode) SubmitAsync(cmd Command) (index int, term int, msgs []RPCMessage, err error) {
	n.mu.Lock()
	if n.quiesced {
		n.mu.Unlock()
		return 0, 0, nil, errors.New("node is quiesced")
	}
	if n.role != RoleLeader {
		n.mu.Unlock()
		return 0, 0, nil, errors.New("not leader")
	}
	// Check dedup before appending in safe modes (skip in ModeNoDedup so duplicate
	// client retries actually demonstrate double-application!).
	if n.mode != ModeNoDedup && cmd.ClientID != "" {
		if prev, ok := n.dedup[cmd.ClientID]; ok && prev.Seq == cmd.Seq {
			idx := n.lastLogIndexLocked()
			t := n.currentTerm
			n.mu.Unlock()
			return idx, t, nil, nil
		}
	}
	entry := LogEntry{
		Index:   n.lastLogIndexLocked() + 1,
		Term:    n.currentTerm,
		Command: cmd,
	}
	n.log = append(n.log, entry)
	if err := n.persistLocked(); err != nil {
		n.log = n.log[:len(n.log)-1]
		n.mu.Unlock()
		return 0, 0, nil, err
	}
	for _, p := range n.peers {
		msgs = append(msgs, n.buildAppendEntriesLocked(p, ""))
	}
	index, term = entry.Index, entry.Term
	n.mu.Unlock()
	for _, m := range msgs {
		_ = n.send(m)
	}
	return index, term, msgs, nil
}

// Submit blocks until committed or timeout.
func (n *RaftNode) Submit(cmd Command, timeout time.Duration) (clientReply, error) {
	n.mu.Lock()
	if n.quiesced {
		n.mu.Unlock()
		return clientReply{ok: false, err: "node is quiesced"}, nil
	}
	if n.role != RoleLeader {
		n.mu.Unlock()
		return clientReply{ok: false, err: "not leader"}, nil
	}
	if n.mode != ModeNoDedup && cmd.ClientID != "" {
		if prev, ok := n.dedup[cmd.ClientID]; ok && prev.Seq == cmd.Seq {
			res := prev.Result
			t := n.currentTerm
			idx := n.lastLogIndexLocked()
			n.mu.Unlock()
			return clientReply{ok: true, result: res, term: t, index: idx}, nil
		}
	}
	entry := LogEntry{
		Index:   n.lastLogIndexLocked() + 1,
		Term:    n.currentTerm,
		Command: cmd,
	}
	n.log = append(n.log, entry)
	if err := n.persistLocked(); err != nil {
		n.log = n.log[:len(n.log)-1]
		n.mu.Unlock()
		return clientReply{}, err
	}
	ch := make(chan clientReply, 1)
	n.waiters[entry.Index] = append(n.waiters[entry.Index], &pendingClient{
		index: entry.Index, term: entry.Term, opID: cmd.OpID, ch: ch,
	})
	var msgs []RPCMessage
	for _, p := range n.peers {
		msgs = append(msgs, n.buildAppendEntriesLocked(p, ""))
	}
	n.mu.Unlock()
	for _, m := range msgs {
		_ = n.send(m)
	}
	select {
	case rep := <-ch:
		return rep, nil
	case <-time.After(timeout):
		n.mu.Lock()
		list := n.waiters[entry.Index]
		filtered := list[:0]
		for _, w := range list {
			if w.ch != ch {
				filtered = append(filtered, w)
			}
		}
		if len(filtered) == 0 {
			delete(n.waiters, entry.Index)
		} else {
			n.waiters[entry.Index] = filtered
		}
		t := n.currentTerm
		n.mu.Unlock()
		return clientReply{ok: false, term: t, index: entry.Index, err: "timeout"}, nil
	}
}

// Read serves a key read.
// - ModeStaleRead returns local KV directly (classic stale-leader bug under partition!).
// - All other modes use ReadIndex quorum confirmation via AppendEntries heartbeats.
func (n *RaftNode) Read(key string, timeout time.Duration) (clientReply, error) {
	n.mu.Lock()
	if n.quiesced {
		n.mu.Unlock()
		return clientReply{ok: false, err: "node is quiesced"}, nil
	}
	if n.role != RoleLeader {
		n.mu.Unlock()
		return clientReply{ok: false, err: "not leader"}, nil
	}
	if n.mode == ModeStaleRead {
		val := n.kv[key]
		t := n.currentTerm
		idx := n.lastApplied
		n.mu.Unlock()
		return clientReply{ok: true, result: val, term: t, index: idx}, nil
	}
	n.readSeq++
	rid := fmt.Sprintf("%s-r%d-%d", n.id, n.currentTerm, n.readSeq)
	ch := make(chan clientReply, 1)
	n.reads[rid] = &pendingRead{
		id:        rid,
		key:       key,
		term:      n.currentTerm,
		readIndex: n.commitIndex,
		acks:      map[string]bool{n.id: true},
		ch:        ch,
	}
	var msgs []RPCMessage
	for _, p := range n.peers {
		msgs = append(msgs, n.buildAppendEntriesLocked(p, rid))
	}
	n.mu.Unlock()
	for _, m := range msgs {
		_ = n.send(m)
	}
	select {
	case rep := <-ch:
		return rep, nil
	case <-time.After(timeout):
		n.mu.Lock()
		delete(n.reads, rid)
		t := n.currentTerm
		n.mu.Unlock()
		return clientReply{ok: false, term: t, err: "read-index quorum timeout"}, nil
	}
}

// ForceNoop is used by safe Raft leader recovery (§5.4.2): appending and committing
// a current-term no-op confirms ownership of prior-term entries.
func (n *RaftNode) ForceNoop(timeout time.Duration) (clientReply, error) {
	return n.Submit(Command{Kind: "noop"}, timeout)
}

func (n *RaftNode) LogEquals(other []LogEntry) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	a, _ := json.Marshal(n.log)
	b, _ := json.Marshal(other)
	return bytes.Equal(a, b)
}
