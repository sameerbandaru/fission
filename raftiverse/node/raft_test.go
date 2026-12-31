package main

import (
	"testing"
	"time"
)

type simNet struct {
	nodes map[string]*RaftNode
	down  map[string]bool
	queue []RPCMessage
	drop  func(RPCMessage) bool
}

func newSimNet(t *testing.T, mode Mode) *simNet {
	t.Helper()
	s := &simNet{nodes: map[string]*RaftNode{}, down: map[string]bool{}}
	ids := []string{"n1", "n2", "n3"}
	for _, id := range ids {
		dir := t.TempDir()
		var peers []string
		for _, p := range ids {
			if p != id {
				peers = append(peers, p)
			}
		}
		n, err := NewRaftNode(id, peers, mode, dir, func(m RPCMessage) error {
			if s.drop != nil && s.drop(m) {
				return nil
			}
			s.queue = append(s.queue, m)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		s.nodes[id] = n
	}
	return s
}

func (s *simNet) drain() {
	for len(s.queue) > 0 {
		m := s.queue[0]
		s.queue = s.queue[1:]
		if s.down[m.To] || s.down[m.From] {
			continue
		}
		_, _ = s.nodes[m.To].HandleRPC(m)
	}
}

func (s *simNet) elect(id string) {
	_, _ = s.nodes[id].StartElection()
	s.drain()
}

func TestStaleLeaderRead(t *testing.T) {
	for _, mode := range []Mode{ModeSafe, ModeStaleRead} {
		s := newSimNet(t, mode)
		s.elect("n1")
		_, _, _, err := s.nodes["n1"].SubmitAsync(Command{Kind: "set", Key: "x", Value: 1, ClientID: "c1", Seq: 1, OpID: "w1"})
		if err != nil {
			t.Fatal(err)
		}
		s.drain()
		// Partition n1 from {n2, n3}
		s.drop = func(m RPCMessage) bool {
			return m.From == "n1" || m.To == "n1"
		}
		s.elect("n2")
		_, _, _, err = s.nodes["n2"].SubmitAsync(Command{Kind: "set", Key: "x", Value: 2, ClientID: "c1", Seq: 2, OpID: "w2"})
		if err != nil {
			t.Fatal(err)
		}
		s.drain()
		if s.nodes["n2"].Status().KV["x"] != 2 {
			t.Fatalf("%s: expected n2 x=2", mode)
		}
		rep, _ := s.nodes["n1"].Read("x", 150*time.Millisecond)
		if mode == ModeStaleRead && (!rep.ok || rep.result != 1) {
			t.Fatalf("expected stale read=1, got %+v", rep)
		}
		if mode == ModeSafe && rep.ok {
			t.Fatalf("safe mode must NOT serve stale read under partition, got %+v", rep)
		}
	}
}

func TestDuplicateRetryDedup(t *testing.T) {
	for _, mode := range []Mode{ModeSafe, ModeNoDedup} {
		s := newSimNet(t, mode)
		s.elect("n1")
		cmd := Command{Kind: "incr", Key: "bal", Value: 10, ClientID: "c1", Seq: 7, OpID: "i1"}
		_, _, _, err := s.nodes["n1"].SubmitAsync(cmd)
		if err != nil {
			t.Fatal(err)
		}
		s.drain()
		// Client retries same (clientId, seq)
		_, _, _, err = s.nodes["n1"].SubmitAsync(cmd)
		if err != nil {
			t.Fatal(err)
		}
		s.drain()
		got := s.nodes["n1"].Status().KV["bal"]
		if mode == ModeSafe && got != 10 {
			t.Fatalf("safe mode duplicated incr: got %d want 10", got)
		}
		if mode == ModeNoDedup && got != 20 {
			t.Fatalf("no-dedup mode should double-apply: got %d want 20", got)
		}
	}
}

func TestFigure8CommittedWriteLoss(t *testing.T) {
	for _, mode := range []Mode{ModeSafe, ModeFigure8} {
		s := newSimNet(t, mode)
		// Term 1: n1 leader commits x=1
		s.elect("n1")
		_, _, _, _ = s.nodes["n1"].SubmitAsync(Command{Kind: "set", Key: "x", Value: 1, ClientID: "c1", Seq: 1, OpID: "w1"})
		s.drain()

		// Term 2: n1 wins election on {n1, n2}, appends x=2 locally only, then crashes
		s.down["n3"] = true
		s.elect("n1") // term 2 on {n1, n2}
		// Only append locally on n1 (drop AppendEntries)
		s.drop = func(m RPCMessage) bool { return m.Type == "AppendEntries" }
		_, _, _, _ = s.nodes["n1"].SubmitAsync(Command{Kind: "set", Key: "x", Value: 2, ClientID: "c1", Seq: 2, OpID: "w2"})
		s.queue = nil
		s.down["n1"] = true
		s.down["n3"] = false
		s.drop = nil

		// Term 3: n3 (still at term 1) tries term 2, learns term 2 from n2, then wins term 3 on {n2, n3}
		s.elect("n3")
		if s.nodes["n3"].Status().Role != RoleLeader {
			s.elect("n3")
		}
		if s.nodes["n3"].Status().Role != RoleLeader {
			t.Fatalf("expected n3 to win term 3 election, got %+v", s.nodes["n3"].Status())
		}
		s.drop = func(m RPCMessage) bool { return m.Type == "AppendEntries" }
		_, _, _, _ = s.nodes["n3"].SubmitAsync(Command{Kind: "set", Key: "x", Value: 3, ClientID: "c1", Seq: 3, OpID: "w3"})
		s.queue = nil
		s.down["n3"] = true
		s.down["n1"] = false
		s.drop = nil

		// Term 4: n1 comes back (at term 2), learns term 3, wins term 4 on {n1, n2} (lastLogTerm 2 > 1),
		// replicates (term=2, x=2) to n2!
		s.elect("n1")
		if s.nodes["n1"].Status().Role != RoleLeader {
			s.elect("n1")
		}
		if s.nodes["n1"].Status().Role != RoleLeader {
			t.Fatalf("expected n1 to win term 4 election, got %+v", s.nodes["n1"].Status())
		}
		// In ModeFigure8, n1 commits index 2 (x=2) even though entry.Term=2 != currentTerm=4!
		// In ModeSafe, n1 keeps commitIndex=1!
		cIdx := s.nodes["n1"].Status().CommitIndex
		if mode == ModeFigure8 && cIdx != 2 {
			t.Fatalf("figure8 mode should have prematurely committed index 2, got %d", cIdx)
		}
		if mode == ModeSafe && cIdx != 1 {
			t.Fatalf("safe mode must NOT commit prev-term entry by count, got commitIndex=%d", cIdx)
		}

		// Now n1 crashes and n3 restarts with (term=3, x=3) > (term=2, x=2)!
		s.down["n1"] = true
		s.down["n3"] = false
		s.elect("n3")
		if s.nodes["n3"].Status().Role != RoleLeader {
			s.elect("n3")
		}
		if s.nodes["n3"].Status().Role != RoleLeader {
			t.Fatalf("expected n3 to win term 5 election, got %+v", s.nodes["n3"].Status())
		}
		_, _, _, _ = s.nodes["n3"].SubmitAsync(Command{Kind: "noop"})
		s.drain()

		n2Log := s.nodes["n2"].Status().Log
		if len(n2Log) < 3 || n2Log[2].Command.Value != 3 {
			t.Fatalf("%s: expected n2 index 2 to become x=3 after term 5, got %+v", mode, n2Log)
		}
		// In ModeFigure8, index 2 (x=2) was COMMITTED on n1 and THEN OVERWRITTEN on n2!
		if mode == ModeFigure8 && s.nodes["n1"].Status().KV["x"] == 2 && n2Log[2].Command.Value == 3 {
			// Expected real Figure 8 safety violation!
			continue
		}
		if mode == ModeSafe && s.nodes["n1"].Status().KV["x"] != 1 {
			t.Fatalf("safe mode lost safety: n1 applied x=%d before safe commit", s.nodes["n1"].Status().KV["x"])
		}
	}
}

func TestSplitBrainNoPersistVote(t *testing.T) {
	for _, mode := range []Mode{ModeSafe, ModeNoPersistVote} {
		s := newSimNet(t, mode)
		// Partition n1 <-> n3 so n3 stays at term 0 while n1 wins term 1 via n2
		s.drop = func(m RPCMessage) bool {
			return (m.From == "n1" && m.To == "n3") || (m.From == "n3" && m.To == "n1")
		}
		s.elect("n1")
		if s.nodes["n1"].Status().Role != RoleLeader || s.nodes["n1"].Status().Term != 1 {
			t.Fatalf("%s: expected n1 leader in term 1", mode)
		}
		// Simulate cold crash + WAL restart of n2 (re-reads persisted raft-wal.json!)
		n2Dir := s.nodes["n2"].walPath[:len(s.nodes["n2"].walPath)-len("/raft-wal.json")]
		n2Restarted, err := NewRaftNode("n2", []string{"n1", "n3"}, mode, n2Dir, func(m RPCMessage) error {
			if s.drop != nil && s.drop(m) {
				return nil
			}
			s.queue = append(s.queue, m)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		s.nodes["n2"] = n2Restarted
		// n3 campaigns in term 1 and asks restarted n2 for its vote
		s.elect("n3")
		n1L := s.nodes["n1"].Status().Role == RoleLeader && s.nodes["n1"].Status().Term == 1
		n3L := s.nodes["n3"].Status().Role == RoleLeader && s.nodes["n3"].Status().Term == 1
		if mode == ModeNoPersistVote && !(n1L && n3L) {
			t.Fatalf("expected split-brain (two leaders in term 1), got n1=%+v n3=%+v", s.nodes["n1"].Status(), s.nodes["n3"].Status())
		}
		if mode == ModeSafe && (n1L && n3L) {
			t.Fatalf("safe mode allowed split-brain in term 1!")
		}
	}
}
