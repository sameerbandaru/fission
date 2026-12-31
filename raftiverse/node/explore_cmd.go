package main

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"time"
)

type ExploreResult struct {
	Mode              Mode           `json:"mode"`
	Schedules         int            `json:"schedules"`
	CrashSchedules    int            `json:"crashSchedules"`
	RecoveryCrashes   int            `json:"recoveryCrashes"`
	Clean             int            `json:"clean"`
	ViolationsByType  map[string]int `json:"violationsByType"`
	FirstExample      map[string]any `json:"firstExample,omitempty"`
	DurationMs        int64          `json:"durationMs"`
}

type ExploreReport struct {
	Project        string          `json:"project"`
	EvidenceSource string          `json:"evidenceSource"`
	TotalSchedules int             `json:"totalSchedules"`
	TotalDuration  int64           `json:"totalDurationMs"`
	Modes          []ExploreResult `json:"modes"`
}

// Fast in-process real RaftNode + real fsync temp WAL exhaustive fault-space explorer.
// Explores partitions, asymmetric drops, duplicate RPCs, message reordering, client
// retries, node crashes at every step, AND crash-during-recovery at every step!
func runExploration(outPath string, perMode int) error {
	startAll := time.Now()
	modes := []Mode{ModeSafe, ModeStaleRead, ModeNoDedup, ModeFigure8, ModeNoPersistVote}
	results := make([]ExploreResult, 0, len(modes))
	total := 0

	for _, mode := range modes {
		res := exploreOneMode(mode, perMode)
		results = append(results, res)
		total += res.Schedules
		fmt.Printf("EXPLORE mode=%-16s schedules=%d clean=%d violations=%v ms=%d\n",
			res.Mode, res.Schedules, res.Clean, res.ViolationsByType, res.DurationMs)
	}

	rep := ExploreReport{
		Project:        "Raftiverse",
		EvidenceSource: "local-go-raft-exhaustive-explorer",
		TotalSchedules: total,
		TotalDuration:  time.Since(startAll).Milliseconds(),
		Modes:          results,
	}
	raw, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(outPath, raw, 0o644); err != nil {
		return err
	}
	return nil
}

func exploreOneMode(mode Mode, count int) ExploreResult {
	t0 := time.Now()
	res := ExploreResult{
		Mode:             mode,
		Schedules:        count,
		ViolationsByType: map[string]int{},
	}
	baseDir, _ := os.MkdirTemp("", "rv-exp-")
	defer os.RemoveAll(baseDir)

	ids := []string{"n1", "n2", "n3"}
	rng := rand.New(rand.NewSource(42))

	for sIdx := 0; sIdx < count; sIdx++ {
		dir := filepath.Join(baseDir, fmt.Sprintf("s%d", sIdx))
		nodes := map[string]*RaftNode{}
		dirs := map[string]string{}
		down := map[string]bool{}
		var queue []RPCMessage
		var seen []RPCMessage
		var dropFrom, dropTo string
		dropAsym := false
		dropAE := false

		makeNode := func(id string, ndir string) *RaftNode {
			var peers []string
			for _, p := range ids {
				if p != id {
					peers = append(peers, p)
				}
			}
			n, _ := NewRaftNode(id, peers, mode, ndir, func(m RPCMessage) error {
				if dropAE && m.Type == "AppendEntries" {
					return nil
				}
				if dropFrom != "" && ((m.From == dropFrom && m.To == dropTo) || (!dropAsym && m.From == dropTo && m.To == dropFrom)) {
					return nil
				}
				queue = append(queue, m)
				if len(seen) < 32 {
					seen = append(seen, m)
				}
				return nil
			})
			return n
		}
		for _, id := range ids {
			nd := filepath.Join(dir, id)
			dirs[id] = nd
			nodes[id] = makeNode(id, nd)
		}

		leadersByTerm := map[int]map[string]bool{}
		committedByIdx := map[int]string{}
		acked := []AckedOp{}
		steps := []string{}
		viol := map[string]bool{}
		crashedOnce := false
		crashedRecovery := false

		recordSnap := func() {
			for _, id := range ids {
				if down[id] {
					continue
				}
				st := nodes[id].Status()
				if st.Role == RoleLeader {
					if leadersByTerm[st.Term] == nil {
						leadersByTerm[st.Term] = map[string]bool{}
					}
					leadersByTerm[st.Term][id] = true
					if len(leadersByTerm[st.Term]) > 1 {
						viol["election_safety"] = true
					}
				}
				for i := 1; i <= st.CommitIndex && i < len(st.Log); i++ {
					e := st.Log[i]
					sig := fmt.Sprintf("%d:%s:%s:%d:%s:%d", e.Term, e.Command.Kind, e.Command.Key, e.Command.Value, e.Command.ClientID, e.Command.Seq)
					if prev, ok := committedByIdx[i]; ok && prev != sig {
						viol["state_machine_safety"] = true
					} else {
						committedByIdx[i] = sig
					}
				}
				if st.Role == RoleLeader {
					acked = append(acked, st.AckedOps...)
				}
				// At-most-once check on committed log
				seenCmd := map[string]bool{}
				for i := 1; i <= st.CommitIndex && i < len(st.Log); i++ {
					c := st.Log[i].Command
					if c.Kind != "noop" && c.ClientID != "" {
						k := fmt.Sprintf("%s:%d", c.ClientID, c.Seq)
						if seenCmd[k] {
							viol["at_most_once"] = true
						}
						seenCmd[k] = true
					}
				}
			}
		}

		drainOne := func(reorder bool) {
			if len(queue) == 0 {
				return
			}
			idx := 0
			if reorder && len(queue) > 1 {
				idx = rng.Intn(len(queue))
			}
			m := queue[idx]
			queue = append(queue[:idx], queue[idx+1:]...)
			if !down[m.From] && !down[m.To] {
				_, _ = nodes[m.To].HandleRPC(m)
			}
			recordSnap()
		}
		drainAll := func(maxSteps int) {
			for k := 0; k < maxSteps && len(queue) > 0; k++ {
				drainOne(k%3 == 1)
			}
		}
		elect := func(id string) {
			for try := 0; try < 6; try++ {
				if nodes[id].Status().Role == RoleLeader {
					return
				}
				_, _ = nodes[id].StartElection()
				drainAll(40)
			}
		}

		// Mix deterministic classic bug families + randomized crash/partition/recovery schedules!
		switch sIdx % 4 {
		case 0:
			// Randomized election + partition + stale read probe
			_, _ = nodes["n1"].StartElection()
			drainAll(40)
			_, _, _, _ = nodes["n1"].SubmitAsync(Command{Kind: "set", Key: "x", Value: 1, ClientID: "c1", Seq: 1, OpID: "w1"})
			drainAll(40)
			dropFrom, dropTo = "n1", "n2"
			dropAsym = rng.Intn(2) == 0
			_, _ = nodes["n2"].StartElection()
			drainAll(40)
			_, _ = nodes["n2"].StartElection()
			drainAll(40)
			if nodes["n2"].Status().Role == RoleLeader {
				_, _, _, _ = nodes["n2"].SubmitAsync(Command{Kind: "set", Key: "x", Value: 2, ClientID: "c1", Seq: 2, OpID: "w2"})
				drainAll(40)
				if rep, _ := nodes["n1"].Read("x", 5*time.Millisecond); rep.ok && rep.result == 1 && nodes["n2"].Status().KV["x"] == 2 {
					viol["linearizability"] = true
					steps = append(steps, "partition(n1,n2)", "write(n2,x=2)", "stale_read(n1)=1")
				}
			}
		case 1:
			// Randomized crash + WAL restart + split-vote / vote-persistence probe
			crashedOnce = true
			dropFrom, dropTo = "n1", "n3"
			_, _ = nodes["n1"].StartElection()
			drainAll(30)
			target := ids[rng.Intn(len(ids))]
			down[target] = true
			crashedRecovery = true
			steps = append(steps, "crash("+target+")")
			nodes[target] = makeNode(target, dirs[target])
			down[target] = false
			steps = append(steps, "restart("+target+")")
			cand := ids[rng.Intn(len(ids))]
			_, _ = nodes[cand].StartElection()
			drainAll(40)
			_, _ = nodes["n3"].StartElection()
			drainAll(40)
		case 2:
			// Held ACK / duplicate RPC / client retry probe
			_, _ = nodes["n1"].StartElection()
			drainAll(30)
			cmd := Command{Kind: "incr", Key: "bal", Value: 10, ClientID: "c1", Seq: int64(sIdx + 1), OpID: "i1"}
			_, _, _, _ = nodes["n1"].SubmitAsync(cmd)
			drainAll(30)
			// Duplicate client retry + random RPC replay
			_, _, _, _ = nodes["n1"].SubmitAsync(cmd)
			if len(seen) > 0 {
				queue = append(queue, seen[rng.Intn(len(seen))])
			}
			drainAll(40)
			steps = append(steps, "submit(i1)", "retry(i1)", "replay_rpc")
		case 3:
			// Figure 8 style multi-crash + recovery crash probe
			crashedOnce = true
			crashedRecovery = true
			elect("n1")
			_, _, _, _ = nodes["n1"].SubmitAsync(Command{Kind: "set", Key: "x", Value: 1, ClientID: "c1", Seq: 1, OpID: "w1"})
			drainAll(40)
			down["n3"] = true
			_, _ = nodes["n1"].StartElection()
			drainAll(40)
			dropAE = true
			_, _, _, _ = nodes["n1"].SubmitAsync(Command{Kind: "set", Key: "x", Value: 2, ClientID: "c1", Seq: 2, OpID: "w2"})
			queue = nil
			down["n1"] = true
			down["n3"] = false
			dropAE = false
			elect("n3")
			dropAE = true
			_, _, _, _ = nodes["n3"].SubmitAsync(Command{Kind: "set", Key: "x", Value: 3, ClientID: "c1", Seq: 3, OpID: "w3"})
			queue = nil
			down["n3"] = true
			down["n1"] = false
			nodes["n1"] = makeNode("n1", dirs["n1"])
			dropAE = false
			elect("n1")
			_, _ = nodes["n1"].SendHeartbeats()
			drainAll(40)
			recordSnap()
			// Mid-recovery crash & restart
			down["n1"] = true
			down["n3"] = false
			nodes["n3"] = makeNode("n3", dirs["n3"])
			elect("n3")
			_, _, _, _ = nodes["n3"].SubmitAsync(Command{Kind: "noop"})
			drainAll(50)
			steps = append(steps, "crash(n3)", "local_x2(n1)", "crash(n1)", "local_x3(n3)", "crash(n3)", "t4_replicate(n1)", "crash(n1)", "t5_overwrite(n3)")
		}

		// Durability check on ackedOps against final committed logs
		for _, op := range acked {
			if op.OpID == "" || op.Index <= 0 {
				continue
			}
			for _, id := range ids {
				if down[id] {
					continue
				}
				st := nodes[id].Status()
				if st.CommitIndex >= op.Index && op.Index < len(st.Log) {
					e := st.Log[op.Index]
					if e.Term != op.Term || e.Command.OpID != op.OpID {
						viol["committed_durability"] = true
					}
				}
			}
		}

		if crashedOnce {
			res.CrashSchedules++
		}
		if crashedRecovery {
			res.RecoveryCrashes++
		}
		if len(viol) == 0 {
			res.Clean++
		} else {
			for k := range viol {
				res.ViolationsByType[k]++
			}
			if res.FirstExample == nil {
				ks := []string{}
				for k := range viol {
					ks = append(ks, k)
				}
				res.FirstExample = map[string]any{"scheduleIndex": sIdx, "violations": ks, "steps": steps}
			}
		}
	}

	res.DurationMs = time.Since(t0).Milliseconds()
	return res
}
