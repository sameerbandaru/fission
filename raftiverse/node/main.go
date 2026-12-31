package main

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"hash/crc32"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

// Wire frame format between raft-node and switch.py:
//   magic(2)="RS" | length(4 BE) | payload(JSON) | crc32(4 BE over magic+length+payload)
var frameMagic = [2]byte{'R', 'S'}

type SwitchConn struct {
	mu          sync.Mutex
	addr        string
	nodeID      string
	conn        net.Conn
	reader      *bufio.Reader
	sentFrames  int64
	recvFrames  int64
	sentBytes   int64
	recvBytes   int64
	generation  int64
	epoch       int64
	phase       string // idle, open, armed, sealed
	onRPC       func(RPCMessage)
	stopCh      chan struct{}
	lastErr     string
	runningRead bool
}

func NewSwitchConn(nodeID string) *SwitchConn {
	return &SwitchConn{
		nodeID: nodeID,
		phase:  "idle",
	}
}

func writeFrame(w io.Writer, payload []byte) error {
	header := make([]byte, 6)
	header[0], header[1] = frameMagic[0], frameMagic[1]
	binary.BigEndian.PutUint32(header[2:6], uint32(len(payload)))
	crc := crc32.NewIEEE()
	_, _ = crc.Write(header)
	_, _ = crc.Write(payload)
	var foot [4]byte
	binary.BigEndian.PutUint32(foot[:], crc.Sum32())
	if _, err := w.Write(header); err != nil {
		return err
	}
	if _, err := w.Write(payload); err != nil {
		return err
	}
	if _, err := w.Write(foot[:]); err != nil {
		return err
	}
	return nil
}

func readFrame(r io.Reader) ([]byte, error) {
	var header [6]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, err
	}
	if header[0] != frameMagic[0] || header[1] != frameMagic[1] {
		return nil, fmt.Errorf("bad frame magic: %q", header[:2])
	}
	length := binary.BigEndian.Uint32(header[2:6])
	if length > 16*1024*1024 {
		return nil, fmt.Errorf("frame too large: %d", length)
	}
	payload := make([]byte, length)
	if length > 0 {
		if _, err := io.ReadFull(r, payload); err != nil {
			return nil, err
		}
	}
	var foot [4]byte
	if _, err := io.ReadFull(r, foot[:]); err != nil {
		return nil, err
	}
	crc := crc32.NewIEEE()
	_, _ = crc.Write(header[:])
	_, _ = crc.Write(payload)
	if crc.Sum32() != binary.BigEndian.Uint32(foot[:]) {
		return nil, fmt.Errorf("crc32 mismatch")
	}
	return payload, nil
}

func (s *SwitchConn) Connect(addr string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopCh != nil {
		close(s.stopCh)
		s.stopCh = nil
	}
	if s.conn != nil {
		_ = s.conn.Close()
		s.conn = nil
	}
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return err
	}
	hello, _ := json.Marshal(map[string]any{
		"kind":       "hello",
		"nodeId":     s.nodeID,
		"generation": s.generation + 1,
	})
	if err := writeFrame(conn, hello); err != nil {
		_ = conn.Close()
		return err
	}
	ackRaw, err := readFrame(conn)
	if err != nil {
		_ = conn.Close()
		return err
	}
	var ack map[string]any
	if err := json.Unmarshal(ackRaw, &ack); err != nil || ack["ok"] != true {
		_ = conn.Close()
		return fmt.Errorf("switch rejected hello: %s", string(ackRaw))
	}
	s.addr = addr
	s.conn = conn
	s.reader = bufio.NewReader(conn)
	s.generation++
	s.phase = "open"
	s.epoch = 0
	s.lastErr = ""
	stopCh := make(chan struct{})
	s.stopCh = stopCh
	s.runningRead = true
	go s.readLoop(conn, s.reader, stopCh)
	return nil
}

func (s *SwitchConn) readLoop(conn net.Conn, r *bufio.Reader, stopCh chan struct{}) {
	defer func() {
		s.mu.Lock()
		if s.conn == conn {
			s.runningRead = false
		}
		s.mu.Unlock()
	}()
	for {
		select {
		case <-stopCh:
			return
		default:
		}
		_ = conn.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
		payload, err := readFrame(r)
		if err != nil {
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				continue
			}
			s.mu.Lock()
			if s.conn == conn {
				s.lastErr = err.Error()
			}
			s.mu.Unlock()
			return
		}
		var env struct {
			Kind string     `json:"kind"`
			RPC  RPCMessage `json:"rpc"`
		}
		if err := json.Unmarshal(payload, &env); err != nil {
			s.mu.Lock()
			s.lastErr = "bad rpc frame: " + err.Error()
			s.mu.Unlock()
			return
		}
		if env.Kind == "rpc" {
			s.mu.Lock()
			s.recvFrames++
			s.recvBytes += int64(len(payload))
			cb := s.onRPC
			s.mu.Unlock()
			if cb != nil {
				go cb(env.RPC)
			}
		}
	}
}

func (s *SwitchConn) Send(msg RPCMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.phase != "open" || s.conn == nil {
		return fmt.Errorf("switch link not open (phase=%s)", s.phase)
	}
	payload, err := json.Marshal(map[string]any{"kind": "rpc", "rpc": msg})
	if err != nil {
		return err
	}
	if err := writeFrame(s.conn, payload); err != nil {
		s.lastErr = err.Error()
		return err
	}
	s.sentFrames++
	s.sentBytes += int64(len(payload))
	return nil
}

func (s *SwitchConn) Arm(epoch int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.phase != "open" {
		return fmt.Errorf("cannot arm from phase %s", s.phase)
	}
	s.phase = "armed"
	s.epoch = epoch
	return nil
}

func (s *SwitchConn) Seal(epoch int64) (map[string]any, error) {
	s.mu.Lock()
	if s.phase != "armed" || s.epoch != epoch {
		ph, ep := s.phase, s.epoch
		s.mu.Unlock()
		return nil, fmt.Errorf("not armed for epoch %d (phase=%s epoch=%d)", epoch, ph, ep)
	}
	stopCh := s.stopCh
	conn := s.conn
	s.stopCh = nil
	s.conn = nil
	s.phase = "sealed"
	s.mu.Unlock()

	if stopCh != nil {
		close(stopCh)
	}
	if conn != nil {
		_ = conn.Close()
	}
	// Wait briefly for readLoop to finish cleanly
	for i := 0; i < 50; i++ {
		s.mu.Lock()
		alive := s.runningRead
		s.mu.Unlock()
		if !alive {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	return s.Receipt(), nil
}

func (s *SwitchConn) Receipt() map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return map[string]any{
		"nodeId":     s.nodeID,
		"phase":      s.phase,
		"epoch":      s.epoch,
		"generation": s.generation,
		"sentFrames": s.sentFrames,
		"recvFrames": s.recvFrames,
		"sentBytes":  s.sentBytes,
		"recvBytes":  s.recvBytes,
		"lastErr":    s.lastErr,
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func main() {
	id := flag.String("id", "", "node id (e.g. node-1)")
	peersStr := flag.String("peers", "", "comma-separated peer ids")
	modeStr := flag.String("mode", "safe", "safe|stale-read|no-dedup|figure8|no-persist-vote")
	dataDir := flag.String("data", "./data", "WAL directory")
	httpAddr := flag.String("http", "0.0.0.0:8100", "HTTP control/client listen addr")
	switchAddr := flag.String("switch", "", "optional switch TCP addr to connect immediately")
	exploreOut := flag.String("explore", "", "run exhaustive multi-node fault-space explorer and write JSON report")
	explorePerMode := flag.Int("explore-per-mode", 2000, "schedules per Raft mode for --explore")
	flag.Parse()

	if *exploreOut != "" {
		if err := runExploration(*exploreOut, *explorePerMode); err != nil {
			log.Fatalf("explore failed: %v", err)
		}
		return
	}

	if *id == "" {
		fmt.Fprintln(os.Stderr, "--id is required")
		os.Exit(2)
	}
	var peers []string
	for _, p := range strings.Split(*peersStr, ",") {
		p = strings.TrimSpace(p)
		if p != "" && p != *id {
			peers = append(peers, p)
		}
	}

	sw := NewSwitchConn(*id)
	node, err := NewRaftNode(*id, peers, Mode(*modeStr), *dataDir, sw.Send)
	if err != nil {
		log.Fatalf("init raft node: %v", err)
	}
	sw.onRPC = func(msg RPCMessage) {
		if _, err := node.HandleRPC(msg); err != nil {
			log.Printf("[%s] HandleRPC(%s) err: %v", *id, msg.Type, err)
		}
	}
	if *switchAddr != "" {
		if err := sw.Connect(*switchAddr); err != nil {
			log.Fatalf("connect switch %s: %v", *switchAddr, err)
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]any{"ok": true, "id": *id, "mode": *modeStr})
	})
	mux.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]any{"ok": true, "raft": node.Status(), "link": sw.Receipt()})
	})
	mux.HandleFunc("/connect", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Addr string `json:"addr"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Addr == "" {
			writeJSON(w, 400, map[string]any{"ok": false, "error": "addr required"})
			return
		}
		if err := sw.Connect(body.Addr); err != nil {
			writeJSON(w, 500, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		writeJSON(w, 200, map[string]any{"ok": true, "link": sw.Receipt()})
	})
	mux.HandleFunc("/campaign", func(w http.ResponseWriter, r *http.Request) {
		msgs, err := node.StartElection()
		if err != nil {
			writeJSON(w, 409, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		writeJSON(w, 200, map[string]any{"ok": true, "sent": len(msgs), "raft": node.Status()})
	})
	mux.HandleFunc("/heartbeat", func(w http.ResponseWriter, r *http.Request) {
		msgs, err := node.SendHeartbeats()
		if err != nil {
			writeJSON(w, 409, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		writeJSON(w, 200, map[string]any{"ok": true, "sent": len(msgs)})
	})
	mux.HandleFunc("/submit", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Command   Command `json:"command"`
			TimeoutMs int     `json:"timeoutMs"`
			Async     bool    `json:"async"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			writeJSON(w, 400, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		if body.Async {
			idx, term, msgs, err := node.SubmitAsync(body.Command)
			if err != nil {
				writeJSON(w, 409, map[string]any{"ok": false, "error": err.Error()})
				return
			}
			writeJSON(w, 200, map[string]any{"ok": true, "index": idx, "term": term, "sent": len(msgs)})
			return
		}
		to := time.Duration(body.TimeoutMs) * time.Millisecond
		if to <= 0 {
			to = 5 * time.Second
		}
		rep, err := node.Submit(body.Command, to)
		if err != nil {
			writeJSON(w, 500, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		code := 200
		if !rep.ok {
			code = 409
		}
		writeJSON(w, code, map[string]any{
			"ok": rep.ok, "result": rep.result, "term": rep.term, "index": rep.index, "error": rep.err,
		})
	})
	mux.HandleFunc("/read", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Key       string `json:"key"`
			TimeoutMs int    `json:"timeoutMs"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			writeJSON(w, 400, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		to := time.Duration(body.TimeoutMs) * time.Millisecond
		if to <= 0 {
			to = 2 * time.Second
		}
		rep, err := node.Read(body.Key, to)
		if err != nil {
			writeJSON(w, 500, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		code := 200
		if !rep.ok {
			code = 409
		}
		writeJSON(w, code, map[string]any{
			"ok": rep.ok, "result": rep.result, "term": rep.term, "index": rep.index, "error": rep.err,
		})
	})
	mux.HandleFunc("/noop", func(w http.ResponseWriter, r *http.Request) {
		rep, err := node.ForceNoop(5 * time.Second)
		if err != nil {
			writeJSON(w, 500, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		writeJSON(w, 200, map[string]any{"ok": rep.ok, "term": rep.term, "index": rep.index, "error": rep.err})
	})
	mux.HandleFunc("/arm", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Epoch int64 `json:"epoch"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Epoch <= 0 {
			writeJSON(w, 400, map[string]any{"ok": false, "error": "positive epoch required"})
			return
		}
		node.SetQuiesced(true)
		if err := sw.Arm(body.Epoch); err != nil {
			node.SetQuiesced(false)
			writeJSON(w, 409, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		writeJSON(w, 200, map[string]any{"ok": true, "raft": node.Status(), "link": sw.Receipt()})
	})
	mux.HandleFunc("/seal", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Epoch int64 `json:"epoch"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Epoch <= 0 {
			writeJSON(w, 400, map[string]any{"ok": false, "error": "positive epoch required"})
			return
		}
		rec, err := sw.Seal(body.Epoch)
		if err != nil {
			writeJSON(w, 409, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		writeJSON(w, 200, map[string]any{"ok": true, "receipt": rec, "raft": node.Status()})
	})
	mux.HandleFunc("/resume", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Addr string `json:"addr"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body.Addr != "" {
			if err := sw.Connect(body.Addr); err != nil {
				writeJSON(w, 500, map[string]any{"ok": false, "error": err.Error()})
				return
			}
		}
		st := node.SetQuiesced(false)
		writeJSON(w, 200, map[string]any{"ok": true, "raft": st, "link": sw.Receipt()})
	})

	log.Printf("raftiverse node=%s mode=%s http=%s data=%s", *id, *modeStr, *httpAddr, *dataDir)
	srv := &http.Server{Addr: *httpAddr, Handler: mux}
	log.Fatal(srv.ListenAndServe())
}
