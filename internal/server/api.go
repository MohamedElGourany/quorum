package server

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"unicode/utf8"

	"github.com/MohamedElGourany/quorum/internal/kv"
	"github.com/MohamedElGourany/quorum/internal/node"
	"github.com/MohamedElGourany/quorum/raft"
)

const (
	maxKey   = 1 << 10
	maxValue = 1 << 20

	// SessionHeader and SeqHeader make a write safe to repeat.
	SessionHeader = "Quorum-Session"
	SeqHeader     = "Quorum-Seq"
)

// CASRequest is the body of POST /v1/cas. A missing Expect means that the key
// must not exist.
type CASRequest struct {
	Key    string  `json:"key"`
	Expect *string `json:"expect"`
	Value  string  `json:"value"`
}

// CASResponse says whether the value was written. If not, Current is what the
// key holds instead, or missing if there is no such key. Binary is set if it
// holds something that is not text, which JSON cannot carry. GET can.
type CASResponse struct {
	Swapped bool    `json:"swapped"`
	Current *string `json:"current,omitempty"`
	Binary  bool    `json:"binary,omitempty"`
}

// SessionResponse is the answer to POST /v1/session.
type SessionResponse struct {
	Session uint64 `json:"session"`
}

// StatusResponse is the answer to GET /v1/status.
type StatusResponse struct {
	ID       uint64 `json:"id"`
	Role     string `json:"role"`
	Term     uint64 `json:"term"`
	Leader   uint64 `json:"leader"`
	Commit   uint64 `json:"commit"`
	Applied  uint64 `json:"applied"`
	Last     uint64 `json:"last"`
	Snapshot uint64 `json:"snapshot"`
	Keys     int    `json:"keys"`
}

func (s *Server) routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /v1/kv/{key...}", s.handleGet)
	mux.HandleFunc("PUT /v1/kv/{key...}", s.handlePut)
	mux.HandleFunc("DELETE /v1/kv/{key...}", s.handleDelete)
	mux.HandleFunc("POST /v1/cas", s.handleCAS)
	mux.HandleFunc("POST /v1/session", s.handleSession)
	mux.HandleFunc("GET /v1/status", s.handleStatus)
	mux.HandleFunc("POST /v1/transfer/{id}", s.handleTransfer)
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	key, ok := checkKey(w, r.PathValue("key"))
	if !ok {
		return
	}
	result, err := s.read(r.Context(), key)
	switch {
	case err != nil:
		s.fail(w, r, err)
	case !result.Found:
		http.Error(w, "no such key", http.StatusNotFound)
	default:
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		_, _ = io.WriteString(w, result.Value)
	}
}

func (s *Server) handlePut(w http.ResponseWriter, r *http.Request) {
	value, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxValue))
	if err != nil {
		http.Error(w, "the value cannot be read or is larger than 1 MiB", http.StatusRequestEntityTooLarge)
		return
	}
	if _, ok := s.change(w, r, kv.Command{Op: kv.OpPut, Key: r.PathValue("key"), Value: string(value)}); ok {
		w.WriteHeader(http.StatusNoContent)
	}
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	result, ok := s.change(w, r, kv.Command{Op: kv.OpDelete, Key: r.PathValue("key")})
	switch {
	case !ok:
	case !result.Found:
		http.Error(w, "no such key", http.StatusNotFound)
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}

func (s *Server) handleCAS(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Content-Type") != "application/json" {
		http.Error(w, "send application/json", http.StatusUnsupportedMediaType)
		return
	}
	// Two values and a key, with room for JSON escapes.
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 6*(2*maxValue+maxKey)))
	var req CASRequest
	// encoding/json would quietly replace bytes that are not UTF-8.
	if err != nil || !utf8.Valid(body) || json.Unmarshal(body, &req) != nil {
		http.Error(w, "the body is not a valid request", http.StatusBadRequest)
		return
	}
	if len(req.Value) > maxValue {
		http.Error(w, "the value is larger than 1 MiB", http.StatusRequestEntityTooLarge)
		return
	}
	c := kv.Command{Op: kv.OpCAS, Key: req.Key, Value: req.Value, ExpectAbsent: req.Expect == nil}
	if req.Expect != nil {
		c.Expect = *req.Expect
	}
	result, ok := s.change(w, r, c)
	if !ok {
		return
	}
	resp := CASResponse{Swapped: result.Code == kv.OK}
	if resp.Binary = !utf8.ValidString(result.Value); result.Found && !resp.Binary {
		resp.Current = &result.Value
	}
	writeJSON(w, resp)
}

func (s *Server) handleSession(w http.ResponseWriter, r *http.Request) {
	result, err := s.write(r.Context(), kv.Command{Op: kv.OpRegister})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, SessionResponse{result.Session})
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	st, err := s.status(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, StatusResponse{
		ID: uint64(st.ID), Role: st.Role.String(), Term: st.Term, Leader: uint64(st.Leader),
		Commit: st.Commit, Applied: st.Applied, Last: st.LastIndex, Snapshot: st.SnapshotIndex, Keys: st.Keys,
	})
}

func (s *Server) handleTransfer(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
	if _, known := s.cfg.Peers[raft.NodeID(id)]; err != nil || !known {
		http.Error(w, "no such replica", http.StatusBadRequest)
		return
	}
	if err := s.transfer(r.Context(), raft.NodeID(id)); err != nil {
		if errors.Is(err, raft.ErrNotLeader) {
			err = node.ErrNotLeader
		}
		s.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusAccepted)
}

// change carries out a write. If it returns false, it has answered already.
func (s *Server) change(w http.ResponseWriter, r *http.Request, c kv.Command) (kv.Result, bool) {
	var ok bool
	if c.Key, ok = checkKey(w, c.Key); !ok {
		return kv.Result{}, false
	}
	if header := r.Header.Get(SessionHeader); header != "" {
		var errSession, errSeq error
		c.Session, errSession = strconv.ParseUint(header, 10, 64)
		c.Seq, errSeq = strconv.ParseUint(r.Header.Get(SeqHeader), 10, 64)
		if errSession != nil || errSeq != nil || c.Session == 0 || c.Seq == 0 {
			http.Error(w, SessionHeader+" and "+SeqHeader+" must be positive numbers", http.StatusBadRequest)
			return kv.Result{}, false
		}
	}
	result, err := s.write(r.Context(), c)
	if err != nil {
		s.fail(w, r, err)
		return kv.Result{}, false
	}
	switch result.Code {
	case kv.SessionExpired:
		http.Error(w, "the session is unknown or expired, an earlier attempt may have been carried out", http.StatusGone)
	case kv.StaleSeq:
		http.Error(w, "the session has moved on to a later write", http.StatusConflict)
	case kv.Invalid:
		http.Error(w, "invalid command", http.StatusBadRequest)
	default:
		return result, true
	}
	return kv.Result{}, false
}

func checkKey(w http.ResponseWriter, key string) (string, bool) {
	if key == "" || len(key) > maxKey {
		http.Error(w, "keys have 1 to 1024 bytes", http.StatusBadRequest)
		return "", false
	}
	return key, true
}

// fail answers a request that did not work out. The status tells a client what
// it may assume: with 307 and 503 nothing has happened and nothing will, with
// 504 a write may still take effect.
func (s *Server) fail(w http.ResponseWriter, r *http.Request, err error) {
	leader := raft.NodeID(s.leader.Load())
	switch {
	case !errors.Is(err, node.ErrNotLeader):
		http.Error(w, err.Error(), http.StatusGatewayTimeout)
	case leader == raft.None || leader == s.cfg.ID:
		w.Header().Set("Retry-After", "1")
		http.Error(w, "there is no leader at the moment", http.StatusServiceUnavailable)
	default:
		http.Redirect(w, r, "http://"+s.cfg.Peers[leader]+r.URL.RequestURI(), http.StatusTemporaryRedirect)
	}
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
