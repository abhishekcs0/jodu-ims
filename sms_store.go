package main

import (
	"errors"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/damonto/ims-go"
)

const maxStoredMessages = 300

type SMSMessage struct {
	ID     string `json:"id"`
	Dir    string `json:"dir"` // "in" or "out"
	Addr   string `json:"addr"`
	From   string `json:"from,omitempty"`
	To     string `json:"to,omitempty"`
	Text   string `json:"text"`
	TS     string `json:"ts"`
	TSUnix int64  `json:"ts_unix"`
	Unread bool   `json:"unread"`
	Status string `json:"status"` // received, sending, submitted, accepted, delivered, failed
	Parts  int    `json:"parts,omitempty"`
	CallID string `json:"call_id,omitempty"`
	Error  string `json:"error,omitempty"`
}

type SMSStore struct {
	path string
	mu   sync.RWMutex
	msgs []SMSMessage
	seq  atomic.Uint64
}

func NewSMSStore(path string) (*SMSStore, error) {
	st := &SMSStore{path: path}
	if path != "" {
		raw, err := os.ReadFile(path)
		if err == nil && len(raw) > 0 {
			if err := json.Unmarshal(raw, &st.msgs); err != nil {
				return nil, fmt.Errorf("loading sms store %s: %w", path, err)
			}
		} else if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("reading sms store %s: %w", path, err)
		}
	}
	st.seq.Store(uint64(time.Now().UnixNano()))
	return st, nil
}

func (s *SMSStore) nextID() string {
	n := s.seq.Add(1)
	return fmt.Sprintf("sms-%d", n)
}

func (s *SMSStore) AddIncoming(msg ims.SMS) SMSMessage {
	ts := msg.ReceivedAt
	if ts.IsZero() {
		ts = time.Now()
	}
	ts = ts.Local()
	addr := strings.TrimSpace(msg.From)
	if addr == "" {
		addr = extractSIPUser(msg.FromURI)
	}
	rec := SMSMessage{
		ID:     s.nextID(),
		Dir:    "in",
		Addr:   addr,
		From:   addr,
		To:     strings.TrimSpace(msg.To),
		Text:   msg.Text,
		TS:     ts.Format("2006-01-02 15:04:05 -0700"),
		TSUnix: ts.Unix(),
		Unread: true,
		Status: "received",
		CallID: msg.CallID,
	}
	s.prepend(rec)
	return rec
}

func (s *SMSStore) AddOutgoing(to, text string) SMSMessage {
	ts := time.Now().Local()
	rec := SMSMessage{
		ID:     s.nextID(),
		Dir:    "out",
		Addr:   strings.TrimSpace(to),
		To:     strings.TrimSpace(to),
		Text:   text,
		TS:     ts.Format("2006-01-02 15:04:05 -0700"),
		TSUnix: ts.Unix(),
		Unread: false,
		Status: "sending",
	}
	s.prepend(rec)
	return rec
}

func statusRank(st string) int {
	switch st {
	case "sending":
		return 1
	case "submitted":
		return 2
	case "accepted":
		return 3
	case "retrying":
		return 4
	case "delivered", "failed":
		return 5
	default:
		return 0
	}
}

func (s *SMSStore) UpdateOutgoing(id, status, callID, errMsg string, parts int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	changed := false
	for i := range s.msgs {
		if s.msgs[i].ID != id {
			continue
		}
		if status != "" && statusRank(status) > statusRank(s.msgs[i].Status) {
			s.msgs[i].Status = status
			changed = true
		}
		if callID != "" && s.msgs[i].CallID != callID {
			s.msgs[i].CallID = callID
			changed = true
		}
		if errMsg != "" && s.msgs[i].Error != errMsg {
			s.msgs[i].Error = errMsg
			changed = true
		}
		if parts > 0 && s.msgs[i].Parts != parts {
			s.msgs[i].Parts = parts
			changed = true
		}
		break
	}
	if changed {
		_ = s.persistLocked()
	}
}

func (s *SMSStore) prepend(rec SMSMessage) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]SMSMessage, 0, min(len(s.msgs)+1, maxStoredMessages))
	out = append(out, rec)
	out = append(out, s.msgs...)
	if len(out) > maxStoredMessages {
		out = out[:maxStoredMessages]
	}
	s.msgs = out
	_ = s.persistLocked()
}

func (s *SMSStore) List() []SMSMessage {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]SMSMessage, len(s.msgs))
	copy(out, s.msgs)
	return out
}

func (s *SMSStore) Counts() (total int, unread int) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	total = len(s.msgs)
	for _, m := range s.msgs {
		if m.Dir == "in" && m.Unread {
			unread++
		}
	}
	return total, unread
}

func (s *SMSStore) Delete(ids []string) int {
	if len(ids) == 0 {
		return 0
	}
	drop := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		id = strings.TrimSpace(id)
		if id != "" {
			drop[id] = struct{}{}
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	kept := make([]SMSMessage, 0, len(s.msgs))
	deleted := 0
	for _, m := range s.msgs {
		if _, ok := drop[m.ID]; ok {
			deleted++
			continue
		}
		kept = append(kept, m)
	}
	if deleted > 0 {
		s.msgs = kept
		_ = s.persistLocked()
	}
	return deleted
}

func (s *SMSStore) MarkAllRead() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	marked := 0
	for i := range s.msgs {
		if s.msgs[i].Dir == "in" && s.msgs[i].Unread {
			s.msgs[i].Unread = false
			marked++
		}
	}
	if marked > 0 {
		_ = s.persistLocked()
	}
	return marked
}

func (s *SMSStore) persistLocked() error {
	if s.path == "" {
		return nil
	}
	raw, err := json.MarshalIndent(s.msgs, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	return writeFileAtomic(s.path, raw, 0600)
}

func extractSIPUser(uri string) string {
	uri = strings.TrimSpace(uri)
	if uri == "" {
		return ""
	}
	uri = strings.Trim(uri, "<>")
	if i := strings.IndexByte(uri, ';'); i >= 0 {
		uri = uri[:i]
	}
	if strings.HasPrefix(strings.ToLower(uri), "tel:") {
		return uri[4:]
	}
	if u, err := url.Parse(uri); err == nil && u.User != nil {
		return u.User.Username()
	}
	if strings.HasPrefix(strings.ToLower(uri), "sip:") || strings.HasPrefix(strings.ToLower(uri), "sips:") {
		rest := uri[strings.IndexByte(uri, ':')+1:]
		if at := strings.IndexByte(rest, '@'); at >= 0 {
			return rest[:at]
		}
	}
	return uri
}
