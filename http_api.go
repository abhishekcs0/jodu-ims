package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/damonto/ims-go"
)

type HTTPServer struct {
	addr    string
	cfg     *Config
	ims     *ims.Client
	store   *SMSStore
	sip     *SIPBridge
	started time.Time
	logger  *slog.Logger
	srv     *http.Server
}

func StartHTTPServer(addr string, cfg *Config, client *ims.Client, store *SMSStore, sip *SIPBridge, logger *slog.Logger) (*HTTPServer, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	s := &HTTPServer{
		addr:    addr,
		cfg:     cfg,
		ims:     client,
		store:   store,
		sip:     sip,
		started: time.Now(),
		logger:  logger,
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/status", s.handleStatus)
	mux.HandleFunc("/sip", s.handleSIP)
	mux.HandleFunc("/sms", s.handleSMSList)
	mux.HandleFunc("/sms/send", s.handleSMSSend)
	mux.HandleFunc("/sms/delete", s.handleSMSDelete)
	mux.HandleFunc("/sms/read", s.handleSMSRead)
	s.srv = &http.Server{
		Handler:      mux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 35 * time.Second,
	}
	go func() {
		if err := s.srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.logger.Error("http api stopped", "err", err)
		}
	}()
	return s, nil
}

func (s *HTTPServer) Close() {
	if s.srv == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = s.srv.Shutdown(ctx)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *HTTPServer) handleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"ok": false, "error": "method not allowed"})
		return
	}
	st := s.ims.State()
	reg := s.ims.Registration()
	sipSnap := s.sip.Snapshot()
	total, unread := s.store.Counts()
	errMsg := ""
	if st.LastError != nil {
		errMsg = st.LastError.Error()
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":             true,
		"ims_status":     string(st.Status),
		"registered":     reg.Registered,
		"active":         st.Active,
		"msisdn":         reg.MSISDN,
		"imei_masked":    MaskedIMEI(s.cfg.IMEI),
		"ims_error":      errMsg,
		"sip_listen":     s.cfg.SIPListen,
		"sip_registered": sipSnap.Registered,
		"sip_contact":    sipSnap.ContactURI,
		"sip_user_agent": sipSnap.UserAgent,
		"sip_expires_in": sipSnap.ExpiresIn,
		"active_call":    sipSnap.ActiveCall,
		"call_dir":       sipSnap.CallDir,
		"call_peer":      sipSnap.CallPeer,
		"call_state":     sipSnap.CallState,
		"sms_count":      total,
		"sms_unread":     unread,
		"uptime_s":       int64(time.Since(s.started).Seconds()),
		"rss_kb":         readSelfRSSKB(),
	})
}

func (s *HTTPServer) handleSIP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"ok": false, "error": "method not allowed"})
		return
	}
	host, portStr, err := net.SplitHostPort(s.cfg.SIPListen)
	if err != nil {
		host = s.cfg.SIPListen
		portStr = "5060"
	}
	port, _ := strconv.Atoi(portStr)
	sipSnap := s.sip.Snapshot()
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":             true,
		"server":         host,
		"port":           port,
		"transport":      "UDP",
		"domain":         host,
		"username":       s.cfg.SIPUser,
		"password":       s.cfg.SIPPassword,
		"registered":     sipSnap.Registered,
		"contact":        sipSnap.ContactURI,
		"user_agent":     sipSnap.UserAgent,
		"expires_in":     sipSnap.ExpiresIn,
		"active_call":    sipSnap.ActiveCall,
		"call_dir":       sipSnap.CallDir,
		"call_peer":      sipSnap.CallPeer,
		"call_state":     sipSnap.CallState,
	})
}

func (s *HTTPServer) handleSMSList(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"ok": false, "error": "method not allowed"})
		return
	}
	if r.URL.Query().Get("mark_read") == "1" {
		s.store.MarkAllRead()
	}
	reg := s.ims.Registration()
	total, unread := s.store.Counts()
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":         true,
		"registered": reg.Registered,
		"msisdn":     reg.MSISDN,
		"count":      total,
		"unread":     unread,
		"messages":   s.store.List(),
	})
}

func (s *HTTPServer) handleSMSSend(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"ok": false, "error": "method not allowed"})
		return
	}
	var req struct {
		To   string `json:"to"`
		Text string `json:"text"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32*1024)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid JSON body"})
		return
	}
	to := sanitizeSMSRecipient(req.To)
	text := req.Text
	if to == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid recipient number"})
		return
	}
	if strings.TrimSpace(text) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "message text cannot be empty"})
		return
	}
	if !s.ims.Registration().Registered {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"ok": false, "error": "IMS/VoWiFi is not registered yet"})
		return
	}

	rec := s.store.AddOutgoing(to, text)
	sendCtx, cancel := context.WithTimeout(r.Context(), 25*time.Second)
	defer cancel()
	sub, err := s.ims.SMS().Send(sendCtx, to, text)
	if err != nil {
		errMsg := err.Error()
		s.store.UpdateOutgoing(rec.ID, "failed", "", errMsg, sub.SegmentCount)
		if sub.Updates != nil {
			sub.Close()
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":     false,
			"id":     rec.ID,
			"parts":  sub.SegmentCount,
			"status": "failed",
			"error":  errMsg,
		})
		return
	}

	callID := ""
	if len(sub.Segments) > 0 {
		callID = sub.Segments[0].CallID
	}
	s.store.UpdateOutgoing(rec.ID, "submitted", callID, "", sub.SegmentCount)
	go s.trackSubmissionUpdates(rec.ID, sub)

	writeJSON(w, http.StatusOK, map[string]any{
		"ok":     true,
		"id":     rec.ID,
		"parts":  sub.SegmentCount,
		"call_id": callID,
		"status": "submitted",
	})
}

func (s *HTTPServer) trackSubmissionUpdates(id string, sub ims.SMSSubmission) {
	defer sub.Close()
	timer := time.NewTimer(15 * time.Minute)
	defer timer.Stop()
	for {
		select {
		case u, ok := <-sub.Updates:
			if !ok {
				return
			}
			state := mapSubmissionState(u.State)
			errMsg := ""
			if u.HasRPCause && (u.State == ims.SMSRejectedBySMSC || u.State == ims.SMSDeliveryFailed) {
				errMsg = "RP cause " + strconv.Itoa(int(u.RPCause))
			}
			s.store.UpdateOutgoing(id, state, u.CallID, errMsg, u.SegmentCount)
			if state == "delivered" || state == "failed" {
				return
			}
		case <-timer.C:
			return
		}
	}
}

func mapSubmissionState(st ims.SMSSubmissionState) string {
	switch st {
	case ims.SMSSubmittedToIMS:
		return "submitted"
	case ims.SMSAcceptedBySMSC:
		return "accepted"
	case ims.SMSRejectedBySMSC, ims.SMSDeliveryFailed:
		return "failed"
	case ims.SMSDelivered, ims.SMSDeliveryCompleted:
		return "delivered"
	case ims.SMSDeliveryRetrying:
		return "retrying"
	default:
		return ""
	}
}

func (s *HTTPServer) handleSMSDelete(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"ok": false, "error": "method not allowed"})
		return
	}
	var req struct {
		ID  string   `json:"id"`
		IDs []string `json:"ids"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16*1024)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid JSON body"})
		return
	}
	ids := append([]string(nil), req.IDs...)
	if strings.TrimSpace(req.ID) != "" {
		ids = append(ids, strings.Split(req.ID, ",")...)
	}
	deleted := s.store.Delete(ids)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "deleted": deleted})
}

func (s *HTTPServer) handleSMSRead(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"ok": false, "error": "method not allowed"})
		return
	}
	marked := s.store.MarkAllRead()
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "marked": marked})
}

func sanitizeSMSRecipient(raw string) string {
	s := strings.NewReplacer(" ", "", "-", "", "(", "", ")", "").Replace(strings.TrimSpace(raw))
	if len(s) < 3 || len(s) > 22 {
		return ""
	}
	start := 0
	if s[0] == '+' {
		start = 1
	}
	if start >= len(s) {
		return ""
	}
	if !isAllDigits(s[start:]) {
		return ""
	}
	return s
}

func readSelfRSSKB() int64 {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				v, _ := strconv.ParseInt(fields[1], 10, 64)
				return v
			}
		}
	}
	return 0
}
