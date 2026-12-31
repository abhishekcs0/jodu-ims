package main

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/damonto/ims-go"
	imsvoice "github.com/damonto/ims-go/ims/voice"
)

const (
	sipRealm         = "jodu-ims"
	maxCachedNonces  = 64
	defaultRegExpiry = 600
)

type SIPSnapshot struct {
	Registered bool
	ContactURI string
	UserAgent  string
	ExpiresIn  int64
	ActiveCall bool
	CallDir    string
	CallPeer   string
	CallState  string
}

type sipRegistration struct {
	ContactURI string
	Addr       *net.UDPAddr
	UserAgent  string
	ExpiresAt  time.Time
}

type sipActiveCall struct {
	dir           string // "out" or "in"
	peer          string
	lanCallID     string
	lanRemoteAddr *net.UDPAddr
	lanContactURI string
	lanRTPAddr    *net.UDPAddr
	lanDTMFPT     int
	lanConn       *net.UDPConn
	lanLocalPort  int
	localSDP      []byte

	// Signaling headers for transaction/dialog replies & BYE/CANCEL
	invReqURI   string
	invVia      []string
	invFrom     string
	invTo       string // with tag once established/1xx
	invOrigTo   string // original To before tag (for CANCEL)
	invCSeq     int
	localTag    string
	remoteCSeq  int
	ourCSeq     int
	lastRespRaw []byte

	imsCallID string
	imsCall   *imsvoice.Call
	bridge    *MediaBridge

	dialCancel    context.CancelFunc
	provisionalRx bool
	okSent        bool
	ackRx         bool
	ended         bool
	byeCh         chan struct{}
	cancelWait    chan struct{}
}

type SIPBridge struct {
	cfg     *Config
	ims     *ims.Client
	conn    *net.UDPConn
	sipHost string
	sipPort int
	logger  *slog.Logger

	nonceMu sync.Mutex
	nonces  []string

	mu     sync.Mutex
	reg    *sipRegistration
	active *sipActiveCall

	stopOnce sync.Once
	stopCh   chan struct{}
	wg       sync.WaitGroup
}

func StartSIPBridge(ctx context.Context, cfg *Config, client *ims.Client, logger *slog.Logger) (*SIPBridge, error) {
	host, portStr, err := net.SplitHostPort(cfg.SIPListen)
	if err != nil {
		return nil, fmt.Errorf("invalid sip_listen %q: %w", cfg.SIPListen, err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port <= 0 || port > 65535 {
		return nil, fmt.Errorf("invalid sip_listen port %q", portStr)
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return nil, fmt.Errorf("invalid sip_listen IP %q", host)
	}

	var conn *net.UDPConn
	for attempt := 0; attempt < 15; attempt++ {
		conn, err = net.ListenUDP("udp4", &net.UDPAddr{IP: ip, Port: port})
		if err == nil {
			break
		}
		if attempt == 0 {
			logger.Warn("waiting to bind SIP UDP socket", "addr", cfg.SIPListen, "err", err)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	if err != nil {
		return nil, fmt.Errorf("listening SIP UDP on %s: %w", cfg.SIPListen, err)
	}

	sb := &SIPBridge{
		cfg:     cfg,
		ims:     client,
		conn:    conn,
		sipHost: host,
		sipPort: port,
		logger:  logger,
		stopCh:  make(chan struct{}),
	}
	sb.wg.Add(1)
	go sb.serveUDP(ctx)
	return sb, nil
}

func (s *SIPBridge) Close() {
	s.stopOnce.Do(func() {
		close(s.stopCh)
		if s.conn != nil {
			_ = s.conn.Close()
		}
		s.mu.Lock()
		ac := s.active
		s.active = nil
		s.mu.Unlock()
		if ac != nil {
			s.cleanupCallLocked(ac, true)
		}
	})
	s.wg.Wait()
}

func (s *SIPBridge) Snapshot() SIPSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	var snap SIPSnapshot
	now := time.Now()
	if s.reg != nil && now.Before(s.reg.ExpiresAt) {
		snap.Registered = true
		snap.ContactURI = s.reg.ContactURI
		snap.UserAgent = s.reg.UserAgent
		snap.ExpiresIn = int64(s.reg.ExpiresAt.Sub(now).Seconds())
	}
	if s.active != nil {
		snap.ActiveCall = true
		snap.CallDir = s.active.dir
		snap.CallPeer = s.active.peer
		if s.active.imsCall != nil {
			snap.CallState = string(s.active.imsCall.State())
		} else if s.active.okSent {
			snap.CallState = "active"
		} else {
			snap.CallState = "ringing"
		}
	}
	return snap
}

func (s *SIPBridge) serveUDP(ctx context.Context) {
	defer s.wg.Done()
	buf := make([]byte, 16384)
	for {
		n, addr, err := s.conn.ReadFromUDP(buf)
		if err != nil {
			select {
			case <-s.stopCh:
				return
			case <-ctx.Done():
				return
			default:
				continue
			}
		}
		pkt := append([]byte(nil), buf[:n]...)
		if len(bytes.TrimSpace(pkt)) == 0 {
			// SIP CRLF NAT keepalive ping
			continue
		}
		msg, err := parseSIPMessage(pkt)
		if err != nil {
			continue
		}
		if msg.IsResponse {
			s.handleResponse(ctx, msg, addr)
		} else {
			s.handleRequest(ctx, msg, addr)
		}
	}
}

func (s *SIPBridge) sendRaw(data []byte, addr *net.UDPAddr) {
	if addr == nil || len(data) == 0 {
		return
	}
	_, _ = s.conn.WriteToUDP(data, addr)
}

func (s *SIPBridge) handleRequest(ctx context.Context, msg *sipMsg, addr *net.UDPAddr) {
	switch msg.Method {
	case "REGISTER":
		s.handleRegister(msg, addr)
	case "OPTIONS":
		tag := ensureTag(msg.Header("To"))
		resp := buildSIPResponse(msg, addr, 200, "OK", tag, map[string]string{
			"Allow":          "INVITE, ACK, CANCEL, BYE, OPTIONS",
			"Content-Length": "0",
		}, nil)
		s.sendRaw(resp, addr)
	case "INVITE":
		s.handleIncomingLANInvite(ctx, msg, addr)
	case "ACK":
		s.handleLANACK(msg)
	case "CANCEL":
		s.handleLANCancel(msg, addr)
	case "BYE":
		s.handleLANBye(msg, addr)
	default:
		tag := ensureTag(msg.Header("To"))
		resp := buildSIPResponse(msg, addr, 405, "Method Not Allowed", tag, map[string]string{
			"Allow":          "INVITE, ACK, CANCEL, BYE, OPTIONS",
			"Content-Length": "0",
		}, nil)
		s.sendRaw(resp, addr)
	}
}

func (s *SIPBridge) handleRegister(msg *sipMsg, addr *net.UDPAddr) {
	authHdr := msg.Header("Authorization")
	if authHdr == "" || !s.verifyDigest("REGISTER", authHdr) {
		nonce := s.issueNonce()
		tag := ensureTag(msg.Header("To"))
		resp := buildSIPResponse(msg, addr, 401, "Unauthorized", tag, map[string]string{
			"WWW-Authenticate": fmt.Sprintf(`Digest realm="%s", nonce="%s", qop="auth", algorithm=MD5`, sipRealm, nonce),
			"Content-Length":   "0",
		}, nil)
		s.sendRaw(resp, addr)
		return
	}

	exp := defaultRegExpiry
	if eStr := msg.Header("Expires"); eStr != "" {
		if v, err := strconv.Atoi(strings.TrimSpace(eStr)); err == nil {
			exp = v
		}
	}
	contact := strings.TrimSpace(msg.Header("Contact"))
	if p := extractParam(contact, "expires"); p != "" {
		if v, err := strconv.Atoi(p); err == nil {
			exp = v
		}
	}

	contactURI := extractURI(contact)
	if contactURI == "" {
		contactURI = fmt.Sprintf("sip:%s@%s:%d", s.cfg.SIPUser, addr.IP.String(), addr.Port)
	}

	s.mu.Lock()
	if exp <= 0 {
		s.reg = nil
		s.mu.Unlock()
		tag := ensureTag(msg.Header("To"))
		resp := buildSIPResponse(msg, addr, 200, "OK", tag, map[string]string{
			"Expires":        "0",
			"Content-Length": "0",
		}, nil)
		s.sendRaw(resp, addr)
		s.logger.Info("LAN SIP unregistered", "from", addr.String())
		return
	}
	if exp < 60 {
		exp = 60
	} else if exp > 3600 {
		exp = 3600
	}
	s.reg = &sipRegistration{
		ContactURI: contactURI,
		Addr:       cloneUDPAddr(addr),
		UserAgent:  msg.Header("User-Agent"),
		ExpiresAt:  time.Now().Add(time.Duration(exp) * time.Second),
	}
	s.mu.Unlock()

	s.logger.Info("LAN SIP registered", "contact", contactURI, "addr", addr.String(), "ua", msg.Header("User-Agent"), "expires", exp)
	tag := ensureTag(msg.Header("To"))
	resp := buildSIPResponse(msg, addr, 200, "OK", tag, map[string]string{
		"Contact":        fmt.Sprintf("<%s>;expires=%d", contactURI, exp),
		"Expires":        strconv.Itoa(exp),
		"Allow":          "INVITE, ACK, CANCEL, BYE, OPTIONS",
		"Content-Length": "0",
	}, nil)
	s.sendRaw(resp, addr)
}

func (s *SIPBridge) handleIncomingLANInvite(ctx context.Context, msg *sipMsg, addr *net.UDPAddr) {
	callID := msg.Header("Call-ID")

	// Check retransmitted INVITE for already active call first
	s.mu.Lock()
	if s.active != nil && s.active.lanCallID == callID && s.active.dir == "out" {
		raw := append([]byte(nil), s.active.lastRespRaw...)
		s.mu.Unlock()
		if len(raw) > 0 {
			s.sendRaw(raw, addr)
		}
		return
	}
	s.mu.Unlock()

	authHdr := msg.Header("Proxy-Authorization")
	if authHdr == "" {
		authHdr = msg.Header("Authorization")
	}
	if authHdr == "" || !s.verifyDigest("INVITE", authHdr) {
		nonce := s.issueNonce()
		tag := ensureTag(msg.Header("To"))
		resp := buildSIPResponse(msg, addr, 407, "Proxy Authentication Required", tag, map[string]string{
			"Proxy-Authenticate": fmt.Sprintf(`Digest realm="%s", nonce="%s", qop="auth", algorithm=MD5`, sipRealm, nonce),
			"Content-Length":     "0",
		}, nil)
		s.sendRaw(resp, addr)
		return
	}

	dest := extractDialTarget(msg.ReqURI)
	if dest == "" {
		tag := ensureTag(msg.Header("To"))
		resp := buildSIPResponse(msg, addr, 404, "Not Found", tag, map[string]string{"Content-Length": "0"}, nil)
		s.sendRaw(resp, addr)
		return
	}
	if !s.ims.Registration().Registered {
		tag := ensureTag(msg.Header("To"))
		resp := buildSIPResponse(msg, addr, 503, "Service Unavailable (VoWiFi offline)", tag, map[string]string{"Content-Length": "0"}, nil)
		s.sendRaw(resp, addr)
		return
	}

	lanRTPAddr, dtmfPT, hasPCMU, err := parseLANSDP(msg.Body, addr.IP)
	if err != nil || !hasPCMU {
		tag := ensureTag(msg.Header("To"))
		resp := buildSIPResponse(msg, addr, 488, "Not Acceptable Here", tag, map[string]string{"Content-Length": "0"}, nil)
		s.sendRaw(resp, addr)
		return
	}

	lanConn, localRTPPort, err := OpenLANRTPSocket(s.sipHost)
	if err != nil {
		s.logger.Error("opening LAN RTP socket", "err", err)
		tag := ensureTag(msg.Header("To"))
		resp := buildSIPResponse(msg, addr, 500, "Internal Server Error", tag, map[string]string{"Content-Length": "0"}, nil)
		s.sendRaw(resp, addr)
		return
	}

	localTag, _ := randomHex(6)
	toWithTag := addTag(msg.Header("To"), localTag)
	cseqNum, _ := parseCSeq(msg.Header("CSeq"))
	localSDP := buildLANSDP(s.sipHost, localRTPPort, dtmfPT)

	trying := buildSIPResponse(msg, addr, 100, "Trying", "", map[string]string{"Content-Length": "0"}, nil)

	dialCtx, dialCancel := context.WithCancel(ctx)
	ac := &sipActiveCall{
		dir:           "out",
		peer:          dest,
		lanCallID:     callID,
		lanRemoteAddr: cloneUDPAddr(addr),
		lanContactURI: extractURI(msg.Header("Contact")),
		lanRTPAddr:    lanRTPAddr,
		lanDTMFPT:     dtmfPT,
		lanConn:       lanConn,
		lanLocalPort:  localRTPPort,
		localSDP:      localSDP,
		invVia:        stampedVias(msg.Headers["via"], addr),
		invFrom:       msg.Header("From"),
		invTo:         toWithTag,
		invOrigTo:     msg.Header("To"),
		invCSeq:       cseqNum,
		localTag:      localTag,
		ourCSeq:       1,
		lastRespRaw:   trying,
		dialCancel:    dialCancel,
		byeCh:         make(chan struct{}),
		cancelWait:    make(chan struct{}),
	}
	if ac.lanContactURI == "" {
		ac.lanContactURI = fmt.Sprintf("sip:%s@%s:%d", s.cfg.SIPUser, addr.IP.String(), addr.Port)
	}

	s.mu.Lock()
	if s.active != nil {
		s.mu.Unlock()
		dialCancel()
		_ = lanConn.Close()
		tag := ensureTag(msg.Header("To"))
		resp := buildSIPResponse(msg, addr, 486, "Busy Here", tag, map[string]string{"Content-Length": "0"}, nil)
		s.sendRaw(resp, addr)
		return
	}
	s.active = ac
	s.mu.Unlock()

	s.sendRaw(trying, addr)
	s.logger.Info("outgoing call dialing via VoWiFi", "to", dest, "lan_rtp", lanRTPAddr.String(), "local_rtp_port", localRTPPort)

	go s.runOutgoingDial(ctx, ac, dialCtx, dest)
}

func (s *SIPBridge) runOutgoingDial(rootCtx context.Context, ac *sipActiveCall, dialCtx context.Context, dest string) {
	call, err := s.ims.Voice().Dial(dialCtx, imsvoice.DialRequest{To: dest})
	if err != nil {
		s.logger.Info("outgoing call did not connect", "to", dest, "err", err)
		s.mu.Lock()
		stillSame := s.active == ac && !ac.ended
		if stillSame && !ac.okSent {
			s.active = nil
			ac.ended = true
		}
		s.mu.Unlock()
		if stillSame {
			resp := buildSIPResponseFromFields(ac.invVia, ac.invFrom, ac.invTo, ac.lanCallID, fmt.Sprintf("%d INVITE", ac.invCSeq), 480, "Temporarily Unavailable", map[string]string{"Content-Length": "0"}, nil)
			s.sendRaw(resp, ac.lanRemoteAddr)
			s.cleanupCallLocked(ac, false)
		}
		return
	}

	s.mu.Lock()
	if s.active != ac || ac.ended {
		s.mu.Unlock()
		hctx, hcancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = call.Hangup(hctx)
		hcancel()
		return
	}
	ac.imsCall = call
	ac.imsCallID = call.ID()
	if ac.bridge == nil && ac.lanConn != nil {
		mb, mbErr := StartMediaBridge(rootCtx, call, ac.lanConn, ac.lanRTPAddr, ac.lanDTMFPT, s.logger)
		if mbErr == nil {
			ac.bridge = mb
		}
	}
	okResp := buildSIPResponseFromFields(ac.invVia, ac.invFrom, ac.invTo, ac.lanCallID, fmt.Sprintf("%d INVITE", ac.invCSeq), 200, "OK", map[string]string{
		"Contact":        fmt.Sprintf("<sip:jodu@%s:%d>", s.sipHost, s.sipPort),
		"Content-Type":   "application/sdp",
		"Allow":          "INVITE, ACK, CANCEL, BYE, OPTIONS",
		"Content-Length": strconv.Itoa(len(ac.localSDP)),
	}, ac.localSDP)
	ac.okSent = true
	ac.lastRespRaw = okResp
	s.mu.Unlock()

	s.logger.Info("outgoing call answered", "to", dest, "codec", call.Media().Codec, "pt", call.Media().RemoteFormat.PayloadType)
	for i := 0; i < 10; i++ {
		s.mu.Lock()
		ackRx := ac.ackRx || ac.ended
		s.mu.Unlock()
		if ackRx {
			break
		}
		s.sendRaw(okResp, ac.lanRemoteAddr)
		time.Sleep(500 * time.Millisecond)
	}
}

func (s *SIPBridge) handleLANACK(msg *sipMsg) {
	callID := msg.Header("Call-ID")
	s.mu.Lock()
	if s.active != nil && s.active.lanCallID == callID {
		s.active.ackRx = true
	}
	s.mu.Unlock()
}

func (s *SIPBridge) handleLANCancel(msg *sipMsg, addr *net.UDPAddr) {
	callID := msg.Header("Call-ID")
	okCancel := buildSIPResponse(msg, addr, 200, "OK", ensureTag(msg.Header("To")), map[string]string{"Content-Length": "0"}, nil)
	s.sendRaw(okCancel, addr)

	s.mu.Lock()
	ac := s.active
	if ac == nil || ac.lanCallID != callID || ac.dir != "out" || ac.okSent {
		s.mu.Unlock()
		return
	}
	s.active = nil
	ac.ended = true
	s.mu.Unlock()

	resp487 := buildSIPResponseFromFields(ac.invVia, ac.invFrom, ac.invTo, ac.lanCallID, fmt.Sprintf("%d INVITE", ac.invCSeq), 487, "Request Terminated", map[string]string{"Content-Length": "0"}, nil)
	s.sendRaw(resp487, ac.lanRemoteAddr)
	if ac.dialCancel != nil {
		ac.dialCancel()
	}
	if ac.imsCall != nil {
		go func(c *imsvoice.Call) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = c.Hangup(ctx)
		}(ac.imsCall)
	}
	s.cleanupCallLocked(ac, false)
	s.logger.Info("outgoing call cancelled by LAN", "to", ac.peer)
}

func (s *SIPBridge) handleLANBye(msg *sipMsg, addr *net.UDPAddr) {
	okResp := buildSIPResponse(msg, addr, 200, "OK", ensureTag(msg.Header("To")), map[string]string{"Content-Length": "0"}, nil)
	s.sendRaw(okResp, addr)

	callID := msg.Header("Call-ID")
	s.mu.Lock()
	ac := s.active
	if ac == nil || ac.lanCallID != callID {
		s.mu.Unlock()
		return
	}
	s.active = nil
	ac.ended = true
	s.mu.Unlock()

	if ac.imsCall != nil {
		go func(c *imsvoice.Call) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = c.Hangup(ctx)
		}(ac.imsCall)
	}
	s.cleanupCallLocked(ac, false)
	s.logger.Info("call hung up by LAN", "peer", ac.peer)
}

func (s *SIPBridge) HandleIncomingCall(rootCtx context.Context, inc ims.IncomingCall) {
	caller := strings.TrimSpace(inc.FromNumber)
	if caller == "" {
		caller = extractSIPUser(inc.FromURI)
	}
	if caller == "" {
		caller = "Unknown"
	}

	s.mu.Lock()
	reg := s.reg
	regValid := reg != nil && time.Now().Before(reg.ExpiresAt)
	busy := s.active != nil
	if !regValid || busy {
		s.mu.Unlock()
		s.logger.Info("rejecting incoming call", "from", caller, "lan_registered", regValid, "busy", busy)
		go func() {
			rctx, rcancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer rcancel()
			_ = inc.Call.Reject(rctx, 486, "Busy Here")
		}()
		return
	}

	lanConn, localRTPPort, err := OpenLANRTPSocket(s.sipHost)
	if err != nil {
		s.mu.Unlock()
		s.logger.Error("incoming call RTP bind failed", "err", err)
		go func() {
			rctx, rcancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer rcancel()
			_ = inc.Call.Reject(rctx, 500, "Internal Server Error")
		}()
		return
	}

	lanCallID, _ := randomHex(8)
	lanCallID += "@" + s.sipHost
	localTag, _ := randomHex(6)
	branch, _ := randomHex(6)
	localSDP := buildLANSDP(s.sipHost, localRTPPort, defaultLANDTMFPT)

	fromHdr := fmt.Sprintf(`"%s" <sip:%s@%s>;tag=%s`, caller, caller, s.sipHost, localTag)
	toHdr := fmt.Sprintf("<sip:%s@%s>", s.cfg.SIPUser, s.sipHost)
	viaHdr := fmt.Sprintf("SIP/2.0/UDP %s:%d;rport;branch=z9hG4bK%s", s.sipHost, s.sipPort, branch)

	ac := &sipActiveCall{
		dir:           "in",
		peer:          caller,
		lanCallID:     lanCallID,
		lanRemoteAddr: cloneUDPAddr(reg.Addr),
		lanContactURI: reg.ContactURI,
		lanDTMFPT:     defaultLANDTMFPT,
		lanConn:       lanConn,
		lanLocalPort:  localRTPPort,
		localSDP:      localSDP,
		invReqURI:     reg.ContactURI,
		invVia:        []string{viaHdr},
		invFrom:       fromHdr,
		invTo:         toHdr,
		invOrigTo:     toHdr,
		invCSeq:       1,
		localTag:      localTag,
		ourCSeq:       1,
		imsCallID:     inc.Call.ID(),
		imsCall:       inc.Call,
		byeCh:         make(chan struct{}),
		cancelWait:    make(chan struct{}),
	}
	s.active = ac
	s.mu.Unlock()

	invRaw := buildSIPRequest("INVITE", reg.ContactURI, []headerKV{
		{"Via", viaHdr},
		{"Max-Forwards", "70"},
		{"From", fromHdr},
		{"To", toHdr},
		{"Call-ID", lanCallID},
		{"CSeq", "1 INVITE"},
		{"Contact", fmt.Sprintf("<sip:jodu@%s:%d>", s.sipHost, s.sipPort)},
		{"Allow", "INVITE, ACK, CANCEL, BYE, OPTIONS"},
		{"Content-Type", "application/sdp"},
		{"Content-Length", strconv.Itoa(len(localSDP))},
	}, localSDP)

	s.logger.Info("incoming VoWiFi call -> ringing LAN SIP", "from", caller, "target", reg.Addr.String())
	go func() {
		delays := []time.Duration{500 * time.Millisecond, 1 * time.Second, 2 * time.Second, 2 * time.Second}
		s.sendRaw(invRaw, ac.lanRemoteAddr)
		for _, d := range delays {
			select {
			case <-ac.cancelWait:
				return
			case <-time.After(d):
			}
			s.mu.Lock()
			stop := ac.provisionalRx || ac.okSent || ac.ended
			s.mu.Unlock()
			if stop {
				return
			}
			s.sendRaw(invRaw, ac.lanRemoteAddr)
		}
	}()
}

func (s *SIPBridge) handleResponse(ctx context.Context, msg *sipMsg, addr *net.UDPAddr) {
	callID := msg.Header("Call-ID")
	_, method := parseCSeq(msg.Header("CSeq"))

	s.mu.Lock()
	ac := s.active
	if ac == nil || ac.lanCallID != callID {
		s.mu.Unlock()
		return
	}

	if method == "BYE" {
		select {
		case <-ac.byeCh:
		default:
			close(ac.byeCh)
		}
		s.mu.Unlock()
		return
	}

	if method != "INVITE" || ac.dir != "in" {
		s.mu.Unlock()
		return
	}

	if msg.StatusCode >= 100 && msg.StatusCode < 200 {
		ac.provisionalRx = true
		if to := msg.Header("To"); to != "" && strings.Contains(to, "tag=") {
			ac.invTo = to
		}
		s.mu.Unlock()
		return
	}

	// Send ACK for any final response to INVITE (2xx or non-2xx)
	branch, _ := randomHex(6)
	targetURI := ac.invReqURI
	if c := extractURI(msg.Header("Contact")); c != "" {
		targetURI = c
		ac.lanContactURI = c
	}
	toHdr := ac.invTo
	if to := msg.Header("To"); to != "" {
		toHdr = to
		ac.invTo = to
	}
	ackRaw := buildSIPRequest("ACK", targetURI, []headerKV{
		{"Via", fmt.Sprintf("SIP/2.0/UDP %s:%d;rport;branch=z9hG4bK%s", s.sipHost, s.sipPort, branch)},
		{"Max-Forwards", "70"},
		{"From", ac.invFrom},
		{"To", toHdr},
		{"Call-ID", ac.lanCallID},
		{"CSeq", fmt.Sprintf("%d ACK", ac.invCSeq)},
		{"Content-Length", "0"},
	}, nil)

	if msg.StatusCode >= 200 && msg.StatusCode < 300 {
		if ac.okSent {
			s.mu.Unlock()
			s.sendRaw(ackRaw, addr)
			return
		}
		lanRTP, dtmfPT, hasPCMU, sdpErr := parseLANSDP(msg.Body, addr.IP)
		if sdpErr != nil || !hasPCMU {
			s.active = nil
			ac.ended = true
			s.mu.Unlock()
			s.sendRaw(ackRaw, addr)
			go func() {
				rctx, rcancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer rcancel()
				_ = ac.imsCall.Reject(rctx, 488, "Not Acceptable Here")
			}()
			s.cleanupCallLocked(ac, false)
			return
		}
		ac.okSent = true
		ac.lanRTPAddr = lanRTP
		ac.lanDTMFPT = dtmfPT
		ac.lanRemoteAddr = cloneUDPAddr(addr)
		closeOnceChan(ac.cancelWait)
		s.mu.Unlock()

		s.sendRaw(ackRaw, addr)
		go s.answerIncomingIMS(ctx, ac)
		return
	}

	// LAN declined / timed out (4xx/5xx/6xx)
	s.active = nil
	ac.ended = true
	closeOnceChan(ac.cancelWait)
	s.mu.Unlock()
	s.sendRaw(ackRaw, addr)
	go func() {
		rctx, rcancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer rcancel()
		_ = ac.imsCall.Reject(rctx, 486, "Busy Here")
	}()
	s.cleanupCallLocked(ac, false)
	s.logger.Info("incoming call declined by LAN SIP", "code", msg.StatusCode, "from", ac.peer)
}

func (s *SIPBridge) answerIncomingIMS(rootCtx context.Context, ac *sipActiveCall) {
	ansCtx, cancel := context.WithTimeout(rootCtx, 15*time.Second)
	err := ac.imsCall.Answer(ansCtx, imsvoice.MediaOffer{})
	cancel()
	if err != nil {
		s.logger.Error("answering IMS call failed", "err", err)
		s.sendLANBye(ac)
		s.mu.Lock()
		if s.active == ac {
			s.active = nil
		}
		ac.ended = true
		s.mu.Unlock()
		s.cleanupCallLocked(ac, false)
		return
	}
	s.mu.Lock()
	if s.active == ac && !ac.ended && ac.bridge == nil && ac.lanConn != nil {
		mb, mbErr := StartMediaBridge(rootCtx, ac.imsCall, ac.lanConn, ac.lanRTPAddr, ac.lanDTMFPT, s.logger)
		if mbErr == nil {
			ac.bridge = mb
		}
	}
	s.mu.Unlock()
	s.logger.Info("incoming call active", "from", ac.peer, "codec", ac.imsCall.Media().Codec)
}

func (s *SIPBridge) HandleCallEvent(rootCtx context.Context, ev ims.CallEvent) {
	s.mu.Lock()
	ac := s.active
	if ac == nil {
		s.mu.Unlock()
		return
	}
	if ac.imsCall == nil && ac.dir == "out" && ev.Call != nil && ev.Call.Direction() == imsvoice.CallDirectionOutgoing {
		ac.imsCall = ev.Call
		ac.imsCallID = ev.CallID
	}
	if ac.imsCallID != "" && ev.CallID != "" && ac.imsCallID != ev.CallID {
		s.mu.Unlock()
		return
	}

	switch ev.State {
	case imsvoice.CallStateRinging:
		if ac.dir == "out" && !ac.okSent && !ac.ended {
			ring := buildSIPResponseFromFields(ac.invVia, ac.invFrom, ac.invTo, ac.lanCallID, fmt.Sprintf("%d INVITE", ac.invCSeq), 180, "Ringing", map[string]string{
				"Contact":        fmt.Sprintf("<sip:jodu@%s:%d>", s.sipHost, s.sipPort),
				"Content-Length": "0",
			}, nil)
			ac.lastRespRaw = ring
			addr := ac.lanRemoteAddr
			s.mu.Unlock()
			s.sendRaw(ring, addr)
			return
		}
	case imsvoice.CallStateEarlyMedia:
		if ac.dir == "out" && !ac.okSent && !ac.ended {
			if ac.bridge == nil && ac.lanConn != nil && ev.Call != nil {
				mb, err := StartMediaBridge(rootCtx, ev.Call, ac.lanConn, ac.lanRTPAddr, ac.lanDTMFPT, s.logger)
				if err == nil {
					ac.bridge = mb
				}
			}
			prog := buildSIPResponseFromFields(ac.invVia, ac.invFrom, ac.invTo, ac.lanCallID, fmt.Sprintf("%d INVITE", ac.invCSeq), 183, "Session Progress", map[string]string{
				"Contact":        fmt.Sprintf("<sip:jodu@%s:%d>", s.sipHost, s.sipPort),
				"Content-Type":   "application/sdp",
				"Content-Length": strconv.Itoa(len(ac.localSDP)),
			}, ac.localSDP)
			ac.lastRespRaw = prog
			addr := ac.lanRemoteAddr
			s.mu.Unlock()
			s.sendRaw(prog, addr)
			return
		}
	case imsvoice.CallStateEnded, imsvoice.CallStateFailed:
		if ac.ended {
			s.mu.Unlock()
			return
		}
		s.active = nil
		ac.ended = true
		closeOnceChan(ac.cancelWait)
		s.mu.Unlock()

		s.logger.Info("IMS call ended", "peer", ac.peer, "state", ev.State, "cause", ev.Cause)
		if ac.dir == "in" && !ac.okSent {
			s.sendLANCancel(ac)
		} else if ac.okSent {
			s.sendLANBye(ac)
		} else if ac.dir == "out" {
			resp := buildSIPResponseFromFields(ac.invVia, ac.invFrom, ac.invTo, ac.lanCallID, fmt.Sprintf("%d INVITE", ac.invCSeq), 480, "Temporarily Unavailable", map[string]string{"Content-Length": "0"}, nil)
			s.sendRaw(resp, ac.lanRemoteAddr)
		}
		s.cleanupCallLocked(ac, false)
		return
	}
	s.mu.Unlock()
}

func (s *SIPBridge) sendLANCancel(ac *sipActiveCall) {
	cancelRaw := buildSIPRequest("CANCEL", ac.invReqURI, []headerKV{
		{"Via", ac.invVia[0]},
		{"Max-Forwards", "70"},
		{"From", ac.invFrom},
		{"To", ac.invOrigTo},
		{"Call-ID", ac.lanCallID},
		{"CSeq", fmt.Sprintf("%d CANCEL", ac.invCSeq)},
		{"Content-Length", "0"},
	}, nil)
	s.sendRaw(cancelRaw, ac.lanRemoteAddr)
}

func (s *SIPBridge) sendLANBye(ac *sipActiveCall) {
	ac.ourCSeq++
	branch, _ := randomHex(6)
	var fromHdr, toHdr string
	if ac.dir == "in" {
		fromHdr = ac.invFrom
		toHdr = ac.invTo
	} else {
		fromHdr = ac.invTo
		toHdr = ac.invFrom
	}
	byeRaw := buildSIPRequest("BYE", ac.lanContactURI, []headerKV{
		{"Via", fmt.Sprintf("SIP/2.0/UDP %s:%d;rport;branch=z9hG4bK%s", s.sipHost, s.sipPort, branch)},
		{"Max-Forwards", "70"},
		{"From", fromHdr},
		{"To", toHdr},
		{"Call-ID", ac.lanCallID},
		{"CSeq", fmt.Sprintf("%d BYE", ac.ourCSeq)},
		{"Content-Length", "0"},
	}, nil)
	for i := 0; i < 4; i++ {
		s.sendRaw(byeRaw, ac.lanRemoteAddr)
		select {
		case <-ac.byeCh:
			return
		case <-time.After(400 * time.Millisecond):
		}
	}
}

func (s *SIPBridge) cleanupCallLocked(ac *sipActiveCall, hangupIMS bool) {
	closeOnceChan(ac.cancelWait)
	if ac.dialCancel != nil {
		ac.dialCancel()
	}
	if ac.bridge != nil {
		ac.bridge.Stop()
	} else if ac.lanConn != nil {
		_ = ac.lanConn.Close()
	}
	if hangupIMS && ac.imsCall != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		_ = ac.imsCall.Hangup(ctx)
		cancel()
	}
}

func (s *SIPBridge) issueNonce() string {
	n, err := randomHex(12)
	if err != nil {
		n = strconv.FormatInt(time.Now().UnixNano(), 16)
	}
	s.nonceMu.Lock()
	defer s.nonceMu.Unlock()
	s.nonces = append(s.nonces, n)
	if len(s.nonces) > maxCachedNonces {
		s.nonces = s.nonces[len(s.nonces)-maxCachedNonces:]
	}
	return n
}

func (s *SIPBridge) hasNonce(nonce string) bool {
	s.nonceMu.Lock()
	defer s.nonceMu.Unlock()
	for _, n := range s.nonces {
		if n == nonce {
			return true
		}
	}
	return false
}

func (s *SIPBridge) verifyDigest(method, hdr string) bool {
	params := parseDigestParams(hdr)
	user := params["username"]
	nonce := params["nonce"]
	uri := params["uri"]
	resp := strings.ToLower(params["response"])
	if user != s.cfg.SIPUser || nonce == "" || uri == "" || resp == "" {
		return false
	}
	if !s.hasNonce(nonce) {
		return false
	}
	realm := params["realm"]
	if realm == "" {
		realm = sipRealm
	}
	ha1 := md5Hex(user + ":" + realm + ":" + s.cfg.SIPPassword)
	ha2 := md5Hex(method + ":" + uri)
	qop := strings.ToLower(params["qop"])
	var expected string
	if qop == "auth" {
		expected = md5Hex(ha1 + ":" + nonce + ":" + params["nc"] + ":" + params["cnonce"] + ":auth:" + ha2)
	} else {
		expected = md5Hex(ha1 + ":" + nonce + ":" + ha2)
	}
	return resp == expected
}

func md5Hex(s string) string {
	sum := md5.Sum([]byte(s))
	return hex.EncodeToString(sum[:])
}

// ---------------------------------------------------------------------- Minimal RFC 3261 SIP & SDP parser/builder

type headerKV struct {
	K string
	V string
}

type sipMsg struct {
	IsResponse bool
	Method     string
	ReqURI     string
	StatusCode int
	Reason     string
	Headers    map[string][]string
	ViaRaw     []string
	Body       []byte
}

func (m *sipMsg) Header(name string) string {
	vals := m.Headers[strings.ToLower(name)]
	if len(vals) == 0 {
		return ""
	}
	return vals[0]
}

var compactSIPHeaders = map[string]string{
	"v": "via",
	"f": "from",
	"t": "to",
	"i": "call-id",
	"m": "contact",
	"c": "content-type",
	"l": "content-length",
	"k": "supported",
}

func parseSIPMessage(raw []byte) (*sipMsg, error) {
	idx := bytes.Index(raw, []byte("\r\n\r\n"))
	sepLen := 4
	if idx < 0 {
		idx = bytes.Index(raw, []byte("\n\n"))
		sepLen = 2
	}
	var headRaw, body []byte
	if idx >= 0 {
		headRaw = raw[:idx]
		body = raw[idx+sepLen:]
	} else {
		headRaw = raw
	}
	lines := strings.Split(strings.ReplaceAll(string(headRaw), "\r\n", "\n"), "\n")
	if len(lines) == 0 {
		return nil, errors.New("empty SIP message")
	}
	start := strings.TrimSpace(lines[0])
	m := &sipMsg{Headers: make(map[string][]string), Body: body}
	if strings.HasPrefix(start, "SIP/2.0 ") {
		m.IsResponse = true
		parts := strings.SplitN(start, " ", 3)
		if len(parts) < 2 {
			return nil, errors.New("invalid SIP status line")
		}
		code, err := strconv.Atoi(parts[1])
		if err != nil {
			return nil, err
		}
		m.StatusCode = code
		if len(parts) > 2 {
			m.Reason = parts[2]
		}
	} else {
		parts := strings.SplitN(start, " ", 3)
		if len(parts) < 2 {
			return nil, errors.New("invalid SIP request line")
		}
		m.Method = strings.ToUpper(parts[0])
		m.ReqURI = parts[1]
	}
	for _, ln := range lines[1:] {
		ln = strings.TrimSpace(ln)
		if ln == "" {
			continue
		}
		col := strings.IndexByte(ln, ':')
		if col <= 0 {
			continue
		}
		k := strings.ToLower(strings.TrimSpace(ln[:col]))
		if full, ok := compactSIPHeaders[k]; ok {
			k = full
		}
		v := strings.TrimSpace(ln[col+1:])
		if k == "via" {
			// Split comma-separated Via values carefully
			for _, sub := range strings.Split(v, ",") {
				sub = strings.TrimSpace(sub)
				if sub != "" {
					m.Headers[k] = append(m.Headers[k], sub)
				}
			}
		} else {
			m.Headers[k] = append(m.Headers[k], v)
		}
	}
	return m, nil
}

func stampedVias(orig []string, src *net.UDPAddr) []string {
	vias := append([]string(nil), orig...)
	if len(vias) > 0 && src != nil {
		v0 := vias[0]
		if !strings.Contains(strings.ToLower(v0), "received=") {
			v0 += ";received=" + src.IP.String()
		}
		if strings.Contains(strings.ToLower(v0), ";rport") && !strings.Contains(strings.ToLower(v0), ";rport=") {
			v0 = strings.Replace(v0, ";rport", fmt.Sprintf(";rport=%d", src.Port), 1)
		}
		vias[0] = v0
	}
	return vias
}

func buildSIPResponse(req *sipMsg, src *net.UDPAddr, code int, reason, toHdr string, extra map[string]string, body []byte) []byte {
	vias := stampedVias(req.Headers["via"], src)
	if toHdr == "" {
		toHdr = req.Header("To")
	}
	return buildSIPResponseFromFields(vias, req.Header("From"), toHdr, req.Header("Call-ID"), req.Header("CSeq"), code, reason, extra, body)
}

func buildSIPResponseFromFields(vias []string, from, to, callID, cseq string, code int, reason string, extra map[string]string, body []byte) []byte {
	var b strings.Builder
	fmt.Fprintf(&b, "SIP/2.0 %d %s\r\n", code, reason)
	for _, v := range vias {
		fmt.Fprintf(&b, "Via: %s\r\n", v)
	}
	fmt.Fprintf(&b, "From: %s\r\n", from)
	fmt.Fprintf(&b, "To: %s\r\n", to)
	fmt.Fprintf(&b, "Call-ID: %s\r\n", callID)
	fmt.Fprintf(&b, "CSeq: %s\r\n", cseq)
	for k, v := range extra {
		fmt.Fprintf(&b, "%s: %s\r\n", k, v)
	}
	b.WriteString("\r\n")
	out := []byte(b.String())
	if len(body) > 0 {
		out = append(out, body...)
	}
	return out
}

func buildSIPRequest(method, reqURI string, headers []headerKV, body []byte) []byte {
	var b strings.Builder
	fmt.Fprintf(&b, "%s %s SIP/2.0\r\n", method, reqURI)
	for _, kv := range headers {
		fmt.Fprintf(&b, "%s: %s\r\n", kv.K, kv.V)
	}
	b.WriteString("\r\n")
	out := []byte(b.String())
	if len(body) > 0 {
		out = append(out, body...)
	}
	return out
}

func parseLANSDP(body []byte, fallbackIP net.IP) (*net.UDPAddr, int, bool, error) {
	lines := strings.Split(strings.ReplaceAll(string(body), "\r\n", "\n"), "\n")
	ip := fallbackIP
	port := 0
	hasPCMU := false
	dtmfPT := defaultLANDTMFPT
	inAudio := false
	for _, ln := range lines {
		ln = strings.TrimSpace(ln)
		if strings.HasPrefix(ln, "c=IN IP4 ") {
			if parsed := net.ParseIP(strings.TrimSpace(strings.TrimPrefix(ln, "c=IN IP4 "))); parsed != nil {
				ip = parsed
			}
		} else if strings.HasPrefix(ln, "m=") {
			inAudio = strings.HasPrefix(ln, "m=audio ")
			if inAudio {
				fields := strings.Fields(ln)
				if len(fields) >= 4 {
					p, err := strconv.Atoi(fields[1])
					if err == nil && p > 0 {
						port = p
					}
					for _, pt := range fields[3:] {
						if pt == "0" {
							hasPCMU = true
						}
					}
				}
			}
		} else if inAudio && strings.HasPrefix(ln, "a=rtpmap:") {
			rest := strings.TrimPrefix(ln, "a=rtpmap:")
			fields := strings.Fields(rest)
			if len(fields) >= 2 {
				codec := strings.ToLower(fields[1])
				if strings.HasPrefix(codec, "pcmu/8000") {
					hasPCMU = true
				} else if strings.HasPrefix(codec, "telephone-event/8000") {
					if pt, err := strconv.Atoi(fields[0]); err == nil && pt > 0 {
						dtmfPT = pt
					}
				}
			}
		}
	}
	if port <= 0 || ip == nil {
		return nil, 0, false, errors.New("missing audio port or IP in SDP")
	}
	return &net.UDPAddr{IP: ip, Port: port}, dtmfPT, hasPCMU, nil
}

func buildLANSDP(ip string, port int, dtmfPT int) []byte {
	sid := time.Now().Unix()
	s := fmt.Sprintf(
		"v=0\r\n"+
			"o=jodu %d %d IN IP4 %s\r\n"+
			"s=JODU IMS\r\n"+
			"c=IN IP4 %s\r\n"+
			"t=0 0\r\n"+
			"m=audio %d RTP/AVP 0 %d\r\n"+
			"a=rtpmap:0 PCMU/8000\r\n"+
			"a=rtpmap:%d telephone-event/8000\r\n"+
			"a=fmtp:%d 0-16\r\n"+
			"a=ptime:20\r\n"+
			"a=sendrecv\r\n",
		sid, sid, ip, ip, port, dtmfPT, dtmfPT, dtmfPT,
	)
	return []byte(s)
}

func parseDigestParams(hdr string) map[string]string {
	out := make(map[string]string)
	hdr = strings.TrimSpace(hdr)
	if idx := strings.IndexByte(hdr, ' '); idx >= 0 {
		hdr = strings.TrimSpace(hdr[idx+1:])
	}
	for len(hdr) > 0 {
		hdr = strings.TrimLeft(hdr, ", \t")
		eq := strings.IndexByte(hdr, '=')
		if eq <= 0 {
			break
		}
		k := strings.ToLower(strings.TrimSpace(hdr[:eq]))
		hdr = strings.TrimSpace(hdr[eq+1:])
		var v string
		if strings.HasPrefix(hdr, `"`) {
			hdr = hdr[1:]
			end := strings.IndexByte(hdr, '"')
			if end < 0 {
				v = hdr
				hdr = ""
			} else {
				v = hdr[:end]
				hdr = hdr[end+1:]
			}
		} else {
			end := strings.IndexByte(hdr, ',')
			if end < 0 {
				v = strings.TrimSpace(hdr)
				hdr = ""
			} else {
				v = strings.TrimSpace(hdr[:end])
				hdr = hdr[end+1:]
			}
		}
		out[k] = v
	}
	return out
}

func ensureTag(hdr string) string {
	if strings.Contains(hdr, ";tag=") {
		return hdr
	}
	tag, err := randomHex(6)
	if err != nil {
		tag = "jodu1"
	}
	return addTag(hdr, tag)
}

func addTag(hdr, tag string) string {
	if strings.Contains(hdr, ";tag=") {
		return hdr
	}
	return strings.TrimSpace(hdr) + ";tag=" + tag
}

func parseCSeq(cseq string) (int, string) {
	fields := strings.Fields(cseq)
	if len(fields) == 0 {
		return 0, ""
	}
	n, _ := strconv.Atoi(fields[0])
	m := ""
	if len(fields) > 1 {
		m = strings.ToUpper(fields[1])
	}
	return n, m
}

func extractURI(hdr string) string {
	hdr = strings.TrimSpace(hdr)
	if l := strings.IndexByte(hdr, '<'); l >= 0 {
		if r := strings.IndexByte(hdr[l+1:], '>'); r >= 0 {
			return strings.TrimSpace(hdr[l+1 : l+1+r])
		}
	}
	if semi := strings.IndexByte(hdr, ';'); semi >= 0 {
		hdr = hdr[:semi]
	}
	return strings.TrimSpace(hdr)
}

func extractParam(hdr, key string) string {
	for _, part := range strings.Split(hdr, ";") {
		part = strings.TrimSpace(part)
		kv := strings.SplitN(part, "=", 2)
		if len(kv) == 2 && strings.EqualFold(strings.TrimSpace(kv[0]), key) {
			return strings.Trim(strings.TrimSpace(kv[1]), `"`)
		}
	}
	return ""
}

func extractDialTarget(reqURI string) string {
	u := extractURI(reqURI)
	if strings.HasPrefix(strings.ToLower(u), "tel:") {
		u = u[4:]
	} else if colon := strings.IndexByte(u, ':'); colon >= 0 {
		u = u[colon+1:]
	}
	if at := strings.IndexByte(u, '@'); at >= 0 {
		u = u[:at]
	}
	if semi := strings.IndexByte(u, ';'); semi >= 0 {
		u = u[:semi]
	}
	return strings.NewReplacer(" ", "", "-", "", "(", "", ")", "").Replace(strings.TrimSpace(u))
}

func cloneUDPAddr(a *net.UDPAddr) *net.UDPAddr {
	if a == nil {
		return nil
	}
	return &net.UDPAddr{IP: append(net.IP(nil), a.IP...), Port: a.Port, Zone: a.Zone}
}

func closeOnceChan(ch chan struct{}) {
	if ch == nil {
		return
	}
	defer func() { _ = recover() }()
	select {
	case <-ch:
	default:
		close(ch)
	}
}
