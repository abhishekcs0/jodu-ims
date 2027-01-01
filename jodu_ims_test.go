package main

import (
	"context"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/damonto/ims-go"
	imsvoice "github.com/damonto/ims-go/ims/voice"
	"github.com/damonto/ims-go/ims/voice/codec/amr/amrwb"
	"github.com/damonto/ims-go/ims/voice/codec/pcmu"
)

func TestLoadCarrierProfiles(t *testing.T) {
	profiles, wfc, err := LoadCarrierProfiles("")
	if err != nil {
		t.Fatalf("LoadCarrierProfiles failed: %v", err)
	}
	if profiles == nil || wfc == nil {
		t.Fatal("expected non-nil profiles and wfc")
	}
}

func TestConfigInitAndIMEIExtract(t *testing.T) {
	got := extractIMEI([]byte("\r\n860000000000001\r\n\r\nOK\r\n"))
	if got != "860000000000001" {
		t.Fatalf("extractIMEI got %q", got)
	}
	uciRaw := []byte(`{"Status":"ok","Result":{"imei":"860000000000002","imsi":"405000000000001"}}`)
	if gotUCI := extractIMEIFromUCIJSON(uciRaw); gotUCI != "860000000000002" {
		t.Fatalf("extractIMEIFromUCIJSON got %q", gotUCI)
	}
	if MaskedIMEI("860000000000001") != "8600*******0001" {
		t.Fatalf("MaskedIMEI mismatch: %q", MaskedIMEI("860000000000001"))
	}

	tmp := filepath.Join(t.TempDir(), "config.json")
	cfg, err := LoadOrInitConfig(context.Background(), tmp, CLIOverrides{IMEI: "860000000000001"})
	if err != nil {
		t.Fatalf("LoadOrInitConfig: %v", err)
	}
	if cfg.SIPUser != "phone" || len(cfg.SIPPassword) != 16 {
		t.Fatalf("unexpected SIP defaults: user=%q pwLen=%d", cfg.SIPUser, len(cfg.SIPPassword))
	}
	// Reload keeps same generated password
	cfg2, err := LoadOrInitConfig(context.Background(), tmp, CLIOverrides{})
	if err != nil {
		t.Fatalf("reload config: %v", err)
	}
	if cfg2.SIPPassword != cfg.SIPPassword || cfg2.IMEI != "860000000000001" {
		t.Fatalf("reload changed config: %+v vs %+v", cfg2, cfg)
	}
}

func TestSMSStoreLifecycle(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sms.json")
	st, err := NewSMSStore(path)
	if err != nil {
		t.Fatalf("NewSMSStore: %v", err)
	}
	inRec := st.AddIncoming(ims.SMS{
		FromURI:    "sip:+910000000001@ims.test",
		Text:       "Hello VoWiFi",
		ReceivedAt: time.Now(),
	})
	if inRec.Addr != "+910000000001" || !inRec.Unread {
		t.Fatalf("unexpected incoming record: %+v", inRec)
	}
	outRec := st.AddOutgoing("+910000000002", "Test reply")
	st.UpdateOutgoing(outRec.ID, "delivered", "cid-1", "", 1)

	total, unread := st.Counts()
	if total != 2 || unread != 1 {
		t.Fatalf("unexpected counts total=%d unread=%d", total, unread)
	}
	if st.MarkAllRead() != 1 {
		t.Fatal("expected 1 message marked read")
	}
	if st.Delete([]string{inRec.ID}) != 1 {
		t.Fatal("expected 1 deleted")
	}

	reloaded, err := NewSMSStore(path)
	if err != nil {
		t.Fatalf("reload SMSStore: %v", err)
	}
	msgs := reloaded.List()
	if len(msgs) != 1 || msgs[0].Status != "delivered" {
		t.Fatalf("unexpected reloaded messages: %+v", msgs)
	}
}

func TestSIPDigestAndSDP(t *testing.T) {
	cfg := &Config{SIPUser: "phone", SIPPassword: "secret99"}
	sb := &SIPBridge{cfg: cfg}
	nonce := sb.issueNonce()
	ha1 := md5Hex("phone:jodu-ims:secret99")
	ha2 := md5Hex("REGISTER:sip:192.168.225.1")
	resp := md5Hex(ha1 + ":" + nonce + ":00000001:abc123:auth:" + ha2)
	hdr := `Digest username="phone", realm="jodu-ims", nonce="` + nonce + `", uri="sip:192.168.225.1", qop=auth, nc=00000001, cnonce="abc123", response="` + resp + `"`
	if !sb.verifyDigest("REGISTER", hdr) {
		t.Fatal("expected digest verification to pass")
	}
	if sb.verifyDigest("INVITE", hdr) {
		t.Fatal("expected method mismatch to fail")
	}

	if d := extractDialTarget("sip:+91 987-654-3210@192.168.225.1;user=phone"); d != "+919876543210" {
		t.Fatalf("extractDialTarget got %q", d)
	}

	rawSIP := []byte("INVITE sip:100@192.168.225.1 SIP/2.0\r\n" +
		"v: SIP/2.0/UDP 192.168.225.50:5061;rport\r\n" +
		"f: <sip:phone@192.168.225.1>;tag=u1\r\n" +
		"t: <sip:100@192.168.225.1>\r\n" +
		"i: call-42\r\n" +
		"CSeq: 1 INVITE\r\n" +
		"c: application/sdp\r\n\r\n" +
		"v=0\r\n" +
		"c=IN IP4 192.168.225.50\r\n" +
		"m=audio 40002 RTP/AVP 0 96\r\n" +
		"a=rtpmap:0 PCMU/8000\r\n" +
		"a=rtpmap:96 telephone-event/8000\r\n")
	msg, err := parseSIPMessage(rawSIP)
	if err != nil {
		t.Fatalf("parseSIPMessage: %v", err)
	}
	if msg.Header("Call-ID") != "call-42" || msg.Header("From") == "" {
		t.Fatalf("compact header parsing failed: %+v", msg.Headers)
	}
	rtpAddr, dtmfPT, hasPCMU, err := parseLANSDP(msg.Body, net.ParseIP("192.168.225.50"))
	if err != nil || !hasPCMU || dtmfPT != 96 || rtpAddr.Port != 40002 {
		t.Fatalf("parseLANSDP failed: addr=%v dtmf=%d pcmu=%v err=%v", rtpAddr, dtmfPT, hasPCMU, err)
	}
}

func TestAudioTranscodeRoundtrip(t *testing.T) {
	enc, err := amrwb.NewEncoder(amrwb.Config{Mode: amrwb.Mode1265})
	if err != nil {
		t.Fatal(err)
	}
	dec := amrwb.NewDecoder()
	pcm8 := make([]int16, 160)
	for i := range pcm8 {
		pcm8[i] = int16((i % 20) * 300)
	}
	pcm16 := make([]int16, 320)
	var prevIn, prevOut int16
	upsample2xLinear(pcm16, pcm8, &prevIn)
	frame, err := enc.Encode(nil, pcm16)
	if err != nil {
		t.Fatal(err)
	}
	media := imsvoice.NegotiatedMedia{
		AudioFormat: imsvoice.AudioFormat{Codec: imsvoice.CodecAMRWB, ClockRate: 16000, OctetAlign: true},
	}
	codec := imsvoice.AMRPayloadCodec{Media: media}
	payload, err := codec.Marshal(imsvoice.AMRPayload{
		CMR:    15,
		Frames: []imsvoice.AMRFrame{{FrameType: int(frame.Mode), Quality: frame.Quality, Data: frame.Data}},
	})
	if err != nil {
		t.Fatal(err)
	}
	unpacked, err := codec.Unmarshal(payload)
	if err != nil || len(unpacked.Frames) != 1 {
		t.Fatalf("unmarshal failed: %v", err)
	}
	decoded16, err := dec.Decode(nil, amrwb.Frame{
		Mode:    amrwb.Mode(unpacked.Frames[0].FrameType),
		Quality: unpacked.Frames[0].Quality,
		Data:    unpacked.Frames[0].Data,
	})
	if err != nil {
		t.Fatal(err)
	}
	out8 := make([]int16, 160)
	downsample2xSmooth(out8, decoded16, &prevOut)
	encodedPCMU := pcmu.AppendEncode(nil, out8)
	if len(encodedPCMU) != 160 {
		t.Fatalf("expected 160 PCMU bytes, got %d", len(encodedPCMU))
	}
}
