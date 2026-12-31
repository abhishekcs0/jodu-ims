package main

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	imsvoice "github.com/damonto/ims-go/ims/voice"
	"github.com/damonto/ims-go/ims/voice/codec/amr/amrnb"
	"github.com/damonto/ims-go/ims/voice/codec/amr/amrwb"
	"github.com/damonto/ims-go/ims/voice/codec/pcmu"
)

const (
	lanPCMUClockRate  = 8000
	lanPCMUFrameSize  = 160 // 20ms @ 8kHz
	defaultLANDTMFPT  = 101
	frameInterval     = 20 * time.Millisecond
)

type MediaBridge struct {
	call      *imsvoice.Call
	lanConn   *net.UDPConn
	lanRemote atomic.Pointer[net.UDPAddr]
	dtmfPT    int
	logger    *slog.Logger

	stopOnce sync.Once
	stopCh   chan struct{}
	wg       sync.WaitGroup
}

func OpenLANRTPSocket(bindIP string) (*net.UDPConn, int, error) {
	ip := net.ParseIP(strings.TrimSpace(bindIP))
	if ip == nil {
		return nil, 0, fmt.Errorf("invalid RTP bind IP %q", bindIP)
	}
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: ip, Port: 0})
	if err != nil {
		return nil, 0, err
	}
	_ = conn.SetReadBuffer(65536)
	_ = conn.SetWriteBuffer(65536)
	return conn, conn.LocalAddr().(*net.UDPAddr).Port, nil
}

func StartMediaBridge(ctx context.Context, call *imsvoice.Call, lanConn *net.UDPConn, lanRemote *net.UDPAddr, lanDTMFPT int, logger *slog.Logger) (*MediaBridge, error) {
	if lanDTMFPT <= 0 {
		lanDTMFPT = defaultLANDTMFPT
	}
	mb := &MediaBridge{
		call:    call,
		lanConn: lanConn,
		dtmfPT:  lanDTMFPT,
		logger:  logger,
		stopCh:  make(chan struct{}),
	}
	if lanRemote != nil {
		mb.lanRemote.Store(lanRemote)
	}
	mb.wg.Add(2)
	go mb.pumpIMSToLAN(ctx)
	go mb.pumpLANToIMS(ctx)
	return mb, nil
}

func (m *MediaBridge) UpdateLANRemote(addr *net.UDPAddr) {
	if addr != nil {
		m.lanRemote.Store(addr)
	}
}

func (m *MediaBridge) Stop() {
	m.stopOnce.Do(func() {
		close(m.stopCh)
		if m.lanConn != nil {
			_ = m.lanConn.Close()
		}
	})
	m.wg.Wait()
}

func (m *MediaBridge) pumpIMSToLAN(parent context.Context) {
	defer m.wg.Done()
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	go func() {
		select {
		case <-m.stopCh:
			cancel()
		case <-ctx.Done():
		}
	}()

	wbDec := amrwb.NewDecoder()
	nbDec := amrnb.NewDecoder()
	pcmBuf := make([]int16, 0, 320)
	pcm8k := make([]int16, lanPCMUFrameSize)
	pcmuBuf := make([]byte, 0, lanPCMUFrameSize)
	var outPktBuf [256]byte

	ssrc := randUint32()
	var seq uint16 = uint16(randUint32())
	ts := randUint32()
	var last16kSample int16

	var pkt imsvoice.RTPPacket
	var amrPayload imsvoice.AMRPayload
	consecErr := 0

	for {
		raw, _, err := m.call.ReadRTP(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || ctx.Err() != nil {
				return
			}
			st := m.call.State()
			if st == imsvoice.CallStateEnded || st == imsvoice.CallStateFailed || st == imsvoice.CallStateEnding {
				return
			}
			consecErr++
			if consecErr > 30 {
				m.logger.Debug("IMS ReadRTP ended", "err", err)
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(15 * time.Millisecond):
			}
			continue
		}
		consecErr = 0
		if err := pkt.UnmarshalBinary(raw); err != nil {
			continue
		}
		media := m.call.Media()
		if media.DTMF != nil && pkt.PayloadType == media.DTMF.PayloadType {
			continue
		}

		if media.Codec == imsvoice.CodecPCMU {
			if len(pkt.Payload) > 0 {
				m.sendLANRTP(0, seq, ts, ssrc, false, pkt.Payload, outPktBuf[:0])
				seq++
				ts += uint32(len(pkt.Payload))
			}
			continue
		}

		if media.Codec != imsvoice.CodecAMRWB && media.Codec != imsvoice.CodecAMR {
			continue
		}

		codec := imsvoice.AMRPayloadCodec{Media: media}
		if err := codec.UnmarshalInto(&amrPayload, pkt.Payload); err != nil {
			continue
		}
		for _, f := range amrPayload.Frames {
			pcmBuf = pcmBuf[:0]
			var decErr error
			if media.Codec == imsvoice.CodecAMRWB {
				mode := amrwb.Mode(f.FrameType)
				frame := amrwb.Frame{Mode: mode, Quality: f.Quality, Data: f.Data}
				if mode == amrwb.ModeNoData || mode == amrwb.ModeSpeechLost {
					pcmBuf = appendZeroes(pcmBuf, amrwb.FrameSamples)
				} else {
					pcmBuf, decErr = wbDec.Decode(pcmBuf, frame)
				}
				if decErr != nil {
					pcmBuf = appendZeroes(pcmBuf[:0], amrwb.FrameSamples)
				}
				downsample2xSmooth(pcm8k, pcmBuf, &last16kSample)
			} else {
				mode := amrnb.Mode(f.FrameType)
				frame := amrnb.Frame{Mode: mode, Quality: f.Quality, Data: f.Data}
				if mode == amrnb.ModeNoData || mode == 14 {
					pcmBuf = appendZeroes(pcmBuf, amrnb.FrameSamples)
				} else {
					pcmBuf, decErr = nbDec.Decode(pcmBuf, frame)
				}
				if decErr != nil {
					pcmBuf = appendZeroes(pcmBuf[:0], amrnb.FrameSamples)
				}
				copy(pcm8k, pcmBuf)
			}
			pcmuBuf = pcmu.AppendEncode(pcmuBuf[:0], pcm8k)
			m.sendLANRTP(0, seq, ts, ssrc, false, pcmuBuf, outPktBuf[:0])
			seq++
			ts += lanPCMUFrameSize
		}
	}
}

func (m *MediaBridge) sendLANRTP(pt int, seq uint16, ts, ssrc uint32, marker bool, payload, scratch []byte) {
	dst := m.lanRemote.Load()
	if dst == nil {
		return
	}
	pkt := imsvoice.RTPPacket{
		PayloadType:    pt,
		SequenceNumber: seq,
		Timestamp:      ts,
		SSRC:           ssrc,
		Marker:         marker,
		Payload:        payload,
	}
	raw, err := pkt.AppendBinary(scratch)
	if err != nil {
		return
	}
	_, _ = m.lanConn.WriteToUDP(raw, dst)
}

func (m *MediaBridge) pumpLANToIMS(parent context.Context) {
	defer m.wg.Done()
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	go func() {
		select {
		case <-m.stopCh:
			cancel()
		case <-ctx.Done():
		}
	}()

	wbEnc, err := amrwb.NewEncoder(amrwb.Config{Mode: amrwb.Mode1265})
	if err != nil {
		m.logger.Error("creating AMR-WB encoder", "err", err)
		return
	}
	nbEnc, err := amrnb.NewEncoder(amrnb.Config{Mode: amrnb.Mode1220})
	if err != nil {
		m.logger.Error("creating AMR-NB encoder", "err", err)
		return
	}

	var buf [1500]byte
	var pkt imsvoice.RTPPacket
	pcm8k := make([]int16, 0, lanPCMUFrameSize)
	pcm16k := make([]int16, 320)
	amrScratch := make([]byte, 0, 128)
	rtpScratch := make([]byte, 0, 256)
	var lastIn8k int16

	ssrc := randUint32()
	var seq uint16 = uint16(randUint32())
	ts := randUint32()
	silencePCM := make([]int16, lanPCMUFrameSize)

	var activeDTMFEvent byte = 0xff
	lastSentAt := time.Now()

	sendPCM8k := func(samples []int16, marker bool) {
		media := m.call.Media()
		pt := media.RemoteFormat.PayloadType
		if pt == 0 && media.Codec != imsvoice.CodecPCMU {
			pt = media.PayloadType
		}
		switch media.Codec {
		case imsvoice.CodecPCMU:
			pcmuOut := pcmu.AppendEncode(amrScratch[:0], samples)
			raw, err := (imsvoice.RTPPacket{
				PayloadType:    pt,
				SequenceNumber: seq,
				Timestamp:      ts,
				SSRC:           ssrc,
				Marker:         marker,
				Payload:        pcmuOut,
			}).AppendBinary(rtpScratch[:0])
			if err == nil {
				_ = m.call.WriteRTP(ctx, raw)
				seq++
				ts += uint32(len(samples))
			}
		case imsvoice.CodecAMRWB:
			upsample2xLinear(pcm16k, samples, &lastIn8k)
			f, err := wbEnc.Encode(amrScratch[:0], pcm16k)
			if err != nil {
				return
			}
			codec := imsvoice.AMRPayloadCodec{Media: media}
			payload, err := codec.Append(amrScratch[:0], imsvoice.AMRPayload{
				CMR: 15,
				Frames: []imsvoice.AMRFrame{{
					FrameType: int(f.Mode),
					Quality:   f.Quality,
					Data:      f.Data,
				}},
			})
			if err != nil {
				return
			}
			raw, err := (imsvoice.RTPPacket{
				PayloadType:    pt,
				SequenceNumber: seq,
				Timestamp:      ts,
				SSRC:           ssrc,
				Marker:         marker,
				Payload:        payload,
			}).AppendBinary(rtpScratch[:0])
			if err == nil {
				_ = m.call.WriteRTP(ctx, raw)
				seq++
				ts += 320
			}
		case imsvoice.CodecAMR:
			f, err := nbEnc.Encode(amrScratch[:0], samples)
			if err != nil {
				return
			}
			codec := imsvoice.AMRPayloadCodec{Media: media}
			payload, err := codec.Append(amrScratch[:0], imsvoice.AMRPayload{
				CMR: 15,
				Frames: []imsvoice.AMRFrame{{
					FrameType: int(f.Mode),
					Quality:   f.Quality,
					Data:      f.Data,
				}},
			})
			if err != nil {
				return
			}
			raw, err := (imsvoice.RTPPacket{
				PayloadType:    pt,
				SequenceNumber: seq,
				Timestamp:      ts,
				SSRC:           ssrc,
				Marker:         marker,
				Payload:        payload,
			}).AppendBinary(rtpScratch[:0])
			if err == nil {
				_ = m.call.WriteRTP(ctx, raw)
				seq++
				ts += 160
			}
		}
		lastSentAt = time.Now()
	}

	firstPacket := true
	for {
		if ctx.Err() != nil {
			return
		}
		_ = m.lanConn.SetReadDeadline(time.Now().Add(40 * time.Millisecond))
		n, srcAddr, err := m.lanConn.ReadFromUDP(buf[:])
		if err != nil {
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				if time.Since(lastSentAt) >= 40*time.Millisecond {
					state := m.call.State()
					if state == imsvoice.CallStateConfirmed || state == imsvoice.CallStateActive {
						sendPCM8k(silencePCM, false)
					}
				}
				continue
			}
			return
		}
		if cur := m.lanRemote.Load(); cur != nil && cur.IP.Equal(srcAddr.IP) && cur.Port != srcAddr.Port {
			m.lanRemote.Store(srcAddr)
		}
		if err := pkt.UnmarshalBinary(buf[:n]); err != nil {
			continue
		}
		if pkt.PayloadType == m.dtmfPT && len(pkt.Payload) >= 4 {
			ev := pkt.Payload[0]
			endBit := (pkt.Payload[1] & 0x80) != 0
			if ev != activeDTMFEvent && !endBit {
				activeDTMFEvent = ev
				if digit := rfc4733Digit(ev); digit != "" {
					go func(d string) {
						dctx, dcancel := context.WithTimeout(ctx, 2*time.Second)
						defer dcancel()
						_ = m.call.SendDTMF(dctx, imsvoice.DTMFRequest{Digits: d})
					}(digit)
				}
			} else if endBit {
				activeDTMFEvent = 0xff
			}
			continue
		}
		if pkt.PayloadType != 0 {
			continue
		}
		pcm8k = pcmu.AppendDecode(pcm8k[:0], pkt.Payload)
		for offset := 0; offset+lanPCMUFrameSize <= len(pcm8k); offset += lanPCMUFrameSize {
			sendPCM8k(pcm8k[offset:offset+lanPCMUFrameSize], firstPacket)
			firstPacket = false
		}
	}
}

func appendZeroes(dst []int16, n int) []int16 {
	for i := 0; i < n; i++ {
		dst = append(dst, 0)
	}
	return dst
}

// downsample2xSmooth converts 16kHz PCM (320 samples) -> 8kHz PCM (160 samples)
// with a light [1, 2, 1]/4 zero-phase anti-aliasing filter.
func downsample2xSmooth(dst8k, src16k []int16, prev *int16) {
	if len(src16k) < len(dst8k)*2 {
		return
	}
	p := *prev
	for i := 0; i < len(dst8k); i++ {
		s0 := int32(p)
		s1 := int32(src16k[2*i])
		s2 := int32(src16k[2*i+1])
		dst8k[i] = int16((s0 + 2*s1 + s2 + 2) >> 2)
		p = src16k[2*i+1]
	}
	*prev = p
}

// upsample2xLinear converts 8kHz PCM (160 samples) -> 16kHz PCM (320 samples)
// preserving phase across 20ms frame boundaries.
func upsample2xLinear(dst16k, src8k []int16, prev *int16) {
	if len(dst16k) < len(src8k)*2 {
		return
	}
	p := *prev
	for i, s := range src8k {
		dst16k[2*i] = int16((int32(p) + int32(s)) >> 1)
		dst16k[2*i+1] = s
		p = s
	}
	*prev = p
}

func rfc4733Digit(ev byte) string {
	switch {
	case ev <= 9:
		return string('0' + ev)
	case ev == 10:
		return "*"
	case ev == 11:
		return "#"
	case ev == 12:
		return "A"
	case ev == 13:
		return "B"
	case ev == 14:
		return "C"
	case ev == 15:
		return "D"
	default:
		return ""
	}
}

func randUint32() uint32 {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return binary.BigEndian.Uint32(b[:])
}
