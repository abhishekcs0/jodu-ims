package main

import (
	"bytes"
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/damonto/ims-go"
	ts43 "github.com/damonto/ts43-go"
	qcom "github.com/damonto/wwan-go/qcom"
	wwanqrtr "github.com/damonto/wwan-go/qcom/qrtr"
)

//go:embed carriers/jio_ims.json
var embeddedJioIMSJSON []byte

//go:embed carriers/wfc_empty.json
var embeddedWFCEmptyJSON []byte

const (
	defaultDriver     = "qrtr"
	defaultSlot       = 1
	defaultATHelper   = "/data/data_persist/bin/jodu_at"
	defaultHTTPListen = "127.0.0.1:8781"
	defaultSIPListen  = "192.168.225.1:5060"
	defaultSIPUser    = "phone"
)

type Config struct {
	IMEI         string `json:"imei"`
	Driver       string `json:"driver"`
	Device       string `json:"device,omitempty"`
	Slot         int    `json:"slot"`
	ATHelper     string `json:"at_helper"`
	HTTPListen   string `json:"http_listen"`
	SIPListen    string `json:"sip_listen"`
	SIPUser      string `json:"sip_user"`
	SIPPassword  string `json:"sip_password"`
	CarrierDir   string `json:"carrier_dir,omitempty"`
	EPDG         string `json:"epdg,omitempty"`
	SMSStorePath string `json:"sms_store"`
}

type CLIOverrides struct {
	IMEI       string
	Driver     string
	Device     string
	Slot       int
	HTTPListen string
	SIPListen  string
	CarrierDir string
	EPDG       string
}

func LoadOrInitConfig(ctx context.Context, path string, over CLIOverrides) (*Config, error) {
	cfg := &Config{}
	data, err := os.ReadFile(path)
	if err == nil {
		if err := json.Unmarshal(data, cfg); err != nil {
			return nil, fmt.Errorf("parsing %s: %w", path, err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("reading %s: %w", path, err)
	}

	dirty := errors.Is(err, os.ErrNotExist)
	if cfg.Driver == "" {
		cfg.Driver = defaultDriver
		dirty = true
	}
	if cfg.Slot <= 0 {
		cfg.Slot = defaultSlot
		dirty = true
	}
	if cfg.ATHelper == "" {
		cfg.ATHelper = defaultATHelper
		dirty = true
	}
	if cfg.HTTPListen == "" {
		cfg.HTTPListen = defaultHTTPListen
		dirty = true
	}
	if cfg.SIPListen == "" {
		cfg.SIPListen = defaultSIPListen
		dirty = true
	}
	if cfg.SIPUser == "" {
		cfg.SIPUser = defaultSIPUser
		dirty = true
	}
	if cfg.SIPPassword == "" {
		pw, err := randomHex(8)
		if err != nil {
			return nil, fmt.Errorf("generating SIP password: %w", err)
		}
		cfg.SIPPassword = pw
		dirty = true
	}
	if cfg.SMSStorePath == "" {
		cfg.SMSStorePath = filepath.Join(filepath.Dir(path), "sms.json")
		dirty = true
	}

	if over.IMEI != "" && over.IMEI != cfg.IMEI {
		cfg.IMEI = strings.TrimSpace(over.IMEI)
		dirty = true
	}
	if over.Driver != "" {
		cfg.Driver = over.Driver
	}
	if over.Device != "" {
		cfg.Device = over.Device
	}
	if over.Slot > 0 {
		cfg.Slot = over.Slot
	}
	if over.HTTPListen != "" {
		cfg.HTTPListen = over.HTTPListen
	}
	if over.SIPListen != "" {
		cfg.SIPListen = over.SIPListen
	}
	if over.CarrierDir != "" {
		cfg.CarrierDir = over.CarrierDir
	}
	if over.EPDG != "" {
		cfg.EPDG = over.EPDG
	}

	if cfg.IMEI == "" {
		imei, err := probeIMEIWithRetry(ctx, cfg.ATHelper)
		if err != nil {
			return nil, fmt.Errorf("auto-detecting IMEI (set imei in %s or pass -imei): %w", path, err)
		}
		cfg.IMEI = imei
		dirty = true
	}

	if dirty {
		if err := SaveConfig(path, cfg); err != nil {
			return nil, err
		}
	}
	return cfg, nil
}

func SaveConfig(path string, cfg *Config) error {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return fmt.Errorf("creating config dir: %w", err)
	}
	raw, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return fmt.Errorf("encoding config: %w", err)
	}
	raw = append(raw, '\n')
	return writeFileAtomic(path, raw, 0600)
}

func LoadCarrierProfiles(carrierDir string) (*ims.CarrierProfiles, *ts43.WFCConfigs, error) {
	imsBytes := embeddedJioIMSJSON
	wfcBytes := embeddedWFCEmptyJSON

	if strings.TrimSpace(carrierDir) != "" {
		if b, err := os.ReadFile(filepath.Join(carrierDir, "ims.json")); err == nil {
			imsBytes = b
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, nil, err
		}
		if b, err := os.ReadFile(filepath.Join(carrierDir, "wfc.json")); err == nil {
			wfcBytes = b
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, nil, err
		}
	}

	profiles := new(ims.CarrierProfiles)
	if err := json.Unmarshal(imsBytes, profiles); err != nil {
		return nil, nil, fmt.Errorf("decoding carrier ims.json: %w", err)
	}
	wfc := new(ts43.WFCConfigs)
	if err := json.Unmarshal(wfcBytes, wfc); err != nil {
		return nil, nil, fmt.Errorf("decoding carrier wfc.json: %w", err)
	}
	return profiles, wfc, nil
}

func probeIMEIWithRetry(ctx context.Context, helper string) (string, error) {
	var lastErr error
	for attempt := 0; attempt < 8; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return "", ctx.Err()
			case <-time.After(2 * time.Second):
			}
		}

		// 1. Built-in stock firmware endpoint (requires zero extra helper binaries)
		cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		out, err := exec.CommandContext(cctx, "uci_restful", "-r", "/restful/lte/device_info", "GET").CombinedOutput()
		cancel()
		if err == nil {
			if imei := extractIMEIFromUCIJSON(out); imei != "" {
				return imei, nil
			}
		} else {
			lastErr = fmt.Errorf("uci_restful: %v (%s)", err, strings.TrimSpace(string(out)))
		}

		// 2. Native Qualcomm QMI DMS SerialNumbers via QRTR
		qctx, qcancel := context.WithTimeout(ctx, 5*time.Second)
		if imei, qerr := probeIMEIViaQRTR(qctx); imei != "" {
			qcancel()
			return imei, nil
		} else if qerr != nil {
			lastErr = fmt.Errorf("qrtr dms: %w", qerr)
		}
		qcancel()

		// 3. Optional external AT helper if present and executable
		if h := strings.TrimSpace(helper); h != "" {
			if st, serr := os.Stat(h); serr == nil && (st.Mode()&0111) != 0 {
				actx, acancel := context.WithTimeout(ctx, 6*time.Second)
				aout, aerr := exec.CommandContext(actx, h, "AT+CGSN").CombinedOutput()
				acancel()
				if imei := extractIMEI(aout); imei != "" {
					return imei, nil
				}
				if aerr != nil {
					lastErr = fmt.Errorf("at_helper: %v (%s)", aerr, strings.TrimSpace(string(aout)))
				}
			}
		}
	}
	if lastErr == nil {
		lastErr = errors.New("unable to query modem IMEI from uci_restful, QRTR DMS, or AT helper")
	}
	return "", lastErr
}

func probeIMEIViaQRTR(ctx context.Context) (string, error) {
	t, err := wwanqrtr.Open(ctx)
	if err != nil {
		return "", err
	}
	c, err := qcom.NewClient(t)
	if err != nil {
		return "", errors.Join(err, t.Close())
	}
	defer func() { _ = c.Close() }()
	sn, err := c.SerialNumbers(ctx)
	if err != nil {
		return "", err
	}
	if sn.IMEIKnown {
		if imei := extractIMEI([]byte(sn.IMEI)); imei != "" {
			return imei, nil
		}
	}
	return "", errors.New("IMEI not reported in DMS response")
}

func extractIMEIFromUCIJSON(raw []byte) string {
	var parsed struct {
		Status string `json:"Status"`
		Result struct {
			IMEI string `json:"imei"`
		} `json:"Result"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(raw), &parsed); err != nil {
		return ""
	}
	return extractIMEI([]byte(parsed.Result.IMEI))
}

func extractIMEI(out []byte) string {
	for _, field := range bytes.Fields(out) {
		s := string(field)
		if len(s) >= 14 && len(s) <= 16 && isAllDigits(s) {
			return s
		}
	}
	return ""
}

func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func MaskedIMEI(imei string) string {
	if len(imei) <= 8 {
		return imei
	}
	return imei[:4] + strings.Repeat("*", len(imei)-8) + imei[len(imei)-4:]
}

func randomHex(nBytes int) (string, error) {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}
