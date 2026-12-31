package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/damonto/ims-go"
	"github.com/damonto/ims-go/swu/tunnel"
	"github.com/damonto/ims-go/wfcsetup"
	wwanat "github.com/damonto/wwan-go/at"
	qcom "github.com/damonto/wwan-go/qcom"
	wwanqmi "github.com/damonto/wwan-go/qcom/qmi"
	wwanqrtr "github.com/damonto/wwan-go/qcom/qrtr"
	usim "github.com/damonto/wwan-go/sim"
	usimcard "github.com/damonto/wwan-go/sim/card"
)

func main() {
	var configPath string
	var debug bool
	var over CLIOverrides

	flag.StringVar(&configPath, "config", "/data/data_persist/ims/config.json", "path to jodu-ims JSON config")
	flag.BoolVar(&debug, "debug", false, "enable debug logging")
	flag.StringVar(&over.IMEI, "imei", "", "override IMEI")
	flag.StringVar(&over.Driver, "driver", "", "SIM driver override: qrtr, qmi, at")
	flag.StringVar(&over.Device, "device", "", "device path for qmi/at driver")
	flag.IntVar(&over.Slot, "slot", 0, "SIM slot (1-based)")
	flag.StringVar(&over.HTTPListen, "http", "", "HTTP control API listen address")
	flag.StringVar(&over.SIPListen, "sip", "", "LAN UDP SIP listen address")
	flag.StringVar(&over.CarrierDir, "carrier-dir", "", "optional directory with ims.json and wfc.json")
	flag.StringVar(&over.EPDG, "epdg", "", "optional ePDG override")
	flag.Parse()

	lvl := new(slog.LevelVar)
	lvl.Set(slog.LevelInfo)
	if debug {
		lvl.Set(slog.LevelDebug)
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: lvl}))
	slog.SetDefault(logger)

	if err := run(configPath, over, logger); err != nil {
		logger.Error("jodu-ims exited with error", "err", err)
		os.Exit(1)
	}
}

func run(configPath string, over CLIOverrides, logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg, err := LoadOrInitConfig(ctx, configPath, over)
	if err != nil {
		return err
	}
	logger.Info("loaded configuration",
		"imei", MaskedIMEI(cfg.IMEI),
		"driver", cfg.Driver,
		"http", cfg.HTTPListen,
		"sip", cfg.SIPListen,
		"sip_user", cfg.SIPUser,
	)

	profiles, wfc, err := LoadCarrierProfiles(cfg.CarrierDir)
	if err != nil {
		return err
	}

	store, err := NewSMSStore(cfg.SMSStorePath)
	if err != nil {
		return err
	}

	reader, err := openSIMReaderWithRetry(ctx, cfg, logger)
	if err != nil {
		return err
	}

	imsCfg := &ims.Config{
		Carriers:          profiles,
		WFC:               wfc,
		Logger:            logger,
		ReconnectDelay:    5 * time.Second,
		ReconnectMaxDelay: 60 * time.Second,
		Terminal: ims.TerminalInfo{
			ID: cfg.IMEI,
		},
		Access: ims.VoWiFi(ims.VoWiFiConfig{
			EPDG:   cfg.EPDG,
			Tunnel: tunnel.Config{},
		}),
	}

	client, err := ims.New(reader, imsCfg)
	if err != nil {
		return err
	}
	defer func() {
		if cErr := client.Close(); cErr != nil {
			logger.Warn("closing IMS client", "err", cErr)
		}
	}()

	sipBridge, err := StartSIPBridge(ctx, cfg, client, logger)
	if err != nil {
		return err
	}
	defer sipBridge.Close()

	httpSrv, err := StartHTTPServer(cfg.HTTPListen, cfg, client, store, sipBridge, logger)
	if err != nil {
		return err
	}
	defer httpSrv.Close()

	// Subscribe to client, SMS, and voice events BEFORE Connect so nothing is missed.
	clientEvents := client.Events()
	defer clientEvents.Close()
	go func() {
		for {
			select {
			case st, ok := <-clientEvents.State:
				if !ok {
					return
				}
				logger.Info("IMS state changed", "status", st.Status, "active", st.Active, "err", st.LastError)
			case evErr, ok := <-clientEvents.Errors:
				if !ok {
					return
				}
				logger.Warn("IMS async error", "err", evErr)
			case <-clientEvents.RegistrationChanged:
				reg := client.Registration()
				logger.Info("IMS registration updated", "registered", reg.Registered, "msisdn", reg.MSISDN)
			case <-ctx.Done():
				return
			}
		}
	}()

	smsEvents := client.SMS().Events()
	defer smsEvents.Close()
	go func() {
		for {
			select {
			case msg, ok := <-smsEvents.Incoming:
				if !ok {
					return
				}
				rec := store.AddIncoming(msg)
				logger.Info("incoming VoWiFi SMS saved", "id", rec.ID, "from", rec.Addr, "len", len(rec.Text))
			case rep, ok := <-smsEvents.Reports:
				if !ok {
					return
				}
				if rep.SubmissionID != "" {
					switch {
					case rep.Status.Delivered() || rep.Status.Completed():
						store.UpdateOutgoing(rep.SubmissionID, "delivered", "", "", rep.SegmentCount)
					case rep.Status.Failed() || rep.Status.PermanentError():
						store.UpdateOutgoing(rep.SubmissionID, "failed", "", rep.Status.String(), rep.SegmentCount)
					case rep.Status.Retrying():
						store.UpdateOutgoing(rep.SubmissionID, "retrying", "", "", rep.SegmentCount)
					}
				}
			case <-ctx.Done():
				return
			}
		}
	}()

	voiceEvents := client.Voice().Events()
	defer voiceEvents.Close()
	go func() {
		for {
			select {
			case inc, ok := <-voiceEvents.Incoming:
				if !ok {
					return
				}
				sipBridge.HandleIncomingCall(ctx, inc)
			case ev, ok := <-voiceEvents.Events:
				if !ok {
					return
				}
				sipBridge.HandleCallEvent(ctx, ev)
			case <-ctx.Done():
				return
			}
		}
	}()

	go connectLoop(ctx, client, logger)

	<-ctx.Done()
	logger.Info("shutting down jodu-ims")
	return nil
}

func connectLoop(ctx context.Context, client *ims.Client, logger *slog.Logger) {
	delay := 3 * time.Second
	for {
		if ctx.Err() != nil {
			return
		}
		err := client.Connect(ctx)
		if err == nil {
			reg := client.Registration()
			logger.Info("IMS connected", "registered", reg.Registered, "msisdn", reg.MSISDN)
			return
		}
		if ctx.Err() != nil {
			return
		}
		if errors.Is(err, wfcsetup.ErrPending) {
			delay = 10 * time.Second
		}
		logger.Warn("IMS Connect attempt failed; retrying", "delay", delay, "err", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		if delay < 30*time.Second {
			delay *= 2
		}
	}
}

func openSIMReaderWithRetry(ctx context.Context, cfg *Config, logger *slog.Logger) (usimcard.Reader, error) {
	var lastErr error
	for attempt := 0; attempt < 15; attempt++ {
		r, err := openSIMReader(ctx, cfg)
		if err == nil {
			return r, nil
		}
		lastErr = err
		if attempt == 0 {
			logger.Warn("waiting for SIM reader", "driver", cfg.Driver, "err", err)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	return nil, lastErr
}

func openSIMReader(ctx context.Context, cfg *Config) (usimcard.Reader, error) {
	if cfg.Slot < 1 || cfg.Slot > 5 {
		return nil, fmt.Errorf("slot %d out of range", cfg.Slot)
	}
	slot := uint8(cfg.Slot)
	switch strings.ToLower(strings.TrimSpace(cfg.Driver)) {
	case "qrtr":
		t, err := wwanqrtr.Open(ctx)
		if err != nil {
			return nil, err
		}
		c, err := qcom.NewClient(t, qcom.WithSlot(slot))
		if err != nil {
			return nil, errors.Join(err, t.Close())
		}
		if err := c.ActivateSlot(ctx); err != nil {
			return nil, errors.Join(err, c.Close())
		}
		a, err := usim.NewQCOM(c)
		if err != nil {
			return nil, errors.Join(err, c.Close())
		}
		return a, nil
	case "qmi":
		if cfg.Device == "" {
			return nil, errors.New("qmi driver requires device")
		}
		t, err := wwanqmi.Open(ctx, wwanqmi.WithProxy(cfg.Device))
		if err != nil {
			return nil, err
		}
		c, err := qcom.NewClient(t, qcom.WithSlot(slot))
		if err != nil {
			return nil, errors.Join(err, t.Close())
		}
		if err := c.ActivateSlot(ctx); err != nil {
			return nil, errors.Join(err, c.Close())
		}
		a, err := usim.NewQCOM(c)
		if err != nil {
			return nil, errors.Join(err, c.Close())
		}
		return a, nil
	case "at":
		if cfg.Device == "" {
			return nil, errors.New("at driver requires device")
		}
		tx, err := wwanat.Open(cfg.Device, 0)
		if err != nil {
			return nil, err
		}
		r, err := usim.NewReader(tx)
		if err != nil {
			return nil, errors.Join(err, tx.Close())
		}
		return r, nil
	default:
		return nil, fmt.Errorf("unsupported driver %q", cfg.Driver)
	}
}
