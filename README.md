> [!CAUTION]
> **HARDWARE COMPATIBILITY & BRICK RISK WARNING**
>
> `jodu-ims` has **ONLY** been tested live on:
> - **Device:** **Jio JODU52040** (`sdxprairie` / Qualcomm `NMQ1200`, ARMv7)
> - **Hardware Revision:** **`HW_V1.3`**
> - **Firmware Version:** **`JODU52040_REL_07_27_00_S`**
>
> Do **not** blindly deploy this onto incompatible hardware or unsupported carriers. You are solely responsible for anything you run on your device.

> [!WARNING]
> **AI-ASSISTED ("VIBECODED") PROJECT NOTICE**
>
> Built iteratively with AI coding assistance and live hardware validation. Review the source code before deploying to production hardware.

# jodu-ims — On-Device VoWiFi Calling & SMS Daemon for JODU52040

**`jodu-ims`** is a single-binary, 100% static ARMv7 Go daemon powered by [`damonto/ims-go`](https://github.com/damonto/ims-go) that runs **24/7 directly on a rooted `JODU52040` ODU** with zero PC dependency (~9.5–10.5 MB RSS):

- **Always-On Jio VoWiFi Registration:** Connects to the carrier ePDG via userspace SWu IKEv2 and accesses the SIM USIM via Qualcomm QRTR (`-driver qrtr`, no `/dev/smd7` AT port conflict).
- **Persistent VoWiFi SMS & HTTP Control API (`127.0.0.1:8781`):** Stores inbox/outbox atomically in `/data/data_persist/ims/sms.json` (`max 300` messages) and integrates directly with **[JManager](https://github.com/abhishekcs0/JManager)** (`?json=sms`, `?json=ims_sip`).
- **LAN UDP SIP Registrar & Audio Bridge (`192.168.225.1:5060`):** Allows Zoiper, Linphone, or any standard UDP SIP softphone on your LAN/Wi-Fi to place and receive VoWiFi voice calls (`PCMU` + RFC 4733 DTMF <-> `AMR-WB` / `AMR-NB` pure-Go transcoding).

---

## Building Static ARMv7 Binary

Requires Go 1.26+ (or Docker `golang:1.26-alpine`):

```bash
go test -v ./...
CGO_ENABLED=0 GOOS=linux GOARCH=arm GOARM=7 go build -ldflags="-s -w" -o build/jodu-ims .
```

*(Note: deliberately omits `wwan-go/ccid` so `CGO_ENABLED=0` produces a pure statically linked ARMv7 ELF without `PT_INTERP` / `purego` loader dependencies.)*

---

## Deploying to ODU

1. **Prerequisite:** Initial ODU root access via [JODU52040-toolkit](https://github.com/abhishekcs0/JODU52040-toolkit).
2. **One-Command Install (Recommended):** Installing **[JManager](https://github.com/abhishekcs0/JManager)** (`scripts/install_telnet.py` or `scripts/install_adb.py`) automatically fetches the `jodu-ims` release binary, installs `/data/data_persist/ims/jodu-ims`, wires reboot persistence into `boot_restore.sh`, and starts the daemon cleanly.
3. **Manual Binary Deploy:** Copy `jodu-ims` to `/data/data_persist/ims/jodu-ims` (`chmod 755`) and start via `systemd-run`:
   ```sh
   systemd-run --unit=jodu-ims --property=Restart=always --property=RestartSec=5 \
     /bin/sh -c ': > /tmp/jodu-ims.log; exec /data/data_persist/ims/jodu-ims >> /tmp/jodu-ims.log 2>&1'
   ```
4. On first boot, `jodu-ims` auto-detects the modem IMEI natively via `uci_restful` / Qualcomm QMI DMS over QRTR (or optional `-imei` / `jodu_at`) and generates a random SIP password in `/data/data_persist/ims/config.json` (`0600`).
5. View VoWiFi status, SMS inbox/compose, and SIP credentials directly inside **JManager -> SMS & VoWiFi**.

---

## Zoiper / Linphone Setup

- **Server / Host:** `192.168.225.1`
- **Port & Transport:** `5060` / `UDP`
- **Username:** `phone`
- **Password:** view/copy inside JManager (`SMS & VoWiFi` -> **Show SIP Password**) or from `/data/data_persist/ims/config.json`.

---

## Credits & License

- Built on [`damonto/ims-go`](https://github.com/damonto/ims-go), [`damonto/wwan-go`](https://github.com/damonto/wwan-go), and [`damonto/ts43-go`](https://github.com/damonto/ts43-go).
- Copyright (C) 2026 `abhishekcs0`. Licensed under **GNU GPL-3.0** (`LICENSE`).
