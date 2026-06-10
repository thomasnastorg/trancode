package main

import (
	"flag"
	"io"
	"log"
	"os"
	"strings"

	"github.com/itproject-dev/trancode/internal/logging"
	"github.com/itproject-dev/trancode/internal/server"
)

func main() {
	addr := flag.String("addr", ":8443", "listen address")
	token := flag.String("token", "", "auth bearer token (required unless --insecure-no-auth)")
	insecureNoAuth := flag.Bool("insecure-no-auth", false, "allow starting without an auth token (dev only — every endpoint becomes public)")
	enableTestPages := flag.Bool("enable-test-pages", false, "serve the unauthenticated /test/ pages and /ws/echo (dev only)")
	outputDir := flag.String("output-dir", "", "directory for archived .h264/.h265 recordings; empty disables archival (default)")
	tlsCert := flag.String("tls-cert", "", "TLS certificate file")
	tlsKey := flag.String("tls-key", "", "TLS key file")
	webRTCPublicIPs := flag.String("webrtc-public-ips", "", "comma-separated 1:1 NAT IPs advertised in WebRTC ICE host candidates (e.g. 192.168.10.33)")
	webRTCUDPPort := flag.Uint("webrtc-udp-port", 60000, "single UDP port shared by all WebRTC PeerConnections (ICE-UDP mux); must be forwarded by the container host")
	transcodeHeight := flag.Int("transcode-height", 540, "output height for H.265 transcoded streams (width auto from aspect)")
	transcodeBitrate := flag.Int("transcode-bitrate-kbps", 1500, "target H.264 bitrate in kbps for transcoded streams")
	transcodeFPS := flag.Int("transcode-fps", 20, "output frame rate for transcoded streams")
	storePath := flag.String("store-path", "/data/cameras.json", "path to JSON file used to persist registered cameras; empty disables persistence")
	logDir := flag.String("log-dir", "/logs", "directory for daily-rotated transcoder log files; empty disables file logging")
	logRetentionDays := flag.Int("log-retention-days", 7, "number of daily log files to keep before deletion")
	flag.Parse()

	if *token == "" && !*insecureNoAuth {
		log.Fatal("refusing to start without --token: every endpoint (camera credentials included) would be public; pass --insecure-no-auth to override in dev")
	}
	if *token == "changeme" {
		log.Fatal("refusing to start with the placeholder token \"changeme\" — set a real AUTH_TOKEN")
	}

	if *logDir != "" {
		rot, err := logging.NewDailyRotator(*logDir, "trancode", *logRetentionDays)
		if err != nil {
			log.Fatalf("init log rotator: %v", err)
		}
		log.SetOutput(io.MultiWriter(os.Stderr, rot))
		log.Printf("logging: writing daily logs to %s (retention=%d days)", *logDir, *logRetentionDays)
	}

	var publicIPs []string
	if s := strings.TrimSpace(*webRTCPublicIPs); s != "" {
		for _, p := range strings.Split(s, ",") {
			if p = strings.TrimSpace(p); p != "" {
				publicIPs = append(publicIPs, p)
			}
		}
	}

	srv, err := server.New(server.Config{
		Addr:                *addr,
		Token:               *token,
		OutputDir:           *outputDir,
		TLSCert:             *tlsCert,
		TLSKey:              *tlsKey,
		WebRTCPublicIPs:     publicIPs,
		WebRTCUDPPort:       uint16(*webRTCUDPPort),
		TranscodeHeight:     *transcodeHeight,
		TranscodeBitrateKps: *transcodeBitrate,
		TranscodeFPS:        *transcodeFPS,
		StorePath:           *storePath,
		EnableTestPages:     *enableTestPages,
	})
	if err != nil {
		log.Fatal(err)
	}

	log.Fatal(srv.Start())
}
