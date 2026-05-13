package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/itproject-dev/trancode/internal/relay"
)

func main() {
	serverURL := flag.String("server", "wss://localhost:8443", "server WebSocket URL")
	siteID := flag.String("site-id", "", "site identifier")
	token := flag.String("token", "", "auth bearer token")
	serverCA := flag.String("server-ca", "", "path to a PEM file with the trusted server certificate (cert pinning)")
	tlsSkipVerify := flag.Bool("tls-skip-verify", false, "skip TLS certificate verification (disabled when --server-ca is set)")
	flag.Parse()

	// --site-id is optional now. Empty or "*" → relay all cameras the server
	// exposes (handy when the API regenerates site UUIDs on every restart).
	if *siteID == "*" {
		*siteID = ""
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sig
		log.Println("relay: shutting down...")
		cancel()
	}()

	r := relay.New(relay.Config{
		ServerURL:     *serverURL,
		SiteID:        *siteID,
		Token:         *token,
		ServerCAFile:  *serverCA,
		TLSSkipVerify: *tlsSkipVerify,
	})

	if err := r.Run(ctx); err != nil && ctx.Err() == nil {
		log.Fatalf("relay: %v", err)
	}
}
