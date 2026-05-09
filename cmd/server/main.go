package main

import (
	"flag"
	"log"

	"github.com/itproject-dev/trancode/internal/server"
)

func main() {
	addr := flag.String("addr", ":8443", "listen address")
	token := flag.String("token", "", "auth bearer token")
	outputDir := flag.String("output-dir", "./output", "directory for output files")
	tlsCert := flag.String("tls-cert", "", "TLS certificate file")
	tlsKey := flag.String("tls-key", "", "TLS key file")
	flag.Parse()

	srv := server.New(server.Config{
		Addr:      *addr,
		Token:     *token,
		OutputDir: *outputDir,
		TLSCert:   *tlsCert,
		TLSKey:    *tlsKey,
	})

	log.Fatal(srv.Start())
}
