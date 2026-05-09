package main

import (
	"crypto/tls"
	"encoding/binary"
	"flag"
	"fmt"
	"log"
	"math"
	"net/http"
	"sort"
	"time"

	"github.com/gorilla/websocket"
)

func main() {
	serverURL := flag.String("server", "wss://localhost:8443", "server WebSocket URL")
	count := flag.Int("count", 1000, "number of messages to send")
	size := flag.Int("size", 1400, "payload size in bytes")
	tlsSkipVerify := flag.Bool("tls-skip-verify", false, "skip TLS certificate verification")
	flag.Parse()

	dialer := websocket.Dialer{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: *tlsSkipVerify},
	}

	wsURL := *serverURL + "/ws/echo"
	conn, _, err := dialer.Dial(wsURL, http.Header{})
	if err != nil {
		log.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	payload := make([]byte, *size)
	rtts := make([]time.Duration, 0, *count)

	fmt.Printf("Benchmarking WS RTT: %d messages of %d bytes\n", *count, *size)
	fmt.Printf("Target: %s\n\n", wsURL)

	for i := 0; i < *count; i++ {
		now := time.Now().UnixNano()
		binary.BigEndian.PutUint64(payload[:8], uint64(now))

		if err := conn.WriteMessage(websocket.BinaryMessage, payload); err != nil {
			log.Fatalf("write: %v", err)
		}

		_, msg, err := conn.ReadMessage()
		if err != nil {
			log.Fatalf("read: %v", err)
		}

		sent := int64(binary.BigEndian.Uint64(msg[:8]))
		rtt := time.Duration(time.Now().UnixNano() - sent)
		rtts = append(rtts, rtt)
	}

	sort.Slice(rtts, func(i, j int) bool { return rtts[i] < rtts[j] })

	var sum time.Duration
	for _, r := range rtts {
		sum += r
	}
	avg := sum / time.Duration(len(rtts))

	var jitterSum float64
	for i := 1; i < len(rtts); i++ {
		jitterSum += math.Abs(float64(rtts[i] - rtts[i-1]))
	}
	jitter := time.Duration(jitterSum / float64(len(rtts)-1))

	fmt.Printf("Results (%d samples):\n", len(rtts))
	fmt.Printf("  Min:    %v\n", rtts[0])
	fmt.Printf("  Max:    %v\n", rtts[len(rtts)-1])
	fmt.Printf("  Avg:    %v\n", avg)
	fmt.Printf("  p50:    %v\n", percentile(rtts, 50))
	fmt.Printf("  p95:    %v\n", percentile(rtts, 95))
	fmt.Printf("  p99:    %v\n", percentile(rtts, 99))
	fmt.Printf("  Jitter: %v\n", jitter)
}

func percentile(sorted []time.Duration, p int) time.Duration {
	idx := int(float64(len(sorted)-1) * float64(p) / 100.0)
	return sorted[idx]
}
