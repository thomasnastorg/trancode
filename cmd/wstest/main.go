package main

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pion/rtp"
)

func main() {
	serverAddr := "localhost:9093"
	token := "testtoken"

	fmt.Println("=== WS Integration Test ===")

	// Test 1: Echo
	fmt.Print("Test 1: WS Echo... ")
	func() {
		conn, _, err := websocket.DefaultDialer.Dial("ws://"+serverAddr+"/ws/echo", nil)
		if err != nil {
			fmt.Printf("FAIL (dial: %v)\n", err)
			return
		}
		defer conn.Close()
		payload := []byte("hello echo")
		conn.WriteMessage(websocket.BinaryMessage, payload)
		_, msg, err := conn.ReadMessage()
		if err != nil || string(msg) != string(payload) {
			fmt.Printf("FAIL (echo mismatch)\n")
			return
		}
		fmt.Println("OK")
	}()

	// Test 2: Ingest handshake
	fmt.Print("Test 2: WS Ingest handshake... ")
	headers := http.Header{}
	headers.Set("Authorization", "Bearer "+token)
	ingestConn, _, err := websocket.DefaultDialer.Dial("ws://"+serverAddr+"/ws/ingest", headers)
	if err != nil {
		fmt.Printf("FAIL (dial: %v)\n", err)
		os.Exit(1)
	}
	defer ingestConn.Close()

	hello, _ := json.Marshal(map[string]string{"type": "hello", "site_id": "test-site"})
	ingestConn.WriteMessage(websocket.TextMessage, hello)
	_, ackMsg, err := ingestConn.ReadMessage()
	if err != nil {
		fmt.Printf("FAIL (read ack: %v)\n", err)
		os.Exit(1)
	}
	var ack map[string]string
	json.Unmarshal(ackMsg, &ack)
	if ack["type"] != "hello_ack" {
		fmt.Printf("FAIL (expected hello_ack, got %s)\n", ack["type"])
		os.Exit(1)
	}
	fmt.Println("OK")

	// Test 3: stream_start
	fmt.Print("Test 3: stream_start... ")
	fakeSPS := []byte{0x67, 0x42, 0x00, 0x1e}
	fakePPS := []byte{0x68, 0xce, 0x38, 0x80}
	ss, _ := json.Marshal(map[string]interface{}{
		"type":      "stream_start",
		"index":     0,
		"camera_id": "cam-test",
		"stream":    "sub",
		"codec":     "h264",
		"sps":       base64.StdEncoding.EncodeToString(fakeSPS),
		"pps":       base64.StdEncoding.EncodeToString(fakePPS),
	})
	if err := ingestConn.WriteMessage(websocket.TextMessage, ss); err != nil {
		fmt.Printf("FAIL (write: %v)\n", err)
		os.Exit(1)
	}
	time.Sleep(100 * time.Millisecond)
	fmt.Println("OK")

	// Test 4: Send RTP packets + watch consumer
	fmt.Print("Test 4: Send RTP + Watch consumer... ")
	watchConn, _, err := websocket.DefaultDialer.Dial("ws://"+serverAddr+"/ws/watch/cam-test/sub", headers)
	if err != nil {
		fmt.Printf("FAIL (watch dial: %v)\n", err)
		os.Exit(1)
	}
	defer watchConn.Close()

	_, infoMsg, err := watchConn.ReadMessage()
	if err != nil {
		fmt.Printf("FAIL (read stream_info: %v)\n", err)
		os.Exit(1)
	}
	var info map[string]string
	json.Unmarshal(infoMsg, &info)
	if info["type"] != "stream_info" || info["codec"] != "h264" || info["camera_id"] != "cam-test" {
		fmt.Printf("FAIL (bad stream_info: %v)\n", info)
		os.Exit(1)
	}

	// Send 10 RTP packets through ingest
	for i := 0; i < 10; i++ {
		pkt := &rtp.Packet{
			Header: rtp.Header{
				Version:        2,
				PayloadType:    96,
				SequenceNumber: uint16(100 + i),
				Timestamp:      uint32(i * 3000),
				SSRC:           12345,
			},
			Payload: []byte{0x65, 0x00, 0x01, 0x02, 0x03}, // fake IDR NAL
		}
		raw, _ := pkt.Marshal()
		buf := make([]byte, 1+len(raw))
		buf[0] = 0 // index 0
		copy(buf[1:], raw)
		ingestConn.WriteMessage(websocket.BinaryMessage, buf)
	}
	time.Sleep(200 * time.Millisecond)

	// Read from watch consumer
	watchConn.SetReadDeadline(time.Now().Add(1 * time.Second))
	received := 0
	for {
		_, _, err := watchConn.ReadMessage()
		if err != nil {
			break
		}
		received++
	}
	if received >= 5 {
		fmt.Printf("OK (%d packets received by consumer)\n", received)
	} else {
		fmt.Printf("FAIL (only %d packets received)\n", received)
	}

	// Test 5: stream_stop
	fmt.Print("Test 5: stream_stop... ")
	stop, _ := json.Marshal(map[string]interface{}{
		"type":      "stream_stop",
		"index":     0,
		"camera_id": "cam-test",
	})
	ingestConn.WriteMessage(websocket.TextMessage, stop)
	time.Sleep(100 * time.Millisecond)

	// Check output file exists
	fileInfo, err := os.Stat("/tmp/trancode-test/output/cam-test_sub.h264")
	if err != nil {
		fmt.Printf("FAIL (file not found: %v)\n", err)
	} else if fileInfo.Size() > 0 {
		fmt.Printf("OK (file=%s, size=%d bytes)\n", fileInfo.Name(), fileInfo.Size())
	} else {
		fmt.Println("FAIL (file empty)")
	}

	// Test 6: Watch 404 on inactive stream
	fmt.Print("Test 6: Watch 404 on inactive stream... ")
	req, _ := http.NewRequest("GET", "http://"+serverAddr+"/ws/watch/nonexistent/sub", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err == nil && resp.StatusCode == 404 {
		fmt.Println("OK")
	} else {
		status := 0
		if resp != nil {
			status = resp.StatusCode
		}
		fmt.Printf("FAIL (status=%d err=%v)\n", status, err)
	}

	log.Println("All tests done.")
}
