package main

import (
	"bufio"
	"crypto/sha1"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	websocketGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
	pingInterval  = 30 * time.Second
	pongTimeout   = 60 * time.Second
)

type Client struct {
	conn       io.ReadWriter
	topics     map[string]bool
	lastPong   time.Time
	mu         sync.Mutex
	disconnect chan struct{}
}

type Server struct {
	clients map[*Client]bool
	mu      sync.RWMutex
	topics  map[string]map[*Client]bool
}

type Message struct {
	Action  string `json:"action"`
	Topic   string `json:"topic"`
	Message string `json:"message"`
	Level   string `json:"level"`
}

type Notification struct {
	Topic   string `json:"topic"`
	Message string `json:"message"`
	Level   string `json:"level"`
	Time    string `json:"time"`
}

func NewServer() *Server {
	return &Server{
		clients: make(map[*Client]bool),
		topics:  make(map[string]map[*Client]bool),
	}
}

func computeAcceptKey(key string) string {
	h := sha1.New()
	h.Write([]byte(key + websocketGUID))
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

func parseFrame(r io.Reader) (fin bool, opcode byte, payload []byte, err error) {
	header := make([]byte, 2)
	if _, err = io.ReadFull(r, header); err != nil {
		return
	}

	fin = (header[0] & 0x80) != 0
	opcode = header[0] & 0x0F

	masked := (header[1] & 0x80) != 0
	payloadLen := uint64(header[1] & 0x7F)

	switch payloadLen {
	case 126:
		lenBytes := make([]byte, 2)
		if _, err = io.ReadFull(r, lenBytes); err != nil {
			return
		}
		payloadLen = uint64(lenBytes[0])<<8 | uint64(lenBytes[1])
	case 127:
		lenBytes := make([]byte, 8)
		if _, err = io.ReadFull(r, lenBytes); err != nil {
			return
		}
		payloadLen = 0
		for i := 0; i < 8; i++ {
			payloadLen = payloadLen<<8 | uint64(lenBytes[i])
		}
	}

	var maskKey []byte
	if masked {
		maskKey = make([]byte, 4)
		if _, err = io.ReadFull(r, maskKey); err != nil {
			return
		}
	}

	payload = make([]byte, payloadLen)
	if _, err = io.ReadFull(r, payload); err != nil {
		return
	}

	if masked {
		for i := range payload {
			payload[i] ^= maskKey[i%4]
		}
	}

	return
}

func makeFrame(opcode byte, payload []byte) []byte {
	frame := []byte{}
	fin := byte(0x80)
	frame = append(frame, fin|opcode)

	payloadLen := len(payload)
	if payloadLen <= 125 {
		frame = append(frame, byte(payloadLen))
	} else if payloadLen <= 65535 {
		frame = append(frame, 126)
		frame = append(frame, byte(payloadLen>>8), byte(payloadLen&0xFF))
	} else {
		frame = append(frame, 127)
		for i := 7; i >= 0; i-- {
			frame = append(frame, byte(payloadLen>>(i*8)))
		}
	}

	frame = append(frame, payload...)
	return frame
}

func (s *Server) handleWebSocket(w http.ResponseWriter, r *http.Request) {
	upgrade := r.Header.Get("Upgrade")
	if strings.ToLower(upgrade) != "websocket" {
		http.Error(w, "Not a WebSocket request", http.StatusBadRequest)
		return
	}

	key := r.Header.Get("Sec-WebSocket-Key")
	if key == "" {
		http.Error(w, "Missing Sec-WebSocket-Key", http.StatusBadRequest)
		return
	}

	acceptKey := computeAcceptKey(key)

	h, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "Hijacking not supported", http.StatusInternalServerError)
		return
	}

	conn, buf, err := h.Hijack()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer conn.Close()

	response := fmt.Sprintf(
		"HTTP/1.1 101 Switching Protocols\r\n"+
			"Upgrade: websocket\r\n"+
			"Connection: Upgrade\r\n"+
			"Sec-WebSocket-Accept: %s\r\n"+
			"\r\n",
		acceptKey,
	)
	buf.WriteString(response)
	buf.Flush()

	client := &Client{
		conn:       conn,
		topics:     make(map[string]bool),
		lastPong:   time.Now(),
		disconnect: make(chan struct{}),
	}

	s.mu.Lock()
	s.clients[client] = true
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		delete(s.clients, client)
		for topic := range client.topics {
			delete(s.topics[topic], client)
			if len(s.topics[topic]) == 0 {
				delete(s.topics, topic)
			}
		}
		s.mu.Unlock()
		close(client.disconnect)
	}()

	go s.heartbeat(client)

	reader := bufio.NewReader(conn)
	var messageBuffer []byte
	
	for {
		fin, opcode, payload, err := parseFrame(reader)
		if err != nil {
			return
		}

		if !fin {
			messageBuffer = append(messageBuffer, payload...)
			continue
		}

		if opcode == 0x0 {
			payload = append(messageBuffer, payload...)
			messageBuffer = nil
			opcode = 0x1
		} else {
			messageBuffer = nil
		}

		switch opcode {
		case 0x1:
			var msg Message
			if err := json.Unmarshal(payload, &msg); err != nil {
				continue
			}

			if msg.Action == "subscribe" && msg.Topic != "" {
				s.subscribe(client, msg.Topic)
			}

		case 0x9:
			client.mu.Lock()
			client.conn.Write([]byte{0x8A, 0x00})
			client.mu.Unlock()

		case 0xA:
			client.mu.Lock()
			client.lastPong = time.Now()
			client.mu.Unlock()

		case 0x8:
			return
		}
	}
}

func (s *Server) heartbeat(client *Client) {
	ticker := time.NewTicker(pingInterval)
	defer ticker.Stop()

	for {
		select {
		case <-client.disconnect:
			return
		case <-ticker.C:
			client.mu.Lock()
			elapsed := time.Since(client.lastPong)
			if elapsed > pongTimeout {
				client.mu.Unlock()
				return
			}
			client.conn.Write([]byte{0x89, 0x00})
			client.mu.Unlock()
		}
	}
}

func (s *Server) subscribe(client *Client, topic string) {
	s.mu.Lock()
	client.topics[topic] = true
	if s.topics[topic] == nil {
		s.topics[topic] = make(map[*Client]bool)
	}
	s.topics[topic][client] = true
	s.mu.Unlock()
}

func (s *Server) handleNotify(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var notif Notification
	if err := json.NewDecoder(r.Body).Decode(&notif); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	notif.Time = time.Now().Format(time.RFC3339)

	data, err := json.Marshal(notif)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	frame := makeFrame(0x1, data)

	s.mu.RLock()
	clients := make([]*Client, 0, len(s.topics[notif.Topic]))
	for client := range s.topics[notif.Topic] {
		clients = append(clients, client)
	}
	s.mu.RUnlock()

	for _, client := range clients {
		client.mu.Lock()
		client.conn.Write(frame)
		client.mu.Unlock()
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

func main() {
	server := NewServer()

	http.HandleFunc("/ws", server.handleWebSocket)
	http.HandleFunc("/notify", server.handleNotify)
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		http.ServeFile(w, r, "index.html")
	})

	fmt.Println("Server starting on :8080")
	http.ListenAndServe(":8080", nil)
}
