package main

import (
	"encoding/json"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"

	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

// Hub tracks WebSocket connections per user UUID.
type Hub struct {
	mu    sync.RWMutex
	conns map[string][]*websocket.Conn // userUUID -> connections
}

func NewHub() *Hub {
	return &Hub{conns: make(map[string][]*websocket.Conn)}
}

func (h *Hub) Add(userUUID string, conn *websocket.Conn) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.conns[userUUID] = append(h.conns[userUUID], conn)
}

func (h *Hub) Remove(userUUID string, conn *websocket.Conn) {
	h.mu.Lock()
	defer h.mu.Unlock()
	conns := h.conns[userUUID]
	for i, c := range conns {
		if c == conn {
			h.conns[userUUID] = append(conns[:i], conns[i+1:]...)
			break
		}
	}
	if len(h.conns[userUUID]) == 0 {
		delete(h.conns, userUUID)
	}
}

func (h *Hub) Send(userUUID string, msg []byte) {
	h.mu.RLock()
	conns := h.conns[userUUID]
	h.mu.RUnlock()

	for _, c := range conns {
		if err := c.WriteMessage(websocket.TextMessage, msg); err != nil {
			log.Printf("write error for user %s: %v", userUUID, err)
			c.Close()
		}
	}
}

// InformRequest is the payload received on /inform.
type InformRequest struct {
	UUID       string            `json:"uuid"`
	Type       string            `json:"type"`
	Recipients []string          `json:"recipients"`
	Data       json.RawMessage   `json:"data"`
}

// OutgoingMessage is what gets sent to each recipient (no recipients field).
type OutgoingMessage struct {
	UUID string            `json:"uuid"`
	Type string            `json:"type"`
	Data json.RawMessage   `json:"data"`
}

func main() {
	hub := NewHub()

	http.HandleFunc("/ws/", func(w http.ResponseWriter, r *http.Request) {
		userUUID := strings.TrimPrefix(r.URL.Path, "/ws/")
		if userUUID == "" {
			http.Error(w, "missing user uuid in path", http.StatusBadRequest)
			return
		}

		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			log.Printf("upgrade error: %v", err)
			return
		}

		hub.Add(userUUID, conn)
		log.Printf("user %s connected", userUUID)

		defer func() {
			hub.Remove(userUUID, conn)
			conn.Close()
			log.Printf("user %s disconnected", userUUID)
		}()

		// Read loop to keep connection alive and detect disconnects.
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				break
			}
		}
	})

	http.HandleFunc("/inform", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}

		var req InformRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid json: "+err.Error(), http.StatusBadRequest)
			return
		}

		out := OutgoingMessage{
			UUID: req.UUID,
			Type: req.Type,
			Data: req.Data,
		}
		msg, err := json.Marshal(out)
		if err != nil {
			http.Error(w, "marshal error: "+err.Error(), http.StatusInternalServerError)
			return
		}

		for _, recipient := range req.Recipients {
			hub.Send(recipient, msg)
		}

		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]string{"status": "sent", "uuid": req.UUID})
	})

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	log.Printf("listening on :%s", port)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}
