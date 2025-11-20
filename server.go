package main

import (
	// "flag"
	// "fmt"
	"log"
	"net/http"
	"sync"

	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
    CheckOrigin: func(r *http.Request) bool {
        return true 
    },
}

type Room struct {
	Name string
	Clients map[*Client]bool
	mu sync.RWMutex
}

type Message struct {
	Username string
	Room string
	Content string
}

func wsHandler(hub *Hub, w http.ResponseWriter, r *http.Request) {
	username := r.URL.Query().Get("username")
    room := r.URL.Query().Get("room")
	if username == "" || room == "" {
        http.Error(w, "username and room required", http.StatusBadRequest)
        return
    }
	log.Printf("New WebSocket connection: username=%s, room=%s", username, room)
	
    conn, err := upgrader.Upgrade(w, r, nil)
    if err != nil {
		log.Println("upgrade:", err)
        return
    }

	client := &Client{
		Conn: conn,
		Username: username,
		room: room,
		send: make(chan []byte, 256),
	}

	hub.register <- client

	go client.readPump(hub)
	go client.writePump()
}


func main() {
	// addr := flag.String("addr", "localhost:8080", "http service address")
	// flag.Parse()

	// Main function implementation
	hub := newHub()
	// start Hub loop
	go hub.run()

	http.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		wsHandler(hub, w, r)
	})

    log.Fatal(http.ListenAndServe(":8080", nil))
}