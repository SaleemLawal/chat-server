package main

import (
	"fmt"
	"sync"
)

type Hub struct {
	rooms      map[string]*Room
	register   chan *Client
	unregister chan *Client
	broadcast  chan Message
	mu         sync.RWMutex
}

func newHub() *Hub {
	return &Hub{
		rooms:      make(map[string]*Room),
		register:   make(chan *Client),
		unregister: make(chan *Client),
		broadcast:  make(chan Message),
	}
}

func (hub *Hub) run() {
	for {
		select {
		case client := <-hub.register:
			// log.Printf("%v is registering", client.Username)
			hub.mu.Lock()
			room, ok := hub.rooms[client.room]
			if !ok {
				room = &Room{
					Name:    client.room,
					Clients: make(map[*Client]bool),
				}
				hub.rooms[client.room] = room
			}
			hub.mu.Unlock()

			room.mu.Lock()
			room.Clients[client] = true
			room.mu.Unlock()

		case client := <-hub.unregister:
			// log.Printf("%v is unregistering", client.Username)
			hub.mu.RLock()
			room, ok := hub.rooms[client.room]
			hub.mu.RUnlock()

			if ok {
				room.mu.Lock()
				delete(room.Clients, client)
				isEmpty := len(room.Clients) == 0
				room.mu.Unlock()
				if isEmpty {
					hub.mu.Lock()
					delete(hub.rooms, client.room)
					hub.mu.Unlock()
				}
				close(client.send)
			}

		case message := <-hub.broadcast:
			// log.Printf("Broadcasting message to room %s: %s\n", message.Room, message.Content)
			hub.mu.RLock()
			room, ok := hub.rooms[message.Room]
			hub.mu.RUnlock()

			if ok {
				room.mu.Lock()
				for client := range room.Clients {
					select {
					case client.send <- fmt.Appendf(nil, "%s: %s", message.Username, message.Content):
					default:
						close(client.send)
						delete(room.Clients, client)
					}
				}
				room.mu.Unlock()
			}
		}
	}
}
