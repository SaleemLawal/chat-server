package main

import "github.com/gorilla/websocket"

type Client struct {
	Conn *websocket.Conn
	Username string
	room string
	send chan []byte
}

func (c *Client) readPump(hub *Hub) {
	defer func() {
		hub.unregister <- c
		c.Conn.Close()
	}()
	for {
		_, message, err := c.Conn.ReadMessage()
		if err != nil {
			break
		}
		hub.broadcast <- Message{
			Username: c.Username,
			Room: c.room,
			Content: string(message),
		}
	}
}

func (c *Client) writePump() {
	defer c.Conn.Close()

	for message := range c.send {
		err := c.Conn.WriteMessage(websocket.TextMessage, message)
		if err != nil {
			break
		}
	}
}