package oneme

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/gorilla/websocket"
)

const (
	WS_HOST     = "wss://ws-api.oneme.ru/websocket"
	RPC_VERSION = 11
	USER_AGENT  = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/137.0.0.0 Safari/537.36"

	// connectTimeout is how long MAX may take to pick up. A session starts its
	// carriers one after another, so the others wait for this one.
	connectTimeout = 15 * time.Second
)

func NewMaxClient() *MaxClient {
	return &MaxClient{
		deviceID:      genUUID(),
		keepaliveStop: make(chan struct{}),
		closed:        make(chan struct{}),
	}
}

func (c *MaxClient) Connect() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	header := http.Header{}
	header.Set("Origin", "https://web.max.ru")
	header.Set("User-Agent", USER_AGENT)
	dialer := *websocket.DefaultDialer
	dialer.HandshakeTimeout = connectTimeout
	conn, resp, err := dialer.Dial(WS_HOST, header)
	if err != nil {
		if resp != nil {
			return fmt.Errorf("%w (http %d)", err, resp.StatusCode)
		}
		return err
	}
	c.conn = conn
	go c.readLoop()
	fmt.Println("[MAX] Connected")
	return nil
}

func (c *MaxClient) SetEventCallback(cb func(MaxPacket)) { c.onEvent = cb }

func (c *MaxClient) readLoop() {
	defer close(c.closed)
	defer func() {
		if r := recover(); r != nil {
			logError("recovered in MaxClient.readLoop: %v", r)
		}
	}()
	for {
		_, message, err := c.conn.ReadMessage()
		if err != nil {
			return
		}
		var packet MaxPacket
		if json.Unmarshal(message, &packet) != nil {
			continue
		}
		if ch, ok := c.pending.LoadAndDelete(int64(packet.Seq)); ok {
			ch.(chan MaxPacket) <- packet
		} else if c.onEvent != nil {
			c.onEvent(packet)
		}
	}
}

func (c *MaxClient) invoke(opcode int, payload map[string]interface{}) (*MaxPacket, error) {
	seq := c.seq.Add(1)
	req := map[string]interface{}{"ver": RPC_VERSION, "cmd": 0, "seq": seq, "opcode": opcode, "payload": payload}
	data, _ := json.Marshal(req)
	ch := make(chan MaxPacket, 1)
	c.pending.Store(seq, ch)
	defer c.pending.Delete(seq)
	c.mu.Lock()
	err := c.conn.WriteMessage(websocket.TextMessage, data)
	c.mu.Unlock()
	if err != nil {
		return nil, err
	}
	select {
	case resp := <-ch:
		return &resp, nil
	case <-c.closed:
		return nil, errors.New("MAX closed the connection")
	case <-time.After(30 * time.Second):
		return nil, fmt.Errorf("timeout")
	}
}

func (c *MaxClient) LoginByToken(token string) error {
	c.invoke(6, map[string]interface{}{
		"userAgent": map[string]interface{}{
			"deviceType": "WEB", "locale": "ru_RU", "osVersion": "macOS",
			"deviceName": "vkmax Go", "appVersion": "25.9.15",
			"screen": "956x1470 2.0x", "timezone": "Asia/Vladivostok",
		},
		"deviceId": c.deviceID,
	})
	resp, err := c.invoke(19, map[string]interface{}{
		"interactive": true, "token": token, "chatsSync": 0,
		"contactsSync": 0, "presenceSync": 0, "draftsSync": 0, "chatsCount": 40,
	})
	if err != nil {
		return err
	}
	var payload map[string]interface{}
	json.Unmarshal(resp.Payload, &payload)
	if _, ok := payload["error"]; ok {
		return fmt.Errorf("login failed: %v", payload["error"])
	}
	c.loggedIn = true
	go c.keepalive()
	users := c.getUserMap(resp)
	fmt.Println("\n=== CONTACTS ===")
	for id, u := range users {
		fmt.Printf("  ID: %d | %s %s | Phone: %d\n", id, u.FirstName, u.LastName, u.Phone)
	}
	fmt.Println()
	return nil
}

func (c *MaxClient) getUserMap(resp *MaxPacket) map[int64]UserInfo {
	userMap := make(map[int64]UserInfo)
	var payload map[string]interface{}
	if json.Unmarshal(resp.Payload, &payload) != nil {
		return userMap
	}
	if contacts, ok := payload["contacts"].([]interface{}); ok {
		for _, contact := range contacts {
			cm, ok := contact.(map[string]interface{})
			if !ok {
				continue
			}
			fid, ok := cm["id"].(float64)
			if !ok {
				continue
			}
			id := int64(fid)
			u := UserInfo{ID: id}
			if phone, ok := cm["phone"].(float64); ok {
				u.Phone = int64(phone)
			}
			if names, ok := cm["names"].([]interface{}); ok {
				for _, name := range names {
					n, ok := name.(map[string]interface{})
					if !ok {
						continue
					}
					if n["type"] == "ONEME" {
						if v, ok := n["firstName"].(string); ok {
							u.FirstName = v
						}
						if v, ok := n["lastName"].(string); ok {
							u.LastName = v
						}
						if v, ok := n["name"].(string); ok {
							u.FullName = v
						}
					}
				}
			}
			userMap[id] = u
		}
	}
	return userMap
}

func (c *MaxClient) keepalive() {
	defer func() {
		if r := recover(); r != nil {
			logError("recovered in MaxClient.keepalive: %v", r)
		}
	}()
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		select {
		case <-c.keepaliveStop:
			return
		default:
			if c.loggedIn {
				c.invoke(1, map[string]interface{}{"interactive": false})
			}
		}
	}
}
