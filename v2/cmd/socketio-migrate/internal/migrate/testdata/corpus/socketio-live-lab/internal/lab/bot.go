package lab

import (
	"crypto/subtle"
	"strings"
)

func botFirstWord(text string) string {
	words := strings.Fields(strings.ToLower(text))
	if len(words) == 0 {
		return ""
	}
	if words[0] == "@go_echo_bot" && len(words) > 1 {
		words = words[1:]
	}
	return words[0]
}

// Explicit requests use the sender's normal message limit, not the bot's
// cooldown for unsolicited replies to ordinary conversation.
func IsBotCommand(text string) bool {
	switch botFirstWord(text) {
	case "/ping", "ping", "/joke", "/help", "@go_echo_bot":
		return true
	default:
		return false
	}
}

// BotChatText handles fixed commands and a local, rotating pool of sourced quotes.
func BotChatText(e Event) string {
	command := botFirstWord(e.Payload.Text)
	if command == "" {
		return ""
	}
	prefix := "@" + e.Sender.Name + " "
	switch command {
	case "/ping", "ping":
		return prefix + "pong! Your message reached a separate Go process and came back through the server."
	case "/help", "@go_echo_bot":
		return prefix + "Try /quote for a scientist's quote, /ping or /joke. Quote authors also appear in Docker's container names. Commands work in Everyone and Developers; automatic replies are limited to one every 5 seconds."
	case "/joke":
		return prefix + "A goroutine walks into a channel. It blocks. The bartender forgot to receive."
	default:
		return prefix
	}
}

func (h *Hub) AuthenticateBot(p *Peer, token string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.config.BotToken == "" || subtle.ConstantTimeCompare([]byte(token), []byte(h.config.BotToken)) != 1 {
		return false
	}
	for q := range h.peers {
		if q != p && q.kind == "go-client" {
			return false
		}
	}
	p.kind = "go-client"
	h.revision++
	h.publishPresence()
	return true
}
