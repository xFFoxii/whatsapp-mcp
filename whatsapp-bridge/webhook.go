package main

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	waLog "go.mau.fi/whatsmeow/util/log"
)

const (
	webhookMaxAttempts = 3
	webhookHTTPTimeout = 15 * time.Second
)

// WebhookConfig holds environment-driven settings for outbound message webhooks.
type WebhookConfig struct {
	URL           string
	Secret        string
	AllowedChats  map[string]bool
	Debounce      time.Duration
	IncludeFromMe bool
}

// Enabled reports whether outbound webhooks are configured.
func (c WebhookConfig) Enabled() bool {
	return c.URL != ""
}

// AllowsChat reports whether a chat JID matches the optional chat filter.
func (c WebhookConfig) AllowsChat(chatJID string) bool {
	if len(c.AllowedChats) == 0 {
		return true
	}
	return c.AllowedChats[chatJID]
}

// WebhookMessage is one WhatsApp message inside a webhook payload.
type WebhookMessage struct {
	ID        string    `json:"id"`
	ChatJID   string    `json:"chat_jid"`
	Sender    string    `json:"sender"`
	IsFromMe  bool      `json:"is_from_me"`
	Timestamp time.Time `json:"timestamp"`
	Content   string    `json:"content"`
	MediaType string    `json:"media_type"`
	Filename  string    `json:"filename"`
}

// WebhookPayload is the JSON body posted to the configured webhook URL.
type WebhookPayload struct {
	Event           string           `json:"event"`
	ChatJID         string           `json:"chat_jid"`
	ChatName        string           `json:"chat_name"`
	MessageCount    int              `json:"message_count"`
	LatestMessageID string           `json:"latest_message_id"`
	LatestTimestamp time.Time        `json:"latest_timestamp"`
	Messages        []WebhookMessage `json:"messages"`
}

type pendingChatBatch struct {
	chatName string
	messages []WebhookMessage
	timer    *time.Timer
}

// WebhookDispatcher batches incoming messages per chat and posts them to a webhook URL.
type WebhookDispatcher struct {
	cfg     WebhookConfig
	client  *http.Client
	logger  waLog.Logger
	sleepFn func(time.Duration)

	mu      sync.Mutex
	closed  bool
	pending map[string]*pendingChatBatch
	wg      sync.WaitGroup
}

func loadWebhookConfigFromEnv() WebhookConfig {
	return parseWebhookConfig(os.Getenv)
}

func parseWebhookConfig(getenv func(string) string) WebhookConfig {
	cfg := WebhookConfig{
		URL:           strings.TrimSpace(getenv("WA_WEBHOOK_URL")),
		Secret:        getenv("WA_WEBHOOK_SECRET"),
		IncludeFromMe: true,
	}

	if rawChats := strings.TrimSpace(getenv("WA_WEBHOOK_CHATS")); rawChats != "" {
		allowed := make(map[string]bool)
		for _, part := range strings.Split(rawChats, ",") {
			if jid := strings.TrimSpace(part); jid != "" {
				allowed[jid] = true
			}
		}
		if len(allowed) > 0 {
			cfg.AllowedChats = allowed
		}
	}

	if rawDebounce := strings.TrimSpace(getenv("WA_WEBHOOK_DEBOUNCE_SECONDS")); rawDebounce != "" {
		if secs, err := strconv.Atoi(rawDebounce); err == nil && secs > 0 {
			cfg.Debounce = time.Duration(secs) * time.Second
		}
	}

	if rawInclude := strings.TrimSpace(getenv("WA_WEBHOOK_INCLUDE_FROM_ME")); rawInclude != "" {
		if b, err := strconv.ParseBool(rawInclude); err == nil {
			cfg.IncludeFromMe = b
		}
	}

	return cfg
}

// NewWebhookDispatcher returns nil when webhooks are disabled.
func NewWebhookDispatcher(cfg WebhookConfig, logger waLog.Logger) *WebhookDispatcher {
	if !cfg.Enabled() {
		return nil
	}
	return &WebhookDispatcher{
		cfg:     cfg,
		client:  &http.Client{Timeout: webhookHTTPTimeout},
		logger:  logger,
		sleepFn: time.Sleep,
		pending: make(map[string]*pendingChatBatch),
	}
}

// Enqueue adds a live message to the chat's debounce buffer or dispatches it immediately.
func (d *WebhookDispatcher) Enqueue(msg WebhookMessage, chatName string) {
	if d == nil {
		return
	}
	if !d.cfg.AllowsChat(msg.ChatJID) {
		return
	}
	if msg.IsFromMe && !d.cfg.IncludeFromMe {
		return
	}

	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return
	}

	if d.cfg.Debounce <= 0 {
		d.wg.Add(1)
		d.mu.Unlock()
		go func() {
			defer d.wg.Done()
			d.sendBatch(msg.ChatJID, chatName, []WebhookMessage{msg})
		}()
		return
	}

	batch, exists := d.pending[msg.ChatJID]
	if !exists {
		batch = &pendingChatBatch{chatName: chatName}
		d.pending[msg.ChatJID] = batch
	} else if chatName != "" {
		batch.chatName = chatName
	}
	batch.messages = append(batch.messages, msg)

	if batch.timer != nil {
		batch.timer.Stop()
	}
	chatJID := msg.ChatJID
	batch.timer = time.AfterFunc(d.cfg.Debounce, func() {
		d.flushChat(chatJID)
	})
	d.mu.Unlock()
}

func (d *WebhookDispatcher) flushChat(chatJID string) {
	d.mu.Lock()
	batch, ok := d.pending[chatJID]
	if !ok || len(batch.messages) == 0 {
		d.mu.Unlock()
		return
	}
	delete(d.pending, chatJID)
	d.wg.Add(1)
	d.mu.Unlock()

	defer d.wg.Done()
	d.sendBatch(chatJID, batch.chatName, batch.messages)
}

// Close flushes all pending debounced batches and waits for active deliveries to finish.
func (d *WebhookDispatcher) Close() {
	if d == nil {
		return
	}

	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return
	}
	d.closed = true

	var toFlush []struct {
		chatJID  string
		chatName string
		messages []WebhookMessage
	}
	for chatJID, batch := range d.pending {
		if batch.timer != nil {
			batch.timer.Stop()
		}
		if len(batch.messages) > 0 {
			toFlush = append(toFlush, struct {
				chatJID  string
				chatName string
				messages []WebhookMessage
			}{chatJID: chatJID, chatName: batch.chatName, messages: batch.messages})
		}
		delete(d.pending, chatJID)
	}
	d.wg.Add(len(toFlush))
	d.mu.Unlock()

	for _, item := range toFlush {
		item := item
		go func() {
			defer d.wg.Done()
			d.sendBatch(item.chatJID, item.chatName, item.messages)
		}()
	}

	d.wg.Wait()
}

func (d *WebhookDispatcher) sendBatch(chatJID, chatName string, messages []WebhookMessage) {
	last := messages[len(messages)-1]
	payload := WebhookPayload{
		Event:           "messages.received",
		ChatJID:         chatJID,
		ChatName:        chatName,
		MessageCount:    len(messages),
		LatestMessageID: last.ID,
		LatestTimestamp: last.Timestamp,
		Messages:        messages,
	}

	body, err := json.Marshal(payload)
	if err != nil {
		d.logWarn("Failed to marshal webhook payload for %s: %v", chatJID, err)
		return
	}

	var signature string
	if d.cfg.Secret != "" {
		mac := hmac.New(sha256.New, []byte(d.cfg.Secret))
		mac.Write(body)
		signature = "sha256=" + hex.EncodeToString(mac.Sum(nil))
	}

	backoffs := []time.Duration{0, 2 * time.Second, 6 * time.Second}
	for attempt := 0; attempt < webhookMaxAttempts; attempt++ {
		if attempt > 0 && d.sleepFn != nil {
			d.sleepFn(backoffs[attempt])
		}

		req, err := http.NewRequest(http.MethodPost, d.cfg.URL, bytes.NewReader(body))
		if err != nil {
			d.logWarn("Failed to build webhook request for %s: %v", chatJID, err)
			return
		}
		req.Header.Set("Content-Type", "application/json")
		if signature != "" {
			req.Header.Set("X-WhatsApp-Signature", signature)
		}

		resp, err := d.client.Do(req)
		if err != nil {
			d.logWarn("Webhook POST failed for %s (attempt %d/%d)", chatJID, attempt+1, webhookMaxAttempts)
			continue
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()

		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			d.logInfo("Webhook delivered for %s (%d messages, HTTP %d)", chatJID, len(messages), resp.StatusCode)
			return
		}

		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			d.logWarn("Webhook returned HTTP %d for %s (attempt %d/%d)", resp.StatusCode, chatJID, attempt+1, webhookMaxAttempts)
			continue
		}

		d.logWarn("Webhook rejected for %s with HTTP %d; not retrying", chatJID, resp.StatusCode)
		return
	}
}

func (d *WebhookDispatcher) logInfo(format string, args ...interface{}) {
	if d.logger != nil {
		d.logger.Infof(format, args...)
	} else {
		fmt.Printf(format+"\n", args...)
	}
}

func (d *WebhookDispatcher) logWarn(format string, args ...interface{}) {
	if d.logger != nil {
		d.logger.Warnf(format, args...)
	} else {
		fmt.Printf(format+"\n", args...)
	}
}
