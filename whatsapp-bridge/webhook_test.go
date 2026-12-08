package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestParseWebhookConfig(t *testing.T) {
	t.Run("disabled when URL is empty", func(t *testing.T) {
		cfg := parseWebhookConfig(func(string) string { return "" })
		if cfg.Enabled() {
			t.Fatal("expected disabled config when WA_WEBHOOK_URL is empty")
		}
	})

	t.Run("parses chats, debounce, secret, and include_from_me", func(t *testing.T) {
		env := map[string]string{
			"WA_WEBHOOK_URL":              "https://example.invalid/hook",
			"WA_WEBHOOK_SECRET":           "test-secret",
			"WA_WEBHOOK_CHATS":            " 120363000000000001@g.us , 120363000000000002@g.us ",
			"WA_WEBHOOK_DEBOUNCE_SECONDS": "180",
			"WA_WEBHOOK_INCLUDE_FROM_ME":  "false",
		}
		cfg := parseWebhookConfig(func(k string) string { return env[k] })
		if !cfg.Enabled() {
			t.Fatal("expected enabled config")
		}
		if cfg.URL != "https://example.invalid/hook" {
			t.Fatalf("got URL %q", cfg.URL)
		}
		if cfg.Secret != "test-secret" {
			t.Fatalf("got secret %q", cfg.Secret)
		}
		if cfg.Debounce != 180*time.Second {
			t.Fatalf("got debounce %v, want 180s", cfg.Debounce)
		}
		if cfg.IncludeFromMe {
			t.Fatal("expected IncludeFromMe=false")
		}
		if !cfg.AllowsChat("120363000000000001@g.us") || !cfg.AllowsChat("120363000000000002@g.us") {
			t.Fatal("expected configured chats to be allowed")
		}
		if cfg.AllowsChat("120363000000000099@g.us") {
			t.Fatal("expected unlisted chat to be rejected")
		}
	})

	t.Run("defaults include_from_me to true and allows all chats when filter empty", func(t *testing.T) {
		cfg := parseWebhookConfig(func(k string) string {
			if k == "WA_WEBHOOK_URL" {
				return "https://example.invalid/hook"
			}
			return ""
		})
		if !cfg.IncludeFromMe {
			t.Fatal("expected IncludeFromMe default true")
		}
		if !cfg.AllowsChat("120363000000000099@g.us") {
			t.Fatal("expected any chat allowed when WA_WEBHOOK_CHATS is empty")
		}
	})
}

func TestWebhookDispatcherDebounceAndSignature(t *testing.T) {
	var mu sync.Mutex
	var bodies [][]byte
	var sigs []string
	var userAgents []string
	received := make(chan struct{}, 4)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read body: %v", err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		mu.Lock()
		bodies = append(bodies, raw)
		sigs = append(sigs, r.Header.Get("X-WhatsApp-Signature"))
		userAgents = append(userAgents, r.Header.Get("User-Agent"))
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		received <- struct{}{}
	}))
	defer srv.Close()

	cfg := WebhookConfig{
		URL:           srv.URL,
		Secret:        "top-secret-key",
		AllowedChats:  map[string]bool{"120363000000000001@g.us": true},
		Debounce:      40 * time.Millisecond,
		IncludeFromMe: false,
	}
	d := NewWebhookDispatcher(cfg, nil)
	d.sleepFn = func(time.Duration) {}

	ts := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

	// Unlisted chat and own message must be ignored.
	d.Enqueue(WebhookMessage{ID: "IGN1", ChatJID: "120363000000000099@g.us", Sender: "100000000000001", Content: "ignore", Timestamp: ts}, "Other")
	d.Enqueue(WebhookMessage{ID: "IGN2", ChatJID: "120363000000000001@g.us", Sender: "100000000000002", IsFromMe: true, Content: "mine", Timestamp: ts}, "Example Group")

	// Three burst messages in the allowed chat should coalesce into one POST.
	d.Enqueue(WebhookMessage{ID: "MSG1", ChatJID: "120363000000000001@g.us", Sender: "100000000000001", Content: "first", Timestamp: ts}, "Example Group")
	time.Sleep(15 * time.Millisecond)
	d.Enqueue(WebhookMessage{ID: "MSG2", ChatJID: "120363000000000001@g.us", Sender: "100000000000001", MediaType: "image", Filename: "image_20260101_120001.jpg", Timestamp: ts.Add(time.Second)}, "Example Group")
	time.Sleep(15 * time.Millisecond)
	d.Enqueue(WebhookMessage{ID: "MSG3", ChatJID: "120363000000000001@g.us", Sender: "100000000000001", Content: "third", Timestamp: ts.Add(2 * time.Second)}, "Example Group")

	select {
	case <-received:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for debounced webhook POST")
	}
	d.Close()

	mu.Lock()
	defer mu.Unlock()
	if len(bodies) != 1 {
		t.Fatalf("got %d webhook POSTs, want 1", len(bodies))
	}

	var payload WebhookPayload
	if err := json.Unmarshal(bodies[0], &payload); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if payload.Event != "messages.received" || payload.ChatJID != "120363000000000001@g.us" || payload.ChatName != "Example Group" {
		t.Fatalf("unexpected payload header: %+v", payload)
	}
	if payload.MessageCount != 3 || payload.LatestMessageID != "MSG3" || len(payload.Messages) != 3 {
		t.Fatalf("expected 3 coalesced messages ending in MSG3, got %+v", payload)
	}

	mac := hmac.New(sha256.New, []byte("top-secret-key"))
	mac.Write(bodies[0])
	wantSig := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	if sigs[0] != wantSig {
		t.Fatalf("got signature %q, want %q", sigs[0], wantSig)
	}
	if userAgents[0] != "whatsapp-bridge/1.0" {
		t.Fatalf("got User-Agent %q, want %q", userAgents[0], "whatsapp-bridge/1.0")
	}
}

func TestWebhookDispatcherRetriesServerErrorsNotClientErrors(t *testing.T) {
	t.Run("retries 503 and succeeds on attempt 3", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if attempts.Add(1) < 3 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		d := NewWebhookDispatcher(WebhookConfig{URL: srv.URL, IncludeFromMe: true}, nil)
		d.sleepFn = func(time.Duration) {}

		d.Enqueue(WebhookMessage{ID: "MSG1", ChatJID: "120363000000000001@g.us", Content: "hi", Timestamp: time.Now()}, "Example Group")
		d.Close()

		if got := attempts.Load(); got != 3 {
			t.Fatalf("got %d attempts, want 3", got)
		}
	})

	t.Run("does not retry 400", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			attempts.Add(1)
			w.WriteHeader(http.StatusBadRequest)
		}))
		defer srv.Close()

		d := NewWebhookDispatcher(WebhookConfig{URL: srv.URL, IncludeFromMe: true}, nil)
		d.sleepFn = func(time.Duration) {}

		d.Enqueue(WebhookMessage{ID: "MSG1", ChatJID: "120363000000000001@g.us", Content: "hi", Timestamp: time.Now()}, "Example Group")
		d.Close()

		if got := attempts.Load(); got != 1 {
			t.Fatalf("got %d attempts, want 1", got)
		}
	})
}

func TestWebhookDispatcherCloseFlushesPendingBatch(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	d := NewWebhookDispatcher(WebhookConfig{
		URL:           srv.URL,
		Debounce:      10 * time.Second,
		IncludeFromMe: true,
	}, nil)
	d.sleepFn = func(time.Duration) {}

	d.Enqueue(WebhookMessage{ID: "MSG1", ChatJID: "120363000000000001@g.us", Content: "flush me", Timestamp: time.Now()}, "Example Group")
	d.Close()

	if got := hits.Load(); got != 1 {
		t.Fatalf("expected Close() to flush pending batch once, got %d hits", got)
	}
}
