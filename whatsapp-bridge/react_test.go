package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"go.mau.fi/whatsmeow/types"
)

func newTestMessageStore(t *testing.T) *MessageStore {
	t.Helper()
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatalf("open in-memory sqlite: %v", err)
	}
	t.Cleanup(func() { db.Close() })

	_, err = db.Exec(`
		CREATE TABLE chats (
			jid TEXT PRIMARY KEY,
			name TEXT,
			last_message_time TIMESTAMP
		);
		CREATE TABLE messages (
			id TEXT,
			chat_jid TEXT,
			sender TEXT,
			content TEXT,
			timestamp TIMESTAMP,
			is_from_me BOOLEAN,
			media_type TEXT,
			filename TEXT,
			url TEXT,
			media_key BLOB,
			file_sha256 BLOB,
			file_enc_sha256 BLOB,
			file_length INTEGER,
			PRIMARY KEY (id, chat_jid)
		);
	`)
	if err != nil {
		t.Fatalf("create tables: %v", err)
	}
	return &MessageStore{db: db}
}

func TestGetMessageSender(t *testing.T) {
	store := newTestMessageStore(t)
	chatJID := "120363000000000001@g.us"
	if err := store.StoreChat(chatJID, "Example Group", time.Now()); err != nil {
		t.Fatalf("store chat: %v", err)
	}
	if err := store.StoreMessage("MSG1", chatJID, "100000000000001", "hello", time.Now(), false, "", "", "", nil, nil, nil, 0); err != nil {
		t.Fatalf("store msg1: %v", err)
	}
	if err := store.StoreMessage("MSG2", chatJID, "100000000000002", "mine", time.Now(), true, "", "", "", nil, nil, nil, 0); err != nil {
		t.Fatalf("store msg2: %v", err)
	}

	sender, isFromMe, err := store.GetMessageSender("MSG1", chatJID)
	if err != nil {
		t.Fatalf("GetMessageSender MSG1: %v", err)
	}
	if sender != "100000000000001" || isFromMe {
		t.Fatalf("got (%q, %v), want (\"100000000000001\", false)", sender, isFromMe)
	}

	sender, isFromMe, err = store.GetMessageSender("MSG2", chatJID)
	if err != nil {
		t.Fatalf("GetMessageSender MSG2: %v", err)
	}
	if sender != "100000000000002" || !isFromMe {
		t.Fatalf("got (%q, %v), want (\"100000000000002\", true)", sender, isFromMe)
	}

	if _, _, err := store.GetMessageSender("MISSING", chatJID); err == nil {
		t.Fatal("expected error for missing message, got nil")
	}
}

func TestResolveReactionSender(t *testing.T) {
	groupJID, _ := types.ParseJID("120363000000000001@g.us")
	lidDMJID, _ := types.ParseJID("100000000000001@lid")
	knownLIDs := func(_ context.Context, user string) bool {
		return user == "100000000000001"
	}

	cases := []struct {
		name     string
		chatJID  types.JID
		sender   string
		isFromMe bool
		want     types.JID
		wantErr  bool
	}{
		{
			name:     "own message in group uses empty JID",
			chatJID:  groupJID,
			sender:   "100000000000002",
			isFromMe: true,
			want:     types.EmptyJID,
		},
		{
			name:     "bare LID user in group resolves to @lid",
			chatJID:  groupJID,
			sender:   "100000000000001",
			isFromMe: false,
			want:     types.NewJID("100000000000001", types.HiddenUserServer),
		},
		{
			name:     "bare phone user in group resolves to @s.whatsapp.net",
			chatJID:  groupJID,
			sender:   "15550001234",
			isFromMe: false,
			want:     types.NewJID("15550001234", types.DefaultUserServer),
		},
		{
			name:     "full sender JID with device strips AD",
			chatJID:  groupJID,
			sender:   "100000000000001:5@lid",
			isFromMe: false,
			want:     types.NewJID("100000000000001", types.HiddenUserServer),
		},
		{
			name:     "missing sender in group returns error",
			chatJID:  groupJID,
			sender:   "",
			isFromMe: false,
			wantErr:  true,
		},
		{
			name:     "missing sender in 1-to-1 LID chat falls back to chat JID",
			chatJID:  lidDMJID,
			sender:   "",
			isFromMe: false,
			want:     lidDMJID,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resolveReactionSender(context.Background(), tc.chatJID, tc.sender, tc.isFromMe, knownLIDs)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got %v", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("got %q, want %q", got.String(), tc.want.String())
			}
		})
	}
}

func TestReactHTTPHandler(t *testing.T) {
	var captured SendReactionRequest
	handler := newReactHandler(func(req SendReactionRequest) (bool, string) {
		captured = req
		if req.MessageID == "FAIL" {
			return false, "bridge error"
		}
		return true, "Reaction sent"
	})

	t.Run("rejects GET with 405", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/api/react", nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("got status %d, want %d", rec.Code, http.StatusMethodNotAllowed)
		}
	})

	t.Run("rejects missing required fields with 400", func(t *testing.T) {
		body := bytes.NewBufferString(`{"chat_jid":"120363000000000001@g.us","reaction":"✅"}`)
		req := httptest.NewRequest(http.MethodPost, "/api/react", body)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("got status %d, want %d", rec.Code, http.StatusBadRequest)
		}
	})

	t.Run("allows empty reaction string for removing a reaction", func(t *testing.T) {
		body := bytes.NewBufferString(`{"chat_jid":"120363000000000001@g.us","message_id":"MSG1","reaction":""}`)
		req := httptest.NewRequest(http.MethodPost, "/api/react", body)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("got status %d, want %d", rec.Code, http.StatusOK)
		}
		if captured.MessageID != "MSG1" || captured.Reaction != "" {
			t.Fatalf("unexpected captured request: %+v", captured)
		}
	})

	t.Run("returns 200 JSON on success", func(t *testing.T) {
		body := bytes.NewBufferString(`{"chat_jid":"120363000000000001@g.us","message_id":"MSG1","reaction":"✅"}`)
		req := httptest.NewRequest(http.MethodPost, "/api/react", body)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("got status %d, want %d", rec.Code, http.StatusOK)
		}
		var resp SendReactionResponse
		if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if !resp.Success {
			t.Fatalf("expected success=true, got %+v", resp)
		}
	})

	t.Run("returns 500 JSON on failure", func(t *testing.T) {
		body := bytes.NewBufferString(`{"chat_jid":"120363000000000001@g.us","message_id":"FAIL","reaction":"✅"}`)
		req := httptest.NewRequest(http.MethodPost, "/api/react", body)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("got status %d, want %d", rec.Code, http.StatusInternalServerError)
		}
		var resp SendReactionResponse
		if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if resp.Success || resp.Message != "bridge error" {
			t.Fatalf("unexpected failure response: %+v", resp)
		}
	})
}

func TestHealthHTTPHandler(t *testing.T) {
	t.Run("returns 200 when connected", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/api/health", nil)
		rec := httptest.NewRecorder()
		newHealthHandler(func() bool { return true }).ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("got status %d, want %d", rec.Code, http.StatusOK)
		}
	})

	t.Run("returns 503 when disconnected", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/api/health", nil)
		rec := httptest.NewRecorder()
		newHealthHandler(func() bool { return false }).ServeHTTP(rec, req)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("got status %d, want %d", rec.Code, http.StatusServiceUnavailable)
		}
	})
}
