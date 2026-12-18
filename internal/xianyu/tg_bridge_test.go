package xianyu

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"image"
	"image/png"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/zhinianboke/xianyu-auto-go/internal/database"
	"github.com/zhinianboke/xianyu-auto-go/internal/notify"
)

type fakeTelegram struct {
	mu     sync.Mutex
	nextID int64
	sent   []map[string]any
}

func (f *fakeTelegram) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/file/botTOKEN/") {
		_, _ = w.Write(testPNG())
		return
	}
	if strings.HasSuffix(r.URL.Path, "/getFile") {
		_, _ = w.Write([]byte(`{"ok":true,"result":{"file_path":"photos/p.png","file_size":100}}`))
		return
	}
	body, _ := io.ReadAll(r.Body)
	req := map[string]any{}
	_ = json.Unmarshal(body, &req)
	if !strings.HasSuffix(r.URL.Path, "/sendMessage") || !strings.Contains(r.URL.Path, "/botTOKEN/") {
		http.Error(w, `{"ok":false,"error_code":404,"description":"not found"}`, 404)
		return
	}
	f.mu.Lock()
	f.nextID++
	id := f.nextID
	f.sent = append(f.sent, req)
	f.mu.Unlock()
	_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": map[string]any{"message_id": id, "chat": map[string]any{"id": 42}}})
}

func (f *fakeTelegram) last() map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.sent) == 0 {
		return nil
	}
	return f.sent[len(f.sent)-1]
}

func TestTelegramReplyBridge(t *testing.T) {
	fake := &fakeTelegram{nextID: 99}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	oldBase := notify.TelegramAPIBase
	notify.TelegramAPIBase = srv.URL
	defer func() { notify.TelegramAPIBase = oldBase }()

	db, err := database.Open(filepath.Join(t.TempDir(), "tg.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mustExec := func(q string, args ...any) {
		if _, err := db.Exec(q, args...); err != nil {
			t.Fatal(err)
		}
	}
	mustExec(`INSERT INTO xy_accounts(id,owner_id,account_id,cookie) VALUES(1,1,'a','unb=seller')`)
	mustExec(`INSERT INTO resource_records(id,owner_id,kind,enabled,data) VALUES(10,1,'notification_channel',1,?)`, `{"type":"telegram","config":"{\"bot_token\":\"TOKEN\",\"chat_id\":\"42\"}"}`)
	mustExec(`INSERT INTO resource_records(id,owner_id,kind,enabled,data) VALUES(11,1,'notification_channel',1,?)`, `{"type":"telegram","config":{"bot_token":"OTHER","chat_id":"7","reply_enabled":false}}`)
	mustExec(`INSERT INTO resource_records(owner_id,kind,account_id,enabled,data) VALUES(1,'message_notification','a',1,'{"channel_id":10}')`)

	m := NewManager(db, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	var sentPayloads [][]byte
	active := &activeWriter{pending: map[string]chan map[string]any{}}
	active.send = func(_ int, payload []byte) error { sentPayloads = append(sentPayloads, payload); return nil }
	m.writers["a"] = active
	ctx := context.Background()

	bots, err := m.loadTelegramBots(ctx)
	if err != nil || len(bots) != 1 || bots["TOKEN"] == nil || !bots["TOKEN"].ChatIDs["42"] {
		t.Fatalf("unexpected bots: %+v %v", bots, err)
	}
	bot := *bots["TOKEN"]

	// 1. incoming buyer message -> TG notification (message_id 100) + link
	m.notifyIncoming(ctx, Account{OwnerID: 1, AccountID: "a"}, Incoming{AccountID: "a", ChatID: "c1", SenderID: "buyer1", SenderName: "小王", Text: "在吗"})
	if got := fake.last(); got == nil || !strings.Contains(got["text"].(string), "在吗") || got["chat_id"] != "42" {
		t.Fatalf("notification not sent: %v", got)
	}

	// 2. reply from an unauthorized chat is ignored
	m.handleTelegramMessage(ctx, bot, &notify.TelegramMessage{MessageID: 5, Chat: notify.TelegramChat{ID: 999}, Text: "x", ReplyToMessage: &notify.TelegramMessage{MessageID: 100}})
	if len(sentPayloads) != 0 || len(fake.sent) != 1 {
		t.Fatal("unauthorized chat should be ignored")
	}

	// 3. reply to the notification -> forwarded to Xianyu
	m.handleTelegramMessage(ctx, bot, &notify.TelegramMessage{MessageID: 6, Chat: notify.TelegramChat{ID: 42}, Text: "在的，亲", ReplyToMessage: &notify.TelegramMessage{MessageID: 100}})
	if len(sentPayloads) != 1 || !strings.Contains(payloadText(sentPayloads[0]), "c1") {
		t.Fatalf("xianyu message not sent: %q", sentPayloads)
	}
	if got := fake.last(); !strings.Contains(got["text"].(string), "已发送给 小王") {
		t.Fatalf("missing confirmation: %v", got)
	}
	var logged int
	_ = db.QueryRow(`SELECT count(*) FROM event_logs WHERE kind='outgoing_message' AND account_id='a'`).Scan(&logged)
	if logged != 1 {
		t.Fatal("outgoing message not logged", logged)
	}

	// 4. replying to the confirmation (id 101) continues the same conversation
	m.handleTelegramMessage(ctx, bot, &notify.TelegramMessage{MessageID: 7, Chat: notify.TelegramChat{ID: 42}, Text: "还有货", ReplyToMessage: &notify.TelegramMessage{MessageID: 101}})
	if len(sentPayloads) != 2 {
		t.Fatal("follow-up via confirmation not forwarded")
	}

	// 5. replying to an unknown message gives a hint and sends nothing
	m.handleTelegramMessage(ctx, bot, &notify.TelegramMessage{MessageID: 8, Chat: notify.TelegramChat{ID: 42}, Text: "?", ReplyToMessage: &notify.TelegramMessage{MessageID: 5555}})
	if len(sentPayloads) != 2 || !strings.Contains(fake.last()["text"].(string), "找不到") {
		t.Fatal("unknown reply target should not be forwarded")
	}

	// 5b. photo with caption -> uploaded + sent as image, then caption as text
	var uploads int
	m.relayUpload = func(_ context.Context, cookie, _, name string, data []byte) (string, error) {
		uploads++
		if cookie != "unb=seller" || len(data) == 0 {
			t.Fatalf("bad upload %q %d", cookie, len(data))
		}
		return "https://img.example/x.png", nil
	}
	before := len(sentPayloads)
	m.handleTelegramMessage(ctx, bot, &notify.TelegramMessage{MessageID: 20, Chat: notify.TelegramChat{ID: 42}, Caption: "看图", MediaGroupID: "g1",
		Photo: []notify.TelegramPhotoSize{{FileID: "small"}, {FileID: "big"}}, ReplyToMessage: &notify.TelegramMessage{MessageID: 100}})
	if uploads != 1 || len(sentPayloads) != before+2 || !strings.Contains(payloadText(sentPayloads[before]), "img.example") || !strings.Contains(payloadText(sentPayloads[before+1]), "看图") {
		t.Fatalf("photo relay failed: uploads=%d payloads=%q", uploads, sentPayloads[before:])
	}
	// second photo of the same album has no reply_to -> uses media group cache
	m.handleTelegramMessage(ctx, bot, &notify.TelegramMessage{MessageID: 21, Chat: notify.TelegramChat{ID: 42}, MediaGroupID: "g1", Photo: []notify.TelegramPhotoSize{{FileID: "b2"}}})
	if uploads != 2 || len(sentPayloads) != before+3 {
		t.Fatalf("album follow-up not relayed: uploads=%d", uploads)
	}
	// non-image document is rejected
	m.handleTelegramMessage(ctx, bot, &notify.TelegramMessage{MessageID: 22, Chat: notify.TelegramChat{ID: 42}, Document: &notify.TelegramDocument{FileID: "d", MimeType: "application/pdf"}, ReplyToMessage: &notify.TelegramMessage{MessageID: 100}})
	if len(sentPayloads) != before+3 || !strings.Contains(fake.last()["text"].(string), "只支持") {
		t.Fatal("document should be rejected")
	}

	// 6. IM offline -> error is reported back to Telegram
	delete(m.writers, "a")
	m.handleTelegramMessage(ctx, bot, &notify.TelegramMessage{MessageID: 9, Chat: notify.TelegramChat{ID: 42}, Text: "hi", ReplyToMessage: &notify.TelegramMessage{MessageID: 100}})
	if !strings.Contains(fake.last()["text"].(string), "发送失败") {
		t.Fatalf("expected failure notice, got %v", fake.last())
	}
}

func testPNG() []byte {
	var buf bytes.Buffer
	_ = png.Encode(&buf, image.NewRGBA(image.Rect(0, 0, 3, 2)))
	return buf.Bytes()
}

// payloadText returns the raw IM payload plus its base64-decoded message body.
func payloadText(p []byte) string {
	var req struct {
		Body []map[string]any `json:"body"`
	}
	_ = json.Unmarshal(p, &req)
	out := string(p)
	if len(req.Body) > 0 {
		if content, ok := req.Body[0]["content"].(map[string]any); ok {
			if custom, ok := content["custom"].(map[string]any); ok {
				raw, _ := base64.StdEncoding.DecodeString(fmt.Sprint(custom["data"]))
				out += "\n" + string(raw)
			}
		}
	}
	return out
}
