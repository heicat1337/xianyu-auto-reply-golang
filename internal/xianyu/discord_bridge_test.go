package xianyu

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bwmarrin/discordgo"
	"github.com/zhinianboke/xianyu-auto-go/internal/database"
)

type fakeDiscord struct {
	threads   map[string][]string // thread id -> messages
	parents   map[string]string
	forum     bool
	reactions []string
	deleted   map[string]bool
	n         int
}

func (f *fakeDiscord) ChannelType(string) (discordgo.ChannelType, error) {
	if f.forum {
		return discordgo.ChannelTypeGuildForum, nil
	}
	return discordgo.ChannelTypeGuildText, nil
}
func (f *fakeDiscord) StartThread(parent string, forum bool, name, content string) (string, error) {
	if forum != f.forum {
		panic("wrong thread kind")
	}
	f.n++
	id := "th" + string(rune('0'+f.n))
	f.threads[id] = []string{name, content}
	f.parents[id] = parent
	return id, nil
}
func (f *fakeDiscord) Send(ch, content string) (string, error) {
	if f.deleted[ch] {
		return "", &discordgo.RESTError{Response: &http.Response{StatusCode: 404}, Message: &discordgo.APIErrorMessage{Code: discordgo.ErrCodeUnknownChannel}}
	}
	f.threads[ch] = append(f.threads[ch], content)
	return "m", nil
}
func (f *fakeDiscord) React(ch, msg, emoji string) error {
	f.reactions = append(f.reactions, ch+":"+msg+":"+emoji)
	return nil
}

func TestDiscordThreadBridge(t *testing.T) {
	db, err := database.Open(filepath.Join(t.TempDir(), "dc.db"))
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
	mustExec(`INSERT INTO resource_records(id,owner_id,kind,enabled,data) VALUES(10,1,'notification_channel',1,?)`, `{"type":"discord","config":{"bot_token":"DTOKEN","channel_id":"forum1","allowed_user_ids":"u1"}}`)
	mustExec(`INSERT INTO resource_records(owner_id,kind,account_id,enabled,data) VALUES(1,'message_notification','a',1,'{"channel_id":10}')`)

	m := NewManager(db, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	fake := &fakeDiscord{threads: map[string][]string{}, parents: map[string]string{}, forum: true, deleted: map[string]bool{}}
	m.discord.newAPI = func(token string) (discordAPI, error) {
		if token != "DTOKEN" {
			t.Fatal("bad token", token)
		}
		return fake, nil
	}
	m.discord.download = func(_ context.Context, url string, _ int64) ([]byte, error) { return testPNG(), nil }
	m.relayUpload = func(context.Context, string, string, string, []byte) (string, error) {
		return "https://img.example/d.png", nil
	}
	var sent [][]byte
	m.writers["a"] = &activeWriter{pending: map[string]chan map[string]any{}, send: func(_ int, p []byte) error { sent = append(sent, p); return nil }}
	ctx := context.Background()
	acct := Account{OwnerID: 1, AccountID: "a"}

	// first message creates a forum post, second one reuses it
	m.notifyIncoming(ctx, acct, Incoming{ChatID: "c1", SenderID: "b1", SenderName: "小王", ItemID: "999", Text: "在吗"})
	m.notifyIncoming(ctx, acct, Incoming{ChatID: "c1", SenderID: "b1", SenderName: "小王", Text: "还在吗"})
	m.notifyIncoming(ctx, acct, Incoming{ChatID: "c2", SenderID: "b2", SenderName: "小李", Text: "你好"})
	if len(fake.threads) != 2 || fake.parents["th1"] != "forum1" {
		t.Fatalf("expected 2 threads: %v", fake.threads)
	}
	th1 := fake.threads["th1"]
	if th1[0] != "小王 · a" || !strings.Contains(th1[1], "goofish.com/item?id=999") || !strings.Contains(th1[1], "在吗") || th1[2] != "**小王**：还在吗" {
		t.Fatalf("unexpected thread content: %q", th1)
	}

	bots, _ := m.loadDiscordBots(ctx)
	bot := *bots["DTOKEN"]
	api, _ := m.discord.api("DTOKEN")
	msg := func(id, ch, author, content string, atts ...*discordgo.MessageAttachment) *discordgo.Message {
		return &discordgo.Message{ID: id, ChannelID: ch, Author: &discordgo.User{ID: author}, Content: content, Attachments: atts}
	}

	// reply in thread -> forwarded + ✅
	m.handleDiscordMessage(ctx, bot, api, msg("x1", "th1", "u1", "在的"))
	if len(sent) != 1 || !strings.Contains(payloadText(sent[0]), "在的") || !strings.Contains(payloadText(sent[0]), "c1") || len(fake.reactions) != 1 {
		t.Fatalf("reply not relayed: %q %v", sent, fake.reactions)
	}
	// image attachment -> uploaded + image message
	m.handleDiscordMessage(ctx, bot, api, msg("x2", "th2", "u1", "", &discordgo.MessageAttachment{Filename: "a.png", ContentType: "image/png", URL: "https://cdn/x", Size: 10}))
	if len(sent) != 2 || !strings.Contains(payloadText(sent[1]), "img.example") || !strings.Contains(payloadText(sent[1]), "c2") {
		t.Fatalf("image not relayed: %q", sent)
	}
	// non-allowed user and unrelated channel are ignored
	m.handleDiscordMessage(ctx, bot, api, msg("x3", "th1", "stranger", "hi"))
	m.handleDiscordMessage(ctx, bot, api, msg("x4", "general", "u1", "hi"))
	if len(sent) != 2 {
		t.Fatal("should ignore stranger / non-thread messages")
	}
	// IM offline -> error message posted in thread
	delete(m.writers, "a")
	m.handleDiscordMessage(ctx, bot, api, msg("x5", "th1", "u1", "hi"))
	if last := fake.threads["th1"][len(fake.threads["th1"])-1]; !strings.Contains(last, "发送失败") {
		t.Fatalf("expected failure notice, got %q", last)
	}
	// thread deleted on Discord -> a new one is created
	fake.deleted["th1"] = true
	m.notifyIncoming(ctx, acct, Incoming{ChatID: "c1", SenderID: "b1", SenderName: "小王", Text: "人呢"})
	if len(fake.threads) != 3 || !strings.Contains(fake.threads["th3"][1], "人呢") {
		t.Fatalf("thread not recreated: %v", fake.threads)
	}
}
