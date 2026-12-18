package xianyu

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zhinianboke/xianyu-auto-go/internal/database"
)

func TestMirrorSelfMessagesToDiscord(t *testing.T) {
	db, err := database.Open(filepath.Join(t.TempDir(), "mirror.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		`INSERT INTO xy_accounts(id,owner_id,account_id,cookie) VALUES(1,1,'a','unb=seller')`,
		`INSERT INTO resource_records(id,owner_id,kind,enabled,data) VALUES(10,1,'notification_channel',1,'{"type":"discord","config":{"bot_token":"DTOKEN","channel_id":"forum1"}}')`,
		`INSERT INTO resource_records(owner_id,kind,account_id,enabled,data) VALUES(1,'message_notification','a',1,'{"channel_id":10}')`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	m := NewManager(db, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	fake := &fakeDiscord{threads: map[string][]string{}, parents: map[string]string{}, forum: true, deleted: map[string]bool{}}
	m.discord.newAPI = func(string) (discordAPI, error) { return fake, nil }
	m.writers["a"] = &activeWriter{pending: map[string]chan map[string]any{}, send: func(int, []byte) error { return nil }}
	ctx := context.Background()
	acct := Account{OwnerID: 1, AccountID: "a"}
	self := func(id, chat, text string) Incoming {
		return Incoming{AccountID: "a", MessageID: id, ChatID: chat, SenderID: "seller", Text: text, Type: "text", IsSelf: true, SentAt: time.Now()}
	}

	// no thread yet -> nothing mirrored, nothing created
	m.mirrorSelfMessage(ctx, acct, self("s0", "c1", "你好呀"))
	if len(fake.threads) != 0 {
		t.Fatal("must not create threads for seller-initiated chats")
	}
	m.notifyIncoming(ctx, acct, Incoming{ChatID: "c1", SenderID: "b1", SenderName: "小王", Text: "在吗"})

	// reply from phone/web
	m.mirrorSelfMessage(ctx, acct, self("s1", "c1", "在的"))
	// same server message replayed -> ignored
	m.mirrorSelfMessage(ctx, acct, self("s1", "c1", "在的"))
	// auto reply
	m.echoes.expectText("a", "c1", "欢迎光临", echoSourceAuto)
	m.mirrorSelfMessage(ctx, acct, self("s2", "c1", "欢迎光临"))
	// message sent from Discord -> echo must not be duplicated
	if err := m.relayToXianyu(ctx, relayLink{OwnerID: 1, AccountID: "a", ChatID: "c1", BuyerID: "b1"}, echoSourceDiscord, "从DC发的", nil); err != nil {
		t.Fatal(err)
	}
	m.mirrorSelfMessage(ctx, acct, self("s3", "c1", "从DC发的"))
	// same text later typed on the phone -> mirrored (registry entry consumed)
	m.mirrorSelfMessage(ctx, acct, self("s4", "c1", "从DC发的"))
	// image from phone
	img := self("s5", "c1", "https://img/x.jpg")
	img.Type, img.Images = "image", []string{"https://img/x.jpg"}
	m.mirrorSelfMessage(ctx, acct, img)
	// stale history replay -> ignored
	old := self("s6", "c1", "很久以前")
	old.SentAt = time.Now().Add(-time.Hour)
	m.mirrorSelfMessage(ctx, acct, old)

	got := fake.threads["th1"][2:] // [name, first message, ...]
	want := []string{"🙋 **我**：在的", "🤖 **自动回复**：欢迎光临", "🙋 **我**：从DC发的", "🙋 **我**：[图片]\nhttps://img/x.jpg"}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("mirrored = %q\nwant %q", got, want)
	}

	// sync_self=false disables mirroring
	if _, err := db.Exec(`UPDATE resource_records SET data='{"type":"discord","config":{"bot_token":"DTOKEN","channel_id":"forum1","sync_self":false}}' WHERE id=10`); err != nil {
		t.Fatal(err)
	}
	m.mirrorSelfMessage(ctx, acct, self("s7", "c1", "不同步"))
	if len(fake.threads["th1"]) != 2+len(want) {
		t.Fatal("sync_self=false should disable mirroring")
	}
}

func TestOrderedQueuesKeepOrder(t *testing.T) {
	var q orderedQueues
	out := make(chan int, 100)
	for i := 0; i < 100; i++ {
		i := i
		q.run("a", func() { out <- i })
	}
	for i := 0; i < 100; i++ {
		if got := <-out; got != i {
			t.Fatalf("out of order: got %d want %d", got, i)
		}
	}
}
