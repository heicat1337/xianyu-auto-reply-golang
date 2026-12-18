package notify

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestSendDiscordMessageTextAndForum(t *testing.T) {
	var posts []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bot TK" {
			t.Fatalf("bad auth %q", r.Header.Get("Authorization"))
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/channels/text1":
			_, _ = w.Write([]byte(`{"type":0}`))
		case r.Method == http.MethodGet && r.URL.Path == "/channels/forum1":
			_, _ = w.Write([]byte(`{"type":15}`))
		default:
			body, _ := io.ReadAll(r.Body)
			var m map[string]any
			_ = json.Unmarshal(body, &m)
			posts = append(posts, r.URL.Path+" "+string(body))
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	defer srv.Close()
	old := DiscordAPIBase
	DiscordAPIBase = srv.URL
	defer func() { DiscordAPIBase = old }()

	if err := Send(context.Background(), Channel{Type: "discord", Config: map[string]any{"bot_token": "Bot TK", "channel_id": "text1"}}, "hello"); err != nil {
		t.Fatal(err)
	}
	if err := SendDiscordMessage(context.Background(), "TK", "forum1", "🔔 标题\n正文"); err != nil {
		t.Fatal(err)
	}
	if len(posts) != 2 || !strings.HasPrefix(posts[0], "/channels/text1/messages ") || !strings.HasPrefix(posts[1], "/channels/forum1/threads ") || !strings.Contains(posts[1], `"name":"🔔 标题"`) {
		t.Fatalf("unexpected posts: %q", posts)
	}
}
