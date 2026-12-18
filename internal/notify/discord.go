package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/zhinianboke/xianyu-auto-go/internal/proxy"
)

// DiscordAPIBase can be overridden in tests.
var DiscordAPIBase = "https://discord.com/api/v10"

func discordCall(ctx context.Context, token, method, path string, body any, out any) error {
	token = strings.TrimPrefix(strings.TrimSpace(token), "Bot ")
	if token == "" {
		return errors.New("Discord bot_token 未配置")
	}
	var reader io.Reader
	if body != nil {
		encoded, _ := json.Marshal(body)
		reader = bytes.NewReader(encoded)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(DiscordAPIBase, "/")+path, reader)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bot "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := proxy.Client(15 * time.Second).Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("Discord HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if out != nil {
		return json.Unmarshal(raw, out)
	}
	return nil
}

// SendDiscordMessage posts a plain message to a text channel, or creates a
// "系统通知" post when the channel is a forum channel.
func SendDiscordMessage(ctx context.Context, token, channelID, message string) error {
	channelID = strings.TrimSpace(channelID)
	if channelID == "" {
		return errors.New("Discord channel_id 未配置")
	}
	if r := []rune(message); len(r) > 2000 {
		message = string(r[:1999]) + "…"
	}
	var ch struct {
		Type int `json:"type"`
	}
	if err := discordCall(ctx, token, http.MethodGet, "/channels/"+channelID, nil, &ch); err != nil {
		return err
	}
	payload := map[string]any{"content": message, "allowed_mentions": map[string]any{"parse": []string{}}}
	if ch.Type == 15 { // GUILD_FORUM
		title := strings.SplitN(strings.TrimSpace(message), "\n", 2)[0]
		if r := []rune(title); len(r) > 90 {
			title = string(r[:90])
		}
		if title == "" {
			title = "系统通知"
		}
		return discordCall(ctx, token, http.MethodPost, "/channels/"+channelID+"/threads", map[string]any{"name": title, "message": payload}, nil)
	}
	return discordCall(ctx, token, http.MethodPost, "/channels/"+channelID+"/messages", payload, nil)
}
