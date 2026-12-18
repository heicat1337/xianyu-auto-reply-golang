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

// TelegramAPIBase can be overridden in tests.
var TelegramAPIBase = "https://api.telegram.org"

// ErrTelegramConflict is returned by GetUpdates when another consumer
// (a webhook or a second getUpdates poller) is already attached to the bot.
var ErrTelegramConflict = errors.New("telegram getUpdates conflict")

type TelegramChat struct {
	ID   int64  `json:"id"`
	Type string `json:"type"`
}

type TelegramUser struct {
	ID       int64  `json:"id"`
	IsBot    bool   `json:"is_bot"`
	Username string `json:"username"`
}

type TelegramMessage struct {
	MessageID      int64            `json:"message_id"`
	From           *TelegramUser    `json:"from"`
	Chat           TelegramChat     `json:"chat"`
	Date           int64            `json:"date"`
	Text           string           `json:"text"`
	Caption        string           `json:"caption"`
	Photo          []map[string]any `json:"photo"`
	ReplyToMessage *TelegramMessage `json:"reply_to_message"`
}

type TelegramUpdate struct {
	UpdateID int64            `json:"update_id"`
	Message  *TelegramMessage `json:"message"`
}

type telegramResponse struct {
	OK          bool            `json:"ok"`
	Result      json.RawMessage `json:"result"`
	ErrorCode   int             `json:"error_code"`
	Description string          `json:"description"`
}

func telegramCall(ctx context.Context, token, method string, body any, timeout time.Duration) (json.RawMessage, error) {
	token = strings.TrimSpace(token)
	if token == "" {
		return nil, errors.New("Telegram bot_token 未配置")
	}
	encoded, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(TelegramAPIBase, "/")+"/bot"+token+"/"+method, bytes.NewReader(encoded))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := proxy.Client(timeout).Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	var parsed telegramResponse
	if json.Unmarshal(raw, &parsed) != nil {
		return nil, fmt.Errorf("Telegram HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if !parsed.OK {
		if parsed.ErrorCode == http.StatusConflict {
			return nil, fmt.Errorf("%w: %s", ErrTelegramConflict, parsed.Description)
		}
		return nil, fmt.Errorf("Telegram %s 失败(%d): %s", method, parsed.ErrorCode, parsed.Description)
	}
	return parsed.Result, nil
}

// SendTelegramMessage sends a text message and returns the Telegram message_id.
// replyTo may be 0.
func SendTelegramMessage(ctx context.Context, token, chatID, text string, replyTo int64) (int64, error) {
	body := map[string]any{"chat_id": strings.TrimSpace(chatID), "text": text, "disable_web_page_preview": true}
	if replyTo > 0 {
		body["reply_parameters"] = map[string]any{"message_id": replyTo, "allow_sending_without_reply": true}
	}
	raw, err := telegramCall(ctx, token, "sendMessage", body, 15*time.Second)
	if err != nil {
		return 0, err
	}
	var msg TelegramMessage
	if err := json.Unmarshal(raw, &msg); err != nil {
		return 0, err
	}
	return msg.MessageID, nil
}

// GetTelegramUpdates long-polls for new messages.
func GetTelegramUpdates(ctx context.Context, token string, offset int64, waitSeconds int) ([]TelegramUpdate, error) {
	body := map[string]any{"offset": offset, "timeout": waitSeconds, "allowed_updates": []string{"message"}}
	raw, err := telegramCall(ctx, token, "getUpdates", body, time.Duration(waitSeconds+15)*time.Second)
	if err != nil {
		return nil, err
	}
	var updates []TelegramUpdate
	if err := json.Unmarshal(raw, &updates); err != nil {
		return nil, err
	}
	return updates, nil
}
