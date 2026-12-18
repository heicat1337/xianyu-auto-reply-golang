package xianyu

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/zhinianboke/xianyu-auto-go/internal/notify"
)

// Telegram 双向回复桥：
//   - 消息提醒通过 Telegram 渠道发出时，记录 "TG 消息ID -> 闲鱼会话" 的映射；
//   - 后台对每个启用的 Telegram Bot 长轮询 getUpdates；
//   - 用户在 TG 中"回复"某条提醒时，把回复内容发回对应的闲鱼会话。
//
// 渠道配置中 "reply_enabled": false 可关闭某个 Bot 的回复监听（例如该 Bot
// 同时被其他程序以 webhook/getUpdates 方式使用时）。

const relayLinkRetention = 30 * 24 * time.Hour

type tgBot struct {
	Token   string
	ChatIDs map[string]bool
}

func tgTokenHash(token string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(token)))
	return hex.EncodeToString(sum[:])
}

func tgReplyEnabled(cfg map[string]any) bool {
	switch strings.ToLower(strings.TrimSpace(fmt.Sprint(cfg["reply_enabled"]))) {
	case "false", "0", "no", "off":
		return false
	}
	return true
}

func (m *Manager) saveTGLink(ctx context.Context, token, chatID string, messageID int64, l relayLink) {
	if messageID == 0 {
		return
	}
	_, err := m.db.ExecContext(ctx, `INSERT OR REPLACE INTO tg_reply_links(token_hash,tg_chat_id,tg_message_id,owner_id,account_id,chat_id,buyer_id,buyer_name) VALUES(?,?,?,?,?,?,?,?)`,
		tgTokenHash(token), strings.TrimSpace(chatID), messageID, l.OwnerID, l.AccountID, l.ChatID, l.BuyerID, l.BuyerName)
	if err != nil {
		m.log.Warn("save telegram reply link failed", "error", err)
	}
}

func (m *Manager) findTGLink(ctx context.Context, token, chatID string, messageID int64) (relayLink, bool) {
	var l relayLink
	err := m.db.QueryRowContext(ctx, `SELECT owner_id,account_id,chat_id,buyer_id,COALESCE(buyer_name,'') FROM tg_reply_links WHERE token_hash=? AND tg_chat_id=? AND tg_message_id=?`,
		tgTokenHash(token), strings.TrimSpace(chatID), messageID).Scan(&l.OwnerID, &l.AccountID, &l.ChatID, &l.BuyerID, &l.BuyerName)
	return l, err == nil
}

// sendTelegramNotification sends an incoming-message notification and records
// the reply link so the user can answer from Telegram.
func (m *Manager) sendTelegramNotification(ctx context.Context, cfg map[string]any, a Account, v Incoming, message string) error {
	token := stringSetting(cfg, "bot_token")
	chatID := stringSetting(cfg, "chat_id")
	message += relayImageLines(v)
	if tgReplyEnabled(cfg) && v.ChatID != "" && v.SenderID != "" {
		message += "\n\n↩️ 直接回复本消息即可回复买家"
	}
	messageID, err := notify.SendTelegramMessage(ctx, token, chatID, message, 0)
	if err != nil {
		return err
	}
	if v.ChatID != "" && v.SenderID != "" {
		m.saveTGLink(ctx, token, chatID, messageID, relayLink{OwnerID: a.OwnerID, AccountID: a.AccountID, ChatID: v.ChatID, BuyerID: v.SenderID, BuyerName: v.SenderName})
	}
	return nil
}

// loadTelegramBots returns all enabled Telegram notification channels that
// have reply listening enabled, grouped by bot token.
func (m *Manager) loadTelegramBots(ctx context.Context) (map[string]*tgBot, error) {
	rows, err := m.db.QueryContext(ctx, `SELECT data FROM resource_records WHERE kind='notification_channel' AND enabled=1`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	bots := map[string]*tgBot{}
	for rows.Next() {
		var raw string
		if rows.Scan(&raw) != nil {
			continue
		}
		data := map[string]any{}
		if json.Unmarshal([]byte(raw), &data) != nil {
			continue
		}
		if !strings.EqualFold(stringSetting(data, "type", "channel_type"), "telegram") {
			continue
		}
		cfg := notify.ParseConfig(data["config"])
		token, chatID := stringSetting(cfg, "bot_token"), stringSetting(cfg, "chat_id")
		if token == "" || chatID == "" || !tgReplyEnabled(cfg) {
			continue
		}
		bot := bots[token]
		if bot == nil {
			bot = &tgBot{Token: token, ChatIDs: map[string]bool{}}
			bots[token] = bot
		}
		bot.ChatIDs[chatID] = true
	}
	return bots, rows.Err()
}

// RunTelegramBridge keeps one getUpdates poller running per configured bot.
func (m *Manager) RunTelegramBridge(ctx context.Context) {
	type running struct {
		cancel context.CancelFunc
		chats  string
	}
	pollers := map[string]running{}
	defer func() {
		for _, p := range pollers {
			p.cancel()
		}
	}()
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	lastCleanup := time.Time{}
	for {
		if time.Since(lastCleanup) > time.Hour {
			_, _ = m.db.ExecContext(ctx, `DELETE FROM tg_reply_links WHERE created_at < ?`, time.Now().UTC().Add(-relayLinkRetention).Format("2006-01-02 15:04:05"))
			lastCleanup = time.Now()
		}
		bots, err := m.loadTelegramBots(ctx)
		if err != nil {
			m.log.Warn("load telegram bots failed", "error", err)
		} else {
			for token, p := range pollers {
				bot := bots[token]
				if bot == nil || chatKey(bot.ChatIDs) != p.chats {
					p.cancel()
					delete(pollers, token)
				}
			}
			for token, bot := range bots {
				if _, ok := pollers[token]; ok {
					continue
				}
				pctx, cancel := context.WithCancel(ctx)
				pollers[token] = running{cancel: cancel, chats: chatKey(bot.ChatIDs)}
				go m.pollTelegram(pctx, *bot)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func chatKey(ids map[string]bool) string {
	keys := make([]string, 0, len(ids))
	for id := range ids {
		keys = append(keys, id)
	}
	sort.Strings(keys)
	return strings.Join(keys, ",")
}

func (m *Manager) pollTelegram(ctx context.Context, bot tgBot) {
	var offset int64
	backoff := time.Second
	m.log.Info("telegram reply bridge started", "chats", chatKey(bot.ChatIDs))
	for ctx.Err() == nil {
		updates, err := notify.GetTelegramUpdates(ctx, bot.Token, offset, 25)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			wait := backoff
			if errors.Is(err, notify.ErrTelegramConflict) {
				wait = time.Minute
			}
			m.log.Warn("telegram getUpdates failed", "error", err, "retry_in", wait.String())
			select {
			case <-ctx.Done():
				return
			case <-time.After(wait):
			}
			if backoff < 30*time.Second {
				backoff *= 2
			}
			continue
		}
		backoff = time.Second
		for _, u := range updates {
			if u.UpdateID >= offset {
				offset = u.UpdateID + 1
			}
			if u.Message != nil {
				m.handleTelegramMessage(ctx, bot, u.Message)
			}
		}
	}
}

const tgHelp = "📮 闲鱼消息回复助手\n\n在本聊天中【回复】某条“收到闲鱼消息”提醒（或回复成功提示），发送的文字或图片会转发给对应买家。"

// tgMediaGroups 记住相册（media group）对应的会话：Telegram 相册的每张图是单独
// 一条消息，只有部分消息带 reply_to_message。
type tgMediaGroupCache struct {
	mu    sync.Mutex
	items map[string]tgMediaGroupEntry
}

type tgMediaGroupEntry struct {
	link relayLink
	at   time.Time
}

func (c *tgMediaGroupCache) get(id string) (relayLink, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.items[id]
	if !ok || time.Since(e.at) > 5*time.Minute {
		return relayLink{}, false
	}
	return e.link, true
}

func (c *tgMediaGroupCache) put(id string, l relayLink) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.items == nil {
		c.items = map[string]tgMediaGroupEntry{}
	}
	for k, e := range c.items {
		if time.Since(e.at) > 5*time.Minute {
			delete(c.items, k)
		}
	}
	c.items[id] = tgMediaGroupEntry{link: l, at: time.Now()}
}

var tgMediaGroups tgMediaGroupCache

func tgImageFileID(msg *notify.TelegramMessage) string {
	if n := len(msg.Photo); n > 0 {
		return msg.Photo[n-1].FileID // 最大尺寸
	}
	if d := msg.Document; d != nil && strings.HasPrefix(strings.ToLower(d.MimeType), "image/") {
		return d.FileID
	}
	return ""
}

func (m *Manager) handleTelegramMessage(ctx context.Context, bot tgBot, msg *notify.TelegramMessage) {
	chatID := strconv.FormatInt(msg.Chat.ID, 10)
	if !bot.ChatIDs[chatID] || (msg.From != nil && msg.From.IsBot) {
		return
	}
	reply := func(text string) {
		sctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		if _, err := notify.SendTelegramMessage(sctx, bot.Token, chatID, text, msg.MessageID); err != nil {
			m.log.Warn("telegram reply failed", "error", err)
		}
	}
	text := strings.TrimSpace(firstNonempty(msg.Text, msg.Caption))
	fileID := tgImageFileID(msg)
	var link relayLink
	found := false
	if msg.ReplyToMessage != nil {
		link, found = m.findTGLink(ctx, bot.Token, chatID, msg.ReplyToMessage.MessageID)
		if !found {
			reply("⚠️ 找不到这条消息对应的闲鱼会话（可能是旧提醒或已过期）。")
			return
		}
	} else if msg.MediaGroupID != "" {
		link, found = tgMediaGroups.get(msg.MediaGroupID)
	}
	if !found {
		if strings.HasPrefix(text, "/") {
			reply(tgHelp)
		} else if text != "" || fileID != "" || msg.Document != nil {
			reply("⚠️ 请【回复】一条闲鱼消息提醒，才能知道要发给哪位买家。")
		}
		return
	}
	if msg.MediaGroupID != "" {
		tgMediaGroups.put(msg.MediaGroupID, link)
	}
	if fileID == "" && msg.Document != nil {
		reply("⚠️ 只支持转发文字和图片。")
		return
	}
	var images []relayImage
	if fileID != "" {
		dctx, cancel := context.WithTimeout(ctx, 90*time.Second)
		data, name, err := notify.DownloadTelegramFile(dctx, bot.Token, fileID, relayMaxImageBytes)
		cancel()
		if err != nil {
			reply("❌ 图片下载失败：" + err.Error())
			return
		}
		images = append(images, relayImage{Name: name, Data: data})
	}
	sctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	if err := m.relayToXianyu(sctx, link, "telegram", text, images); err != nil {
		reply("❌ 发送失败：" + err.Error())
		return
	}
	// 用户自己发的那条也可被回复（Telegram 中回复自己的消息很常见）
	m.saveTGLink(ctx, bot.Token, chatID, msg.MessageID, link)
	if msg.MediaGroupID != "" && msg.ReplyToMessage == nil {
		return // 相册只确认一次
	}
	confirm := "✅ 已发送给 " + firstNonempty(link.BuyerName, link.BuyerID) + "（继续回复本条可接着聊）"
	sctx2, cancel2 := context.WithTimeout(ctx, 15*time.Second)
	defer cancel2()
	confirmID, err := notify.SendTelegramMessage(sctx2, bot.Token, chatID, confirm, msg.MessageID)
	if err != nil {
		m.log.Warn("telegram confirm failed", "error", err)
		return
	}
	// 回复确认消息也能继续对同一买家发消息
	m.saveTGLink(ctx, bot.Token, chatID, confirmID, link)
}
