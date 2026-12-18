package xianyu

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"time"

	"github.com/zhinianboke/xianyu-auto-go/internal/notify"
)

// 把卖家自己发出的消息（网页聊天、手机闲鱼、自动回复、Telegram）同步到 Discord 帖子。
//
// 闲鱼 IM 会把自己发出的消息回传（Incoming.IsSelf）。回传消息只有服务端消息ID，
// 和发送时的 mid 对不上，因此用 "账号+会话+内容" 在短时间窗口内匹配发送来源：
//   - 来自 Discord 的：帖子里已经有了，跳过；
//   - 自动回复 / Telegram：带上来源标记；
//   - 其他（网页、手机 App、发货卡片等）：标记为"我"。
//
// 渠道配置 "sync_self": false 可关闭同步。只同步到已存在的帖子，不会因为卖家
// 主动发起的会话新建帖子。

const (
	echoSourceDiscord  = "discord"
	echoSourceTelegram = "telegram"
	echoSourceAuto     = "auto"
	echoTTL            = 3 * time.Minute
	mirrorMaxAge       = 10 * time.Minute
)

type echoEntry struct {
	source string
	at     time.Time
}

type echoRegistry struct {
	mu      sync.Mutex
	pending map[string][]echoEntry
	seen    map[string]time.Time
}

func newEchoRegistry() *echoRegistry {
	return &echoRegistry{pending: map[string][]echoEntry{}, seen: map[string]time.Time{}}
}

func echoKey(account, chat, kind, content string) string {
	return account + "\x00" + trimGoofish(chat) + "\x00" + kind + "\x00" + strings.TrimSpace(content)
}

func (r *echoRegistry) gc(now time.Time) {
	for k, list := range r.pending {
		kept := list[:0]
		for _, e := range list {
			if now.Sub(e.at) < echoTTL {
				kept = append(kept, e)
			}
		}
		if len(kept) == 0 {
			delete(r.pending, k)
		} else {
			r.pending[k] = kept
		}
	}
	for k, at := range r.seen {
		if now.Sub(at) > 30*time.Minute {
			delete(r.seen, k)
		}
	}
}

// expectText / expectImage 在发送前登记一条即将回传的消息。
func (r *echoRegistry) expectText(account, chat, text, source string) {
	r.add(echoKey(account, chat, "t", text), source)
}

func (r *echoRegistry) expectImage(account, chat, source string) {
	r.add(echoKey(account, chat, "i", ""), source)
}

func (r *echoRegistry) add(key, source string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	r.gc(now)
	r.pending[key] = append(r.pending[key], echoEntry{source: source, at: now})
}

// take 取出与回传消息匹配的来源；没有匹配返回 ""。
func (r *echoRegistry) take(v Incoming) string {
	if r == nil {
		return ""
	}
	key := echoKey(v.AccountID, v.ChatID, "t", v.Text)
	if v.Type == "image" {
		key = echoKey(v.AccountID, v.ChatID, "i", "")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gc(time.Now())
	list := r.pending[key]
	if len(list) == 0 {
		return ""
	}
	source := list[0].source
	if len(list) == 1 {
		delete(r.pending, key)
	} else {
		r.pending[key] = list[1:]
	}
	return source
}

// firstSeen 对回传消息去重（重连时 IM 可能重放同一条消息）。
func (r *echoRegistry) firstSeen(account, messageID string) bool {
	if r == nil || messageID == "" {
		return true
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	key := account + "\x00" + messageID
	if _, ok := r.seen[key]; ok {
		return false
	}
	r.seen[key] = time.Now()
	return true
}

// ---- 按账号顺序执行通知，保证帖子里消息顺序与闲鱼一致 ----

type orderedQueues struct {
	mu     sync.Mutex
	queues map[string]chan func()
}

func (q *orderedQueues) run(account string, fn func()) {
	q.mu.Lock()
	if q.queues == nil {
		q.queues = map[string]chan func(){}
	}
	ch := q.queues[account]
	if ch == nil {
		ch = make(chan func(), 256)
		q.queues[account] = ch
		go func() {
			for f := range ch {
				f()
			}
		}()
	}
	q.mu.Unlock()
	select {
	case ch <- fn:
	default:
		go fn() // 队列满时不阻塞 IM 读取
	}
}

// ---- 同步 ----

func syncSelfEnabled(cfg map[string]any) bool {
	switch strings.ToLower(strings.TrimSpace(stringSetting(cfg, "sync_self"))) {
	case "false", "0", "no", "off":
		return false
	}
	return true
}

func mirrorLabel(source string, v Incoming) string {
	label := "🙋 **我**"
	switch source {
	case echoSourceAuto:
		label = "🤖 **自动回复**"
	case echoSourceTelegram:
		label = "📨 **我（Telegram）**"
	}
	body := v.Text
	switch v.Type {
	case "image":
		body = "[图片]" + relayImageLines(v)
	case "card":
		body = "[卡片] " + v.Text
	case "audio":
		body = "[语音]"
	}
	return label + "：" + body
}

func (m *Manager) mirrorSelfMessage(ctx context.Context, a Account, v Incoming) {
	if v.System || v.ChatID == "" || (strings.TrimSpace(v.Text) == "" && len(v.Images) == 0) {
		return
	}
	if !v.SentAt.IsZero() && time.Since(v.SentAt) > mirrorMaxAge {
		return // 重连时补发的历史消息
	}
	v.AccountID = a.AccountID
	if !m.echoes.firstSeen(a.AccountID, v.MessageID) {
		return
	}
	source := m.echoes.take(v)
	if source == echoSourceDiscord {
		return
	}
	rows, err := m.db.QueryContext(ctx, `SELECT c.data FROM resource_records n JOIN resource_records c ON c.owner_id=n.owner_id AND c.kind='notification_channel' AND c.id=CAST(json_extract(n.data,'$.channel_id') AS INTEGER) WHERE n.owner_id=? AND n.kind='message_notification' AND n.account_id=? AND n.enabled=1 AND c.enabled=1`, a.OwnerID, a.AccountID)
	if err != nil {
		return
	}
	var raws []string
	for rows.Next() {
		var raw string
		if rows.Scan(&raw) == nil {
			raws = append(raws, raw)
		}
	}
	rows.Close()
	content := truncateRunes(mirrorLabel(source, v), 2000)
	for _, raw := range raws {
		data := map[string]any{}
		if json.Unmarshal([]byte(raw), &data) != nil || !strings.EqualFold(stringSetting(data, "type", "channel_type"), "discord") {
			continue
		}
		cfg := notify.ParseConfig(data["config"])
		token, parent := stringSetting(cfg, "bot_token"), stringSetting(cfg, "channel_id")
		if token == "" || parent == "" || !syncSelfEnabled(cfg) {
			continue
		}
		threadID, ok := m.discordThread(ctx, tgTokenHash(token), parent, a.AccountID, v.ChatID)
		if !ok {
			continue
		}
		api, err := m.discord.api(token)
		if err != nil {
			continue
		}
		if _, err := api.Send(threadID, content); err != nil {
			m.log.Warn("discord mirror failed", "account", a.AccountID, "error", err)
		}
	}
}
