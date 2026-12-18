package xianyu

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/bwmarrin/discordgo"
	"github.com/gorilla/websocket"
	"github.com/zhinianboke/xianyu-auto-go/internal/notify"
	"github.com/zhinianboke/xianyu-auto-go/internal/proxy"
)

// Discord 双向回复：
//   - 渠道配置 {"bot_token": "...", "channel_id": "<论坛频道或文字频道ID>"}；
//   - 每个闲鱼会话（账号+买家会话）对应一个帖子：论坛频道里是一个帖子，
//     文字频道里是一个公开子区（thread）；
//   - 买家的新消息发到对应帖子里；在帖子里发文字/图片会转发给买家，成功后加 ✅ 反应。
//
// 可选配置：
//   "reply_enabled": false      只推送不监听回复
//   "allowed_user_ids": "1,2"   只有这些 Discord 用户的消息会被转发

type discordAPI interface {
	ChannelType(channelID string) (discordgo.ChannelType, error)
	StartThread(parentID string, forum bool, name, content string) (string, error)
	Send(channelID, content string) (string, error)
	React(channelID, messageID, emoji string) error
}

type discordHub struct {
	mu        sync.Mutex
	apis      map[string]discordAPI
	newAPI    func(token string) (discordAPI, error)
	download  func(ctx context.Context, url string, max int64) ([]byte, error)
	locks     sync.Map // conversation key -> *sync.Mutex
	chanTypes sync.Map // channel id -> discordgo.ChannelType
}

func newDiscordHub() *discordHub {
	return &discordHub{apis: map[string]discordAPI{}, newAPI: newDiscordRESTAPI, download: downloadDiscordAttachment}
}

func (h *discordHub) api(token string) (discordAPI, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if a := h.apis[token]; a != nil {
		return a, nil
	}
	a, err := h.newAPI(token)
	if err != nil {
		return nil, err
	}
	h.apis[token] = a
	return a, nil
}

func (h *discordHub) lock(key string) func() {
	v, _ := h.locks.LoadOrStore(key, &sync.Mutex{})
	mu := v.(*sync.Mutex)
	mu.Lock()
	return mu.Unlock
}

// ---- discordgo 实现 ----

type discordRESTAPI struct{ s *discordgo.Session }

func newDiscordSession(token string) (*discordgo.Session, error) {
	token = strings.TrimSpace(token)
	if token == "" {
		return nil, errors.New("Discord bot_token 未配置")
	}
	token = strings.TrimPrefix(token, "Bot ")
	s, err := discordgo.New("Bot " + token)
	if err != nil {
		return nil, err
	}
	tr := proxy.Transport()
	s.Client = &http.Client{Timeout: 30 * time.Second, Transport: tr}
	s.Dialer = &websocket.Dialer{Proxy: tr.Proxy, NetDialContext: tr.DialContext, HandshakeTimeout: 30 * time.Second}
	s.Identify.Intents = discordgo.IntentsGuildMessages | discordgo.IntentsMessageContent
	return s, nil
}

func newDiscordRESTAPI(token string) (discordAPI, error) {
	s, err := newDiscordSession(token)
	if err != nil {
		return nil, err
	}
	return &discordRESTAPI{s: s}, nil
}

func (d *discordRESTAPI) ChannelType(id string) (discordgo.ChannelType, error) {
	ch, err := d.s.Channel(id)
	if err != nil {
		return 0, err
	}
	return ch.Type, nil
}

func (d *discordRESTAPI) StartThread(parentID string, forum bool, name, content string) (string, error) {
	start := &discordgo.ThreadStart{Name: name, AutoArchiveDuration: 10080}
	if forum {
		th, err := d.s.ForumThreadStartComplex(parentID, start, &discordgo.MessageSend{Content: content})
		if err != nil {
			return "", err
		}
		return th.ID, nil
	}
	start.Type = discordgo.ChannelTypeGuildPublicThread
	th, err := d.s.ThreadStartComplex(parentID, start)
	if err != nil {
		return "", err
	}
	if _, err := d.Send(th.ID, content); err != nil {
		return "", err
	}
	return th.ID, nil
}

func (d *discordRESTAPI) Send(channelID, content string) (string, error) {
	msg, err := d.s.ChannelMessageSendComplex(channelID, &discordgo.MessageSend{Content: content, AllowedMentions: &discordgo.MessageAllowedMentions{}})
	if err != nil {
		return "", err
	}
	return msg.ID, nil
}

func (d *discordRESTAPI) React(channelID, messageID, emoji string) error {
	return d.s.MessageReactionAdd(channelID, messageID, emoji)
}

func downloadDiscordAttachment(ctx context.Context, url string, max int64) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := proxy.Client(60 * time.Second).Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, max+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > max {
		return nil, errors.New("图片大小不能超过10MB")
	}
	return data, nil
}

func isDiscordUnknownChannel(err error) bool {
	var rest *discordgo.RESTError
	if errors.As(err, &rest) {
		if rest.Message != nil && rest.Message.Code == discordgo.ErrCodeUnknownChannel {
			return true
		}
		return rest.Response != nil && rest.Response.StatusCode == http.StatusNotFound
	}
	return false
}

// ---- 推送 ----

func truncateRunes(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n-1]) + "…"
}

func (m *Manager) discordThread(ctx context.Context, tokenHash, parentID, accountID, chatID string) (string, bool) {
	var id string
	err := m.db.QueryRowContext(ctx, `SELECT thread_id FROM dc_threads WHERE token_hash=? AND parent_id=? AND account_id=? AND chat_id=?`, tokenHash, parentID, accountID, chatID).Scan(&id)
	return id, err == nil
}

func (m *Manager) sendDiscordNotification(ctx context.Context, cfg map[string]any, a Account, v Incoming, message string) error {
	token, parentID := stringSetting(cfg, "bot_token"), stringSetting(cfg, "channel_id")
	if token == "" || parentID == "" {
		return errors.New("Discord 渠道需要 bot_token 和 channel_id")
	}
	api, err := m.discord.api(token)
	if err != nil {
		return err
	}
	buyer := firstNonempty(v.SenderName, v.SenderID)
	if v.ChatID == "" || v.SenderID == "" {
		_, err = api.Send(parentID, truncateRunes(message+relayImageLines(v), 2000))
		return err
	}
	content := truncateRunes("**"+buyer+"**："+v.Text+relayImageLines(v), 2000)
	tokenHash := tgTokenHash(token)
	unlock := m.discord.lock(tokenHash + "|" + parentID + "|" + a.AccountID + "|" + v.ChatID)
	defer unlock()
	if threadID, ok := m.discordThread(ctx, tokenHash, parentID, a.AccountID, v.ChatID); ok {
		_, err := api.Send(threadID, content)
		if err == nil {
			_, _ = m.db.ExecContext(ctx, `UPDATE dc_threads SET buyer_name=?,updated_at=CURRENT_TIMESTAMP WHERE token_hash=? AND thread_id=?`, v.SenderName, tokenHash, threadID)
			return nil
		}
		if !isDiscordUnknownChannel(err) {
			return err
		}
		// 帖子被删了：重新建一个
		_, _ = m.db.ExecContext(ctx, `DELETE FROM dc_threads WHERE token_hash=? AND thread_id=?`, tokenHash, threadID)
	}
	forum := false
	if t, ok := m.discord.chanTypes.Load(parentID); ok {
		forum = t.(discordgo.ChannelType) == discordgo.ChannelTypeGuildForum
	} else if t, err := api.ChannelType(parentID); err == nil {
		m.discord.chanTypes.Store(parentID, t)
		forum = t == discordgo.ChannelTypeGuildForum
	} else {
		return fmt.Errorf("读取 Discord 频道失败: %w", err)
	}
	header := "🧾 闲鱼账号：" + a.AccountID + "\n👤 买家：" + buyer + "（" + v.SenderID + "）"
	if v.ItemID != "" {
		header += "\n📦 商品：<https://www.goofish.com/item?id=" + v.ItemID + ">"
	}
	if discordReplyEnabled(cfg) {
		header += "\n↩️ 在本帖内发送文字或图片即可回复买家"
	}
	first := truncateRunes(header+"\n━━━━━━━━\n"+content, 2000)
	name := truncateRunes(buyer+" · "+a.AccountID, 90)
	threadID, err := api.StartThread(parentID, forum, name, first)
	if err != nil {
		return fmt.Errorf("创建 Discord 帖子失败: %w", err)
	}
	_, err = m.db.ExecContext(ctx, `INSERT OR REPLACE INTO dc_threads(token_hash,parent_id,thread_id,owner_id,account_id,chat_id,buyer_id,buyer_name) VALUES(?,?,?,?,?,?,?,?)`,
		tokenHash, parentID, threadID, a.OwnerID, a.AccountID, v.ChatID, v.SenderID, v.SenderName)
	return err
}

func discordReplyEnabled(cfg map[string]any) bool { return tgReplyEnabled(cfg) }

// ---- 接收回复 ----

type dcBot struct {
	Token        string
	Parents      map[string]bool
	AllowedUsers map[string]bool // 为空表示不限制
}

func (b dcBot) key() string {
	keys := []string{}
	for k := range b.Parents {
		keys = append(keys, "p:"+k)
	}
	for k := range b.AllowedUsers {
		keys = append(keys, "u:"+k)
	}
	sort.Strings(keys)
	return strings.Join(keys, ",")
}

func (m *Manager) loadDiscordBots(ctx context.Context) (map[string]*dcBot, error) {
	rows, err := m.db.QueryContext(ctx, `SELECT data FROM resource_records WHERE kind='notification_channel' AND enabled=1`)
	if err != nil {
		return nil, err
	}
	var raws []string
	for rows.Next() {
		var raw string
		if rows.Scan(&raw) == nil {
			raws = append(raws, raw)
		}
	}
	rows.Close()
	bots := map[string]*dcBot{}
	for _, raw := range raws {
		data := map[string]any{}
		if json.Unmarshal([]byte(raw), &data) != nil || !strings.EqualFold(stringSetting(data, "type", "channel_type"), "discord") {
			continue
		}
		cfg := notify.ParseConfig(data["config"])
		token, parent := stringSetting(cfg, "bot_token"), stringSetting(cfg, "channel_id")
		if token == "" || parent == "" || !discordReplyEnabled(cfg) {
			continue
		}
		bot := bots[token]
		if bot == nil {
			bot = &dcBot{Token: token, Parents: map[string]bool{}, AllowedUsers: map[string]bool{}}
			bots[token] = bot
		}
		bot.Parents[parent] = true
		for _, id := range strings.FieldsFunc(stringSetting(cfg, "allowed_user_ids"), func(r rune) bool { return r == ',' || r == ' ' || r == '，' }) {
			bot.AllowedUsers[id] = true
		}
	}
	return bots, nil
}

// RunDiscordBridge 为每个启用回复的 Discord Bot 维持一个 Gateway 连接。
func (m *Manager) RunDiscordBridge(ctx context.Context) {
	type running struct {
		s   *discordgo.Session
		key string
	}
	sessions := map[string]running{}
	defer func() {
		for _, r := range sessions {
			_ = r.s.Close()
		}
	}()
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		bots, err := m.loadDiscordBots(ctx)
		if err != nil {
			m.log.Warn("load discord bots failed", "error", err)
		} else {
			for token, r := range sessions {
				if b := bots[token]; b == nil || b.key() != r.key {
					_ = r.s.Close()
					delete(sessions, token)
				}
			}
			for token, b := range bots {
				if _, ok := sessions[token]; ok {
					continue
				}
				s, err := m.openDiscordGateway(ctx, *b)
				if err != nil {
					m.log.Warn("discord gateway open failed（请确认已在 Developer Portal 开启 MESSAGE CONTENT INTENT）", "error", err)
					continue
				}
				sessions[token] = running{s: s, key: b.key()}
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (m *Manager) openDiscordGateway(ctx context.Context, bot dcBot) (*discordgo.Session, error) {
	s, err := newDiscordSession(bot.Token)
	if err != nil {
		return nil, err
	}
	api, err := m.discord.api(bot.Token)
	if err != nil {
		return nil, err
	}
	s.AddHandler(func(_ *discordgo.Session, e *discordgo.MessageCreate) {
		go m.handleDiscordMessage(ctx, bot, api, e.Message)
	})
	if err := s.Open(); err != nil {
		return nil, err
	}
	m.log.Info("discord reply bridge started", "channels", len(bot.Parents))
	return s, nil
}

func (m *Manager) handleDiscordMessage(ctx context.Context, bot dcBot, api discordAPI, msg *discordgo.Message) {
	if msg == nil || msg.Author == nil || msg.Author.Bot || msg.Type != discordgo.MessageTypeDefault && msg.Type != discordgo.MessageTypeReply {
		return
	}
	var l relayLink
	var parent string
	err := m.db.QueryRowContext(ctx, `SELECT parent_id,owner_id,account_id,chat_id,buyer_id,COALESCE(buyer_name,'') FROM dc_threads WHERE token_hash=? AND thread_id=?`, tgTokenHash(bot.Token), msg.ChannelID).
		Scan(&parent, &l.OwnerID, &l.AccountID, &l.ChatID, &l.BuyerID, &l.BuyerName)
	if err != nil || !bot.Parents[parent] {
		return // 不是闲鱼会话帖子
	}
	if len(bot.AllowedUsers) > 0 && !bot.AllowedUsers[msg.Author.ID] {
		return
	}
	fail := func(text string) {
		if _, err := api.Send(msg.ChannelID, text); err != nil {
			m.log.Warn("discord reply failed", "error", err)
		}
	}
	var images []relayImage
	for _, att := range msg.Attachments {
		if !strings.HasPrefix(strings.ToLower(att.ContentType), "image/") {
			fail("⚠️ 只支持转发文字和图片，附件 " + att.Filename + " 已忽略。")
			continue
		}
		if att.Size > relayMaxImageBytes {
			fail("❌ 图片 " + att.Filename + " 超过10MB")
			return
		}
		dctx, cancel := context.WithTimeout(ctx, 60*time.Second)
		data, err := m.discord.download(dctx, att.URL, relayMaxImageBytes)
		cancel()
		if err != nil {
			fail("❌ 图片下载失败：" + err.Error())
			return
		}
		images = append(images, relayImage{Name: att.Filename, Data: data})
	}
	text := strings.TrimSpace(msg.Content)
	if text == "" && len(images) == 0 {
		return
	}
	sctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	if err := m.relayToXianyu(sctx, l, "discord", text, images); err != nil {
		fail("❌ 发送失败：" + err.Error())
		return
	}
	if err := api.React(msg.ChannelID, msg.ID, "✅"); err != nil {
		m.log.Warn("discord react failed", "error", err)
	}
}
