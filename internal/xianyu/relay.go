package xianyu

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"net/http"
	"strings"
	"time"
)

// relayLink 表示外部 IM（Telegram / Discord）中的一个位置对应的闲鱼会话。
type relayLink struct {
	OwnerID                               int64
	AccountID, ChatID, BuyerID, BuyerName string
}

type relayImage struct {
	Name string
	Data []byte
}

const relayMaxImageBytes = 10 << 20

// uploadAndSendImage 上传图片到闲鱼并发送到会话，返回图片地址。
func (m *Manager) uploadAndSendImage(ctx context.Context, l relayLink, source string, img relayImage) (string, error) {
	if len(img.Data) == 0 {
		return "", errors.New("图片为空")
	}
	if len(img.Data) > relayMaxImageBytes {
		return "", errors.New("图片大小不能超过10MB")
	}
	if !strings.HasPrefix(http.DetectContentType(img.Data), "image/") {
		return "", errors.New("不是图片文件")
	}
	var a Account
	err := m.db.QueryRowContext(ctx, `SELECT cookie,COALESCE(proxy_type,'none'),COALESCE(proxy_host,''),proxy_port,proxy_user,proxy_pass FROM xy_accounts WHERE account_id=?`, l.AccountID).
		Scan(&a.Cookie, &a.ProxyType, &a.ProxyHost, &a.ProxyPort, &a.ProxyUser, &a.ProxyPass)
	if err != nil {
		return "", errors.New("账号不存在")
	}
	proxyText := ""
	if u := proxyURL(a); u != nil {
		proxyText = u.String()
	}
	width, height := 800, 600
	if cfg, _, e := image.DecodeConfig(bytes.NewReader(img.Data)); e == nil && cfg.Width > 0 && cfg.Height > 0 {
		width, height = cfg.Width, cfg.Height
	}
	name := img.Name
	if name == "" {
		name = "image.jpg"
	}
	upload := m.relayUpload
	if upload == nil {
		upload = UploadChatImage
	}
	imageURL, err := upload(ctx, a.Cookie, proxyText, name, img.Data)
	if err != nil {
		return "", fmt.Errorf("图片上传失败: %w", err)
	}
	m.echoes.expectImage(l.AccountID, l.ChatID, source)
	if _, err := m.SendImage(ctx, l.AccountID, l.ChatID, l.BuyerID, imageURL, width, height); err != nil {
		return "", err
	}
	return imageURL, nil
}

// relayToXianyu 把外部 IM 的一条回复（图片 + 文字）发送到闲鱼会话。
func (m *Manager) relayToXianyu(ctx context.Context, l relayLink, source, text string, images []relayImage) error {
	text = strings.TrimSpace(text)
	if text == "" && len(images) == 0 {
		return errors.New("没有可发送的内容（只支持文字和图片）")
	}
	for _, img := range images {
		imageURL, err := m.uploadAndSendImage(ctx, l, source, img)
		if err != nil {
			return err
		}
		m.logRelayOutgoing(ctx, l, source, "[图片]", "image", []string{imageURL})
	}
	if text != "" {
		m.echoes.expectText(l.AccountID, l.ChatID, text, source)
		if _, err := m.SendText(ctx, l.AccountID, l.ChatID, l.BuyerID, text); err != nil {
			return err
		}
		m.logRelayOutgoing(ctx, l, source, text, "text", []string{})
	}
	return nil
}

func (m *Manager) logRelayOutgoing(ctx context.Context, l relayLink, source, text, kind string, images []string) {
	raw, _ := json.Marshal(map[string]any{"cid": l.ChatID, "senderId": "self", "senderName": "我", "toUserId": l.BuyerID, "text": text, "type": kind, "images": images, "time": time.Now().UnixMilli(), "source": source})
	_, _ = m.db.ExecContext(ctx, `INSERT INTO event_logs(owner_id,kind,account_id,message,data) VALUES(?,'outgoing_message',?,?,?)`, l.OwnerID, l.AccountID, text, string(raw))
}

// relayImageLines 把买家发来的图片地址拼成附加行。
func relayImageLines(v Incoming) string {
	var b strings.Builder
	for _, u := range v.Images {
		if u = strings.TrimSpace(u); u != "" {
			b.WriteString("\n" + u)
		}
	}
	return b.String()
}
