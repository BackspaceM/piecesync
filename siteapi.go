package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	xproxy "golang.org/x/net/proxy"
)

var errThrottled = errors.New("站点限速")

const siteUserAgent = "piecesync/1.0"

type queryResult struct {
	TorrentID   string
	DownloadURL string
}

func getPath(obj any, path string) any {
	path = strings.TrimSpace(path)
	if path == "" {
		return obj
	}
	cur := obj
	for _, k := range strings.Split(path, ".") {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil
		}
		cur = m[k]
	}
	return cur
}

func siteHTTPClient(s Site) (*http.Client, error) {
	timeout := time.Duration(s.Timeout) * time.Second
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	tr := &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: s.InsecureTLS}}
	addr := strings.TrimSpace(s.ProxyAddr)
	if s.Proxy != "" && s.Proxy != "direct" && addr != "" {
		if s.Proxy == "socks5" {
			d, err := xproxy.SOCKS5("tcp", addr, nil, xproxy.Direct)
			if err != nil {
				return nil, fmt.Errorf("SOCKS5 代理配置无效: %v", err)
			}
			tr.DialContext = func(ctx context.Context, network, a string) (net.Conn, error) {
				return d.Dial(network, a)
			}
			tr.Proxy = nil
		} else {
			u, err := url.Parse(addr)
			if err != nil || u.Scheme == "" {
				u, err = url.Parse("http://" + addr)
			}
			if err != nil {
				return nil, fmt.Errorf("HTTP 代理地址无效: %v", err)
			}
			tr.Proxy = http.ProxyURL(u)
		}
	}
	return &http.Client{Timeout: timeout, Transport: tr}, nil
}

func applyAuthHeader(req *http.Request, s Site) {
	token := strings.TrimSpace(s.Token)
	switch s.Auth {
	case "bearer":
		req.Header.Set("Authorization", "Bearer "+token)
	case "cookie":
		req.Header.Set("Cookie", token)
	case "header":
		name := strings.TrimSpace(s.HeaderName)
		if name == "" {
			name = "x-api-key"
		}
		req.Header.Set(name, token)
	}
}

func withQueryAuth(s Site, rawURL string) string {
	if s.Auth != "query" {
		return rawURL
	}
	sep := "?"
	if strings.Contains(rawURL, "?") {
		sep = "&"
	}
	return rawURL + sep + "passkey=" + url.QueryEscape(strings.TrimSpace(s.Token))
}

func isThrottledStatus(s Site, code int) bool {
	for _, p := range strings.Split(s.ThrottleHTTP, ",") {
		if n, err := strconv.Atoi(strings.TrimSpace(p)); err == nil && n == code {
			return true
		}
	}
	return code == 429
}

func matchKeywords(s Site, body []byte) string {
	if strings.TrimSpace(s.ThrottleKw) == "" {
		return ""
	}
	low := strings.ToLower(string(body))
	for _, kw := range strings.Split(s.ThrottleKw, ",") {
		kw = strings.TrimSpace(kw)
		if kw != "" && strings.Contains(low, strings.ToLower(kw)) {
			return kw
		}
	}
	return ""
}

// querySite 按站点接口模式分派：nexus/hdwing 为内置标准协议，custom 为完全自定义。
func querySite(ctx context.Context, s Site, hash string) (*queryResult, error) {
	switch strings.ToLower(strings.TrimSpace(s.Mode)) {
	case "nexus", "hdwing":
		return queryBuiltin(ctx, s, hash)
	default:
		return queryCustom(ctx, s, hash)
	}
}

// siteBaseURL 从完整 API 地址推导站点根地址，用于拼接 download.php。
func siteBaseURL(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		return strings.TrimRight(rawURL, "/")
	}
	return u.Scheme + "://" + u.Host
}

// queryBuiltin 处理标准 NexusPHP pieces-hash 接口与 HDWing 接口。
// nexus:  POST {api} {"passkey":"<token>","pieces_hash":["<hash>"]}
//
//	resp {"data":{"<hash>":<torrent_id>}}  →  {base}/download.php?id=<id>&passkey=<token>
//
// hdwing: POST {api} {"pieces_hash":["<hash>"],"return_download_url":true}, Bearer token
//
//	resp {"ret":0,"data":{"DATA":{"torrent_id":..,"download_url":..}}}
func queryBuiltin(ctx context.Context, s Site, hash string) (*queryResult, error) {
	mode := strings.ToLower(strings.TrimSpace(s.Mode))
	token := strings.TrimSpace(s.Token)
	hc, err := siteHTTPClient(s)
	if err != nil {
		return nil, err
	}

	var bodyStr string
	switch mode {
	case "nexus":
		bodyBytes, _ := json.Marshal(map[string]any{"passkey": token, "pieces_hash": []string{hash}})
		bodyStr = string(bodyBytes)
	case "hdwing":
		bodyBytes, _ := json.Marshal(map[string]any{"pieces_hash": []string{hash}, "return_download_url": true})
		bodyStr = string(bodyBytes)
	}

	req, err := http.NewRequestWithContext(ctx, "POST", s.URL, strings.NewReader(bodyStr))
	if err != nil {
		return nil, fmt.Errorf("请求地址无效: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", siteUserAgent)
	if mode == "hdwing" {
		req.Header.Set("Authorization", "Bearer "+token)
	}

	resp, err := hc.Do(req)
	if err != nil {
		return nil, fmt.Errorf("请求失败: %v", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, fmt.Errorf("读取响应失败: %v", err)
	}
	if isThrottledStatus(s, resp.StatusCode) {
		return nil, errThrottled
	}
	if kw := matchKeywords(s, body); kw != "" {
		return nil, fmt.Errorf("%w: 响应包含关键词「%s」", errThrottled, kw)
	}
	if resp.StatusCode >= 500 {
		return nil, fmt.Errorf("站点返回 HTTP %d", resp.StatusCode)
	}
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("站点返回 HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body[:min(len(body), 160)])))
	}

	if mode == "hdwing" {
		var parsed struct {
			Ret  any `json:"ret"`
			Data struct {
				DATA struct {
					TorrentID   any    `json:"torrent_id"`
					DownloadURL string `json:"download_url"`
				} `json:"DATA"`
			} `json:"data"`
		}
		if err := json.Unmarshal(body, &parsed); err != nil {
			return nil, fmt.Errorf("响应不是有效 JSON（HTTP %d）", resp.StatusCode)
		}
		if fmt.Sprint(parsed.Ret) != "0" {
			return nil, nil // 未命中或业务失败
		}
		if parsed.Data.DATA.DownloadURL == "" {
			return nil, nil
		}
		return &queryResult{TorrentID: fmt.Sprint(parsed.Data.DATA.TorrentID), DownloadURL: parsed.Data.DATA.DownloadURL}, nil
	}

	// nexus: data 为 hash -> torrent_id 的动态映射
	var parsed struct {
		Data map[string]json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, fmt.Errorf("响应不是有效 JSON（HTTP %d）", resp.StatusCode)
	}
	raw, ok := parsed.Data[hash]
	if !ok || len(raw) == 0 {
		return nil, nil // 该 hash 未命中
	}
	var torrentID any
	if err := json.Unmarshal(raw, &torrentID); err != nil {
		return nil, errors.New("命中记录的种子 ID 格式异常")
	}
	id := fmt.Sprint(torrentID)
	base := siteBaseURL(s.URL)
	downloadURL := base + "/download.php?id=" + url.QueryEscape(id) + "&passkey=" + url.QueryEscape(token)
	return &queryResult{TorrentID: id, DownloadURL: downloadURL}, nil
}

func queryCustom(ctx context.Context, s Site, hash string) (*queryResult, error) {
	if strings.TrimSpace(s.URL) == "" {
		return nil, errors.New("站点未配置请求地址")
	}
	hc, err := siteHTTPClient(s)
	if err != nil {
		return nil, err
	}
	method := strings.ToUpper(strings.TrimSpace(s.Method))
	if method == "" {
		method = "POST"
	}
	bodyStr := strings.ReplaceAll(s.Body, "{pieces_hash}", hash)
	var rd io.Reader
	if method == "POST" && strings.TrimSpace(bodyStr) != "" {
		rd = strings.NewReader(bodyStr)
	}
	rawURL := withQueryAuth(s, s.URL)
	req, err := http.NewRequestWithContext(ctx, method, rawURL, rd)
	if err != nil {
		return nil, fmt.Errorf("请求地址无效: %v", err)
	}
	applyAuthHeader(req, s)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", siteUserAgent)
	resp, err := hc.Do(req)
	if err != nil {
		return nil, fmt.Errorf("请求失败: %v", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, fmt.Errorf("读取响应失败: %v", err)
	}
	if isThrottledStatus(s, resp.StatusCode) {
		return nil, errThrottled
	}
	if kw := matchKeywords(s, body); kw != "" {
		return nil, fmt.Errorf("%w: 响应包含关键词「%s」", errThrottled, kw)
	}
	if resp.StatusCode >= 500 {
		return nil, fmt.Errorf("站点返回 HTTP %d", resp.StatusCode)
	}
	var parsed any
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, fmt.Errorf("响应不是有效 JSON（HTTP %d）", resp.StatusCode)
	}
	okRaw := getPath(parsed, s.OkField)
	okWant := strings.TrimSpace(s.OkValue)
	ok := fmt.Sprint(okRaw) == okWant
	if f, isF := okRaw.(float64); isF {
		ok = strconv.FormatFloat(f, 'f', -1, 64) == okWant
	}
	if !ok {
		if b, isB := okRaw.(bool); isB {
			ok = strconv.FormatBool(b) == strings.ToLower(okWant)
		}
	}
	if !ok {
		return nil, nil // 合法响应但未命中
	}
	var data any = parsed
	if strings.TrimSpace(s.DataPath) != "" {
		data = getPath(parsed, s.DataPath)
	}
	if data == nil {
		return nil, errors.New("成功响应中找不到数据节点 " + s.DataPath)
	}
	res := &queryResult{}
	if v := getPath(data, s.IDField); v != nil {
		res.TorrentID = fmt.Sprint(v)
	}
	if v := getPath(data, s.URLField); v != nil {
		res.DownloadURL = fmt.Sprint(v)
	}
	if res.DownloadURL == "" {
		return nil, errors.New("成功响应中缺少下载地址 " + s.URLField)
	}
	if u, err := url.Parse(res.DownloadURL); err == nil && !u.IsAbs() {
		if base, err2 := url.Parse(s.URL); err2 == nil {
			res.DownloadURL = base.ResolveReference(u).String()
		}
	}
	return res, nil
}

func downloadTorrent(ctx context.Context, s Site, downloadURL string) ([]byte, error) {
	hc, err := siteHTTPClient(s)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, "GET", downloadURL, nil)
	if err != nil {
		return nil, fmt.Errorf("下载地址无效: %v", err)
	}
	req.Header.Set("User-Agent", siteUserAgent)
	applyAuthHeader(req, s)
	resp, err := hc.Do(req)
	if err != nil {
		return nil, fmt.Errorf("下载种子失败: %v", err)
	}
	defer resp.Body.Close()
	if isThrottledStatus(s, resp.StatusCode) {
		return nil, errThrottled
	}
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("下载种子失败: HTTP %d", resp.StatusCode)
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if err != nil {
		return nil, fmt.Errorf("下载种子失败: %v", err)
	}
	if kw := matchKeywords(s, b); kw != "" {
		return nil, fmt.Errorf("%w: 下载响应包含关键词「%s」", errThrottled, kw)
	}
	if len(b) < 20 || b[0] != 'd' {
		return nil, errors.New("下载内容不是有效种子（可能需要配置 Cookie 鉴权）")
	}
	return b, nil
}
