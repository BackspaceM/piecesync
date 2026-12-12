package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

type RemoteTorrent struct {
	Hash        string
	Name        string
	Size        int64
	Progress    float64
	SavePath    string
	ContentPath string
	Category    string
	State       string
	AddedOn     int64
}

type AddOpts struct {
	SavePath   string
	Category   string
	Tags       string
	Paused     bool
	SkipCheck  bool
	Sequential bool
}

type Downloader interface {
	Test(ctx context.Context) (version, api string, err error)
	List(ctx context.Context) ([]RemoteTorrent, error)
	TorrentFile(ctx context.Context, hash string) ([]byte, error)
	// Add 注入种子。返回 (added, err)：added=true 表示本次真正新增；
	// added=false, err=nil 表示种子已存在于下载器（重复注入被忽略），不应算作新命中。
	Add(ctx context.Context, torrent []byte, opts AddOpts) (added bool, err error)
}

var errUnsupported = errors.New("该下载器暂未支持自动辅种，请改用 qBittorrent / Transmission / Deluge")

// canExport 判断下载器能否获取原始 .torrent（计算 pieces-hash 的前提）
func canExport(c Client) bool {
	// qBittorrent 与 Deluge 的 API 都能直接导出 .torrent
	if c.Type == "qBittorrent" || c.Type == "Deluge" {
		return true
	}
	// Transmission RPC 不提供导出；其他类型只能读取本地 torrents 目录
	return strings.TrimSpace(c.TorrentsDir) != ""
}

func countTorrentFiles(dir string) (int, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(strings.ToLower(e.Name()), ".torrent") {
			n++
		}
	}
	return n, nil
}

// torrentFileFromDir 按 infohash 从 torrents 目录读取 .torrent 文件
func torrentFileFromDir(dir, hash string) ([]byte, error) {
	if strings.TrimSpace(dir) == "" {
		return nil, errors.New("未配置种子目录")
	}
	hash = strings.ToLower(strings.TrimSpace(hash))
	for _, cand := range []string{hash + ".torrent", strings.ToUpper(hash) + ".torrent"} {
		if b, err := os.ReadFile(filepath.Join(dir, cand)); err == nil {
			return b, nil
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("读取种子目录失败：%v", err)
	}
	for _, e := range entries {
		if !e.IsDir() && strings.TrimSuffix(strings.ToLower(e.Name()), ".torrent") == hash {
			return os.ReadFile(filepath.Join(dir, e.Name()))
		}
	}
	short := hash
	if len(short) > 10 {
		short = short[:10]
	}
	return nil, fmt.Errorf("种子目录中找不到 %s….torrent", short)
}

func normalizeBase(raw, typ string) string {
	base := strings.TrimSpace(raw)
	if base == "" {
		return ""
	}
	if !strings.Contains(base, "://") {
		base = "http://" + base
	}
	base = strings.TrimRight(base, "/")
	lower := strings.ToLower(base)
	switch typ {
	case "qBittorrent":
		if strings.HasSuffix(lower, "/api/v2") {
			base = base[:len(base)-len("/api/v2")]
		}
	case "Transmission":
		for _, suf := range []string{"/transmission/rpc", "/transmission/web", "/transmission"} {
			if strings.HasSuffix(lower, suf) {
				base = base[:len(base)-len(suf)]
				break
			}
		}
	case "Deluge":
		if strings.HasSuffix(lower, "/json") {
			base = base[:len(base)-len("/json")]
		}
	}
	return strings.TrimRight(base, "/")
}

func newDownloader(c Client) (Downloader, error) {
	base := normalizeBase(c.URL, c.Type)
	if base == "" {
		return nil, errors.New("未填写下载器地址")
	}
	u, err := url.Parse(base)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("下载器地址无效: %s", c.URL)
	}
	switch c.Type {
	case "qBittorrent":
		return newQB(base, c.User, c.Pass, strings.TrimSpace(c.TorrentsDir), c.InsecureTLS), nil
	case "Transmission":
		return newTR(base, c.User, c.Pass, strings.TrimSpace(c.TorrentsDir), c.InsecureTLS), nil
	case "Deluge":
		return newDeluge(base, c.User, c.Pass, strings.TrimSpace(c.TorrentsDir), c.InsecureTLS), nil
	default:
		return nil, errUnsupported
	}
}

func dlHTTPClient(timeout time.Duration, jar http.CookieJar, insecure bool) *http.Client {
	tr := &http.Transport{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: insecure},
		Proxy:           nil,
	}
	return &http.Client{Timeout: timeout, Transport: tr, Jar: jar}
}

/* ---------- qBittorrent ---------- */
type qbClient struct {
	base string
	user string
	pass string
	dir  string
	hc   *http.Client
	mu   sync.Mutex
	ok   bool
}

func newQB(base, user, pass, dir string, insecure bool) *qbClient {
	jar, _ := cookiejar.New(nil)
	return &qbClient{base: base, user: user, pass: pass, dir: dir, hc: dlHTTPClient(20*time.Second, jar, insecure)}
}

func (q *qbClient) login(ctx context.Context) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.ok {
		return nil
	}
	form := url.Values{"username": {q.user}, "password": {q.pass}}
	req, err := http.NewRequestWithContext(ctx, "POST", q.base+"/api/v2/auth/login", strings.NewReader(form.Encode()))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Referer", q.base)
	resp, err := q.hc.Do(req)
	if err != nil {
		return fmt.Errorf("无法连接 qBittorrent: %v", err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
	body := strings.TrimSpace(string(b))
	if resp.StatusCode == 403 {
		return errors.New("qBittorrent 拒绝登录，可能触发了 IP 封禁")
	}
	// 4.x 返回 200 "Ok."；5.x 返回 204 并通过 Set-Cookie 下发 QBT_SID_<port>
	if resp.StatusCode == 204 || (resp.StatusCode == 200 && body == "Ok.") {
		q.ok = true
		return nil
	}
	if resp.StatusCode == 401 || strings.Contains(strings.ToLower(body), "fails") {
		return errors.New("qBittorrent 用户名或密码错误")
	}
	return fmt.Errorf("qBittorrent 登录失败（HTTP %d）", resp.StatusCode)
}

func (q *qbClient) get(ctx context.Context, path string) ([]byte, error) {
	if err := q.login(ctx); err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, "GET", q.base+path, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Referer", q.base)
	resp, err := q.hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == 403 || resp.StatusCode == 401 {
		q.mu.Lock()
		q.ok = false
		q.mu.Unlock()
		return nil, errors.New("qBittorrent 认证失效，将自动重新登录")
	}
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("qBittorrent 返回 HTTP %d", resp.StatusCode)
	}
	return io.ReadAll(io.LimitReader(resp.Body, 64<<20))
}

func (q *qbClient) Test(ctx context.Context) (string, string, error) {
	b, err := q.get(ctx, "/api/v2/app/version")
	if err != nil {
		return "", "", err
	}
	api := "Web API v2"
	if q.dir != "" {
		n, err := countTorrentFiles(q.dir)
		if err != nil {
			return "", "", fmt.Errorf("API 可达，但种子目录不可读：%v", err)
		}
		api += fmt.Sprintf(" · 目录 %d 个种子", n)
	}
	return strings.TrimSpace(string(b)), api, nil
}

func (q *qbClient) List(ctx context.Context) ([]RemoteTorrent, error) {
	b, err := q.get(ctx, "/api/v2/torrents/info")
	if err != nil {
		return nil, err
	}
	var raw []struct {
		Hash        string  `json:"hash"`
		Name        string  `json:"name"`
		Size        int64   `json:"size"`
		Progress    float64 `json:"progress"`
		SavePath    string  `json:"save_path"`
		ContentPath string  `json:"content_path"`
		Category    string  `json:"category"`
		State       string  `json:"state"`
		AddedOn     int64   `json:"added_on"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		return nil, fmt.Errorf("解析 qBittorrent 列表失败: %v", err)
	}
	out := make([]RemoteTorrent, 0, len(raw))
	for _, t := range raw {
		out = append(out, RemoteTorrent{
			Hash: strings.ToLower(t.Hash), Name: t.Name, Size: t.Size, Progress: t.Progress,
			SavePath: t.SavePath, ContentPath: t.ContentPath, Category: t.Category, State: t.State, AddedOn: t.AddedOn,
		})
	}
	return out, nil
}

func (q *qbClient) TorrentFile(ctx context.Context, hash string) ([]byte, error) {
	b, err := q.get(ctx, "/api/v2/torrents/export?hash="+url.QueryEscape(hash))
	if err == nil && len(b) > 0 {
		return b, nil
	}
	if q.dir != "" {
		if fb, derr := torrentFileFromDir(q.dir, hash); derr == nil {
			return fb, nil
		}
	}
	if err != nil {
		return nil, err
	}
	return nil, errors.New("qBittorrent 导出种子为空")
}

func (q *qbClient) Add(ctx context.Context, torrent []byte, o AddOpts) (bool, error) {
	info, err := parseTorrent(torrent)
	if err != nil {
		return false, err
	}
	// qBittorrent 对已存在的种子仍返回 200 Ok.，必须事前按 infohash 精确判断，避免虚报"新增"。
	if existing, e := q.get(ctx, "/api/v2/torrents/info?hashes="+url.QueryEscape(info.InfoHash)); e == nil {
		var arr []struct {
			Hash string `json:"hash"`
		}
		if json.Unmarshal(existing, &arr) == nil && len(arr) > 0 {
			return false, nil
		}
	}
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	fw, err := mw.CreateFormFile("torrents", "crossseed.torrent")
	if err != nil {
		return false, err
	}
	fw.Write(torrent)
	fields := map[string]string{
		"savepath":           o.SavePath,
		"category":           o.Category,
		"tags":               o.Tags,
		"skip_checking":      strconv.FormatBool(o.SkipCheck),
		"autoTMM":            "false",
		"paused":             strconv.FormatBool(o.Paused),
		"stopped":            strconv.FormatBool(o.Paused),
		"sequentialDownload": strconv.FormatBool(o.Sequential),
	}
	for k, v := range fields {
		if (k == "category" || k == "tags") && v == "" {
			continue
		}
		mw.WriteField(k, v)
	}
	mw.Close()
	req, err := http.NewRequestWithContext(ctx, "POST", q.base+"/api/v2/torrents/add", &buf)
	if err != nil {
		return false, err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.Header.Set("Referer", q.base)
	resp, err := q.hc.Do(req)
	if err != nil {
		return false, fmt.Errorf("添加种子失败: %v", err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
	if resp.StatusCode == 401 || resp.StatusCode == 403 {
		q.mu.Lock()
		q.ok = false
		q.mu.Unlock()
		return false, errors.New("qBittorrent 认证失效，请重试")
	}
	if resp.StatusCode == 415 {
		return false, errors.New("添加被拒绝：站点种子文件无效")
	}
	if resp.StatusCode >= 400 || strings.Contains(string(b), "Fails") {
		return false, fmt.Errorf("添加被拒绝: %s", strings.TrimSpace(string(b)))
	}
	return true, nil
}

/* ---------- Transmission ---------- */
type trClient struct {
	base string
	user string
	pass string
	dir  string
	hc   *http.Client
	sid  string
	mu   sync.Mutex
}

func newTR(base, user, pass, dir string, insecure bool) *trClient {
	return &trClient{base: base, user: user, pass: pass, dir: dir, hc: dlHTTPClient(20*time.Second, nil, insecure)}
}

func (t *trClient) rpc(ctx context.Context, method string, args any, out any) error {
	body, _ := json.Marshal(map[string]any{"method": method, "arguments": args})
	for attempt := 0; attempt < 2; attempt++ {
		req, err := http.NewRequestWithContext(ctx, "POST", strings.TrimRight(t.base, "/")+"/transmission/rpc", bytes.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		if t.user != "" || t.pass != "" {
			req.SetBasicAuth(t.user, t.pass)
		}
		t.mu.Lock()
		if t.sid != "" {
			req.Header.Set("X-Transmission-Session-Id", t.sid)
		}
		t.mu.Unlock()
		resp, err := t.hc.Do(req)
		if err != nil {
			return fmt.Errorf("无法连接 Transmission: %v", err)
		}
		if resp.StatusCode == 409 {
			sid := resp.Header.Get("X-Transmission-Session-Id")
			resp.Body.Close()
			if sid == "" {
				return errors.New("Transmission 未返回会话 ID")
			}
			t.mu.Lock()
			t.sid = sid
			t.mu.Unlock()
			continue
		}
		if resp.StatusCode == 401 {
			resp.Body.Close()
			return errors.New("Transmission 用户名或密码错误")
		}
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
		resp.Body.Close()
		if resp.StatusCode >= 400 {
			return fmt.Errorf("Transmission 返回 HTTP %d", resp.StatusCode)
		}
		var wrap struct {
			Result  string          `json:"result"`
			Args    json.RawMessage `json:"arguments"`
			Success bool            `json:"success"`
		}
		if err := json.Unmarshal(b, &wrap); err != nil {
			return fmt.Errorf("解析 Transmission 响应失败: %v", err)
		}
		if wrap.Result != "" && wrap.Result != "success" {
			return errors.New("Transmission: " + wrap.Result)
		}
		if out != nil && len(wrap.Args) > 0 {
			return json.Unmarshal(wrap.Args, out)
		}
		return nil
	}
	return errors.New("Transmission 会话协商失败")
}

func (t *trClient) Test(ctx context.Context) (string, string, error) {
	var out struct {
		Version    string `json:"version"`
		RPCVersion int    `json:"rpc-version"`
	}
	if err := t.rpc(ctx, "session-get", nil, &out); err != nil {
		return "", "", err
	}
	api := "RPC"
	if out.RPCVersion > 0 {
		api = fmt.Sprintf("RPC v%d", out.RPCVersion)
	}
	if t.dir != "" {
		n, err := countTorrentFiles(t.dir)
		if err != nil {
			return "", "", fmt.Errorf("RPC 可达，但种子目录不可读：%v", err)
		}
		api += fmt.Sprintf(" · 目录 %d 个种子", n)
	}
	return out.Version, api, nil
}

func (t *trClient) List(ctx context.Context) ([]RemoteTorrent, error) {
	var out struct {
		Torrents []struct {
			Name      string   `json:"name"`
			Hash      string   `json:"hashString"`
			Size      int64    `json:"totalSize"`
			Percent   float64  `json:"percentDone"`
			Dir       string   `json:"downloadDir"`
			State     int      `json:"status"`
			AddedDate int64    `json:"addedDate"`
			Labels    []string `json:"labels"`
			Error     int      `json:"error"`
		} `json:"torrents"`
	}
	if err := t.rpc(ctx, "torrent-get", map[string]any{
		"fields": []string{"name", "hashString", "totalSize", "percentDone", "downloadDir", "status", "addedDate", "labels", "error"},
	}, &out); err != nil {
		return nil, err
	}
	states := map[int]string{0: "stopped", 1: "check-wait", 2: "checking", 3: "download-wait", 4: "downloading", 5: "download-wait", 6: "seeding"}
	res := make([]RemoteTorrent, 0, len(out.Torrents))
	for _, tr := range out.Torrents {
		st, ok := states[tr.State]
		if !ok {
			st = "unknown"
		}
		if tr.Error != 0 {
			st = "error"
		}
		res = append(res, RemoteTorrent{
			Hash: strings.ToLower(tr.Hash), Name: tr.Name, Size: tr.Size, Progress: tr.Percent,
			SavePath: tr.Dir, Category: strings.Join(tr.Labels, ","), State: st, AddedOn: tr.AddedDate,
		})
	}
	return res, nil
}

func (t *trClient) TorrentFile(ctx context.Context, hash string) ([]byte, error) {
	if t.dir == "" {
		return nil, errors.New("Transmission 的 RPC 不提供 .torrent 导出；请在该下载器设置中填写种子目录（torrents）")
	}
	return torrentFileFromDir(t.dir, hash)
}

func (t *trClient) Add(ctx context.Context, torrent []byte, o AddOpts) (bool, error) {
	args := map[string]any{
		"metainfo": base64.StdEncoding.EncodeToString(torrent),
		"paused":   o.Paused,
	}
	if o.SavePath != "" {
		args["download-dir"] = o.SavePath
	}
	if o.Tags != "" {
		args["labels"] = strings.Split(o.Tags, ",")
	}
	var out struct {
		TorrentAdded struct {
			ID int `json:"id"`
		} `json:"torrent-added"`
		TorrentDuplicate struct {
			ID int `json:"id"`
		} `json:"torrent-duplicate"`
	}
	if err := t.rpc(ctx, "torrent-add", args, &out); err != nil {
		return false, err
	}
	// Transmission 对已存在的种子返回 torrent-duplicate，不算新增。
	if out.TorrentAdded.ID == 0 {
		return false, nil
	}
	return true, nil
}

/* ---------- Deluge ---------- */
// Deluge Web UI 使用 JSON-RPC：POST /json，登录通过 cookie 保持会话。
type delugeClient struct {
	base  string
	pass  string
	dir   string
	hc    *http.Client
	mu    sync.Mutex
	ok    bool
	reqID int
}

func newDeluge(base, user, pass, dir string, insecure bool) *delugeClient {
	jar, _ := cookiejar.New(nil)
	return &delugeClient{base: base, pass: pass, dir: dir, hc: dlHTTPClient(20*time.Second, jar, insecure)}
}

// rpc 调用 Deluge JSON-RPC。登录态失效时自动重新登录并重试一次。
func (d *delugeClient) rpc(ctx context.Context, method string, params []any, out any) error {
	call := func() ([]byte, int, error) {
		d.mu.Lock()
		d.reqID++
		id := d.reqID
		d.mu.Unlock()
		body, _ := json.Marshal(map[string]any{"method": method, "params": params, "id": id})
		req, err := http.NewRequestWithContext(ctx, "POST", d.base+"/json", bytes.NewReader(body))
		if err != nil {
			return nil, 0, err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := d.hc.Do(req)
		if err != nil {
			return nil, 0, fmt.Errorf("无法连接 Deluge: %v", err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
		return b, resp.StatusCode, nil
	}

	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		if method != "auth.login" && method != "daemon.get_version" {
			d.mu.Lock()
			logged := d.ok
			d.mu.Unlock()
			if !logged {
				if err := d.login(ctx); err != nil {
					return err
				}
			}
		}
		b, status, err := call()
		if err != nil {
			return err
		}
		if status >= 400 {
			return fmt.Errorf("Deluge 返回 HTTP %d", status)
		}
		var res struct {
			Result json.RawMessage `json:"result"`
			Error  json.RawMessage `json:"error"`
		}
		if err := json.Unmarshal(b, &res); err != nil {
			return fmt.Errorf("解析 Deluge 响应失败: %v", err)
		}
		if len(res.Error) > 0 && string(res.Error) != "null" {
			// 会话失效：_session_id 未在请求中传递或已过期，重新登录
			if strings.Contains(string(res.Error), "not logged in") || strings.Contains(string(res.Error), "Unauthorized") {
				d.mu.Lock()
				d.ok = false
				d.mu.Unlock()
				lastErr = errors.New("Deluge 会话失效，正在重新登录")
				continue
			}
			return fmt.Errorf("Deluge: %s", strings.TrimSpace(string(res.Error)))
		}
		if out != nil && len(res.Result) > 0 && string(res.Result) != "null" {
			if err := json.Unmarshal(res.Result, out); err != nil {
				return fmt.Errorf("解析 Deluge 结果失败: %v", err)
			}
		}
		return nil
	}
	if lastErr != nil {
		return lastErr
	}
	return errors.New("Deluge 会话协商失败")
}

func (d *delugeClient) login(ctx context.Context) error {
	d.mu.Lock()
	if d.ok {
		d.mu.Unlock()
		return nil
	}
	d.reqID++
	id := d.reqID
	d.mu.Unlock()
	body, _ := json.Marshal(map[string]any{"method": "auth.login", "params": []any{d.pass}, "id": id})
	req, err := http.NewRequestWithContext(ctx, "POST", d.base+"/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := d.hc.Do(req)
	if err != nil {
		return fmt.Errorf("无法连接 Deluge: %v", err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	var res struct {
		Result bool            `json:"result"`
		Error  json.RawMessage `json:"error"`
	}
	if err := json.Unmarshal(b, &res); err != nil {
		return fmt.Errorf("解析 Deluge 登录响应失败: %v", err)
	}
	if !res.Result || (len(res.Error) > 0 && string(res.Error) != "null") {
		return errors.New("Deluge 密码错误或登录失败")
	}
	d.mu.Lock()
	d.ok = true
	d.mu.Unlock()
	return nil
}

func (d *delugeClient) Test(ctx context.Context) (string, string, error) {
	var version string
	if err := d.rpc(ctx, "daemon.get_version", []any{}, &version); err != nil {
		return "", "", err
	}
	api := "Web API (JSON-RPC)"
	if d.dir != "" {
		n, err := countTorrentFiles(d.dir)
		if err != nil {
			return "", "", fmt.Errorf("API 可达，但种子目录不可读：%v", err)
		}
		api += fmt.Sprintf(" · 目录 %d 个种子", n)
	}
	return version, api, nil
}

func (d *delugeClient) List(ctx context.Context) ([]RemoteTorrent, error) {
	fields := []string{"name", "hash", "total_size", "progress", "save_path", "state", "time_added", "label", "total_done"}
	var raw map[string]struct {
		Name      string  `json:"name"`
		Hash      string  `json:"hash"`
		Size      int64   `json:"total_size"`
		Progress  float64 `json:"progress"`
		SavePath  string  `json:"save_path"`
		State     string  `json:"state"`
		AddedOn   int64   `json:"time_added"`
		Label     string  `json:"label"`
		Completed int64   `json:"total_done"`
	}
	if err := d.rpc(ctx, "core.get_torrents_status", []any{map[string]any{}, fields}, &raw); err != nil {
		return nil, err
	}
	out := make([]RemoteTorrent, 0, len(raw))
	for _, t := range raw {
		prog := t.Progress
		if prog <= 0 && t.Size > 0 {
			prog = float64(t.Completed) / float64(t.Size)
		}
		out = append(out, RemoteTorrent{
			Hash: strings.ToLower(t.Hash), Name: t.Name, Size: t.Size, Progress: prog,
			SavePath: t.SavePath, ContentPath: t.SavePath, Category: t.Label, State: t.State, AddedOn: t.AddedOn,
		})
	}
	return out, nil
}

func (d *delugeClient) TorrentFile(ctx context.Context, hash string) ([]byte, error) {
	var res struct {
		Filename string `json:"filename"`
		Filedump string `json:"filedump"`
	}
	// Deluge 以 torrent_id（即 infohash）导出，filedump 为 base64
	if err := d.rpc(ctx, "core.get_torrent_file", []any{hash, true}, &res); err == nil && res.Filedump != "" {
		if b, derr := base64.StdEncoding.DecodeString(res.Filedump); derr == nil && len(b) > 0 {
			return b, nil
		}
	}
	if d.dir != "" {
		if b, derr := torrentFileFromDir(d.dir, hash); derr == nil {
			return b, nil
		}
	}
	return nil, errors.New("Deluge 导出种子失败，可在设置中填写本地种子目录作为兜底")
}

func (d *delugeClient) Add(ctx context.Context, torrent []byte, o AddOpts) (bool, error) {
	info, err := parseTorrent(torrent)
	if err != nil {
		return false, err
	}
	// Deluge 重复添加会返回已有 ID，事前按 infohash 精确判断是否已存在。
	var existing map[string]any
	filter := map[string]any{"hash": info.InfoHash}
	if e := d.rpc(ctx, "core.get_torrents_status", []any{filter, []string{"hash"}}, &existing); e == nil && len(existing) > 0 {
		return false, nil
	}
	opts := map[string]any{
		"paused":    o.Paused,
		"save_path": o.SavePath,
	}
	if o.SkipCheck {
		opts["seed_mode"] = true
	}
	if o.Sequential {
		opts["sequential_download"] = true
	}
	if o.Category != "" {
		opts["label"] = o.Category
	}
	params := []any{"crossseed.torrent", base64.StdEncoding.EncodeToString(torrent), opts}
	var id string
	if err := d.rpc(ctx, "core.add_torrent_file", params, &id); err != nil {
		return false, err
	}
	return true, nil
}
