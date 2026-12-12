package main

import (
	"encoding/json"
	"strings"
	"sync"
)

/* ---------- site ---------- */
const maskedSecret = "••••••••"

func maskSites(list []Site, mask bool) []Site {
	if !mask {
		return list
	}
	out := make([]Site, len(list))
	copy(out, list)
	for i := range out {
		if out[i].Token != "" {
			out[i].Token = maskedSecret
		}
	}
	return out
}

func maskClients(list []Client, mask bool) []Client {
	if !mask {
		return list
	}
	out := make([]Client, len(list))
	copy(out, list)
	for i := range out {
		if out[i].Pass != "" {
			out[i].Pass = maskedSecret
		}
	}
	return out
}

// maskStrategySecrets 脱敏通知凭据，viewer 角色不得看到明文 token。
func maskStrategySecrets(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	n, ok := out["notify"].(map[string]any)
	if !ok {
		return out
	}
	nc := make(map[string]any, len(n))
	for k, v := range n {
		nc[k] = v
	}
	for _, key := range []string{"telegramToken", "barkKey", "webhookUrl", "proxy"} {
		if s, ok := nc[key].(string); ok && s != "" {
			nc[key] = maskedSecret
		}
	}
	out["notify"] = nc
	return out
}

type SiteStats struct {
	Req       int `json:"req"`
	Hit       int `json:"hit"`
	Miss      int `json:"miss"`
	Throttled int `json:"throttled"`
}

type QueueOverride struct {
	Rate  float64 `json:"rate"`
	Conc  int     `json:"conc"`
	Burst int     `json:"burst"`
	BBase float64 `json:"bbase"`
	BMax  float64 `json:"bmax"`
}

type Site struct {
	ID           string         `json:"id"`
	Name         string         `json:"name"`
	Color        string         `json:"color"`
	Enabled      bool           `json:"enabled"`
	Mode         string         `json:"mode,omitempty"` // nexus=标准NexusPHP（默认）/ hdwing / custom=完全自定义
	URL          string         `json:"url"`
	Method       string         `json:"method"`
	Auth         string         `json:"auth"`
	Token        string         `json:"token"`
	HeaderName   string         `json:"headerName"`
	Body         string         `json:"body"`
	Sample       string         `json:"sample"`
	OkField      string         `json:"okField"`
	OkValue      string         `json:"okValue"`
	DataPath     string         `json:"dataPath"`
	IDField      string         `json:"idField"`
	URLField     string         `json:"urlField"`
	ThrottleHTTP string         `json:"throttleHttp"`
	ThrottleKw   string         `json:"throttleKw"`
	Proxy        string         `json:"proxy"`
	ProxyAddr    string         `json:"proxyAddr"`
	InsecureTLS  bool           `json:"insecureTls,omitempty"` // 仅在自签证书站点勾选，默认校验证书
	Timeout      int            `json:"timeout"`
	HashQ        *QueueOverride `json:"hashQ,omitempty"`
	DLQ          *QueueOverride `json:"dlQ,omitempty"`
	Stats        SiteStats      `json:"stats"`
}

// queueCfg 返回站点生效的队列参数：站点独立值优先，未设置的项继承全局默认
func (s Site) queueCfg(kind string, base QueueCfg) QueueCfg {
	o := s.HashQ
	if kind == "dl" {
		o = s.DLQ
	}
	if o == nil {
		return base
	}
	if o.Rate > 0 {
		base.Rate = o.Rate
	}
	if o.Conc > 0 {
		base.Conc = o.Conc
	}
	if o.Burst > 0 {
		base.Burst = o.Burst
	}
	if o.BBase > 0 {
		base.BBase = o.BBase
	}
	if o.BMax > 0 {
		base.BMax = o.BMax
	}
	if base.BMax < base.BBase {
		base.BMax = base.BBase
	}
	return base
}

/* ---------- client ---------- */
type ClientStats struct {
	Req   int `json:"req"`
	Err   int `json:"err"`
	Ms    int `json:"ms"`
	Total int `json:"total"`
}

type Client struct {
	ID          string      `json:"id"`
	Name        string      `json:"name"`
	Type        string      `json:"type"` // qBittorrent / Transmission / Deluge
	URL         string      `json:"url"`
	User        string      `json:"user"`
	Pass        string      `json:"pass"`
	PathFrom    string      `json:"pathFrom"`
	PathTo      string      `json:"pathTo"`
	TorrentsDir string      `json:"torrentsDir,omitempty"`
	InsecureTLS bool        `json:"insecureTls,omitempty"` // 自签证书下载器勾选，默认校验证书
	SkipCheck   bool        `json:"skipCheck"`
	Paused      bool        `json:"paused"`
	AutoTMM     bool        `json:"autoTMM"`
	UpLimit     int         `json:"upLimit"`
	Sequential  bool        `json:"sequential"`
	Enabled     bool        `json:"enabled"`
	Connected   bool        `json:"connected"`
	Version     string      `json:"version"`
	API         string      `json:"api"`
	Latency     int         `json:"latency"`
	Stats       ClientStats `json:"stats"`
}

/* ---------- queues ---------- */
type QueueCfg struct {
	Rate  float64 `json:"rate"`  // 每分钟请求数
	Conc  int     `json:"conc"`  // 并发
	Burst int     `json:"burst"` // 突发
	BBase float64 `json:"bbase"` // 退避基数(秒)
	BMax  float64 `json:"bmax"`  // 退避上限(秒)
}

type QueuePair struct {
	Hash QueueCfg `json:"hash"`
	DL   QueueCfg `json:"dl"`
}

func defaultQueues() QueuePair {
	return QueuePair{
		Hash: QueueCfg{Rate: 60, Conc: 4, Burst: 10, BBase: 10, BMax: 300},
		DL:   QueueCfg{Rate: 20, Conc: 2, Burst: 5, BBase: 20, BMax: 600},
	}
}

/* ---------- strategy ---------- */
func defaultStrategy() map[string]any {
	b, _ := json.Marshal(map[string]any{
		"autoScan":     true,
		"scanCron":     "*/30 * * * *",
		"sourceClient": "",
		"onlyComplete": true,
		"minSize":      5,
		"exclude":      "sample\ntrailer\ntc\ncam",
		"categories":   "",
		"maxSites":     3,
		"autoRetry":    true,
		"retryCount":   3,
		"verifyMode":   "skip",
		"addPaused":    false,
		"categoryTpl":  "",
		"tagTpl":       "piecesync,{site}",
		"notify": map[string]any{
			"telegram": false, "bark": false, "webhook": false,
			"telegramToken": "", "barkKey": "", "webhookUrl": "", "proxy": "",
		},
		"notifyEvents": map[string]any{
			"hit": true, "done": true, "fail": true, "throttle": false, "scan": true,
		},
		"maskKeys": true,
		"timeout":  15,
	})
	var m map[string]any
	json.Unmarshal(b, &m)
	return m
}

/* ---------- store ---------- */
type Store struct {
	mu       sync.Mutex
	db       *DB
	cfgMu    sync.RWMutex
	sites    []Site
	clients  []Client
	strategy map[string]any
	queues   QueuePair
}

func newStore(db *DB) *Store {
	s := &Store{db: db, strategy: defaultStrategy(), queues: defaultQueues()}
	db.kvGet("sites", &s.sites)
	db.kvGet("clients", &s.clients)
	db.kvGet("queues", &s.queues)
	var st map[string]any
	if db.kvGet("strategy", &st) {
		s.strategy = deepMerge(defaultStrategy(), st)
		// 迁移：旧默认分类模板改为留空，不动用户自定义的值。
		if cat, ok := s.strategy["categoryTpl"].(string); ok && cat == "CrossSeed-{site}" {
			s.strategy["categoryTpl"] = ""
			db.kvSet("strategy", s.strategy)
		}
	}
	return s
}

func deepMerge(base, over map[string]any) map[string]any {
	out := base
	for k, v := range over {
		if bm, ok := out[k].(map[string]any); ok {
			if om, ok2 := v.(map[string]any); ok2 {
				out[k] = deepMerge(bm, om)
				continue
			}
		}
		out[k] = v
	}
	return out
}

func (s *Store) snapshotSites() []Site {
	s.cfgMu.RLock()
	defer s.cfgMu.RUnlock()
	cp := make([]Site, len(s.sites))
	copy(cp, s.sites)
	return cp
}

func (s *Store) snapshotClients() []Client {
	s.cfgMu.RLock()
	defer s.cfgMu.RUnlock()
	cp := make([]Client, len(s.clients))
	copy(cp, s.clients)
	return cp
}

func (s *Store) snapshotStrategy() map[string]any {
	s.cfgMu.RLock()
	defer s.cfgMu.RUnlock()
	b, _ := json.Marshal(s.strategy)
	var m map[string]any
	json.Unmarshal(b, &m)
	return m
}

func (s *Store) snapshotQueues() QueuePair {
	s.cfgMu.RLock()
	defer s.cfgMu.RUnlock()
	return s.queues
}

func (s *Store) setSites(v []Site) error {
	s.cfgMu.Lock()
	s.sites = v
	if err := s.db.kvSet("sites", v); err != nil {
		s.cfgMu.Unlock()
		return err
	}
	s.cfgMu.Unlock()
	return nil
}

func (s *Store) setClients(v []Client) error {
	s.cfgMu.Lock()
	s.clients = v
	if err := s.db.kvSet("clients", v); err != nil {
		s.cfgMu.Unlock()
		return err
	}
	s.cfgMu.Unlock()
	return nil
}

func (s *Store) setStrategy(v map[string]any) error {
	s.cfgMu.Lock()
	s.strategy = deepMerge(defaultStrategy(), v)
	if err := s.db.kvSet("strategy", s.strategy); err != nil {
		s.cfgMu.Unlock()
		return err
	}
	s.cfgMu.Unlock()
	return nil
}

func (s *Store) setQueues(q QueuePair) error {
	s.cfgMu.Lock()
	s.queues = q
	if err := s.db.kvSet("queues", q); err != nil {
		s.cfgMu.Unlock()
		return err
	}
	s.cfgMu.Unlock()
	return nil
}

func siteByID(list []Site, id string) (Site, bool) {
	for _, s := range list {
		if s.ID == id {
			return s, true
		}
	}
	return Site{}, false
}

func clientByID(list []Client, id string) (Client, bool) {
	for _, c := range list {
		if c.ID == id {
			return c, true
		}
	}
	return Client{}, false
}

func validRole(r string) bool { return r == "admin" || r == "operator" || r == "viewer" }

func str(v any, def string) string {
	if s, ok := v.(string); ok && s != "" {
		return s
	}
	return def
}

func num(v any, def float64) float64 {
	if f, ok := v.(float64); ok {
		return f
	}
	return def
}

func boolv(v any, def bool) bool {
	if b, ok := v.(bool); ok {
		return b
	}
	return def
}

var _ = strings.TrimSpace
