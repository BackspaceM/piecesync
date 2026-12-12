package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"html"
	"math"
	"net/http"
	"net/url"
	"path"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/proxy"
)

func esc(s string) string { return html.EscapeString(s) }

// recordError 把失败原因按「任务 + 站点 + 阶段」结构化存档，供任务详情逐条回看。
// stage：hash（读种/指纹）、query（站点查询）、dl（下载/注入）。
func (e *Engine) recordError(taskID int64, siteID, stage, msg string) {
	if taskID <= 0 {
		return
	}
	name := ""
	if t, err := e.db.taskByID(taskID); err == nil {
		name = t.Name
	}
	siteName := siteID
	if siteID != "" {
		if s, ok := siteByID(e.st.snapshotSites(), siteID); ok {
			siteName = s.Name
		}
	}
	e.db.logTaskError(taskID, name, siteID, siteName, stage, msg)
}

type queryJob struct {
	TaskID   int64
	SiteID   string
	Hash     string
	Attempt  int
	Throttle int
	Gen      int
}

type dlJob struct {
	TaskID    int64
	SiteID    string
	URL       string
	TorrentID string
	Attempt   int
	Throttle  int
	Gen       int
}

type QueueState struct {
	Tokens       float64
	BackoffUntil time.Time
	Strikes      int
	Processed    int
	Throttled    int
	Hits         int
	Miss         int
}

type Engine struct {
	mu      sync.Mutex
	db      *DB
	st      *Store
	running bool

	hashOrder []int64
	hashSet   map[int64]bool
	queries   []*queryJob
	dls       []*dlJob
	pend      map[int64]int
	claimed   map[int64]bool // 任务已命中并被某个 dlJob 独占，防止多站点并发命中重复注入
	gen       int

	activeHash  int
	activeQuery map[string]int
	activeDLOf  map[string]int
	qHash       map[string]*QueueState
	qDL         map[string]*QueueState
	lastRefill  time.Time

	cron     *CronSchedule
	nextScan time.Time
	scanning bool
	lastScan time.Time

	seriesHash, seriesDL, seriesEv [60]float64
	lastProcHash, lastProcDL       int
	evSinceSample                  int
	lastSample                     time.Time
	statsDirty                     bool
	lastFlush                      time.Time

	hc *http.Client
}

func newEngine(db *DB, st *Store) *Engine {
	e := &Engine{
		db: db, st: st, running: true,
		hashSet:     map[int64]bool{},
		pend:        map[int64]int{},
		claimed:     map[int64]bool{},
		activeQuery: map[string]int{},
		activeDLOf:  map[string]int{},
		qHash:       map[string]*QueueState{},
		qDL:         map[string]*QueueState{},
		lastRefill:  time.Now(),
		lastSample:  time.Now(),
		lastFlush:   time.Now(),
		hc:          &http.Client{Timeout: 12 * time.Second},
	}
	e.db.resetInterrupted()
	for _, t := range db.tasksList() {
		if t.Status == "hashing" {
			e.hashOrder = append(e.hashOrder, t.ID)
			e.hashSet[t.ID] = true
		}
	}
	e.reloadCronLocked()
	return e
}

func (e *Engine) Start() {
	go func() {
		tk := time.NewTicker(500 * time.Millisecond)
		defer tk.Stop()
		for range tk.C {
			e.tick()
		}
	}()
}

func (e *Engine) reloadCronLocked() {
	st := e.st.snapshotStrategy()
	expr := str(st["scanCron"], "*/30 * * * *")
	c, err := parseCron(expr)
	if err != nil {
		e.cron = nil
		e.nextScan = time.Time{}
		return
	}
	e.cron = c
	if boolv(st["autoScan"], true) {
		e.nextScan = c.Next(time.Now())
	} else {
		e.nextScan = time.Time{}
	}
}

func (e *Engine) ReloadCron() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.reloadCronLocked()
}

func (e *Engine) SetRunning(v bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.running = v
}

func (e *Engine) Tick() { e.tick() }

func (e *Engine) tick() {
	e.mu.Lock()
	defer e.mu.Unlock()
	now := time.Now()
	dt := now.Sub(e.lastRefill).Seconds()
	if dt < 0 {
		dt = 0
	}
	e.lastRefill = now
	cfg := e.st.snapshotQueues()

	refill := func(q *QueueState, c QueueCfg) {
		cap := float64(c.Burst)
		if cap <= 0 {
			cap = float64(c.Rate)
		}
		if cap <= 0 {
			cap = 1
		}
		q.Tokens = math.Min(cap, q.Tokens+c.Rate/60*dt)
		if q.Tokens < 0 {
			q.Tokens = 0
		}
	}
	for _, s := range e.st.snapshotSites() {
		refill(e.qState(e.qHash, s.ID), s.queueCfg("hash", cfg.Hash))
		refill(e.qState(e.qDL, s.ID), s.queueCfg("dl", cfg.DL))
	}

	if e.running {
		e.dispatchHashingLocked()
		e.dispatchQueriesLocked(cfg)
		e.dispatchDLsLocked(cfg)
		if e.cron != nil && !e.nextScan.IsZero() && now.After(e.nextScan) {
			e.nextScan = e.cron.Next(now)
			if !e.scanning {
				go e.TriggerScan(nil)
			}
		}
	}
	if now.Sub(e.lastSample) >= 3*time.Second {
		e.sampleSeriesLocked()
		e.lastSample = now
	}
	if e.statsDirty && now.Sub(e.lastFlush) >= 20*time.Second {
		e.flushStatsLocked()
	}
}

func (e *Engine) sampleSeriesLocked() {
	push := func(arr *[60]float64, v float64) {
		copy(arr[:], arr[1:])
		arr[59] = v
	}
	sum := func(m map[string]*QueueState) int {
		t := 0
		for _, q := range m {
			t += q.Processed
		}
		return t
	}
	hs := sum(e.qHash)
	push(&e.seriesHash, float64(hs-e.lastProcHash))
	e.lastProcHash = hs
	ds := sum(e.qDL)
	push(&e.seriesDL, float64(ds-e.lastProcDL))
	e.lastProcDL = ds
	push(&e.seriesEv, float64(e.evSinceSample))
	e.evSinceSample = 0
}

func (e *Engine) flushStatsLocked() {
	sites := e.st.snapshotSites()
	e.st.setSites(sites)
	clients := e.st.snapshotClients()
	e.st.setClients(clients)
	e.statsDirty = false
	e.lastFlush = time.Now()
}

/* ---------- dispatch ---------- */
func (e *Engine) dispatchHashingLocked() {
	for len(e.hashOrder) > 0 && e.activeHash < 2 {
		id := e.hashOrder[0]
		e.hashOrder = e.hashOrder[1:]
		delete(e.hashSet, id)
		e.activeHash++
		go e.runHashing(id)
	}
}

func (e *Engine) qState(m map[string]*QueueState, siteID string) *QueueState {
	q := m[siteID]
	if q == nil {
		q = &QueueState{}
		m[siteID] = q
	}
	return q
}

func (e *Engine) dispatchQueriesLocked(qp QueuePair) {
	now := time.Now()
	sites := e.st.snapshotSites()
	byID := make(map[string]Site, len(sites))
	for _, s := range sites {
		byID[s.ID] = s
	}
	for i := 0; i < len(e.queries); {
		j := e.queries[i]
		c := qp.Hash
		if s, ok := byID[j.SiteID]; ok {
			c = s.queueCfg("hash", qp.Hash)
		}
		q := e.qState(e.qHash, j.SiteID)
		if e.activeQuery[j.SiteID] < c.Conc && q.Tokens >= 1 && now.After(q.BackoffUntil) {
			e.queries = append(e.queries[:i], e.queries[i+1:]...)
			q.Tokens--
			e.activeQuery[j.SiteID]++
			go e.runQuery(j)
			continue
		}
		i++
	}
}

func (e *Engine) dispatchDLsLocked(qp QueuePair) {
	now := time.Now()
	sites := e.st.snapshotSites()
	byID := make(map[string]Site, len(sites))
	for _, s := range sites {
		byID[s.ID] = s
	}
	for i := 0; i < len(e.dls); {
		j := e.dls[i]
		c := qp.DL
		if s, ok := byID[j.SiteID]; ok {
			c = s.queueCfg("dl", qp.DL)
		}
		q := e.qState(e.qDL, j.SiteID)
		if e.activeDLOf[j.SiteID] < c.Conc && q.Tokens >= 1 && now.After(q.BackoffUntil) {
			e.dls = append(e.dls[:i], e.dls[i+1:]...)
			q.Tokens--
			e.activeDLOf[j.SiteID]++
			go e.runDL(j)
			continue
		}
		i++
	}
}

func (e *Engine) applyThrottle(q *QueueState, key string, c QueueCfg, siteName string) {
	q.Strikes++
	q.Throttled++
	e.statsDirty = true
	wait := c.BBase * math.Pow(2, float64(q.Strikes-1))
	if wait > c.BMax {
		wait = c.BMax
	}
	q.BackoffUntil = time.Now().Add(time.Duration(wait) * time.Second)
	e.evSinceSample++
	e.db.logEvent(key, fmt.Sprintf("收到限速响应（%s），第 %d 次退避 %.0fs", siteName, q.Strikes, wait), "throttle")
	e.db.logActivity(fmt.Sprintf("站点 <b>%s</b> 触发限速，%s队列退避 <b>%.0fs</b>", esc(siteName), map[string]string{"hash": "查询", "dl": "下载"}[key], wait), "var(--red)")
	e.notify("throttle", fmt.Sprintf("%s队列触发限速，退避 %.0fs", map[string]string{"hash": "查询", "dl": "下载"}[key], wait))
}

/* ---------- hashing ---------- */
func (e *Engine) runHashing(taskID int64) {
	defer func() {
		if r := recover(); r != nil {
			e.db.setTaskStatus(taskID, "failed", 0)
			e.db.logEvent("hash", fmt.Sprintf("计算指纹时内部错误: %v", r), "info")
			e.db.logActivity("计算指纹时发生内部错误（已恢复）", "var(--red)")
			e.recordError(taskID, "", "hash", fmt.Sprintf("内部错误：%v", r))
		}
		e.mu.Lock()
		if e.activeHash > 0 {
			e.activeHash--
		}
		e.mu.Unlock()
	}()
	t, err := e.db.taskByID(taskID)
	if err != nil || t.Status != "hashing" {
		return
	}
	fail := func(msg string) {
		e.db.setTaskStatus(taskID, "failed", 0)
		e.db.logActivity(fmt.Sprintf("<b>%s</b> 读取种子失败：%s", esc(shortName(t.Name)), esc(msg)), "var(--red)")
		e.recordError(taskID, "", "hash", msg)
		e.notify("fail", shortName(t.Name)+" 读取种子失败："+msg)
	}
	clients := e.st.snapshotClients()
	cl, ok := clientByID(clients, t.SrcClient)
	if !ok {
		fail("来源下载器已被删除")
		return
	}
	d, err := newDownloader(cl)
	if err != nil {
		fail(err.Error())
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	raw, err := d.TorrentFile(ctx, t.SrcHash)
	if err != nil {
		fail("从下载器导出种子：" + err.Error())
		return
	}
	info, err := parseTorrent(raw)
	if err != nil {
		fail("种子解析：" + err.Error())
		return
	}
	t.Hash = info.PiecesHash
	if t.Name == "" {
		t.Name = info.Name
	}
	if t.Size <= 0 && info.Length > 0 {
		t.Size = float64(info.Length) / (1 << 30)
	}
	t.Status = "querying"
	e.db.updateTask(&t)
	e.mu.Lock()
	e.markClientOKLocked(cl.ID, 0)
	sites := e.st.snapshotSites()
	st := e.st.snapshotStrategy()
	maxSites := int(num(st["maxSites"], 3))
	e.mu.Unlock()

	enabled := make([]Site, 0, len(sites))
	for _, s := range sites {
		if s.Enabled {
			enabled = append(enabled, s)
		}
	}
	if maxSites > 0 && len(enabled) > maxSites {
		enabled = enabled[:maxSites]
	}
	if len(enabled) == 0 {
		e.db.setTaskStatus(taskID, "unmatched", 100)
		e.db.logActivity(fmt.Sprintf("<b>%s</b> 没有启用的站点，已跳过查询", esc(shortName(t.Name))), "var(--dim)")
		return
	}
	e.mu.Lock()
	if e.pend[taskID] == 0 {
		e.pend[taskID] = len(enabled)
		for _, s := range enabled {
			e.queries = append(e.queries, &queryJob{TaskID: taskID, SiteID: s.ID, Hash: info.PiecesHash, Gen: e.gen})
		}
	}
	e.mu.Unlock()
	e.db.logActivity(fmt.Sprintf("已计算 <b>%s</b> 的指纹，向 %d 个站点发起查询", esc(shortName(t.Name)), len(enabled)), "var(--magenta)")
}

/* ---------- site queries ---------- */
func (e *Engine) runQuery(j *queryJob) {
	defer func() {
		if r := recover(); r != nil {
			e.db.setTaskStatus(j.TaskID, "failed", 0)
			e.db.logEvent("hash", fmt.Sprintf("查询站点时内部错误: %v", r), "info")
			e.db.logActivity("站点查询时发生内部错误（已恢复）", "var(--red)")
			e.recordError(j.TaskID, j.SiteID, "query", fmt.Sprintf("内部错误：%v", r))
		}
		e.mu.Lock()
		if e.activeQuery[j.SiteID] > 0 {
			e.activeQuery[j.SiteID]--
		}
		e.mu.Unlock()
	}()
	t, err := e.db.taskByID(j.TaskID)
	if err != nil || t.Status != "querying" {
		return
	}
	e.mu.Lock()
	if j.Gen != e.gen {
		e.mu.Unlock()
		return
	}
	e.mu.Unlock()
	sites := e.st.snapshotSites()
	site, ok := siteByID(sites, j.SiteID)
	if !ok || !site.Enabled {
		e.queryMissed(j)
		return
	}
	st := e.st.snapshotStrategy()
	timeout := int(num(st["timeout"], 15))
	site.Timeout = timeout
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(timeout+5)*time.Second)
	defer cancel()
	res, err := querySite(ctx, site, j.Hash)
	e.mu.Lock()
	if j.Gen != e.gen {
		e.mu.Unlock()
		return
	}
	cfg := e.st.snapshotQueues()
	if err == errThrottled || (err != nil && strings.Contains(err.Error(), "限速")) {
		retry := int(num(st["retryCount"], 3))
		maxThrottle := retry + 3
		if maxThrottle < 6 {
			maxThrottle = 6
		}
		if j.Throttle >= maxThrottle {
			e.addSiteStatsLocked(site.ID, 1, 0, 1)
			e.qState(e.qHash, site.ID).Processed++
			e.qState(e.qHash, site.ID).Miss++
			e.mu.Unlock()
			e.db.logEvent("hash", fmt.Sprintf("%s 连续限速 %d 次，放弃本次查询", site.Name, j.Throttle), "info")
			e.recordError(j.TaskID, site.ID, "query", fmt.Sprintf("连续限速 %d 次，放弃查询", j.Throttle))
			e.queryMissed(j)
			return
		}
		j.Throttle++
		e.applyThrottle(e.qState(e.qHash, site.ID), "hash", site.queueCfg("hash", cfg.Hash), site.Name)
		e.queries = append([]*queryJob{j}, e.queries...)
		e.addSiteStatsLocked(site.ID, 1, 0, 1)
		e.mu.Unlock()
		return
	}
	if err != nil {
		e.addSiteStatsLocked(site.ID, 1, 0, 0)
		autoRetry := boolv(st["autoRetry"], true)
		retry := int(num(st["retryCount"], 3))
		if autoRetry && j.Attempt < retry {
			j.Attempt++
			e.queries = append(e.queries, j)
			e.db.logEvent("hash", fmt.Sprintf("查询失败将重试（%s · 第 %d 次）：%v", site.Name, j.Attempt, err), "info")
			e.recordError(j.TaskID, site.ID, "query", fmt.Sprintf("第 %d 次查询失败：%v", j.Attempt, err))
			e.mu.Unlock()
			return
		}
		e.qState(e.qHash, site.ID).Processed++
		e.qState(e.qHash, site.ID).Miss++
		e.mu.Unlock()
		e.db.logEvent("hash", fmt.Sprintf("%s 查询失败：%v", site.Name, err), "info")
		e.recordError(j.TaskID, site.ID, "query", err.Error())
		e.queryMissed(j)
		return
	}
	if res == nil {
		e.addSiteStatsLocked(site.ID, 1, 0, 0)
		e.qState(e.qHash, site.ID).Processed++
		e.qState(e.qHash, site.ID).Miss++
		e.mu.Unlock()
		e.queryMissed(j)
		return
	}
	// hit：同一任务只允许第一个命中的站点进入下载队列，避免多站点并发命中重复注入
	if e.claimed[j.TaskID] {
		e.mu.Unlock()
		return
	}
	e.claimed[j.TaskID] = true
	e.addSiteStatsLocked(site.ID, 1, 1, 0)
	qs := e.qState(e.qHash, site.ID)
	qs.Processed++
	qs.Hits++
	qs.Strikes = 0
	e.pend[j.TaskID] = 0
	delete(e.pend, j.TaskID)
	t.Site = site.ID
	t.Status = "matched"
	t.Progress = 0
	e.dls = append(e.dls, &dlJob{TaskID: t.ID, SiteID: site.ID, URL: res.DownloadURL, TorrentID: res.TorrentID, Gen: e.gen})
	e.mu.Unlock()
	e.db.updateTask(&t)
	e.db.logActivity(fmt.Sprintf("<b>%s</b> 在 <b>%s</b> 命中，进入下载队列", esc(shortName(t.Name)), esc(site.Name)), "var(--cyan)")
	e.notify("hit", shortName(t.Name)+" 在 "+site.Name+" 命中")
}

func (e *Engine) queryMissed(j *queryJob) {
	e.mu.Lock()
	if j.Gen != e.gen {
		e.mu.Unlock()
		return
	}
	if n, ok := e.pend[j.TaskID]; ok && n > 0 {
		n--
		if n == 0 {
			delete(e.pend, j.TaskID)
			e.mu.Unlock()
			t, err := e.db.taskByID(j.TaskID)
			if err == nil && t.Status == "querying" {
				t.Status = "unmatched"
				t.Progress = 100
				e.db.updateTask(&t)
				e.db.logActivity(fmt.Sprintf("<b>%s</b> 在各站点均未匹配到", esc(shortName(t.Name))), "var(--dim)")
			}
			return
		}
		e.pend[j.TaskID] = n
	}
	e.mu.Unlock()
}

/* ---------- torrent download & inject ---------- */
func (e *Engine) runDL(j *dlJob) {
	defer func() {
		if r := recover(); r != nil {
			e.db.setTaskStatus(j.TaskID, "failed", 0)
			e.db.logEvent("dl", fmt.Sprintf("注入种子时内部错误: %v", r), "info")
			e.db.logActivity("种子注入时发生内部错误（已恢复）", "var(--red)")
			e.recordError(j.TaskID, j.SiteID, "dl", fmt.Sprintf("内部错误：%v", r))
		}
		e.mu.Lock()
		if e.activeDLOf[j.SiteID] > 0 {
			e.activeDLOf[j.SiteID]--
		}
		e.mu.Unlock()
	}()
	t, err := e.db.taskByID(j.TaskID)
	if err != nil || (t.Status != "matched" && t.Status != "downloading") {
		return
	}
	e.mu.Lock()
	if j.Gen != e.gen {
		e.mu.Unlock()
		return
	}
	if t.Status == "matched" {
		t.Status = "downloading"
		e.db.setTaskStatus(t.ID, "downloading", 30)
	}
	e.mu.Unlock()
	sites := e.st.snapshotSites()
	site, ok := siteByID(sites, j.SiteID)
	if !ok {
		e.dlFailed(j, "站点配置已删除")
		return
	}
	st := e.st.snapshotStrategy()
	timeout := int(num(st["timeout"], 15))
	site.Timeout = timeout
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(timeout+10)*time.Second)
	defer cancel()
	raw, err := downloadTorrent(ctx, site, j.URL)
	if err != nil {
		e.mu.Lock()
		if err == errThrottled || strings.Contains(err.Error(), "限速") {
			retry := int(num(st["retryCount"], 3))
			maxThrottle := retry + 3
			if maxThrottle < 6 {
				maxThrottle = 6
			}
			if j.Throttle >= maxThrottle {
				e.qState(e.qDL, site.ID).Processed++
				e.mu.Unlock()
				e.dlFailed(j, fmt.Sprintf("站点 %s 连续限速 %d 次，放弃下载", site.Name, j.Throttle))
				return
			}
			j.Throttle++
			cfg := e.st.snapshotQueues()
			e.applyThrottle(e.qState(e.qDL, site.ID), "dl", site.queueCfg("dl", cfg.DL), site.Name)
			e.dls = append([]*dlJob{j}, e.dls...)
			e.mu.Unlock()
			return
		}
		e.mu.Unlock()
		e.retryOrFailDL(j, err)
		return
	}
	ti, err := parseTorrent(raw)
	if err != nil {
		e.retryOrFailDL(j, fmt.Errorf("站点返回的种子文件无效：%v", err))
		return
	}
	clients := e.st.snapshotClients()
	cl, ok := clientByID(clients, t.SrcClient)
	if !ok {
		e.dlFailed(j, "来源下载器已被删除")
		return
	}
	d, err := newDownloader(cl)
	if err != nil {
		e.dlFailed(j, err.Error())
		return
	}
	opts := e.buildAddOpts(st, cl, site, t)
	addCtx, cancel2 := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel2()
	added, err := d.Add(addCtx, raw, opts)
	if err != nil {
		e.retryOrFailDL(j, err)
		return
	}
	// 记录注入回源下载器的种子 infohash，扫描时跳过，杜绝辅种种子反复重建任务（套娃）
	e.db.markInjected(cl.ID, ti.InfoHash)
	if !added {
		// 种子其实已在下载器中（qB/TR/Deluge 的重复注入返回成功但未新增）：
		// 标记做种即可，不虚报"新注入"、不计命中、不发通知。
		e.db.setTaskStatus(t.ID, "seeding", 100)
		e.mu.Lock()
		qs := e.qState(e.qDL, site.ID)
		qs.Processed++
		e.markClientOKLocked(cl.ID, 0)
		e.mu.Unlock()
		e.db.logActivity(fmt.Sprintf("<b>%s</b> 已在 %s 做种，无需重复注入", esc(shortName(t.Name)), esc(cl.Name)), "var(--dim)")
		return
	}
	paused := opts.Paused
	status := "seeding"
	if paused {
		status = "paused"
	}
	t.Status = status
	t.Progress = 100
	e.db.updateTask(&t)
	e.mu.Lock()
	qs := e.qState(e.qDL, site.ID)
	qs.Processed++
	qs.Hits++
	qs.Strikes = 0
	e.markClientOKLocked(cl.ID, 0)
	e.mu.Unlock()
	meta := ""
	if opts.Category != "" {
		meta += " · 分类 " + esc(opts.Category)
	}
	if opts.Tags != "" {
		meta += " · 标签 " + esc(opts.Tags)
	}
	if paused {
		e.db.logActivity(fmt.Sprintf("<b>%s</b> 已注入 %s 并暂停，等待手动启动%s", esc(shortName(t.Name)), esc(cl.Name), meta), "var(--muted)")
	} else {
		e.db.logActivity(fmt.Sprintf("<b>%s</b> 已注入 %s 开始做种%s", esc(shortName(t.Name)), esc(cl.Name), meta), "var(--green)")
		e.notify("done", shortName(t.Name)+" 注入做种完成")
	}
	e.db.logEvent("dl", fmt.Sprintf("种子注入完成 · %.1f GB 数据零下载复用", t.Size), "done")
}

func (e *Engine) retryOrFailDL(j *dlJob, err error) {
	e.mu.Lock()
	st := e.st.snapshotStrategy()
	autoRetry := boolv(st["autoRetry"], true)
	retry := int(num(st["retryCount"], 3))
	if autoRetry && j.Attempt < retry {
		j.Attempt++
		e.dls = append(e.dls, j)
		e.mu.Unlock()
		e.db.logEvent("dl", fmt.Sprintf("注入失败将重试（第 %d 次）：%v", j.Attempt, err), "info")
		e.recordError(j.TaskID, j.SiteID, "dl", fmt.Sprintf("第 %d 次注入失败：%v", j.Attempt, err))
		return
	}
	e.mu.Unlock()
	e.dlFailed(j, err.Error())
}

func (e *Engine) dlFailed(j *dlJob, msg string) {
	e.db.setTaskStatus(j.TaskID, "failed", 0)
	e.mu.Lock()
	e.qState(e.qDL, j.SiteID).Processed++
	e.mu.Unlock()
	t, _ := e.db.taskByID(j.TaskID)
	e.db.logActivity(fmt.Sprintf("<b>%s</b> 辅种失败：%s", esc(shortName(t.Name)), esc(msg)), "var(--red)")
	e.db.logEvent("dl", "注入失败："+msg, "info")
	e.recordError(j.TaskID, j.SiteID, "dl", msg)
	e.notify("fail", shortName(t.Name)+" 辅种失败："+msg)
}

func (e *Engine) buildAddOpts(st map[string]any, cl Client, site Site, t Task) AddOpts {
	savePath := remapPath(cl, t.SavePath)
	cat := renderTpl(str(st["categoryTpl"], ""), site.Name)
	tags := renderTpl(str(st["tagTpl"], ""), site.Name)
	return AddOpts{
		SavePath:   savePath,
		Category:   cat,
		Tags:       tags,
		Paused:     boolv(st["addPaused"], false) || cl.Paused,
		SkipCheck:  str(st["verifyMode"], "skip") == "skip" || cl.SkipCheck,
		Sequential: cl.Sequential,
	}
}

func remapPath(c Client, p string) string {
	if c.PathFrom != "" && c.PathTo != "" && strings.HasPrefix(p, c.PathFrom) {
		return c.PathTo + strings.TrimPrefix(p, c.PathFrom)
	}
	return p
}

func renderTpl(tpl, siteName string) string {
	r := strings.NewReplacer("{site}", siteName, "{date}", time.Now().Format("2006-01-02"))
	return r.Replace(tpl)
}

func shortName(n string) string {
	if len([]rune(n)) <= 34 {
		return n
	}
	return string([]rune(n)[:34]) + "…"
}

/* ---------- client stats ---------- */
func (e *Engine) markClientOKLocked(id string, latency int) {
	list := e.st.snapshotClients()
	for i := range list {
		if list[i].ID == id {
			list[i].Connected = true
			if latency > 0 {
				list[i].Latency = latency
			}
			e.st.setClients(list)
			return
		}
	}
}

func (e *Engine) addSiteStatsLocked(id string, req, hit, throttled int) {
	list := e.st.snapshotSites()
	for i := range list {
		if list[i].ID == id {
			list[i].Stats.Req += req
			list[i].Stats.Hit += hit
			list[i].Stats.Throttled += throttled
			if hit == 0 && throttled == 0 {
				list[i].Stats.Miss += req
			}
			e.statsDirty = true
			e.st.setSites(list)
			return
		}
	}
}

/* ---------- scan ---------- */
func (e *Engine) TriggerScan(pick []string) (int, []string, error) {
	e.mu.Lock()
	if e.scanning {
		e.mu.Unlock()
		return 0, nil, fmt.Errorf("扫描正在进行中，请稍候")
	}
	e.scanning = true
	e.mu.Unlock()
	defer func() {
		e.mu.Lock()
		e.scanning = false
		e.mu.Unlock()
	}()
	st := e.st.snapshotStrategy()
	clients := e.st.snapshotClients()
	var targets []Client
	if len(pick) > 0 {
		seen := make(map[string]bool, len(pick))
		for _, id := range pick {
			if seen[id] {
				continue
			}
			seen[id] = true
			src, found := clientByID(clients, id)
			if !found {
				return 0, nil, fmt.Errorf("所选扫描来源下载器不存在")
			}
			if !src.Enabled {
				return 0, nil, fmt.Errorf("下载器「%s」已停用", src.Name)
			}
			targets = append(targets, src)
		}
	} else if want := str(st["sourceClient"], ""); want != "" {
		src, found := clientByID(clients, want)
		if !found {
			return 0, nil, fmt.Errorf("扫描来源下载器不存在，请在辅种策略中选择")
		}
		if !src.Enabled {
			return 0, nil, fmt.Errorf("扫描来源下载器已停用")
		}
		targets = append(targets, src)
	} else {
		for _, c := range clients {
			if c.Enabled {
				targets = append(targets, c)
			}
		}
	}
	if len(targets) == 0 {
		return 0, nil, fmt.Errorf("没有启用的下载器，请先在「下载器」页接入")
	}
	excl := splitLines(str(st["exclude"], ""))
	cats := splitCSV(str(st["categories"], ""))
	minSize := num(st["minSize"], 0)
	onlyComplete := boolv(st["onlyComplete"], true)
	totalAdded := 0
	failures := make([]string, 0)
	skipped := make([]string, 0)
	for _, src := range targets {
		if !canExport(src) {
			skipped = append(skipped, src.Name)
			continue
		}
		if src.Type != "qBittorrent" {
			dir := strings.TrimSpace(src.TorrentsDir)
			if _, err := countTorrentFiles(dir); err != nil {
				failures = append(failures, src.Name+"：种子目录不可读（"+dir+"）")
				continue
			}
		}
		d, err := newDownloader(src)
		if err != nil {
			failures = append(failures, src.Name+"："+err.Error())
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		start := time.Now()
		list, err := d.List(ctx)
		cancel()
		if err != nil {
			e.mu.Lock()
			e.markClientOKLocked(src.ID, 0)
			e.mu.Unlock()
			failures = append(failures, src.Name+"："+err.Error())
			continue
		}
		lat := int(time.Since(start).Milliseconds())
		added := 0
		for _, rt := range list {
			if onlyComplete && rt.Progress < 1 {
				continue
			}
			gb := float64(rt.Size) / (1 << 30)
			if gb < minSize {
				continue
			}
			if len(cats) > 0 && !catMatch(rt.Category, cats) {
				continue
			}
			if containsAny(rt.Name, excl) {
				continue
			}
			if e.db.taskExists(src.ID, rt.Hash) {
				continue
			}
			// 跳过本程序注入过的辅种种子：它们没有新的 pieces-hash 价值，重复扫描只会套娃
			if e.db.isInjected(src.ID, rt.Hash) {
				continue
			}
			savePath := rt.SavePath
			if savePath == "" && rt.ContentPath != "" {
				savePath = path.Dir(rt.ContentPath)
			}
			t := &Task{
				Name: rt.Name, Size: gb, Status: "hashing", Progress: 0,
				SrcClient: src.ID, SrcHash: rt.Hash, SavePath: savePath,
			}
			if err := e.db.addTask(t); err != nil {
				continue
			}
			added++
			e.mu.Lock()
			if !e.hashSet[t.ID] {
				e.hashOrder = append(e.hashOrder, t.ID)
				e.hashSet[t.ID] = true
			}
			e.mu.Unlock()
		}
		e.mu.Lock()
		cl := e.st.snapshotClients()
		for i := range cl {
			if cl[i].ID == src.ID {
				cl[i].Connected = true
				cl[i].Latency = lat
				cl[i].Stats.Total = len(list)
				cl[i].Stats.Req++
			}
		}
		e.st.setClients(cl)
		e.mu.Unlock()
		if added > 0 {
			e.db.logActivity(fmt.Sprintf("扫描完成，<b>%d</b> 个新种子进入队列（来源 %s）", added, esc(src.Name)), "var(--violet)")
		}
		totalAdded += added
	}
	e.mu.Lock()
	e.lastScan = time.Now()
	e.mu.Unlock()
	if len(failures)+len(skipped) == len(targets) {
		if len(failures) == 0 {
			return 0, skipped, fmt.Errorf("所选下载器均不支持扫描：%s 无法获取 .torrent 文件（Transmission 需在下载器设置中填写 torrents 目录；qBittorrent 可直接 API 导出，BT_backup 目录可作兜底）", strings.Join(skipped, "、"))
		}
		return 0, skipped, fmt.Errorf("扫描失败：%s", strings.Join(failures, "；"))
	}
	for _, msg := range failures {
		e.db.logEvent("scan", "扫描失败："+msg, "info")
	}
	e.notify("scan", fmt.Sprintf("扫描完成，新增 %d 个待匹配种子", totalAdded))
	return totalAdded, skipped, nil
}

func splitLines(s string) []string {
	var out []string
	for _, l := range strings.Split(s, "\n") {
		if v := strings.TrimSpace(strings.ToLower(l)); v != "" {
			out = append(out, v)
		}
	}
	return out
}

func splitCSV(s string) []string {
	var out []string
	for _, l := range strings.Split(s, ",") {
		if v := strings.TrimSpace(l); v != "" {
			out = append(out, v)
		}
	}
	return out
}

func containsAny(name string, words []string) bool {
	low := strings.ToLower(name)
	for _, w := range words {
		if strings.Contains(low, w) {
			return true
		}
	}
	return false
}

func catMatch(cat string, want []string) bool {
	for _, w := range want {
		if strings.EqualFold(strings.TrimSpace(cat), w) {
			return true
		}
	}
	return false
}

/* ---------- task & queue controls ---------- */
func (e *Engine) ResetQueues() {
	e.mu.Lock()
	e.gen++
	e.queries = nil
	e.dls = nil
	e.pend = map[int64]int{}
	e.claimed = map[int64]bool{}
	for _, q := range e.qHash {
		q.BackoffUntil = time.Time{}
		q.Strikes = 0
	}
	for _, q := range e.qDL {
		q.BackoffUntil = time.Time{}
		q.Strikes = 0
	}
	e.mu.Unlock()
	for _, t := range e.db.tasksList() {
		if t.Status == "querying" || t.Status == "matched" || (t.Status == "downloading" && t.Progress < 100) {
			e.db.setTaskStatus(t.ID, "unmatched", 100)
		}
	}
}

func (e *Engine) RetryTask(id int64) error {
	t, err := e.db.taskByID(id)
	if err != nil {
		return err
	}
	e.mu.Lock()
	e.gen++
	delete(e.claimed, id)
	e.mu.Unlock()
	if t.Hash != "" {
		e.db.setTaskStatus(id, "querying", 0)
		e.mu.Lock()
		st := e.st.snapshotStrategy()
		maxSites := int(num(st["maxSites"], 3))
		var enabled []Site
		for _, s := range e.st.snapshotSites() {
			if s.Enabled {
				enabled = append(enabled, s)
			}
		}
		if maxSites > 0 && len(enabled) > maxSites {
			enabled = enabled[:maxSites]
		}
		if len(enabled) == 0 {
			e.mu.Unlock()
			e.db.setTaskStatus(id, "unmatched", 100)
			return fmt.Errorf("没有启用的站点")
		}
		e.pend[id] = len(enabled)
		for _, s := range enabled {
			e.queries = append(e.queries, &queryJob{TaskID: id, SiteID: s.ID, Hash: t.Hash, Gen: e.gen})
		}
		e.mu.Unlock()
		e.db.logActivity(fmt.Sprintf("重新匹配 <b>%s</b>", esc(shortName(t.Name))), "var(--magenta)")
		return nil
	}
	e.db.setTaskStatus(id, "hashing", 0)
	e.mu.Lock()
	if !e.hashSet[id] {
		e.hashOrder = append(e.hashOrder, id)
		e.hashSet[id] = true
	}
	e.mu.Unlock()
	e.db.logActivity(fmt.Sprintf("重新扫描 <b>%s</b>", esc(shortName(t.Name))), "var(--magenta)")
	return nil
}

func (e *Engine) ResumeTask(id int64) error {
	t, err := e.db.taskByID(id)
	if err != nil {
		return err
	}
	if t.Status != "paused" {
		return fmt.Errorf("只有已暂停的任务可以启动")
	}
	e.db.setTaskStatus(id, "seeding", 100)
	e.db.logActivity(fmt.Sprintf("<b>%s</b> 已手动启动", esc(shortName(t.Name))), "var(--green)")
	return nil
}

func (e *Engine) DeleteTask(id int64) {
	e.db.deleteTask(id)
	e.db.clearTaskErrors(id)
	e.mu.Lock()
	e.queries = filterQueries(e.queries, id)
	e.dls = filterDLs(e.dls, id)
	delete(e.pend, id)
	delete(e.claimed, id)
	e.mu.Unlock()
}

// ClearTasks 清空全部任务并重置内存队列，使下载器里的种子可以整体重新扫描。
// 保留 injected 标记：重新扫描时程序注入过的辅种种子仍会被跳过。
func (e *Engine) ClearTasks() {
	e.mu.Lock()
	e.gen++
	e.queries = nil
	e.dls = nil
	e.hashOrder = nil
	e.hashSet = map[int64]bool{}
	e.pend = map[int64]int{}
	e.claimed = map[int64]bool{}
	for _, q := range e.qHash {
		q.BackoffUntil = time.Time{}
		q.Strikes = 0
	}
	for _, q := range e.qDL {
		q.BackoffUntil = time.Time{}
		q.Strikes = 0
	}
	e.mu.Unlock()
	e.db.clearTasks()
	e.db.clearAllTaskErrors()
}

func filterQueries(in []*queryJob, id int64) []*queryJob {
	out := in[:0]
	for _, j := range in {
		if j.TaskID != id {
			out = append(out, j)
		}
	}
	return out
}

func filterDLs(in []*dlJob, id int64) []*dlJob {
	out := in[:0]
	for _, j := range in {
		if j.TaskID != id {
			out = append(out, j)
		}
	}
	return out
}

/* ---------- views ---------- */
func (e *Engine) queueView(q *QueueState, c QueueCfg, waiting int) map[string]any {
	backoff := 0
	if time.Now().Before(q.BackoffUntil) {
		backoff = int(math.Ceil(time.Until(q.BackoffUntil).Seconds()))
	}
	return map[string]any{
		"rate": c.Rate, "conc": c.Conc, "burst": c.Burst, "bbase": c.BBase, "bmax": c.BMax,
		"tokens": math.Floor(q.Tokens*10) / 10, "backoff": backoff, "strikes": q.Strikes,
		"processed": q.Processed, "throttled": q.Throttled, "hits": q.Hits, "miss": q.Miss,
		"waiting": waiting,
	}
}

func (e *Engine) Snapshot() map[string]any {
	e.mu.Lock()
	defer e.mu.Unlock()
	cfg := e.st.snapshotQueues()
	sites := e.st.snapshotSites()
	waitHash := map[string]int{}
	for _, j := range e.queries {
		waitHash[j.SiteID]++
	}
	waitDL := map[string]int{}
	for _, j := range e.dls {
		waitDL[j.SiteID]++
	}
	sumH, sumD := &QueueState{}, &QueueState{}
	tokH, burstH, tokD, burstD := 0.0, 0.0, 0.0, 0.0
	maxBackH, maxBackD := 0, 0
	siteQueues := make([]map[string]any, 0, len(sites))
	for _, s := range sites {
		hc := s.queueCfg("hash", cfg.Hash)
		dc := s.queueCfg("dl", cfg.DL)
		qh := e.qState(e.qHash, s.ID)
		qd := e.qState(e.qDL, s.ID)
		siteQueues = append(siteQueues, map[string]any{
			"id": s.ID, "name": s.Name, "color": s.Color, "enabled": s.Enabled,
			"hash": e.queueView(qh, hc, waitHash[s.ID]), "dl": e.queueView(qd, dc, waitDL[s.ID]),
			"hashOverride": s.HashQ != nil, "dlOverride": s.DLQ != nil,
			"hashOwn": s.HashQ, "dlOwn": s.DLQ,
		})
		sumH.Processed += qh.Processed
		sumH.Throttled += qh.Throttled
		sumH.Hits += qh.Hits
		sumH.Miss += qh.Miss
		sumD.Processed += qd.Processed
		sumD.Throttled += qd.Throttled
		sumD.Hits += qd.Hits
		sumD.Miss += qd.Miss
		tokH += qh.Tokens
		burstH += float64(hc.Burst)
		tokD += qd.Tokens
		burstD += float64(dc.Burst)
		if b := int(math.Ceil(time.Until(qh.BackoffUntil).Seconds())); b > maxBackH {
			maxBackH = b
		}
		if b := int(math.Ceil(time.Until(qd.BackoffUntil).Seconds())); b > maxBackD {
			maxBackD = b
		}
	}
	qh := e.queueView(sumH, cfg.Hash, len(e.queries)+len(e.hashOrder))
	qh["tokens"] = math.Floor(tokH*10) / 10
	qh["tokenSum"] = qh["tokens"]
	qh["burstSum"] = burstH
	qh["backoff"] = maxBackH
	qd := e.queueView(sumD, cfg.DL, len(e.dls))
	qd["tokens"] = math.Floor(tokD*10) / 10
	qd["tokenSum"] = qd["tokens"]
	qd["burstSum"] = burstD
	qd["backoff"] = maxBackD
	hashList := make([]map[string]any, 0, len(e.queries))
	for _, j := range e.queries {
		hashList = append(hashList, map[string]any{"taskId": j.TaskID, "site": j.SiteID})
	}
	dlList := make([]map[string]any, 0, len(e.dls))
	for _, j := range e.dls {
		dlList = append(dlList, map[string]any{"taskId": j.TaskID, "site": j.SiteID})
	}
	nextScan := int64(0)
	if !e.nextScan.IsZero() {
		nextScan = e.nextScan.UnixMilli()
	}
	lastSync := int64(0)
	if !e.lastScan.IsZero() {
		lastSync = e.lastScan.UnixMilli()
	}
	return map[string]any{
		"running":    e.running,
		"scanning":   e.scanning,
		"queues":     map[string]any{"hash": qh, "dl": qd},
		"siteQueues": siteQueues,
		"hashQ":      hashList,
		"dlQ":        dlList,
		"nextScanAt": nextScan,
		"lastSync":   lastSync,
		"series": map[string]any{
			"hash":   e.seriesHash[:],
			"dl":     e.seriesDL[:],
			"events": e.seriesEv[:],
		},
		"throttledTotal": sumH.Throttled + sumD.Throttled,
	}
}

/* ---------- notifications ---------- */

// notifyHTTPClient 按配置的代理地址构造通知专用 HTTP client。
// 支持 http://host:port、https://host:port、socks5://host:port（可带 user:pass@），
// 也兼容 socks5h://（走代理侧 DNS）。留空或解析失败时回退到直连 client。
func notifyHTTPClient(proxyURL string, fallback *http.Client, timeout time.Duration) *http.Client {
	proxyURL = strings.TrimSpace(proxyURL)
	if proxyURL == "" {
		return fallback
	}
	tr := &http.Transport{}
	if strings.HasPrefix(proxyURL, "socks5://") || strings.HasPrefix(proxyURL, "socks5h://") {
		u, err := url.Parse(proxyURL)
		if err != nil {
			return fallback
		}
		var auth *proxy.Auth
		if u.User != nil {
			pw, _ := u.User.Password()
			auth = &proxy.Auth{User: u.User.Username(), Password: pw}
		}
		d, err := proxy.SOCKS5("tcp", u.Host, auth, proxy.Direct)
		if err != nil {
			return fallback
		}
		if dc, ok := d.(proxy.ContextDialer); ok {
			tr.DialContext = dc.DialContext
		} else {
			tr.Dial = d.Dial
		}
	} else {
		if !strings.Contains(proxyURL, "://") {
			proxyURL = "http://" + proxyURL
		}
		u, err := url.Parse(proxyURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") {
			return fallback
		}
		tr.Proxy = http.ProxyURL(u)
	}
	return &http.Client{Timeout: timeout, Transport: tr}
}

func (e *Engine) notify(ev, msg string) {
	st := e.st.snapshotStrategy()
	evs, _ := st["notifyEvents"].(map[string]any)
	if !boolv(evs[ev], false) {
		return
	}
	n, _ := st["notify"].(map[string]any)
	tg := boolv(n["telegram"], false)
	bark := boolv(n["bark"], false)
	wh := boolv(n["webhook"], false)
	if !tg && !bark && !wh {
		return
	}
	tgToken := str(n["telegramToken"], "")
	barkKey := str(n["barkKey"], "")
	whURL := str(n["webhookUrl"], "")
	proxyURL := str(n["proxy"], "")
	hc := notifyHTTPClient(proxyURL, e.hc, 12*time.Second)
	go func() {
		if wh && whURL != "" {
			body, _ := jsonMarshalNoEsc(map[string]any{"event": ev, "msg": msg, "ts": time.Now().Unix()})
			req, err := http.NewRequest("POST", whURL, bytes.NewReader(body))
			if err == nil {
				req.Header.Set("Content-Type", "application/json")
				if resp, err := hc.Do(req); err == nil {
					resp.Body.Close()
				}
			}
		}
		if tg && tgToken != "" {
			token, chat := splitTelegram(tgToken)
			if token != "" && chat != "" {
				api := fmt.Sprintf("https://api.telegram.org/bot%s/sendMessage", token)
				form := url.Values{"chat_id": {chat}, "text": {"[piecesync] " + msg}}
				if resp, err := hc.PostForm(api, form); err == nil {
					resp.Body.Close()
				}
			}
		}
		if bark && barkKey != "" {
			u := "https://api.day.app/" + url.PathEscape(barkKey) + "/" + url.PathEscape("[piecesync] "+msg)
			if resp, err := hc.Get(u); err == nil {
				resp.Body.Close()
			}
		}
	}()
}

// TestNotify sends one message through every enabled channel synchronously and
// reports which ones succeeded; it ignores notifyEvents gates.
func (e *Engine) TestNotify() ([]string, error) {
	st := e.st.snapshotStrategy()
	n, _ := st["notify"].(map[string]any)
	msg := "PieceSync 测试通知"
	var chans, errs []string
	proxyURL := str(n["proxy"], "")
	hc := notifyHTTPClient(proxyURL, e.hc, 12*time.Second)
	if strings.TrimSpace(proxyURL) != "" && hc == e.hc {
		errs = append(errs, "代理地址无效，已按直连尝试: "+proxyURL)
	}
	if boolv(n["telegram"], false) {
		token, chat := splitTelegram(str(n["telegramToken"], ""))
		if token != "" && chat != "" {
			api := fmt.Sprintf("https://api.telegram.org/bot%s/sendMessage", token)
			form := url.Values{"chat_id": {chat}, "text": {"[piecesync] " + msg}}
			if resp, err := hc.PostForm(api, form); err != nil {
				errs = append(errs, "Telegram 发送失败: "+err.Error())
			} else {
				resp.Body.Close()
				chans = append(chans, "Telegram")
			}
		} else {
			errs = append(errs, "Telegram Token 需按「Bot Token|Chat ID」格式填写")
		}
	}
	if boolv(n["bark"], false) {
		key := str(n["barkKey"], "")
		if key != "" {
			u := "https://api.day.app/" + url.PathEscape(key) + "/" + url.PathEscape("[piecesync] "+msg)
			if resp, err := hc.Get(u); err != nil {
				errs = append(errs, "Bark 发送失败: "+err.Error())
			} else {
				resp.Body.Close()
				chans = append(chans, "Bark")
			}
		} else {
			errs = append(errs, "Bark Key 未填写")
		}
	}
	if boolv(n["webhook"], false) {
		wh := str(n["webhookUrl"], "")
		if wh != "" {
			body, _ := jsonMarshalNoEsc(map[string]any{"event": "test", "msg": msg, "ts": time.Now().Unix()})
			req, err := http.NewRequest("POST", wh, bytes.NewReader(body))
			if err == nil {
				req.Header.Set("Content-Type", "application/json")
				if resp, err := hc.Do(req); err != nil {
					errs = append(errs, "Webhook 发送失败: "+err.Error())
				} else {
					resp.Body.Close()
					chans = append(chans, "Webhook")
				}
			}
		} else {
			errs = append(errs, "Webhook 地址未填写")
		}
	}
	if len(chans) > 0 {
		return chans, nil
	}
	if len(errs) > 0 {
		return nil, fmt.Errorf("%s", strings.Join(errs, "；"))
	}
	return nil, fmt.Errorf("未启用任何通知渠道")
}

func splitTelegram(s string) (string, string) {
	f := strings.FieldsFunc(s, func(r rune) bool { return r == '|' || r == ',' || r == ' ' || r == '\t' })
	if len(f) >= 2 {
		return f[0], f[1]
	}
	return "", ""
}

func jsonMarshalNoEsc(v any) ([]byte, error) {
	return json.Marshal(v)
}
