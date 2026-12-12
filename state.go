package main

import (
	"encoding/json"
	"net/http"
	"strings"
	"time"
)

func (a *App) handleState(w http.ResponseWriter, r *http.Request) {
	u := userFromCtx(r)
	tasks := a.db.tasksList()
	sites := a.st.snapshotSites()
	clients := a.st.snapshotClients()
	snap := a.eng.Snapshot()
	strat := a.st.snapshotStrategy()
	mask := boolv(strat["maskKeys"], true)

	now := time.Now()
	todayStart := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location()).Unix()
	matched, todayHit := 0, 0
	volume := 0.0
	for _, t := range tasks {
		if t.Status == "seeding" {
			matched++
			volume += t.Size
		}
		if t.Site != "" && t.Created >= todayStart && t.Status != "unmatched" && t.Status != "failed" {
			todayHit++
		}
	}
	local := 0
	for _, c := range clients {
		local += c.Stats.Total
	}
	snap["sites"] = maskSites(sites, mask)
	snap["clients"] = maskClients(clients, mask)
	snap["tasks"] = tasks
	if u.Role == "viewer" {
		strat = maskStrategySecrets(strat)
	}
	snap["strategy"] = strat
	snap["queuesCfg"] = a.st.snapshotQueues()
	snap["activity"] = a.db.activityList(30)
	snap["events"] = a.db.eventList(50)
	snap["taskErrors"] = a.db.recentTaskErrors(50)
	snap["stats"] = map[string]any{
		"matched": matched, "todayHit": todayHit,
		"volume": volume / 1024.0,
		"local":  local,
	}
	snap["me"] = map[string]any{"id": u.ID, "name": u.Name, "role": u.Role, "created": u.Created, "lastLogin": u.LastLogin}
	if u.Role == "admin" {
		snap["users"] = a.db.users()
		snap["audit"] = a.db.auditList(40)
	}
	writeJSON(w, 200, snap)
}

/* ---------- sites ---------- */
func (a *App) handleSiteCreate(w http.ResponseWriter, r *http.Request) {
	var s Site
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&s); err != nil {
		apiErr(w, 400, "请求格式错误")
		return
	}
	if strings.TrimSpace(s.Name) == "" || strings.TrimSpace(s.URL) == "" {
		apiErr(w, 400, "请填写站点名称与 API 地址")
		return
	}
	if s.ID == "" {
		s.ID = "s" + newToken()[:8]
	}
	if s.Token == maskedSecret {
		s.Token = ""
	}
	s.Stats = SiteStats{}
	list := a.st.snapshotSites()
	for _, x := range list {
		if x.ID == s.ID {
			apiErr(w, 409, "站点 ID 重复")
			return
		}
	}
	list = append(list, s)
	if err := a.st.setSites(list); err != nil {
		apiErr(w, 500, "保存失败")
		return
	}
	a.db.audit(userFromCtx(r).Name, "添加站点 "+s.Name)
	a.db.logActivity("站点 <b>"+esc(s.Name)+"</b> 已接入", "var(--cyan)")
	writeJSON(w, 200, s)
}

func (a *App) handleSiteUpdate(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var s Site
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&s); err != nil {
		apiErr(w, 400, "请求格式错误")
		return
	}
	list := a.st.snapshotSites()
	found := false
	for i := range list {
		if list[i].ID == id {
			s.ID = id
			s.Stats = list[i].Stats
			if s.Token == "" || s.Token == maskedSecret {
				s.Token = list[i].Token
			}
			// 独立限速在「限速队列」页单独维护，这里不因整体保存而被清空
			if s.HashQ == nil {
				s.HashQ = list[i].HashQ
			}
			if s.DLQ == nil {
				s.DLQ = list[i].DLQ
			}
			list[i] = s
			found = true
			break
		}
	}
	if !found {
		apiErr(w, 404, "站点不存在")
		return
	}
	if err := a.st.setSites(list); err != nil {
		apiErr(w, 500, "保存失败")
		return
	}
	a.db.audit(userFromCtx(r).Name, "更新站点 "+s.Name)
	writeJSON(w, 200, s)
}

func (a *App) handleSiteLimits(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req struct {
		Hash *QueueOverride `json:"hash"`
		DL   *QueueOverride `json:"dl"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		apiErr(w, 400, "请求格式错误")
		return
	}
	norm := func(o *QueueOverride) *QueueOverride {
		if o == nil {
			return nil
		}
		if o.Rate < 0 {
			o.Rate = 0
		}
		if o.Rate > 3600 {
			o.Rate = 3600
		}
		if o.Conc < 0 {
			o.Conc = 0
		}
		if o.Conc > 10 {
			o.Conc = 10
		}
		if o.Burst < 0 {
			o.Burst = 0
		}
		if o.Burst > 100 {
			o.Burst = 100
		}
		if o.BBase < 0 {
			o.BBase = 0
		}
		if o.BBase > 86400 {
			o.BBase = 86400
		}
		if o.BMax < 0 {
			o.BMax = 0
		}
		if o.BMax > 86400 {
			o.BMax = 86400
		}
		if o.BMax > 0 && o.BBase > 0 && o.BMax < o.BBase {
			o.BMax = o.BBase
		}
		if o.Rate == 0 && o.Conc == 0 && o.Burst == 0 && o.BBase == 0 && o.BMax == 0 {
			return nil
		}
		return o
	}
	list := a.st.snapshotSites()
	found := false
	for i := range list {
		if list[i].ID == id {
			list[i].HashQ = norm(req.Hash)
			list[i].DLQ = norm(req.DL)
			found = true
			break
		}
	}
	if !found {
		apiErr(w, 404, "站点不存在")
		return
	}
	if err := a.st.setSites(list); err != nil {
		apiErr(w, 500, "保存失败")
		return
	}
	a.db.audit(userFromCtx(r).Name, "调整站点独立限速")
	writeJSON(w, 200, map[string]any{"ok": true})
}

func (a *App) handleSiteDelete(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	list := a.st.snapshotSites()
	out := make([]Site, 0, len(list))
	name := ""
	for _, s := range list {
		if s.ID == id {
			name = s.Name
			continue
		}
		out = append(out, s)
	}
	if name == "" {
		apiErr(w, 404, "站点不存在")
		return
	}
	a.st.setSites(out)
	a.db.audit(userFromCtx(r).Name, "删除站点 "+name)
	a.db.logActivity("站点 <b>"+esc(name)+"</b> 已删除", "var(--dim)")
	writeJSON(w, 200, map[string]any{"ok": true})
}

func (a *App) handleSiteOrder(w http.ResponseWriter, r *http.Request) {
	var req struct {
		IDs []string `json:"ids"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		apiErr(w, 400, "请求格式错误")
		return
	}
	list := a.st.snapshotSites()
	byID := map[string]Site{}
	for _, s := range list {
		byID[s.ID] = s
	}
	out := make([]Site, 0, len(list))
	for _, id := range req.IDs {
		if s, ok := byID[id]; ok {
			out = append(out, s)
			delete(byID, id)
		}
	}
	for _, s := range list {
		if _, ok := byID[s.ID]; ok {
			out = append(out, s)
		}
	}
	a.st.setSites(out)
	writeJSON(w, 200, out)
}

/* ---------- clients ---------- */
func (a *App) handleClientCreate(w http.ResponseWriter, r *http.Request) {
	var c Client
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&c); err != nil {
		apiErr(w, 400, "请求格式错误")
		return
	}
	if strings.TrimSpace(c.Name) == "" || strings.TrimSpace(c.URL) == "" {
		apiErr(w, 400, "请填写名称与 API 地址")
		return
	}
	if c.ID == "" {
		c.ID = "c" + newToken()[:8]
	}
	if c.Pass == maskedSecret {
		c.Pass = ""
	}
	c.Connected = false
	c.Version, c.API, c.Latency = "", "", 0
	c.Stats = ClientStats{}
	list := a.st.snapshotClients()
	for _, x := range list {
		if x.ID == c.ID {
			apiErr(w, 409, "下载器 ID 重复")
			return
		}
	}
	list = append(list, c)
	if err := a.st.setClients(list); err != nil {
		apiErr(w, 500, "保存失败")
		return
	}
	a.db.audit(userFromCtx(r).Name, "添加下载器 "+c.Name)
	a.db.logActivity("下载器 <b>"+esc(c.Name)+"</b> 已添加", "var(--cyan)")
	writeJSON(w, 200, c)
}

func (a *App) handleClientUpdate(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var c Client
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&c); err != nil {
		apiErr(w, 400, "请求格式错误")
		return
	}
	list := a.st.snapshotClients()
	found := false
	for i := range list {
		if list[i].ID == id {
			c.ID = id
			c.Stats = list[i].Stats
			c.Connected = list[i].Connected
			c.Version = list[i].Version
			c.API = list[i].API
			if c.Pass == "" || c.Pass == maskedSecret {
				c.Pass = list[i].Pass
			}
			list[i] = c
			found = true
			break
		}
	}
	if !found {
		apiErr(w, 404, "下载器不存在")
		return
	}
	if err := a.st.setClients(list); err != nil {
		apiErr(w, 500, "保存失败")
		return
	}
	a.db.audit(userFromCtx(r).Name, "更新下载器 "+c.Name)
	writeJSON(w, 200, c)
}

func (a *App) handleClientDelete(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	list := a.st.snapshotClients()
	out := make([]Client, 0, len(list))
	name := ""
	for _, c := range list {
		if c.ID == id {
			name = c.Name
			continue
		}
		out = append(out, c)
	}
	if name == "" {
		apiErr(w, 404, "下载器不存在")
		return
	}
	a.st.setClients(out)
	a.db.audit(userFromCtx(r).Name, "删除下载器 "+name)
	a.db.logActivity("下载器 <b>"+esc(name)+"</b> 已删除", "var(--dim)")
	writeJSON(w, 200, map[string]any{"ok": true})
}

func (a *App) handleClientTest(w http.ResponseWriter, r *http.Request) {
	var c Client
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&c); err != nil {
		apiErr(w, 400, "请求格式错误")
		return
	}
	if c.ID != "" && (c.Pass == "" || c.Pass == maskedSecret) {
		for _, x := range a.st.snapshotClients() {
			if x.ID == c.ID {
				c.Pass = x.Pass
				if c.User == "" {
					c.User = x.User
				}
				break
			}
		}
	}
	d, err := newDownloader(c)
	if err != nil {
		writeJSON(w, 200, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	ctx, cancel := contextWithTimeout(20 * time.Second)
	defer cancel()
	start := time.Now()
	ver, api, err := d.Test(ctx)
	if err != nil {
		writeJSON(w, 200, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	lat := int(time.Since(start).Milliseconds())
	if c.ID != "" {
		list := a.st.snapshotClients()
		for i := range list {
			if list[i].ID == c.ID {
				list[i].Connected = true
				list[i].Version = ver
				list[i].API = api
				list[i].Latency = lat
				a.st.setClients(list)
				break
			}
		}
	}
	writeJSON(w, 200, map[string]any{"ok": true, "version": ver, "api": api, "latency": lat})
}

func (a *App) handleNotifyTest(w http.ResponseWriter, r *http.Request) {
	chans, err := a.eng.TestNotify()
	if err != nil {
		apiErr(w, 502, err.Error())
		return
	}
	a.db.audit(userFromCtx(r).Name, "发送测试通知")
	writeJSON(w, 200, map[string]any{"ok": true, "channels": strings.Join(chans, " / ")})
}

/* ---------- strategy / queues ---------- */
func (a *App) handleStrategyGet(w http.ResponseWriter, r *http.Request) {
	st := a.st.snapshotStrategy()
	if u, ok := a.userFromReq(r); ok && u.Role == "viewer" {
		st = maskStrategySecrets(st)
	}
	writeJSON(w, 200, st)
}

func (a *App) handleStrategyPut(w http.ResponseWriter, r *http.Request) {
	var v map[string]any
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&v); err != nil {
		apiErr(w, 400, "请求格式错误")
		return
	}
	expr := str(v["scanCron"], "*/30 * * * *")
	if _, err := parseCron(expr); err != nil {
		apiErr(w, 400, "cron 表达式无效："+err.Error())
		return
	}
	if err := a.st.setStrategy(v); err != nil {
		apiErr(w, 500, "保存失败")
		return
	}
	a.eng.ReloadCron()
	a.db.audit(userFromCtx(r).Name, "保存辅种策略")
	a.db.logActivity("辅种策略已保存并生效", "var(--violet)")
	writeJSON(w, 200, a.st.snapshotStrategy())
}

func (a *App) handleQueuesPut(w http.ResponseWriter, r *http.Request) {
	var q QueuePair
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&q); err != nil {
		apiErr(w, 400, "请求格式错误")
		return
	}
	clamp := func(c *QueueCfg) {
		if c.Rate < 1 {
			c.Rate = 1
		}
		if c.Conc < 1 {
			c.Conc = 1
		}
		if c.Conc > 10 {
			c.Conc = 10
		}
		if c.Burst < 1 {
			c.Burst = 1
		}
		if c.BBase < 1 {
			c.BBase = 1
		}
		if c.BMax < c.BBase {
			c.BMax = c.BBase
		}
	}
	clamp(&q.Hash)
	clamp(&q.DL)
	if err := a.st.setQueues(q); err != nil {
		apiErr(w, 500, "保存失败")
		return
	}
	writeJSON(w, 200, q)
}

func (a *App) handleQueueReset(w http.ResponseWriter, r *http.Request) {
	a.eng.ResetQueues()
	a.db.audit(userFromCtx(r).Name, "清空队列")
	writeJSON(w, 200, map[string]any{"ok": true})
}

/* ---------- scan / engine / tasks ---------- */
func (a *App) handleScan(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Clients []string `json:"clients"`
	}
	json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&req)
	added, skipped, err := a.eng.TriggerScan(req.Clients)
	if err != nil {
		apiErr(w, 502, err.Error())
		return
	}
	a.db.audit(userFromCtx(r).Name, "手动扫描，新增 "+itoa(added)+" 个任务")
	writeJSON(w, 200, map[string]any{"added": added, "skipped": skipped})
}

func itoa(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}

func (a *App) handleEngineToggle(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Running *bool `json:"running"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<10)).Decode(&req); err != nil || req.Running == nil {
		apiErr(w, 400, "请求格式错误")
		return
	}
	a.eng.SetRunning(*req.Running)
	state := "启动"
	if !*req.Running {
		state = "暂停"
	}
	a.db.audit(userFromCtx(r).Name, state+"调度引擎")
	writeJSON(w, 200, map[string]any{"running": *req.Running})
}

func (a *App) handleTasksClear(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ClearInjected bool `json:"clearInjected"`
	}
	json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<10)).Decode(&req)
	a.eng.ClearTasks()
	note := "清空任务"
	if req.ClearInjected {
		a.db.clearInjected()
		note += "及辅种标记"
	}
	a.db.audit(userFromCtx(r).Name, note+"（未触发扫描）")
	writeJSON(w, 200, map[string]any{"ok": true})
}

func (a *App) handleTaskRetry(w http.ResponseWriter, r *http.Request) {
	id := parseInt64(r.PathValue("id"))
	if err := a.eng.RetryTask(id); err != nil {
		apiErr(w, 400, err.Error())
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true})
}

func (a *App) handleTaskResume(w http.ResponseWriter, r *http.Request) {
	id := parseInt64(r.PathValue("id"))
	if err := a.eng.ResumeTask(id); err != nil {
		apiErr(w, 400, err.Error())
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true})
}

func (a *App) handleTaskDelete(w http.ResponseWriter, r *http.Request) {
	id := parseInt64(r.PathValue("id"))
	if _, err := a.db.taskByID(id); err != nil {
		apiErr(w, 404, "任务不存在")
		return
	}
	a.eng.DeleteTask(id)
	a.db.audit(userFromCtx(r).Name, "删除任务 #"+r.PathValue("id"))
	writeJSON(w, 200, map[string]any{"ok": true})
}

// handleTaskErrors 返回某任务的全部结构化失败日志（按站点、阶段分组回看）。
func (a *App) handleTaskErrors(w http.ResponseWriter, r *http.Request) {
	id := parseInt64(r.PathValue("id"))
	writeJSON(w, 200, map[string]any{
		"taskId": id,
		"errors": a.db.taskErrorsFor(id),
	})
}

/* ---------- export ---------- */
func (a *App) handleExport(w http.ResponseWriter, r *http.Request) {
	sites := a.st.snapshotSites()
	clients := a.st.snapshotClients()
	for i := range sites {
		sites[i].Stats = SiteStats{}
	}
	for i := range clients {
		clients[i].Stats = ClientStats{}
	}
	q := a.st.snapshotQueues()
	cfg := map[string]any{
		"version":  1,
		"exported": time.Now().UTC().Format(time.RFC3339),
		"sites":    sites,
		"clients":  clients,
		"queues":   q,
		"strategy": a.st.snapshotStrategy(),
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Content-Disposition", `attachment; filename="piecesync-config.json"`)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	enc.Encode(cfg)
}
