package main

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	_ "modernc.org/sqlite"
)

var errNotFound = errors.New("not found")

type DB struct{ sql *sql.DB }

func openDB(path string) (*DB, error) {
	dsn := path + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)"
	sdb, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	sdb.SetMaxOpenConns(1)
	d := &DB{sql: sdb}
	schema := `
CREATE TABLE IF NOT EXISTS users(id TEXT PRIMARY KEY, name TEXT UNIQUE NOT NULL, pass TEXT NOT NULL,
  role TEXT NOT NULL, active INTEGER NOT NULL DEFAULT 1, created INTEGER NOT NULL, last_login INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS sessions(token TEXT PRIMARY KEY, user_id TEXT NOT NULL, created INTEGER NOT NULL, expires INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS audit(id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER NOT NULL, user TEXT NOT NULL, action TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS kv(key TEXT PRIMARY KEY, val TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS tasks(id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, hash TEXT NOT NULL DEFAULT '',
  size REAL NOT NULL DEFAULT 0, site TEXT NOT NULL DEFAULT '', status TEXT NOT NULL, progress INTEGER NOT NULL DEFAULT 0,
  src_client TEXT NOT NULL DEFAULT '', src_hash TEXT NOT NULL DEFAULT '', save_path TEXT NOT NULL DEFAULT '',
  created INTEGER NOT NULL, updated INTEGER NOT NULL);
CREATE UNIQUE INDEX IF NOT EXISTS idx_tasks_src ON tasks(src_client, src_hash);
-- 程序注入回下载器的种子 infohash：扫描时跳过，避免辅种种子被当成新种子反复扫描（套娃）
CREATE TABLE IF NOT EXISTS injected(client TEXT NOT NULL, hash TEXT NOT NULL, PRIMARY KEY(client, hash));
CREATE TABLE IF NOT EXISTS activity(id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER NOT NULL, html TEXT NOT NULL, color TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER NOT NULL, queue TEXT NOT NULL, msg TEXT NOT NULL, type TEXT NOT NULL);
-- 结构化失败日志：按任务 + 站点记录每个阶段的失败原因，供任务详情回看
CREATE TABLE IF NOT EXISTS task_errors(id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER NOT NULL, task_id INTEGER NOT NULL,
  task_name TEXT NOT NULL DEFAULT '', site_id TEXT NOT NULL DEFAULT '', site_name TEXT NOT NULL DEFAULT '',
  stage TEXT NOT NULL, msg TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS idx_task_errors_task ON task_errors(task_id);
`
	if _, err := sdb.Exec(schema); err != nil {
		return nil, fmt.Errorf("schema: %w", err)
	}
	// 旧库默认没有 auto_vacuum，需在空库/重建时切换；VACUUM 会把空闲页归还磁盘。
	var av int
	if err := sdb.QueryRow(`PRAGMA auto_vacuum`).Scan(&av); err != nil {
		return nil, fmt.Errorf("auto_vacuum query: %w", err)
	}
	if av != 2 { // 2 = INCREMENTAL
		if _, err := sdb.Exec(`PRAGMA auto_vacuum=INCREMENTAL`); err != nil {
			return nil, fmt.Errorf("auto_vacuum set: %w", err)
		}
		if _, err := sdb.Exec(`VACUUM`); err != nil {
			return nil, fmt.Errorf("vacuum: %w", err)
		}
	}
	return d, nil
}

// compact 把删除留下的空闲页归还磁盘（需 auto_vacuum=INCREMENTAL）。
func (d *DB) compact() { d.sql.Exec(`PRAGMA incremental_vacuum`) }

func (d *DB) kvGet(key string, out any) bool {
	var v string
	if err := d.sql.QueryRow(`SELECT val FROM kv WHERE key=?`, key).Scan(&v); err != nil {
		return false
	}
	return json.Unmarshal([]byte(v), out) == nil
}

func (d *DB) kvSet(key string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	_, err = d.sql.Exec(`INSERT INTO kv(key,val) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET val=excluded.val`, key, string(b))
	return err
}

func nowUnix() int64 { return time.Now().Unix() }

/* ---------- users ---------- */
type User struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Pass      string `json:"pass,omitempty"`
	Role      string `json:"role"`
	Active    bool   `json:"active"`
	Created   int64  `json:"created"`
	LastLogin int64  `json:"lastLogin"`
}

func (d *DB) userCount() int {
	var n int
	d.sql.QueryRow(`SELECT COUNT(*) FROM users`).Scan(&n)
	return n
}

func (d *DB) users() []User {
	rows, err := d.sql.Query(`SELECT id,name,role,active,created,last_login FROM users ORDER BY created`)
	if err != nil {
		return nil
	}
	defer rows.Close()
	out := []User{}
	for rows.Next() {
		var u User
		var act int
		if rows.Scan(&u.ID, &u.Name, &u.Role, &act, &u.Created, &u.LastLogin) == nil {
			u.Active = act == 1
			out = append(out, u)
		}
	}
	return out
}

func (d *DB) userByName(name string) (User, error) {
	var u User
	var act int
	err := d.sql.QueryRow(`SELECT id,name,pass,role,active,created,last_login FROM users WHERE name=?`, name).
		Scan(&u.ID, &u.Name, &u.Pass, &u.Role, &act, &u.Created, &u.LastLogin)
	if err != nil {
		return u, errNotFound
	}
	u.Active = act == 1
	return u, nil
}

func (d *DB) userByID(id string) (User, error) {
	var u User
	var act int
	err := d.sql.QueryRow(`SELECT id,name,pass,role,active,created,last_login FROM users WHERE id=?`, id).
		Scan(&u.ID, &u.Name, &u.Pass, &u.Role, &act, &u.Created, &u.LastLogin)
	if err != nil {
		return u, errNotFound
	}
	u.Active = act == 1
	return u, nil
}

func (d *DB) insertUser(u User) error {
	act := 0
	if u.Active {
		act = 1
	}
	_, err := d.sql.Exec(`INSERT INTO users(id,name,pass,role,active,created,last_login) VALUES(?,?,?,?,?,?,?)`,
		u.ID, u.Name, u.Pass, u.Role, act, u.Created, u.LastLogin)
	return err
}

func (d *DB) updateUser(id string, role *string, active *bool, pass *string) error {
	if role != nil {
		if _, err := d.sql.Exec(`UPDATE users SET role=? WHERE id=?`, *role, id); err != nil {
			return err
		}
	}
	if active != nil {
		act := 0
		if *active {
			act = 1
		}
		if _, err := d.sql.Exec(`UPDATE users SET active=? WHERE id=?`, act, id); err != nil {
			return err
		}
	}
	if pass != nil {
		if _, err := d.sql.Exec(`UPDATE users SET pass=? WHERE id=?`, *pass, id); err != nil {
			return err
		}
	}
	return nil
}

func (d *DB) deleteUser(id string) {
	d.sql.Exec(`DELETE FROM users WHERE id=?`, id)
	d.sql.Exec(`DELETE FROM sessions WHERE user_id=?`, id)
	d.compact()
}

func (d *DB) touchLogin(id string) {
	d.sql.Exec(`UPDATE users SET last_login=? WHERE id=?`, nowUnix(), id)
}

/* ---------- sessions ---------- */
func (d *DB) createSession(token, userID string, expires int64) {
	d.sql.Exec(`INSERT INTO sessions(token,user_id,created,expires) VALUES(?,?,?,?)`, token, userID, nowUnix(), expires)
}

func (d *DB) sessionUser(token string) (User, bool) {
	var uid string
	var exp int64
	if err := d.sql.QueryRow(`SELECT user_id,expires FROM sessions WHERE token=?`, token).Scan(&uid, &exp); err != nil {
		return User{}, false
	}
	if exp < nowUnix() {
		d.sql.Exec(`DELETE FROM sessions WHERE token=?`, token)
		d.compact()
		return User{}, false
	}
	u, err := d.userByID(uid)
	if err != nil || !u.Active {
		return User{}, false
	}
	return u, true
}

func (d *DB) deleteSession(token string) {
	d.sql.Exec(`DELETE FROM sessions WHERE token=?`, token)
	d.compact()
}

func (d *DB) ExecDeleteSessions(userID string) {
	d.sql.Exec(`DELETE FROM sessions WHERE user_id=?`, userID)
	d.compact()
}

/* ---------- audit ---------- */
func (d *DB) audit(user, action string) {
	d.sql.Exec(`INSERT INTO audit(ts,user,action) VALUES(?,?,?)`, nowUnix(), user, action)
	d.sql.Exec(`DELETE FROM audit WHERE id NOT IN (SELECT id FROM audit ORDER BY id DESC LIMIT 200)`)
	d.compact()
}

type AuditEntry struct {
	Time   int64  `json:"t"`
	User   string `json:"user"`
	Action string `json:"action"`
}

func (d *DB) auditList(n int) []AuditEntry {
	rows, err := d.sql.Query(`SELECT ts,user,action FROM audit ORDER BY id DESC LIMIT ?`, n)
	if err != nil {
		return nil
	}
	defer rows.Close()
	out := []AuditEntry{}
	for rows.Next() {
		var a AuditEntry
		if rows.Scan(&a.Time, &a.User, &a.Action) == nil {
			out = append(out, a)
		}
	}
	return out
}

/* ---------- tasks ---------- */
type Task struct {
	ID        int64   `json:"id"`
	Name      string  `json:"name"`
	Hash      string  `json:"hash"`
	Size      float64 `json:"size"`
	Site      string  `json:"site"`
	Status    string  `json:"status"`
	Progress  int     `json:"progress"`
	SrcClient string  `json:"srcClient,omitempty"`
	SrcHash   string  `json:"srcHash,omitempty"`
	SavePath  string  `json:"savePath,omitempty"`
	Created   int64   `json:"created"`
	Updated   int64   `json:"updated"`
}

func (d *DB) addTask(t *Task) error {
	res, err := d.sql.Exec(`INSERT INTO tasks(name,hash,size,site,status,progress,src_client,src_hash,save_path,created,updated)
		VALUES(?,?,?,?,?,?,?,?,?,?,?)`, t.Name, t.Hash, t.Size, t.Site, t.Status, t.Progress, t.SrcClient, t.SrcHash, t.SavePath, nowUnix(), nowUnix())
	if err != nil {
		return err
	}
	t.ID, _ = res.LastInsertId()
	return nil
}

func (d *DB) updateTask(t *Task) {
	t.Updated = nowUnix()
	d.sql.Exec(`UPDATE tasks SET name=?,hash=?,size=?,site=?,status=?,progress=?,save_path=?,updated=? WHERE id=?`,
		t.Name, t.Hash, t.Size, t.Site, t.Status, t.Progress, t.SavePath, t.Updated, t.ID)
}

func (d *DB) setTaskStatus(id int64, status string, progress int) {
	d.sql.Exec(`UPDATE tasks SET status=?,progress=?,updated=? WHERE id=?`, status, progress, nowUnix(), id)
}

func (d *DB) tasksList() []Task {
	rows, err := d.sql.Query(`SELECT id,name,hash,size,site,status,progress,src_client,src_hash,save_path,created,updated FROM tasks ORDER BY id DESC`)
	if err != nil {
		return nil
	}
	defer rows.Close()
	out := []Task{}
	for rows.Next() {
		var t Task
		if rows.Scan(&t.ID, &t.Name, &t.Hash, &t.Size, &t.Site, &t.Status, &t.Progress, &t.SrcClient, &t.SrcHash, &t.SavePath, &t.Created, &t.Updated) == nil {
			out = append(out, t)
		}
	}
	return out
}

func (d *DB) taskByID(id int64) (Task, error) {
	var t Task
	err := d.sql.QueryRow(`SELECT id,name,hash,size,site,status,progress,src_client,src_hash,save_path,created,updated FROM tasks WHERE id=?`, id).
		Scan(&t.ID, &t.Name, &t.Hash, &t.Size, &t.Site, &t.Status, &t.Progress, &t.SrcClient, &t.SrcHash, &t.SavePath, &t.Created, &t.Updated)
	if err != nil {
		return t, errNotFound
	}
	return t, nil
}

func (d *DB) taskExists(srcClient, srcHash string) bool {
	var id int64
	err := d.sql.QueryRow(`SELECT id FROM tasks WHERE src_client=? AND src_hash=?`, srcClient, srcHash).Scan(&id)
	return err == nil
}

// markInjected 记录程序注入回下载器的种子 infohash，扫描时据此跳过辅种种子。
func (d *DB) markInjected(client, hash string) {
	if client == "" || hash == "" {
		return
	}
	d.sql.Exec(`INSERT OR IGNORE INTO injected(client, hash) VALUES(?, ?)`, client, hash)
}

// isInjected 判断某个种子是否是本程序注入的辅种（避免重复扫描）。
func (d *DB) isInjected(client, hash string) bool {
	var n int
	err := d.sql.QueryRow(`SELECT 1 FROM injected WHERE client=? AND hash=?`, client, hash).Scan(&n)
	return err == nil
}

// clearTasks 清空全部任务，保留注入标记（injected）：
// 重新扫描时源种子会重建，而程序注入过的辅种种子仍被跳过，避免把辅种再扫一遍。
func (d *DB) clearTasks() {
	d.sql.Exec(`DELETE FROM tasks`)
	d.compact()
}

// clearInjected 清空注入标记，使所有种子（含历史辅种）都参与下一次扫描。
func (d *DB) clearInjected() {
	d.sql.Exec(`DELETE FROM injected`)
	d.compact()
}

func (d *DB) deleteTask(id int64) {
	d.sql.Exec(`DELETE FROM tasks WHERE id=?`, id)
	d.compact()
}

func (d *DB) resetInterrupted() {
	d.sql.Exec(`UPDATE tasks SET status='hashing', progress=0, site='' WHERE status IN ('hashing','querying','matched','downloading')`)
}

/* ---------- activity & events ---------- */
func (d *DB) logActivity(html, color string) {
	d.sql.Exec(`INSERT INTO activity(ts,html,color) VALUES(?,?,?)`, nowUnix(), html, color)
	d.sql.Exec(`DELETE FROM activity WHERE id NOT IN (SELECT id FROM activity ORDER BY id DESC LIMIT 60)`)
	d.compact()
}

type ActivityEntry struct {
	Time  int64  `json:"t"`
	HTML  string `json:"html"`
	Color string `json:"color"`
}

func (d *DB) activityList(n int) []ActivityEntry {
	rows, err := d.sql.Query(`SELECT ts,html,color FROM activity ORDER BY id DESC LIMIT ?`, n)
	if err != nil {
		return nil
	}
	defer rows.Close()
	out := []ActivityEntry{}
	for rows.Next() {
		var a ActivityEntry
		if rows.Scan(&a.Time, &a.HTML, &a.Color) == nil {
			out = append(out, a)
		}
	}
	return out
}

func (d *DB) logEvent(queue, msg, typ string) {
	d.sql.Exec(`INSERT INTO events(ts,queue,msg,type) VALUES(?,?,?,?)`, nowUnix(), queue, msg, typ)
	d.sql.Exec(`DELETE FROM events WHERE id NOT IN (SELECT id FROM events ORDER BY id DESC LIMIT 120)`)
	d.compact()
}

type EventEntry struct {
	Time  int64  `json:"t"`
	Queue string `json:"q"`
	Msg   string `json:"msg"`
	Type  string `json:"type"`
}

func (d *DB) eventList(n int) []EventEntry {
	rows, err := d.sql.Query(`SELECT ts,queue,msg,type FROM events ORDER BY id DESC LIMIT ?`, n)
	if err != nil {
		return nil
	}
	defer rows.Close()
	out := []EventEntry{}
	for rows.Next() {
		var e EventEntry
		if rows.Scan(&e.Time, &e.Queue, &e.Msg, &e.Type) == nil {
			out = append(out, e)
		}
	}
	return out
}

/* ---------- task errors (结构化失败日志) ---------- */
type TaskError struct {
	Time     int64  `json:"t"`
	TaskID   int64  `json:"taskId"`
	TaskName string `json:"taskName"`
	SiteID   string `json:"siteId"`
	SiteName string `json:"siteName"`
	Stage    string `json:"stage"`
	Msg      string `json:"msg"`
}

// logTaskError 记录某任务在某阶段、某站点的失败原因。
// 每个任务最多保留 100 条，全局最多保留 3000 条，避免长期运行无限膨胀。
func (d *DB) logTaskError(taskID int64, taskName, siteID, siteName, stage, msg string) {
	if taskID <= 0 {
		return
	}
	d.sql.Exec(`INSERT INTO task_errors(ts,task_id,task_name,site_id,site_name,stage,msg) VALUES(?,?,?,?,?,?,?)`,
		nowUnix(), taskID, taskName, siteID, siteName, stage, msg)
	d.sql.Exec(`DELETE FROM task_errors WHERE task_id=? AND id NOT IN (SELECT id FROM task_errors WHERE task_id=? ORDER BY id DESC LIMIT 100)`, taskID, taskID)
	d.sql.Exec(`DELETE FROM task_errors WHERE id NOT IN (SELECT id FROM task_errors ORDER BY id DESC LIMIT 3000)`)
}

func (d *DB) taskErrorsFor(taskID int64) []TaskError {
	rows, err := d.sql.Query(`SELECT ts,task_id,task_name,site_id,site_name,stage,msg FROM task_errors WHERE task_id=? ORDER BY id DESC LIMIT 100`, taskID)
	if err != nil {
		return nil
	}
	defer rows.Close()
	out := []TaskError{}
	for rows.Next() {
		var e TaskError
		if rows.Scan(&e.Time, &e.TaskID, &e.TaskName, &e.SiteID, &e.SiteName, &e.Stage, &e.Msg) == nil {
			out = append(out, e)
		}
	}
	return out
}

// recentTaskErrors 返回全局最近的失败记录，供事件日志统一检索（站点名/种子名）。
func (d *DB) recentTaskErrors(n int) []TaskError {
	rows, err := d.sql.Query(`SELECT ts,task_id,task_name,site_id,site_name,stage,msg FROM task_errors ORDER BY id DESC LIMIT ?`, n)
	if err != nil {
		return nil
	}
	defer rows.Close()
	out := []TaskError{}
	for rows.Next() {
		var e TaskError
		if rows.Scan(&e.Time, &e.TaskID, &e.TaskName, &e.SiteID, &e.SiteName, &e.Stage, &e.Msg) == nil {
			out = append(out, e)
		}
	}
	return out
}

func (d *DB) clearTaskErrors(taskID int64) {
	d.sql.Exec(`DELETE FROM task_errors WHERE task_id=?`, taskID)
	d.compact()
}

func (d *DB) clearAllTaskErrors() {
	d.sql.Exec(`DELETE FROM task_errors`)
	d.compact()
}
