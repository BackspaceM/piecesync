package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"regexp"
	"strings"
	"time"

	"golang.org/x/crypto/bcrypt"
)

type ctxKey int

const ctxUser ctxKey = 0

const sessCookie = "ps_sess"

var nameRe = regexp.MustCompile(`^[a-zA-Z0-9_\-\x{4e00}-\x{9fa5}]{2,24}$`)

func newToken() string {
	b := make([]byte, 24)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func apiErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]any{"error": msg})
}

type App struct {
	db  *DB
	st  *Store
	eng *Engine
}

func (a *App) userFromReq(r *http.Request) (User, bool) {
	c, err := r.Cookie(sessCookie)
	if err != nil {
		return User{}, false
	}
	return a.db.sessionUser(c.Value)
}

func (a *App) requireAuth(roles ...string) func(http.HandlerFunc) http.HandlerFunc {
	return func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			u, ok := a.userFromReq(r)
			if !ok {
				apiErr(w, 401, "未登录或会话已过期")
				return
			}
			if len(roles) > 0 {
				allowed := false
				for _, role := range roles {
					if u.Role == role {
						allowed = true
						break
					}
				}
				if !allowed {
					apiErr(w, 403, "当前账户无权执行此操作")
					return
				}
			}
			next(w, r.WithContext(context.WithValue(r.Context(), ctxUser, u)))
		}
	}
}

func userFromCtx(r *http.Request) User {
	u, _ := r.Context().Value(ctxUser).(User)
	return u
}

func publicUser(u User) User {
	u.Pass = ""
	return u
}

func (a *App) handleAuthStatus(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, map[string]any{"installed": a.db.userCount() > 0})
}

func (a *App) handleAuthMe(w http.ResponseWriter, r *http.Request) {
	u, ok := a.userFromReq(r)
	if !ok {
		apiErr(w, 401, "未登录")
		return
	}
	writeJSON(w, 200, publicUser(u))
}

type credReq struct {
	Name     string `json:"name"`
	Pass     string `json:"pass"`
	Remember bool   `json:"remember"`
}

func (a *App) handleRegister(w http.ResponseWriter, r *http.Request) {
	if a.db.userCount() > 0 {
		apiErr(w, 403, "系统已完成初始化，请直接登录")
		return
	}
	var req credReq
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&req); err != nil {
		apiErr(w, 400, "请求格式错误")
		return
	}
	req.Name = strings.TrimSpace(req.Name)
	if !nameRe.MatchString(req.Name) {
		apiErr(w, 400, "用户名需为 2-24 位字母、数字、下划线或中文")
		return
	}
	if len(req.Pass) < 8 {
		apiErr(w, 400, "密码至少 8 位")
		return
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(req.Pass), bcrypt.DefaultCost)
	if err != nil {
		apiErr(w, 500, "密码处理失败")
		return
	}
	u := User{ID: "u" + newToken()[:10], Name: req.Name, Pass: string(hash), Role: "admin", Active: true, Created: nowUnix()}
	if err := a.db.insertUser(u); err != nil {
		apiErr(w, 409, "用户名已存在")
		return
	}
	a.startSession(w, u, req.Remember)
	a.db.audit(u.Name, "完成初始化，创建管理员账户")
	a.db.logActivity("初始化完成，管理员 "+esc(u.Name)+" 已创建", "violet")
	writeJSON(w, 200, publicUser(u))
}

func (a *App) handleLogin(w http.ResponseWriter, r *http.Request) {
	var req credReq
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&req); err != nil {
		apiErr(w, 400, "请求格式错误")
		return
	}
	u, err := a.db.userByName(strings.TrimSpace(req.Name))
	if err != nil || bcrypt.CompareHashAndPassword([]byte(u.Pass), []byte(req.Pass)) != nil {
		time.Sleep(300 * time.Millisecond)
		apiErr(w, 401, "用户名或密码错误")
		return
	}
	if !u.Active {
		apiErr(w, 403, "账户已被停用，请联系管理员")
		return
	}
	a.startSession(w, u, req.Remember)
	a.db.touchLogin(u.ID)
	a.db.audit(u.Name, "登录")
	writeJSON(w, 200, publicUser(u))
}

func (a *App) startSession(w http.ResponseWriter, u User, remember bool) {
	token := newToken()
	ttl := 12 * time.Hour
	if remember {
		ttl = 30 * 24 * time.Hour
	}
	a.db.createSession(token, u.ID, time.Now().Add(ttl).Unix())
	http.SetCookie(w, &http.Cookie{
		Name: sessCookie, Value: token, Path: "/", HttpOnly: true, SameSite: http.SameSiteLaxMode,
		MaxAge: int(ttl.Seconds()),
	})
}

func (a *App) handleLogout(w http.ResponseWriter, r *http.Request) {
	if c, err := r.Cookie(sessCookie); err == nil {
		a.db.deleteSession(c.Value)
	}
	http.SetCookie(w, &http.Cookie{Name: sessCookie, Value: "", Path: "/", MaxAge: -1, HttpOnly: true})
	writeJSON(w, 200, map[string]any{"ok": true})
}

/* ---------- users management ---------- */
func (a *App) handleUsersList(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, a.db.users())
}

type userPatch struct {
	Role     *string `json:"role"`
	Active   *bool   `json:"active"`
	Password *string `json:"password"`
}

func (a *App) handleUserCreate(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name string `json:"name"`
		Pass string `json:"pass"`
		Role string `json:"role"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&req); err != nil {
		apiErr(w, 400, "请求格式错误")
		return
	}
	req.Name = strings.TrimSpace(req.Name)
	if !nameRe.MatchString(req.Name) {
		apiErr(w, 400, "用户名需为 2-24 位字母、数字、下划线或中文")
		return
	}
	if len(req.Pass) < 8 {
		apiErr(w, 400, "密码至少 8 位")
		return
	}
	if !validRole(req.Role) {
		apiErr(w, 400, "角色无效")
		return
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(req.Pass), bcrypt.DefaultCost)
	if err != nil {
		apiErr(w, 500, "密码处理失败")
		return
	}
	u := User{ID: "u" + newToken()[:10], Name: req.Name, Pass: string(hash), Role: req.Role, Active: true, Created: nowUnix()}
	if err := a.db.insertUser(u); err != nil {
		apiErr(w, 409, "用户名已存在")
		return
	}
	a.db.audit(userFromCtx(r).Name, "创建用户 "+req.Name+"（"+req.Role+"）")
	writeJSON(w, 200, publicUser(u))
}

func (a *App) handleUserUpdate(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	target, err := a.db.userByID(id)
	if err != nil {
		apiErr(w, 404, "用户不存在")
		return
	}
	var req userPatch
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&req); err != nil {
		apiErr(w, 400, "请求格式错误")
		return
	}
	me := userFromCtx(r)
	if req.Role != nil {
		if !validRole(*req.Role) {
			apiErr(w, 400, "角色无效")
			return
		}
		if id == me.ID && *req.Role != "admin" {
			apiErr(w, 400, "不能撤销自己的管理员角色")
			return
		}
		if target.Role == "admin" && *req.Role != "admin" && a.adminCount() <= 1 {
			apiErr(w, 400, "至少保留一名管理员")
			return
		}
	}
	if req.Active != nil && !*req.Active {
		if id == me.ID {
			apiErr(w, 400, "不能停用当前登录的账户")
			return
		}
		if target.Role == "admin" && a.adminCount() <= 1 {
			apiErr(w, 400, "至少保留一名启用中的管理员")
			return
		}
	}
	var passHash *string
	if req.Password != nil && *req.Password != "" {
		if len(*req.Password) < 8 {
			apiErr(w, 400, "密码至少 8 位")
			return
		}
		h, err := bcrypt.GenerateFromPassword([]byte(*req.Password), bcrypt.DefaultCost)
		if err != nil {
			apiErr(w, 500, "密码处理失败")
			return
		}
		s := string(h)
		passHash = &s
	}
	if err := a.db.updateUser(id, req.Role, req.Active, passHash); err != nil {
		apiErr(w, 500, "更新失败")
		return
	}
	what := "更新用户 " + target.Name
	if passHash != nil {
		what = "重置密码 " + target.Name
		a.db.ExecDeleteSessions(id)
	}
	a.db.audit(me.Name, what)
	u, _ := a.db.userByID(id)
	writeJSON(w, 200, publicUser(u))
}

func (a *App) adminCount() int {
	n := 0
	for _, u := range a.db.users() {
		if u.Role == "admin" && u.Active {
			n++
		}
	}
	return n
}

func (a *App) handleUserDelete(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	me := userFromCtx(r)
	if id == me.ID {
		apiErr(w, 400, "不能删除当前登录的账户")
		return
	}
	target, err := a.db.userByID(id)
	if err != nil {
		apiErr(w, 404, "用户不存在")
		return
	}
	if target.Role == "admin" && a.adminCount() <= 1 {
		apiErr(w, 400, "至少保留一名管理员")
		return
	}
	a.db.deleteUser(id)
	a.db.audit(me.Name, "删除用户 "+target.Name)
	writeJSON(w, 200, map[string]any{"ok": true})
}
