package main

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"testing"

	_ "modernc.org/sqlite"
)

func TestDBAutoVacuum(t *testing.T) {
	path := filepath.Join(t.TempDir(), "t.db")
	d, err := openDB(path)
	if err != nil {
		t.Fatalf("openDB: %v", err)
	}
	defer d.sql.Close()

	var av int
	if err := d.sql.QueryRow(`PRAGMA auto_vacuum`).Scan(&av); err != nil {
		t.Fatal(err)
	}
	if av != 2 {
		t.Fatalf("auto_vacuum = %d, want INCREMENTAL(2)", av)
	}

	// 造一批任务再删掉，验证空闲页被回收、文件收缩。
	for i := 0; i < 200; i++ {
		if err := d.addTask(&Task{Name: "x", Hash: "x", SrcHash: fmt.Sprintf("src-%d", i), Status: "unmatched"}); err != nil {
			t.Fatal(err)
		}
	}
	var before int
	d.sql.QueryRow(`SELECT page_count FROM pragma_page_count`).Scan(&before)

	var ids []int64
	rows, _ := d.sql.Query(`SELECT id FROM tasks`)
	for rows.Next() {
		var id int64
		rows.Scan(&id)
		ids = append(ids, id)
	}
	rows.Close()
	for _, id := range ids {
		d.deleteTask(id)
	}

	var after, free int
	d.sql.QueryRow(`SELECT page_count FROM pragma_page_count`).Scan(&after)
	d.sql.QueryRow(`SELECT freelist_count FROM pragma_freelist_count`).Scan(&free)
	if after >= before {
		t.Fatalf("page_count 未收缩: before=%d after=%d freelist=%d", before, after, free)
	}
	if free > 2 {
		t.Fatalf("freelist 未回收: %d 页仍空闲", free)
	}
}

func TestInjectedDedup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "injected.db")
	d, err := openDB(path)
	if err != nil {
		t.Fatalf("openDB: %v", err)
	}
	defer d.sql.Close()

	c, h := "tr-1", "aabbccdd"
	if d.isInjected(c, h) {
		t.Fatal("新库不应有注入标记")
	}
	d.markInjected(c, h)
	if !d.isInjected(c, h) {
		t.Fatal("markInjected 后应命中")
	}
	if d.isInjected("other", h) || d.isInjected(c, "ffff") {
		t.Fatal("注入标记应按 (client,hash) 隔离")
	}
	d.markInjected(c, h) // 重复写入不应报错
	if err := d.addTask(&Task{Name: "x", SrcHash: "src", Status: "unmatched"}); err != nil {
		t.Fatal(err)
	}
	// 清空任务保留注入标记
	d.clearTasks()
	if !d.isInjected(c, h) {
		t.Fatal("clearTasks 应保留注入标记")
	}
	var n int
	d.sql.QueryRow(`SELECT COUNT(*) FROM tasks`).Scan(&n)
	if n != 0 {
		t.Fatalf("clearTasks 后任务数 = %d, want 0", n)
	}
	// 彻底清空连标记一起清
	d.clearInjected()
	if d.isInjected(c, h) {
		t.Fatal("clearInjected 后不应再有注入标记")
	}
}

func TestDBMigrationFromLegacy(t *testing.T) {
	path := filepath.Join(t.TempDir(), "legacy.db")
	// 先以默认（NONE）模式建库并制造空闲页，模拟旧版本数据库
	sdb, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	sdb.Exec(`CREATE TABLE tasks(id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, hash TEXT NOT NULL DEFAULT '', size REAL NOT NULL DEFAULT 0, site TEXT NOT NULL DEFAULT '', status TEXT NOT NULL, progress INTEGER NOT NULL DEFAULT 0, src_client TEXT NOT NULL DEFAULT '', src_hash TEXT NOT NULL DEFAULT '', save_path TEXT NOT NULL DEFAULT '', created INTEGER NOT NULL, updated INTEGER NOT NULL)`)
	for i := 0; i < 200; i++ {
		sdb.Exec(`INSERT INTO tasks(name) VALUES('x')`)
	}
	sdb.Exec(`DELETE FROM tasks`)
	sdb.Close()

	// openDB 应自动迁移到 INCREMENTAL 并 VACUUM
	d, err := openDB(path)
	if err != nil {
		t.Fatal(err)
	}
	defer d.sql.Close()
	var av, free int
	d.sql.QueryRow(`PRAGMA auto_vacuum`).Scan(&av)
	d.sql.QueryRow(`SELECT freelist_count FROM pragma_freelist_count`).Scan(&free)
	if av != 2 {
		t.Fatalf("迁移后 auto_vacuum = %d, want 2", av)
	}
	if free > 2 {
		t.Fatalf("迁移后仍有 %d 个空闲页未回收", free)
	}
}
