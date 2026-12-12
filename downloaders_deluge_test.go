package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestDelugeClient(t *testing.T) {
	const hash = "0123456789abcdef0123456789abcdef01234567"
	filedump := base64.StdEncoding.EncodeToString([]byte("fake-torrent-bytes"))

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/json" {
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		var req struct {
			Method string `json:"method"`
			Params []any  `json:"params"`
		}
		json.NewDecoder(r.Body).Decode(&req)
		var result any
		switch req.Method {
		case "auth.login":
			if req.Params[0] != "pass" {
				t.Errorf("bad password: %v", req.Params[0])
			}
			result = true
		case "daemon.get_version":
			result = "2.1.1"
		case "core.get_torrents_status":
			result = map[string]any{
				hash: map[string]any{"name": "test", "hash": hash, "total_size": 1024,
					"progress": 1.0, "save_path": "/data", "state": "Seeding", "time_added": 123},
			}
		case "core.get_torrent_file":
			result = map[string]any{"filename": "x.torrent", "filedump": filedump}
		case "core.add_torrent_file":
			if len(req.Params) < 3 {
				t.Errorf("add params too short")
			}
			result = hash
		default:
			t.Errorf("unexpected method %s", req.Method)
			result = nil
		}
		json.NewEncoder(w).Encode(map[string]any{"result": result, "error": nil, "id": 1})
	}))
	defer srv.Close()

	c := newDeluge(srv.URL, "", "pass", "", false)
	ctx := context.Background()

	ver, api, err := c.Test(ctx)
	if err != nil || ver != "2.1.1" || !strings.Contains(api, "JSON-RPC") {
		t.Fatalf("Test: ver=%q api=%q err=%v", ver, api, err)
	}

	list, err := c.List(ctx)
	if err != nil || len(list) != 1 || list[0].Hash != hash || list[0].SavePath != "/data" {
		t.Fatalf("List: %+v err=%v", list, err)
	}

	torrent, err := c.TorrentFile(ctx, hash)
	if err != nil || string(torrent) != "fake-torrent-bytes" {
		t.Fatalf("TorrentFile: %q err=%v", torrent, err)
	}

	if err := c.Add(ctx, torrent, AddOpts{SavePath: "/data", SkipCheck: true}); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if !canExport(Client{Type: "Deluge"}) {
		t.Fatal("canExport(Deluge) = false")
	}
	if canExport(Client{Type: "uTorrent", TorrentsDir: ""}) {
		t.Fatal("canExport(uTorrent) should be false after removal")
	}
}
