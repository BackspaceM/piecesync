package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func validTorrentBytes() []byte {
	info := "d4:name4:test6:lengthi1024e6:pieces" + bencodeString(string(make([]byte, 20))) + "e"
	return []byte("d4:info" + info + "e")
}

// 模拟 Transmission 对已存在种子返回 torrent-duplicate，验证不被当成新增注入。
func TestTransmissionAddDuplicate(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Method string `json:"method"`
		}
		json.NewDecoder(r.Body).Decode(&req)
		if req.Method != "torrent-add" {
			t.Errorf("unexpected method %s", req.Method)
		}
		// Transmission 对重复种子返回 torrent-duplicate（result 仍是 success）
		json.NewEncoder(w).Encode(map[string]any{
			"result": "success",
			"arguments": map[string]any{
				"torrent-duplicate": map[string]any{"id": 42, "name": "test"},
			},
		})
	}))
	defer srv.Close()

	c := newTR(srv.URL, "", "", "", false)
	added, err := c.Add(context.Background(), validTorrentBytes(), AddOpts{})
	if err != nil {
		t.Fatalf("Add err=%v", err)
	}
	if added {
		t.Fatal("torrent-duplicate 不应被算作新增注入")
	}
}

func TestTransmissionAddNew(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{
			"result": "success",
			"arguments": map[string]any{
				"torrent-added": map[string]any{"id": 43, "name": "test"},
			},
		})
	}))
	defer srv.Close()

	c := newTR(srv.URL, "", "", "", false)
	added, err := c.Add(context.Background(), validTorrentBytes(), AddOpts{})
	if err != nil || !added {
		t.Fatalf("新种子应 added=true, got added=%v err=%v", added, err)
	}
}
