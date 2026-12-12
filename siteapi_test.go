package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestQueryBuiltinNexus(t *testing.T) {
	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/pieces-hash" {
			t.Errorf("path = %s", r.URL.Path)
		}
		json.NewDecoder(r.Body).Decode(&gotBody)
		resp := map[string]any{"data": map[string]any{"abc123": 456}}
		json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	s := Site{Mode: "nexus", URL: srv.URL + "/api/pieces-hash", Token: "mypass"}
	res, err := querySite(context.Background(), s, "abc123")
	if err != nil {
		t.Fatalf("querySite: %v", err)
	}
	if res == nil {
		t.Fatal("expected hit")
	}
	if res.TorrentID != "456" {
		t.Fatalf("torrent id = %s", res.TorrentID)
	}
	if !strings.Contains(res.DownloadURL, "id=456") || !strings.Contains(res.DownloadURL, "passkey=mypass") {
		t.Fatalf("download url = %s", res.DownloadURL)
	}
	ph, ok := gotBody["pieces_hash"].([]any)
	if !ok || len(ph) != 1 || ph[0] != "abc123" {
		t.Fatalf("pieces_hash body = %v", gotBody["pieces_hash"])
	}
	if gotBody["passkey"] != "mypass" {
		t.Fatalf("passkey body = %v", gotBody["passkey"])
	}
}

func TestQueryBuiltinNexusMiss(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{}})
	}))
	defer srv.Close()
	s := Site{Mode: "nexus", URL: srv.URL + "/api/pieces-hash", Token: "k"}
	res, err := querySite(context.Background(), s, "nope")
	if err != nil || res != nil {
		t.Fatalf("expected miss, got res=%v err=%v", res, err)
	}
}

func TestQueryBuiltinHDWing(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer tok123" {
			t.Errorf("auth = %q", got)
		}
		json.NewEncoder(w).Encode(map[string]any{
			"ret": 0,
			"data": map[string]any{"DATA": map[string]any{
				"torrent_id": 789, "download_url": "https://hdwing.org/download.php?hash=abc",
			}},
		})
	}))
	defer srv.Close()
	s := Site{Mode: "hdwing", URL: srv.URL, Token: "tok123"}
	res, err := querySite(context.Background(), s, "somehash")
	if err != nil {
		t.Fatalf("querySite: %v", err)
	}
	if res == nil || res.TorrentID != "789" {
		t.Fatalf("res = %+v", res)
	}
	if res.DownloadURL != "https://hdwing.org/download.php?hash=abc" {
		t.Fatalf("url = %s", res.DownloadURL)
	}
}
