package main

import (
	"net/http"
	"testing"
	"time"
)

func TestNotifyHTTPClient(t *testing.T) {
	fallback := &http.Client{Timeout: 5 * time.Second}

	// 留空 → 返回 fallback
	if got := notifyHTTPClient("  ", fallback, 12*time.Second); got != fallback {
		t.Fatal("empty proxy should return fallback")
	}

	cases := []struct {
		in       string
		wantHTTP bool // 是否设置了 http.Proxy
		wantDial bool // 是否设置了 socks5 dialer
	}{
		{"http://127.0.0.1:7890", true, false},
		{"https://user:pass@proxy.example:443", true, false},
		{"127.0.0.1:7890", true, false}, // 无协议默认 http
		{"socks5://127.0.0.1:1080", false, true},
		{"socks5://user:pass@127.0.0.1:1080", false, true},
		{"socks5h://127.0.0.1:1080", false, true},
		{"ftp://127.0.0.1:21", false, false}, // 不支持 → fallback
	}
	for _, c := range cases {
		hc := notifyHTTPClient(c.in, fallback, 12*time.Second)
		if !c.wantHTTP && !c.wantDial {
			if hc != fallback {
				t.Errorf("%s: unsupported scheme should fallback", c.in)
			}
			continue
		}
		if hc == fallback {
			t.Errorf("%s: unexpected fallback", c.in)
			continue
		}
		tr, ok := hc.Transport.(*http.Transport)
		if !ok {
			t.Errorf("%s: transport not *http.Transport", c.in)
			continue
		}
		if c.wantHTTP && tr.Proxy == nil {
			t.Errorf("%s: expected http proxy set", c.in)
		}
		if c.wantDial && tr.DialContext == nil && tr.Dial == nil {
			t.Errorf("%s: expected socks5 dialer set", c.in)
		}
		if hc.Timeout != 12*time.Second {
			t.Errorf("%s: timeout = %v", c.in, hc.Timeout)
		}
	}
}
