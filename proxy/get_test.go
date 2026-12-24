package proxies

import (
	"testing"

	"github.com/beck-8/subs-check/config"
)

func TestNormSubURL(t *testing.T) {
	tests := []struct {
		in, want string
	}{
		{"https://raw.githubusercontent.com/a/b/main/c.yaml", "https://raw.githubusercontent.com/a/b/main/c.yaml"},
		{"https://raw.githubusercontent.com/a/b/main/c.yaml/", "https://raw.githubusercontent.com/a/b/main/c.yaml"},
		{"https://ghproxy.net/https://raw.githubusercontent.com/a/b/main/c.yaml", "https://raw.githubusercontent.com/a/b/main/c.yaml"},
		{"https://gh-proxy.com/https://raw.githubusercontent.com/a/b/main/c.yaml", "https://raw.githubusercontent.com/a/b/main/c.yaml"},
		{"https://raw.githubusercontent.com/a/b/refs/heads/main/c.yaml", "https://raw.githubusercontent.com/a/b/main/c.yaml"},
		{"https://raw.githubusercontent.com/a/b/refs/heads/master", "https://raw.githubusercontent.com/a/b/master"},
		{"raw.githubusercontent.com/a/b/main/c.yaml", "https://raw.githubusercontent.com/a/b/main/c.yaml"},
		{`"https://raw.githubusercontent.com/a/b/main/c.yaml"`, "https://raw.githubusercontent.com/a/b/main/c.yaml"},
		{"  ", ""},
	}
	for _, tc := range tests {
		if got := normSubURL(tc.in); got != tc.want {
			t.Errorf("normSubURL(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

// TestResolveSubUrls_DedupsEquivalentForms 验证同源不同写法只保留一条，
// 且实际请求 URL 保持首次出现的原始形式（不剥 ghproxy 前缀）。
func TestResolveSubUrls_DedupsEquivalentForms(t *testing.T) {
	orig := *config.Get()
	t.Cleanup(func() { restored := orig; config.Store(&restored) })

	s1 := "https://ghproxy.net/https://raw.githubusercontent.com/a/b/main/c.yaml"
	s2 := "https://raw.githubusercontent.com/a/b/refs/heads/main/c.yaml/"
	s3 := "https://raw.githubusercontent.com/x/y/main/z.yaml"

	cfg := *config.Get()
	cfg.SubUrls = []string{s1, s2, s3}
	cfg.SubUrlsRemote = nil
	config.Store(&cfg)

	entries, localNum, _ := resolveSubUrls()
	if localNum != 3 {
		t.Fatalf("localNum = %d, want 3", localNum)
	}
	if len(entries) != 2 {
		t.Fatalf("resolved = %d, want 2 (s1 与 s2 同源应合并)", len(entries))
	}
	if entries[0].url != s1 {
		t.Errorf("保留的 URL = %q, want 原始 %q", entries[0].url, s1)
	}
}

// TestGetSubTransport_CachesByKey 验证同一配置复用同一 Transport，
// 配置变化时重建，避免每次订阅抓取都新建连接池。
func TestGetSubTransport_CachesByKey(t *testing.T) {
	key := subTransportKey{skipTLSVerify: false, timeout: 10}
	t1 := getSubTransport(key)
	t2 := getSubTransport(key)
	if t1 != t2 {
		t.Fatal("相同 key 应复用同一个 Transport")
	}
	changed := key
	changed.skipTLSVerify = true
	t3 := getSubTransport(changed)
	if t3 == t1 {
		t.Fatal("配置变化后应重建 Transport")
	}
	if getSubTransport(key) == t3 {
		t.Fatal("再次切回原 key 应重建 Transport")
	}
}
