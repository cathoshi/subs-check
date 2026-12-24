package save

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/beck-8/subs-check/config"
)

func TestParseTimeFromFilename(t *testing.T) {
	tests := []struct {
		name string
		ok   bool
	}{
		{"all_2026-04-07_143025.yaml", true},   // 秒级
		{"all_2026-04-07_143025_1.yaml", true}, // 同秒序号
		{"all_2026-04-07_143025_12.yaml", true},
		{"all_2026-04-07_1430.yaml", true}, // 旧版分钟级
		{"all_bad.yaml", false},
		{"other_2026-04-07_143025.yaml", false},
	}
	for _, tc := range tests {
		_, got := parseTimeFromFilename(tc.name)
		if got != tc.ok {
			t.Errorf("parseTimeFromFilename(%q) ok = %v, want %v", tc.name, got, tc.ok)
		}
	}
}

// TestSaveHistory_NoOverwriteInSameSecond 验证同一秒内多次保存不会互相覆盖。
func TestSaveHistory_NoOverwriteInSameSecond(t *testing.T) {
	dir := t.TempDir()
	orig := *config.Get()
	t.Cleanup(func() { restored := orig; config.Store(&restored) })
	cfg := *config.Get()
	cfg.OutputDir = dir
	config.Store(&cfg)

	SaveHistory([]byte("first\n"))
	SaveHistory([]byte("second\n"))

	files, err := filepath.Glob(filepath.Join(dir, historyDir, historyPrefix+"*.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 2 {
		t.Fatalf("快照数 = %d, want 2 (同秒两次保存应各留一份)", len(files))
	}
	seen := map[string]bool{}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		seen[string(b)] = true
	}
	if !seen["first\n"] || !seen["second\n"] {
		t.Errorf("两份快照内容应分别为 first/second, got %v", seen)
	}
}

// TestNextHistoryPath_SkipsExistingAndStopsOnStatError 验证同秒冲突时递增序号，
// 且 Stat 返回非 NotExist 错误时直接返回路径而不会无限循环。
func TestNextHistoryPath_SkipsExistingAndStopsOnStatError(t *testing.T) {
	dir := t.TempDir()
	base := "all_2026-04-07_143025"
	if err := os.Mkdir(filepath.Join(dir, base+".yaml"), 0o755); err != nil {
		t.Fatal(err)
	}
	if got, want := nextHistoryPath(dir, base), filepath.Join(dir, base+"_1.yaml"); got != want {
		t.Fatalf("同名路径被占用时应递增序号: got %q, want %q", got, want)
	}

	done := make(chan string, 1)
	go func() { done <- nextHistoryPath(dir, "bad\x00name") }()
	select {
	case got := <-done:
		if len(got) == 0 {
			t.Fatal("应返回候选路径")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Stat 返回非 NotExist 错误时 nextHistoryPath 不应无限循环")
	}
}
