package proxies

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/beck-8/subs-check/config"
)

// setupBlacklistTest 隔离配置与全局状态存储，返回状态文件路径。
func setupBlacklistTest(t *testing.T, auto config.SubBlacklistAutoConfig, mutate func(c *config.Config)) string {
	t.Helper()
	orig := *config.Get()
	t.Cleanup(func() { restored := orig; config.Store(&restored) })

	oldStore := globalSubBlacklistStore
	globalSubBlacklistStore = &subBlacklistStore{}
	t.Cleanup(func() { globalSubBlacklistStore = oldStore })

	statePath := filepath.Join(t.TempDir(), "state.json")
	auto.StateFile = statePath
	cfg := orig
	cfg.SubBlacklistAuto = auto
	cfg.SubBlacklist = nil
	cfg.SubWhitelist = nil
	cfg.SubBlacklistFile = ""
	if mutate != nil {
		mutate(&cfg)
	}
	config.Store(&cfg)
	return statePath
}

func readState(t *testing.T, path string) blacklistState {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("读取状态文件失败: %v", err)
	}
	var st blacklistState
	if err := json.Unmarshal(data, &st); err != nil {
		t.Fatalf("解析状态文件失败: %v", err)
	}
	return st
}

func setBlacklistedAt(t *testing.T, key string, ts time.Time) {
	t.Helper()
	store := globalSubBlacklistStore
	store.mu.Lock()
	defer store.mu.Unlock()
	store.ensureLoadedLocked()
	st := store.state.Entries[key]
	if st == nil {
		st = &sourceState{}
		store.state.Entries[key] = st
	}
	st.BlacklistedAt = ts
	store.dirty = true
	if err := store.saveLocked(); err != nil {
		t.Fatalf("保存状态失败: %v", err)
	}
}

func TestBlacklistKey_Normalizes(t *testing.T) {
	orig := *config.Get()
	t.Cleanup(func() { restored := orig; config.Store(&restored) })

	base := "https://raw.githubusercontent.com/a/b/main/c.yaml"
	cfg := orig
	cfg.GithubProxy = ""
	config.Store(&cfg)

	tests := []struct{ in, want string }{
		{base, base},
		{"https://ghproxy.net/" + base, base},
		{"https://raw.githubusercontent.com/a/b/refs/heads/main/c.yaml/", base},
		{`"` + base + `"`, base},
		{base + "#备注", base},
		{"https://ghproxy.net/" + base + "/#tag", base},
		{"raw.githubusercontent.com/a/b/main/c.yaml", base},
	}
	for _, tc := range tests {
		if got := blacklistKey(tc.in); got != tc.want {
			t.Errorf("blacklistKey(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	cfg.GithubProxy = "https://ghfast.top/"
	config.Store(&cfg)
	if got := blacklistKey("https://ghfast.top/" + base); got != base {
		t.Errorf("应剥离 github-proxy 前缀: got %q, want %q", got, base)
	}
}

func TestFilterSubEntries_ManualWinsAndFileSupport(t *testing.T) {
	s1 := "https://example.com/a.yaml"
	s2 := "https://ghproxy.net/https://example.com/b.yaml" // 手动黑名单里写规范形式
	s3 := "https://example.com/c.yaml"
	s4 := "https://example.com/d.yaml"

	dir := t.TempDir()
	listFile := filepath.Join(dir, "manual.txt")
	content := "# comment\n\n" + s2 + "\n"
	if err := os.WriteFile(listFile, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	setupBlacklistTest(t, config.SubBlacklistAutoConfig{
		Enable: true, MaxSuccessRate: 0.1, MinNodes: 5, FailRounds: 2, Cooldown: "24h",
	}, func(c *config.Config) {
		c.SubBlacklist = []string{s1, "  " + s1 + "/ "}
		c.SubWhitelist = []string{s1, s3}
		c.SubBlacklistFile = listFile
	})
	// s3 被白名单放行；先给它塞一条自动拉黑记录也不应被排除
	setBlacklistedAt(t, blacklistKey(s3), time.Now())

	entries := []subEntry{
		{url: s1, source: "test"},
		{url: s2, source: "test"},
		{url: s3, source: "test"},
		{url: s4, source: "test"},
	}
	kept, stats := filterSubEntries(entries, time.Now())
	if len(kept) != 2 || kept[0].url != s3 || kept[1].url != s4 {
		t.Fatalf("保留条目异常: %+v", kept)
	}
	if stats.Manual != 2 {
		t.Errorf("手动黑名单计数 = %d, want 2", stats.Manual)
	}
	if stats.Whitelisted != 1 {
		t.Errorf("白名单豁免计数 = %d, want 1", stats.Whitelisted)
	}
}

func TestFilterSubEntries_AutoCooldownAndPermanent(t *testing.T) {
	s1 := "https://example.com/a.yaml"
	s2 := "https://example.com/b.yaml"
	now := time.Now()

	setupBlacklistTest(t, config.SubBlacklistAutoConfig{
		Enable: true, MaxSuccessRate: 0.1, MinNodes: 5, FailRounds: 1, Cooldown: "24h",
	}, nil)
	// s1 冷却中，s2 已到期
	setBlacklistedAt(t, blacklistKey(s1), now.Add(-1*time.Hour))
	setBlacklistedAt(t, blacklistKey(s2), now.Add(-25*time.Hour))

	kept, stats := filterSubEntries([]subEntry{{url: s1, source: "t"}, {url: s2, source: "t"}}, now)
	if len(kept) != 1 || kept[0].url != s2 {
		t.Fatalf("冷却期内应排除 s1、放行到期的 s2: %+v", kept)
	}
	if stats.Auto != 1 || stats.Retry != 1 {
		t.Errorf("统计异常: %+v", stats)
	}

	// cooldown=0s 表示永久拉黑：到期的也排除
	cfg := *config.Get()
	cfg.SubBlacklistAuto.Cooldown = "0s"
	config.Store(&cfg)
	kept, stats = filterSubEntries([]subEntry{{url: s1, source: "t"}, {url: s2, source: "t"}}, now)
	if len(kept) != 0 || stats.Auto != 2 {
		t.Fatalf("永久拉黑应排除全部: kept=%+v stats=%+v", kept, stats)
	}

	// 自动拉黑关闭时全部放行
	cfg = *config.Get()
	cfg.SubBlacklistAuto.Enable = false
	config.Store(&cfg)
	kept, _ = filterSubEntries([]subEntry{{url: s1, source: "t"}, {url: s2, source: "t"}}, now)
	if len(kept) != 2 {
		t.Fatalf("关闭自动拉黑后应全部放行: %+v", kept)
	}
}

func TestFinishSubRound_AutoBlacklistLifecycle(t *testing.T) {
	s := "https://example.com/a.yaml"
	k := blacklistKey(s)
	statePath := setupBlacklistTest(t, config.SubBlacklistAutoConfig{
		Enable: true, MaxSuccessRate: 0.1, MinNodes: 5, FailRounds: 2, Cooldown: "24h",
	}, nil)

	// 连续两轮低成功率 → 第二轮拉黑
	for i := 1; i <= 2; i++ {
		beginSubRound()
		noteFetch(k, nil)
		FinishSubRound(map[string]SubStats{s: {Total: 20, Success: 1}}, true)

		st := readState(t, statePath)
		entry := st.Entries[k]
		if entry == nil {
			t.Fatalf("第 %d 轮后缺少状态记录", i)
		}
		if entry.FailStreak != i {
			t.Errorf("第 %d 轮 fail_streak = %d, want %d", i, entry.FailStreak, i)
		}
		if i == 1 && !entry.BlacklistedAt.IsZero() {
			t.Fatal("未达 fail-rounds 不应拉黑")
		}
		if i == 2 && entry.BlacklistedAt.IsZero() {
			t.Fatal("达到 fail-rounds 应拉黑")
		}
	}

	// 重启（丢弃内存状态）后仍能从文件加载并生效
	globalSubBlacklistStore = &subBlacklistStore{}
	kept, stats := filterSubEntries([]subEntry{{url: s, source: "t"}}, time.Now())
	if len(kept) != 0 || stats.Auto != 1 {
		t.Fatalf("重启后应仍按状态文件排除: kept=%+v stats=%+v", kept, stats)
	}

	// 冷却到期 → 重试放行
	setBlacklistedAt(t, k, time.Now().Add(-25*time.Hour))
	globalSubBlacklistStore = &subBlacklistStore{}
	kept, stats = filterSubEntries([]subEntry{{url: s, source: "t"}}, time.Now())
	if len(kept) != 1 || stats.Retry != 1 {
		t.Fatalf("冷却到期应放行重试: kept=%+v stats=%+v", kept, stats)
	}

	// 重试仍失败 → 重新计时（blacklisted_at 被刷新为近期）
	beginSubRound()
	noteFetch(k, nil)
	FinishSubRound(map[string]SubStats{s: {Total: 20, Success: 0}}, true)
	st := readState(t, statePath)
	if st.Entries[k] == nil || time.Since(st.Entries[k].BlacklistedAt) > time.Minute {
		t.Fatalf("重试失败应刷新 blacklisted_at: %+v", st.Entries[k])
	}

	// 再次到期并重试成功 → 从状态中移除
	setBlacklistedAt(t, k, time.Now().Add(-25*time.Hour))
	globalSubBlacklistStore = &subBlacklistStore{}
	beginSubRound()
	noteFetch(k, nil)
	FinishSubRound(map[string]SubStats{s: {Total: 20, Success: 18}}, true)
	st = readState(t, statePath)
	if _, ok := st.Entries[k]; ok {
		t.Fatalf("恢复后应删除条目: %+v", st.Entries[k])
	}
}

func TestFinishSubRound_NeutralFetchErrorAndUnreliable(t *testing.T) {
	s := "https://example.com/a.yaml"
	k := blacklistKey(s)
	statePath := setupBlacklistTest(t, config.SubBlacklistAutoConfig{
		Enable: true, MaxSuccessRate: 0.1, MinNodes: 5, FailRounds: 2, Cooldown: "24h",
	}, nil)

	// 样本不足 / 全被去重（Total=0）连续多轮仍不拉黑
	for i := 0; i < 5; i++ {
		beginSubRound()
		noteFetch(k, nil)
		FinishSubRound(map[string]SubStats{s: {Total: 3, Success: 0}}, true)
	}
	if _, err := os.Stat(statePath); err == nil {
		if st := readState(t, statePath); st.Entries[k] != nil && !st.Entries[k].BlacklistedAt.IsZero() {
			t.Fatalf("样本不足不应拉黑: %+v", st.Entries[k])
		}
	}

	// fetch-error 不需要样本数，直接计入失败并达到阈值后拉黑
	for i := 0; i < 2; i++ {
		beginSubRound()
		noteFetch(k, errors.New("boom"))
		FinishSubRound(map[string]SubStats{}, true)
	}
	st := readState(t, statePath)
	if st.Entries[k] == nil || st.Entries[k].BlacklistedAt.IsZero() {
		t.Fatalf("连续拉取失败应拉黑: %+v", st.Entries[k])
	}
	if st.Entries[k].LastReason != "fetch-error" {
		t.Errorf("last_reason = %q, want fetch-error", st.Entries[k].LastReason)
	}

	// reliable=false：即便失败累计达到阈值也不更新
	s2 := "https://example.com/b.yaml"
	k2 := blacklistKey(s2)
	for i := 0; i < 3; i++ {
		beginSubRound()
		noteFetch(k2, errors.New("boom"))
		FinishSubRound(map[string]SubStats{}, false)
	}
	st = readState(t, statePath)
	if st.Entries[k2] != nil {
		t.Fatalf("提前结束的轮次不应写入判定: %+v", st.Entries[k2])
	}
}

func TestFinishSubRound_MergesTagVariants(t *testing.T) {
	base := "https://example.com/a.yaml"
	k := blacklistKey(base)
	statePath := setupBlacklistTest(t, config.SubBlacklistAutoConfig{
		Enable: true, MaxSuccessRate: 0.1, MinNodes: 5, FailRounds: 1, Cooldown: "24h",
	}, nil)

	beginSubRound()
	noteFetch(k, nil)
	noteFetch(k, nil)
	// 两个 #备注 变体分别统计，合并后 Total=8 达到 min-nodes，Success=0 低于阈值 → 拉黑
	FinishSubRound(map[string]SubStats{
		base + "#a": {Total: 4, Success: 0},
		base + "#b": {Total: 4, Success: 0},
	}, true)
	st := readState(t, statePath)
	if st.Entries[k] == nil || st.Entries[k].LastTotal != 8 {
		t.Fatalf("同源 #备注 变体应合并统计: %+v", st.Entries[k])
	}
}

func TestSubBlacklistStore_CorruptStateRecovers(t *testing.T) {
	s := "https://example.com/a.yaml"
	statePath := setupBlacklistTest(t, config.SubBlacklistAutoConfig{
		Enable: true, MaxSuccessRate: 0.1, MinNodes: 5, FailRounds: 1, Cooldown: "24h",
	}, nil)
	if err := os.WriteFile(statePath, []byte("{not-json"), 0o600); err != nil {
		t.Fatal(err)
	}

	// 损坏文件不应误杀任何源，且应被备份
	kept, stats := filterSubEntries([]subEntry{{url: s, source: "t"}}, time.Now())
	if len(kept) != 1 || stats.Auto != 0 {
		t.Fatalf("损坏状态不应导致排除: kept=%+v stats=%+v", kept, stats)
	}
	backups, _ := filepath.Glob(statePath + ".corrupt-*")
	if len(backups) != 1 {
		t.Fatalf("损坏状态应被备份一份, got %v", backups)
	}

	// 后续失败轮次仍能正常写入新状态
	beginSubRound()
	noteFetch(blacklistKey(s), errors.New("boom"))
	FinishSubRound(map[string]SubStats{}, true)
	st := readState(t, statePath)
	if st.Entries[blacklistKey(s)] == nil || st.Entries[blacklistKey(s)].BlacklistedAt.IsZero() {
		t.Fatalf("损坏恢复后应可继续写入并拉黑: %+v", st.Entries)
	}
}

func TestResolveAutoSettings_InvalidFallsBackToDefaults(t *testing.T) {
	setupBlacklistTest(t, config.SubBlacklistAutoConfig{
		Enable: true, MaxSuccessRate: 2, MinNodes: 0, FailRounds: -1, Cooldown: "not-a-duration",
	}, nil)
	s := resolveAutoSettings()
	if s.maxRate != defaultAutoMaxSuccessRate || s.minNodes != defaultAutoMinNodes ||
		s.failRounds != defaultAutoFailRounds || s.cooldown != defaultAutoCooldown {
		t.Fatalf("非法配置应回落默认值: %+v", s)
	}

	cfg := *config.Get()
	cfg.SubBlacklistAuto = config.SubBlacklistAutoConfig{
		Enable: true, MaxSuccessRate: 0, MinNodes: 1, FailRounds: 1, Cooldown: "0s",
	}
	config.Store(&cfg)
	s = resolveAutoSettings()
	if s.maxRate != 0 || s.cooldown != 0 {
		t.Fatalf("0 值应保留原义（0%% 阈值 / 永久拉黑）: %+v", s)
	}
}

func TestFilterSubEntries_EmptyKeyKept(t *testing.T) {
	setupBlacklistTest(t, config.SubBlacklistAutoConfig{Enable: false}, nil)
	entries := []subEntry{{url: "", source: "t"}, {url: "  ", source: "t"}}
	kept, _ := filterSubEntries(entries, time.Now())
	if len(kept) != len(entries) {
		t.Fatalf("无法归一化的条目应原样保留: got %d", len(kept))
	}
}

// TestFinishSubRound_StateReadErrorKeepsFile 验证状态文件读取失败（如权限/EISDIR）时
// 不会用空状态覆盖原文件，下一轮可重新读取原有状态。
func TestFinishSubRound_StateReadErrorKeepsFile(t *testing.T) {
	s := "https://example.com/a.yaml"
	k := blacklistKey(s)
	statePath := setupBlacklistTest(t, config.SubBlacklistAutoConfig{
		Enable: true, MaxSuccessRate: 0.1, MinNodes: 1, FailRounds: 1, Cooldown: "24h",
	}, nil)

	// 用目录占位：ReadFile 返回 EISDIR（非 NotExist），模拟读取失败
	if err := os.Mkdir(statePath, 0o755); err != nil {
		t.Fatal(err)
	}

	beginSubRound()
	noteFetch(k, errors.New("boom"))
	FinishSubRound(map[string]SubStats{}, true)

	fi, err := os.Stat(statePath)
	if err != nil || !fi.IsDir() {
		t.Fatalf("读取失败时不应覆盖原路径: err=%v", err)
	}
	store := globalSubBlacklistStore
	store.mu.Lock()
	skip, loaded := store.skipPersist, store.loaded
	store.mu.Unlock()
	if !skip || loaded {
		t.Fatalf("读取失败应标记 skipPersist 且下轮重试读取: skip=%v loaded=%v", skip, loaded)
	}

	// 恢复为合法状态文件（预置 fail_streak=1）后，下一轮应重新读取并在其上累加
	if err := os.Remove(statePath); err != nil {
		t.Fatal(err)
	}
	seed := `{"version":1,"entries":{"` + k + `":{"fail_streak":1}}}`
	if err := os.WriteFile(statePath, []byte(seed), 0o600); err != nil {
		t.Fatal(err)
	}
	beginSubRound()
	noteFetch(k, errors.New("boom"))
	FinishSubRound(map[string]SubStats{}, true)
	st := readState(t, statePath)
	if st.Entries[k] == nil || st.Entries[k].FailStreak != 2 {
		t.Fatalf("恢复读取后应在原状态基础上累加: %+v", st.Entries[k])
	}
}
