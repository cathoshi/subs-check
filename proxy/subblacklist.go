package proxies

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/beck-8/subs-check/config"
	"github.com/beck-8/subs-check/utils"
)

// 订阅源黑名单：手动名单 + 基于每轮检测成功率统计的自动拉黑。
//
// 生命周期与本轮检测绑定：
//   - GetProxies() 开头 beginSubRound() 建立本轮记录；
//   - resolveSubUrls() 去重后调用 filterSubEntries() 排除本轮不应拉取的源；
//   - 拉取协程通过 noteFetch() 记录每个源的拉取/解析结果；
//   - check 包的 checkSubscriptionSuccessRate() 在检测结束后调用
//     FinishSubRound() 合并统计、更新状态并持久化。
//
// 所有函数均按单轮串行调用约定设计（每轮一个检测 goroutine），内部用锁兼容
// 拉取协程的并发 noteFetch。

const (
	subBlacklistStateVersion = 1
	subBlacklistStateName    = "sub-blacklist.json"

	defaultAutoMaxSuccessRate float32 = 0.1
	defaultAutoMinNodes               = 5
	defaultAutoFailRounds             = 3
	defaultAutoCooldown               = 24 * time.Hour
)

// blacklistKey 返回手动/自动黑名单匹配用的规范化 key。
// 与去重用的 normSubURL 口径一致，另外去掉 #备注 片段并剥离 github-proxy 前缀，
// 使「同一源的不同写法」在匹配时等价；不会改变实际请求的 URL。
func blacklistKey(raw string) string {
	return blacklistKeyWith(raw, config.Get().GithubProxy)
}

// blacklistKeyWith 与 blacklistKey 相同，但由调用方显式传入 github-proxy，
// 保证同一轮过滤/统计只使用同一份配置快照。
func blacklistKeyWith(raw, githubProxy string) string {
	u := normSubURL(raw)
	if u == "" {
		return ""
	}
	if i := strings.IndexByte(u, '#'); i >= 0 {
		u = strings.TrimRight(strings.TrimSpace(u[:i]), "/")
	}
	if gp := strings.TrimRight(strings.TrimSpace(githubProxy), "/"); gp != "" {
		prefix := gp + "/"
		if strings.HasPrefix(u, prefix) && strings.Contains(u[len(prefix):], "://") {
			u = u[len(prefix):]
			if i := strings.IndexByte(u, '#'); i >= 0 {
				u = strings.TrimRight(strings.TrimSpace(u[:i]), "/")
			}
		}
	}
	return u
}

// autoSettings 是解析校验后的自动拉黑参数（非法值已回落到默认值）。
type autoSettings struct {
	enabled    bool
	maxRate    float32
	minNodes   int
	failRounds int
	cooldown   time.Duration // <= 0 表示永久拉黑，不自动重试
}

func resolveAutoSettings() autoSettings {
	c := config.Get().SubBlacklistAuto
	s := autoSettings{
		enabled:    c.Enable,
		maxRate:    c.MaxSuccessRate,
		minNodes:   c.MinNodes,
		failRounds: c.FailRounds,
		cooldown:   defaultAutoCooldown,
	}
	if s.maxRate < 0 || s.maxRate > 1 {
		warnOnce(fmt.Sprintf("max-success-rate=%v", c.MaxSuccessRate),
			"sub-blacklist-auto.max-success-rate 越界，回落默认值",
			"value", c.MaxSuccessRate, "default", defaultAutoMaxSuccessRate)
		s.maxRate = defaultAutoMaxSuccessRate
	}
	if s.minNodes < 1 {
		warnOnce(fmt.Sprintf("min-nodes=%d", c.MinNodes),
			"sub-blacklist-auto.min-nodes 非法，回落默认值",
			"value", c.MinNodes, "default", defaultAutoMinNodes)
		s.minNodes = defaultAutoMinNodes
	}
	if s.failRounds < 1 {
		warnOnce(fmt.Sprintf("fail-rounds=%d", c.FailRounds),
			"sub-blacklist-auto.fail-rounds 非法，回落默认值",
			"value", c.FailRounds, "default", defaultAutoFailRounds)
		s.failRounds = defaultAutoFailRounds
	}
	if raw := strings.TrimSpace(c.Cooldown); raw != "" {
		if d, err := time.ParseDuration(raw); err != nil {
			warnOnce("cooldown="+raw,
				"sub-blacklist-auto.cooldown 解析失败，回落默认值",
				"value", raw, "default", defaultAutoCooldown.String(), "err", err)
		} else {
			s.cooldown = d
		}
	}
	return s
}

// warnOnce 同一类配置错误只告警一次，避免每轮检测重复刷屏。
var warnedCfg sync.Map

func warnOnce(key, msg string, args ...any) {
	if _, loaded := warnedCfg.LoadOrStore(key, struct{}{}); !loaded {
		slog.Warn(msg, args...)
	}
}

// sourceState 是单个订阅源在状态文件里的记录。
type sourceState struct {
	FailStreak    int       `json:"fail_streak"`
	LastAttemptAt time.Time `json:"last_attempt_at,omitzero"`
	LastTotal     int       `json:"last_total,omitempty"`
	LastSuccess   int       `json:"last_success,omitempty"`
	LastReason    string    `json:"last_reason,omitempty"`
	BlacklistedAt time.Time `json:"blacklisted_at,omitzero"`
}

type blacklistState struct {
	Version   int                     `json:"version"`
	UpdatedAt time.Time               `json:"updated_at,omitzero"`
	Entries   map[string]*sourceState `json:"entries"`
}

// subBlacklistStore 持有内存状态并负责原子落盘。
type subBlacklistStore struct {
	mu     sync.Mutex
	path   string
	loaded bool
	dirty  bool
	// skipPersist 为 true 表示状态文件读取出现非 NotExist 错误（权限/EIO 等），
	// 本轮不落盘以免用空状态覆盖磁盘上的旧文件；下轮重新尝试读取。
	skipPersist bool
	state       blacklistState
}

var globalSubBlacklistStore = &subBlacklistStore{}

func resolveConfigRelativePath(p string) string {
	p = strings.TrimSpace(p)
	if p == "" || filepath.IsAbs(p) {
		return p
	}
	return filepath.Join(utils.ConfigDir(), p)
}

func subBlacklistStatePath() string {
	if p := resolveConfigRelativePath(config.Get().SubBlacklistAuto.StateFile); p != "" {
		return p
	}
	return filepath.Join(utils.CacheDir(), subBlacklistStateName)
}

// ensureLoadedLocked 在状态文件路径变化时切换（先把旧状态落盘再加载新路径），
// 首次调用时加载；损坏或未知版本的文件备份后按空状态继续，绝不因坏文件误杀。
func (s *subBlacklistStore) ensureLoadedLocked() {
	p := subBlacklistStatePath()
	if s.loaded && s.path == p {
		return
	}
	if s.loaded && s.dirty && s.path != "" {
		if err := s.saveLocked(); err != nil {
			slog.Warn("保存旧订阅源黑名单状态失败", "path", s.path, "err", err)
		}
	}
	s.path = p
	s.loaded = true
	s.dirty = false
	s.skipPersist = false
	s.state = blacklistState{Version: subBlacklistStateVersion, Entries: map[string]*sourceState{}}

	data, err := os.ReadFile(p)
	if err != nil {
		if !os.IsNotExist(err) {
			// 读失败（权限/EIO 等）：不能当作空状态落盘覆盖原文件。
			// 标记下轮重试读取，本轮内存里的更新不写盘。
			s.loaded = false
			s.skipPersist = true
			slog.Warn("读取订阅源黑名单状态失败，本轮不写入，下轮重试", "path", p, "err", err)
		}
		return
	}
	var st blacklistState
	if err := json.Unmarshal(data, &st); err != nil {
		s.backupCorruptLocked(p, err)
		return
	}
	if st.Version != subBlacklistStateVersion {
		s.backupCorruptLocked(p, fmt.Errorf("未知状态版本: %d", st.Version))
		return
	}
	if st.Entries == nil {
		st.Entries = map[string]*sourceState{}
	}
	s.state = st
}

func (s *subBlacklistStore) backupCorruptLocked(path string, cause error) {
	backup := path + ".corrupt-" + time.Now().Format("20060102-150405")
	if err := os.Rename(path, backup); err != nil {
		slog.Warn("订阅源黑名单状态损坏，备份失败，按空状态继续",
			"path", path, "cause", cause, "renameErr", err)
		return
	}
	slog.Warn("订阅源黑名单状态损坏，已备份并按空状态继续",
		"backup", backup, "cause", cause)
}

// saveLocked 原子写状态文件；失败时保留 dirty 以便下一轮重试。
// skipPersist 时跳过写入（保留原文件与 dirty），由调用方视作成功避免误报。
func (s *subBlacklistStore) saveLocked() error {
	if s.skipPersist {
		return nil
	}
	s.state.Version = subBlacklistStateVersion
	s.state.UpdatedAt = time.Now().UTC()
	data, err := json.MarshalIndent(&s.state, "", "  ")
	if err != nil {
		return err
	}
	if err := utils.WriteFileAtomic(s.path, data); err != nil {
		return err
	}
	s.dirty = false
	return nil
}

// subFilterStats 统计一轮过滤里各类排除/放行的数量，用于日志。
type subFilterStats struct {
	Manual      int // 手动黑名单排除
	Auto        int // 自动黑名单冷却期内排除
	Whitelisted int // 白名单豁免（命中了自动黑名单记录但被白名单放行）
	Retry       int // 冷却到期放行的重试
}

func (s subFilterStats) any() bool {
	return s.Manual+s.Auto+s.Whitelisted+s.Retry > 0
}

func loadManualBlacklistFile(githubProxy string) map[string]struct{} {
	p := resolveConfigRelativePath(config.Get().SubBlacklistFile)
	if p == "" {
		return nil
	}
	data, err := os.ReadFile(p)
	if err != nil {
		warnOnce("sub-blacklist-file:"+p+":"+err.Error(),
			"读取订阅源黑名单文件失败，已忽略", "path", p, "err", err)
		return nil
	}
	out := make(map[string]struct{})
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if k := blacklistKeyWith(line, githubProxy); k != "" {
			out[k] = struct{}{}
		}
	}
	return out
}

func normalizeURLList(list []string, githubProxy string) map[string]struct{} {
	set := make(map[string]struct{}, len(list))
	for _, u := range list {
		if k := blacklistKeyWith(u, githubProxy); k != "" {
			set[k] = struct{}{}
		}
	}
	return set
}

// filterSubEntries 按「手动黑名单 > 白名单 > 自动黑名单（含冷却）」的优先级过滤。
// 返回保留下来的条目（原始 URL 不变）与统计信息。
func filterSubEntries(entries []subEntry, now time.Time) ([]subEntry, subFilterStats) {
	cfg := config.Get()
	gp := cfg.GithubProxy
	manual := normalizeURLList(cfg.SubBlacklist, gp)
	for k := range loadManualBlacklistFile(gp) {
		manual[k] = struct{}{}
	}
	white := normalizeURLList(cfg.SubWhitelist, gp)
	auto := resolveAutoSettings()

	var blacklistedAt map[string]time.Time
	if auto.enabled {
		store := globalSubBlacklistStore
		store.mu.Lock()
		store.ensureLoadedLocked()
		blacklistedAt = make(map[string]time.Time, len(store.state.Entries))
		for k, st := range store.state.Entries {
			if st != nil && !st.BlacklistedAt.IsZero() {
				blacklistedAt[k] = st.BlacklistedAt
			}
		}
		store.mu.Unlock()
	}

	var stats subFilterStats
	out := make([]subEntry, 0, len(entries))
	for _, e := range entries {
		k := blacklistKeyWith(e.url, gp)
		if k == "" {
			// 无法规范化的条目保持原样，不做过滤，避免改变既有行为。
			out = append(out, e)
			continue
		}
		if _, ok := manual[k]; ok {
			stats.Manual++
			slog.Debug("禁用订阅源", "url", e.url, "reason", "manual-blacklist")
			continue
		}
		at, isBlacklisted := blacklistedAt[k]
		if _, ok := white[k]; ok {
			if isBlacklisted {
				stats.Whitelisted++
				slog.Debug("白名单豁免自动黑名单", "url", e.url)
			}
			out = append(out, e)
			continue
		}
		if auto.enabled && isBlacklisted {
			if isAutoSuppressed(at, now, auto.cooldown) {
				stats.Auto++
				if auto.cooldown > 0 {
					slog.Debug("禁用订阅源", "url", e.url, "reason", "auto-blacklist",
						"retryIn", at.Add(auto.cooldown).Sub(now).Truncate(time.Second).String())
				} else {
					slog.Debug("禁用订阅源", "url", e.url, "reason", "auto-blacklist-permanent")
				}
				continue
			}
			stats.Retry++
			slog.Debug("订阅源冷却到期，本轮重试", "url", e.url)
		}
		out = append(out, e)
	}
	return out, stats
}

// isAutoSuppressed 判断自动拉黑的源在 now 时刻是否仍应被排除。
// cooldown <= 0 表示永久拉黑。
func isAutoSuppressed(blacklistedAt, now time.Time, cooldown time.Duration) bool {
	if blacklistedAt.IsZero() {
		return false
	}
	if cooldown <= 0 {
		return true
	}
	return now.Before(blacklistedAt.Add(cooldown))
}

// ---- 每轮检测结果记录 ----

type fetchOutcome struct {
	err string
}

type subRound struct {
	mu    sync.Mutex
	fetch map[string]fetchOutcome
}

// SubStats 是某个订阅源一轮检测后的节点统计（与 checkSubscriptionSuccessRate 口径一致）。
type SubStats struct {
	Total   int
	Success int
}

var (
	activeRoundMu sync.Mutex
	activeRound   *subRound
)

// beginSubRound 开始新一轮记录；若上一轮未收尾（如中途异常返回），丢弃旧记录。
func beginSubRound() *subRound {
	r := &subRound{fetch: make(map[string]fetchOutcome)}
	activeRoundMu.Lock()
	if activeRound != nil {
		slog.Debug("上一轮订阅源统计未收尾，已丢弃")
	}
	activeRound = r
	activeRoundMu.Unlock()
	return r
}

// noteFetch 记录某订阅源的拉取/解析结果。可被并发调用；同一 key 多次记录时
// 任一失败即标记为失败。节点规模统计由 check 包的 SuccessRate 统计提供。
func noteFetch(key string, err error) {
	if key == "" {
		return
	}
	activeRoundMu.Lock()
	r := activeRound
	activeRoundMu.Unlock()
	if r == nil {
		return
	}
	r.mu.Lock()
	o := r.fetch[key]
	if err != nil && o.err == "" {
		o.err = err.Error()
	}
	// err==nil 时也要写入 key（零值 outcome），表示本轮该源拉取成功、进入判定。
	r.fetch[key] = o
	r.mu.Unlock()
}

// FinishSubRound 收尾本轮：合并拉取记录与成功率统计，按阈值更新自动黑名单并落盘。
// reliable=false（流水线被 SuccessLimit 或外部取消提前中止）时跳过判定，
// 避免把未测完的源误判为低成功率。
func FinishSubRound(stats map[string]SubStats, reliable bool) {
	activeRoundMu.Lock()
	r := activeRound
	activeRound = nil
	activeRoundMu.Unlock()
	if r == nil {
		return
	}

	auto := resolveAutoSettings()
	if !auto.enabled {
		return
	}
	if !reliable {
		slog.Info("本轮检测提前结束，跳过订阅源自动黑名单判定")
		return
	}

	// 合并统计（raw sub_url → 规范化 key；同一源的不同 #备注 写法合并计算）
	gp := config.Get().GithubProxy
	merged := make(map[string]SubStats, len(stats))
	for raw, st := range stats {
		k := blacklistKeyWith(raw, gp)
		if k == "" {
			continue
		}
		cur := merged[k]
		cur.Total += st.Total
		cur.Success += st.Success
		merged[k] = cur
	}

	now := time.Now()
	store := globalSubBlacklistStore
	store.mu.Lock()
	store.ensureLoadedLocked()

	var newlyBlocked, restored []string
	r.mu.Lock()
	outcomes := make(map[string]fetchOutcome, len(r.fetch))
	for k, o := range r.fetch {
		outcomes[k] = o
	}
	r.mu.Unlock()

	for k, obs := range outcomes {
		existing := store.state.Entries[k]
		wasBlacklisted := existing != nil && !existing.BlacklistedAt.IsZero()
		st := existing
		if st == nil {
			st = &sourceState{}
		}
		stat := merged[k]
		rate := 0.0
		if stat.Total > 0 {
			rate = float64(stat.Success) / float64(stat.Total)
		}

		verdict, reason := classifySubRound(obs, stat, rate, auto)
		st.LastAttemptAt = now
		st.LastTotal = stat.Total
		st.LastSuccess = stat.Success
		st.LastReason = reason

		switch verdict {
		case "success":
			if existing != nil {
				if wasBlacklisted {
					restored = append(restored, k)
				}
				delete(store.state.Entries, k)
				store.dirty = true
			}
		case "fail":
			st.FailStreak++
			if st.FailStreak >= auto.failRounds {
				if !wasBlacklisted {
					newlyBlocked = append(newlyBlocked, k)
				}
				// 首次拉黑，或冷却到期后的重试仍然失败：都从现在重新计时。
				st.BlacklistedAt = now
			}
			store.state.Entries[k] = st
			store.dirty = true
		default: // neutral
			if wasBlacklisted {
				// 冷却到期后重试但样本不足，顺延冷却避免每轮反复请求。
				st.BlacklistedAt = now
			}
			if wasBlacklisted || st.FailStreak > 0 {
				store.state.Entries[k] = st
				store.dirty = true
			}
		}
	}

	if store.dirty {
		if err := store.saveLocked(); err != nil {
			slog.Warn("保存订阅源黑名单状态失败", "path", store.path, "err", err)
		}
	}
	store.mu.Unlock()

	for _, k := range newlyBlocked {
		slog.Warn("订阅源已自动拉黑", "url", k, "failRounds", auto.failRounds, "cooldown", auto.cooldown.String())
	}
	for _, k := range restored {
		slog.Info("订阅源已从自动黑名单恢复", "url", k)
	}
}

// classifySubRound 返回本轮结论：success / fail / neutral 与原因。
func classifySubRound(obs fetchOutcome, stat SubStats, rate float64, auto autoSettings) (verdict, reason string) {
	switch {
	case obs.err != "":
		return "fail", "fetch-error"
	case stat.Total < auto.minNodes:
		return "neutral", "insufficient-samples"
	case rate < float64(auto.maxRate):
		return "fail", "low-success-rate"
	default:
		return "success", ""
	}
}
