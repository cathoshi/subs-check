package check

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/beck-8/subs-check/config"
	proxyutils "github.com/beck-8/subs-check/proxy"
)

const testSubYAML = `proxies:
  - name: n1
    type: ss
    server: 1.1.1.1
    port: 443
    cipher: aes-128-gcm
    password: x
`

// setupSubBlacklistCheck 启动本地订阅服务并隔离配置，返回状态文件路径与订阅地址。
func setupSubBlacklistCheck(t *testing.T, reliable bool, rounds int) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(testSubYAML))
	}))
	t.Cleanup(srv.Close)

	orig := *config.Get()
	t.Cleanup(func() { restored := orig; config.Store(&restored) })

	statePath := filepath.Join(t.TempDir(), "sub-state.json")
	cfg := orig
	cfg.SubUrls = []string{srv.URL + "/sub.yaml"}
	cfg.SubUrlsRemote = nil
	cfg.SubBlacklist = nil
	cfg.SubWhitelist = nil
	cfg.SubBlacklistFile = ""
	cfg.GithubProxy = ""
	cfg.SubUrlsReTry = 1
	cfg.SuccessRate = 0
	cfg.SubBlacklistAuto = config.SubBlacklistAutoConfig{
		Enable:         true,
		MaxSuccessRate: 0.5,
		MinNodes:       1,
		FailRounds:     rounds,
		Cooldown:       "24h",
		StateFile:      statePath,
	}
	config.Store(&cfg)

	proxies, err := proxyutils.GetProxies()
	if err != nil {
		t.Fatalf("GetProxies 失败: %v", err)
	}
	if len(proxies) == 0 {
		t.Fatal("本地订阅应解析出节点")
	}
	pc := &ProxyChecker{results: make([]Result, 0)} // 0 个可用节点 → 成功率 0
	pc.checkSubscriptionSuccessRate(proxies, reliable)
	return statePath
}

type testBlacklistState struct {
	Entries map[string]struct {
		FailStreak    int    `json:"fail_streak"`
		LastReason    string `json:"last_reason"`
		BlacklistedAt string `json:"blacklisted_at"`
	} `json:"entries"`
}

func TestCheckSubscriptionSuccessRate_FeedsAutoBlacklist(t *testing.T) {
	statePath := setupSubBlacklistCheck(t, true, 1)

	data, err := os.ReadFile(statePath)
	if err != nil {
		t.Fatalf("状态文件未生成: %v", err)
	}
	var st testBlacklistState
	if err := json.Unmarshal(data, &st); err != nil {
		t.Fatalf("解析状态失败: %v", err)
	}
	if len(st.Entries) != 1 {
		t.Fatalf("应记录 1 个源, got %+v", st.Entries)
	}
	for k, e := range st.Entries {
		if e.BlacklistedAt == "" || e.FailStreak != 1 || e.LastReason != "low-success-rate" {
			t.Fatalf("源 %s 判定异常: %+v", k, e)
		}
	}
}

func TestCheckSubscriptionSuccessRate_UnreliableSkips(t *testing.T) {
	statePath := setupSubBlacklistCheck(t, false, 1)

	if data, err := os.ReadFile(statePath); err == nil {
		var st testBlacklistState
		_ = json.Unmarshal(data, &st)
		if len(st.Entries) != 0 {
			t.Fatalf("提前结束的轮次不应写入黑名单状态: %+v", st.Entries)
		}
	}
}

const testSubYAML5 = `proxies:
  - {name: n1, type: ss, server: 1.1.1.1, port: 443, cipher: aes-128-gcm, password: x}
  - {name: n2, type: ss, server: 1.1.1.2, port: 443, cipher: aes-128-gcm, password: x}
  - {name: n3, type: ss, server: 1.1.1.3, port: 443, cipher: aes-128-gcm, password: x}
  - {name: n4, type: ss, server: 1.1.1.4, port: 443, cipher: aes-128-gcm, password: x}
  - {name: n5, type: ss, server: 1.1.1.5, port: 443, cipher: aes-128-gcm, password: x}
`

// TestCheck_SuccessLimitReliability 端到端验证本轮可靠性判定：
// SuccessLimit 恰好等于输入节点数且全部收集时仍视为可靠并更新判定；
// 真正被 SuccessLimit 截断的轮次跳过判定、不修改状态文件。
func TestCheck_SuccessLimitReliability(t *testing.T) {
	t.Setenv("SUB_CHECK_SKIP", "1")
	cases := []struct {
		name        string
		limit       int32
		expectEntry bool
	}{
		{"all collected: reliable", 5, false},
		{"truncated: unreliable", 2, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(testSubYAML5))
			}))
			defer srv.Close()
			subURL := srv.URL + "/sub.yaml"
			statePath := filepath.Join(t.TempDir(), "sub-state.json")
			seed := `{"version":1,"entries":{"` + subURL + `":{"fail_streak":1,"last_reason":"low-success-rate"}}}`
			if err := os.WriteFile(statePath, []byte(seed), 0o600); err != nil {
				t.Fatal(err)
			}

			orig := *config.Get()
			t.Cleanup(func() { restored := orig; config.Store(&restored) })
			cfg := orig
			cfg.SubUrls = []string{subURL}
			cfg.SubUrlsRemote = nil
			cfg.SubBlacklist = nil
			cfg.SubWhitelist = nil
			cfg.SubBlacklistFile = ""
			cfg.GithubProxy = ""
			cfg.SuccessRate = 0
			cfg.SuccessLimit = tc.limit
			cfg.PrintProgress = false
			cfg.SpeedTestUrl = ""
			cfg.MediaCheck = false
			cfg.SubBlacklistAuto = config.SubBlacklistAutoConfig{
				Enable:         true,
				MaxSuccessRate: 0.1,
				MinNodes:       1,
				FailRounds:     2,
				Cooldown:       "24h",
				StateFile:      statePath,
			}
			config.Store(&cfg)

			if _, err := Check(nil); err != nil {
				t.Fatalf("Check: %v", err)
			}
			data, err := os.ReadFile(statePath)
			if err != nil {
				t.Fatalf("读取状态文件: %v", err)
			}
			var st testBlacklistState
			if err := json.Unmarshal(data, &st); err != nil {
				t.Fatalf("解析状态失败: %v", err)
			}
			_, ok := st.Entries[subURL]
			if ok != tc.expectEntry {
				t.Fatalf("entry present=%v, want %v; state=%s", ok, tc.expectEntry, data)
			}
		})
	}
}
