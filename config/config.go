package config

import (
	_ "embed"
	"slices"
	"sync/atomic"
)

type Config struct {
	PrintProgress        bool                   `yaml:"print-progress"`
	IPv6                 bool                   `yaml:"ipv6"`
	Concurrent           int                    `yaml:"concurrent"`
	SpeedConcurrent      int                    `yaml:"speed-concurrent"`
	MediaConcurrent      int                    `yaml:"media-concurrent"`
	ShuffleTestOrder     bool                   `yaml:"shuffle-test-order"`
	CheckInterval        int                    `yaml:"check-interval"`
	CronExpression       string                 `yaml:"cron-expression"`
	AliveTestUrl         string                 `yaml:"alive-test-url"`
	SpeedTestUrl         string                 `yaml:"speed-test-url"`
	DownloadTimeout      int                    `yaml:"download-timeout"`
	DownloadMB           int                    `yaml:"download-mb"`
	TotalSpeedLimit      int                    `yaml:"total-speed-limit"`
	MinSpeed             int                    `yaml:"min-speed"`
	Timeout              int                    `yaml:"timeout"`
	MediaCheckTimeout    int                    `yaml:"media-check-timeout"`
	FilterRegex          string                 `yaml:"filter-regex"`
	SaveMethod           string                 `yaml:"save-method"`
	WebDAVURL            string                 `yaml:"webdav-url"`
	WebDAVUsername       string                 `yaml:"webdav-username"`
	WebDAVPassword       string                 `yaml:"webdav-password"`
	GithubToken          string                 `yaml:"github-token"`
	GithubGistID         string                 `yaml:"github-gist-id"`
	GithubAPIMirror      string                 `yaml:"github-api-mirror"`
	WorkerURL            string                 `yaml:"worker-url"`
	WorkerToken          string                 `yaml:"worker-token"`
	S3Endpoint           string                 `yaml:"s3-endpoint"`
	S3AccessID           string                 `yaml:"s3-access-id"`
	S3SecretKey          string                 `yaml:"s3-secret-key"`
	S3Bucket             string                 `yaml:"s3-bucket"`
	S3UseSSL             bool                   `yaml:"s3-use-ssl"`
	S3BucketLookup       string                 `yaml:"s3-bucket-lookup"`
	SubUrlsReTry         int                    `yaml:"sub-urls-retry"`
	SubUrlsRetryInterval int                    `yaml:"sub-urls-retry-interval"`
	SubUrlsTimeout       int                    `yaml:"sub-urls-timeout"`
	SubUrlsConcurrent    int                    `yaml:"sub-urls-concurrent"`
	SubUrlsGetUA         string                 `yaml:"sub-urls-get-ua"`
	SubUrlsSkipTLSVerify bool                   `yaml:"sub-urls-skip-tls-verify"`
	SubUrlsRemote        []string               `yaml:"sub-urls-remote"`
	SubUrls              []string               `yaml:"sub-urls"`
	SubBlacklist         []string               `yaml:"sub-blacklist"`
	SubBlacklistFile     string                 `yaml:"sub-blacklist-file"`
	SubWhitelist         []string               `yaml:"sub-whitelist"`
	SubBlacklistAuto     SubBlacklistAutoConfig `yaml:"sub-blacklist-auto"`
	SuccessRate          float32                `yaml:"success-rate"`
	MihomoApiUrl         string                 `yaml:"mihomo-api-url"`
	MihomoApiSecret      string                 `yaml:"mihomo-api-secret"`
	ListenPort           string                 `yaml:"listen-port"`
	RenameNode           bool                   `yaml:"rename-node"`
	OutputDir            string                 `yaml:"output-dir"`
	AppriseApiServer     string                 `yaml:"apprise-api-server"`
	RecipientUrl         []string               `yaml:"recipient-url"`
	NotifyTitle          string                 `yaml:"notify-title"`
	SubStorePort         string                 `yaml:"sub-store-port"`
	SubStorePath         string                 `yaml:"sub-store-path"`
	SubStoreSyncCron     string                 `yaml:"sub-store-sync-cron"`
	SubStorePushService  string                 `yaml:"sub-store-push-service"`
	SubStoreProduceCron  string                 `yaml:"sub-store-produce-cron"`
	MihomoOverwriteUrl   string                 `yaml:"mihomo-overwrite-url"`
	MediaCheck           bool                   `yaml:"media-check"`
	Platforms            []string               `yaml:"platforms"`
	SuccessLimit         int32                  `yaml:"success-limit"`
	NodePrefix           string                 `yaml:"node-prefix"`
	NodeType             []string               `yaml:"node-type"`
	EnableWebUI          bool                   `yaml:"enable-web-ui"`
	APIKey               string                 `yaml:"api-key"`
	GithubProxy          string                 `yaml:"github-proxy"`
	Proxy                string                 `yaml:"proxy"`
	CallbackScript       string                 `yaml:"callback-script"`
	Filter               []string               `yaml:"filter"`
	KeepDays             int                    `yaml:"keep-days"`
	DNS                  DNSConfig              `yaml:"dns"`
}

// SubBlacklistAutoConfig controls automatic blacklisting of subscription
// sources whose per-round success rate stays below the threshold.
// Cooldown is a Go duration string ("24h"); "0s" means never retry.
type SubBlacklistAutoConfig struct {
	Enable         bool    `yaml:"enable"`
	MaxSuccessRate float32 `yaml:"max-success-rate"`
	MinNodes       int     `yaml:"min-nodes"`
	FailRounds     int     `yaml:"fail-rounds"`
	Cooldown       string  `yaml:"cooldown"`
	StateFile      string  `yaml:"state-file"`
}

// DNSConfig selects the resolver used by every proxy probe.
// Leaving Enable=false uses mihomo's SystemResolver.
type DNSConfig struct {
	Enable                bool     `yaml:"enable"`
	Nameserver            []string `yaml:"nameserver"`
	ProxyServerNameserver []string `yaml:"proxy-server-nameserver"`
	DefaultNameserver     []string `yaml:"default-nameserver"`
}

// defaultConfig 返回一份全新的默认配置。每次调用都分配独立对象与切片，
// 保证热重载或测试替换配置时不会与旧快照共享底层数组。
func defaultConfig() *Config {
	return &Config{
		// 新增配置，给未更改配置文件的用户一个默认值
		IPv6:               true,
		ListenPort:         ":8199",
		NotifyTitle:        "🔔 节点状态更新",
		MihomoOverwriteUrl: "http://127.0.0.1:8199/sub/ACL4SSR_Online_Full.yaml",
		MediaCheckTimeout:  10,
		Platforms:          []string{"openai", "youtube", "netflix", "disney", "gemini", "iprisk"},
		DownloadMB:         20,
		AliveTestUrl:       "http://gstatic.com/generate_204",
		SubUrlsGetUA:       "clash.meta (https://github.com/beck-8/subs-check)",
		SubUrlsReTry:       3,
		SubUrlsConcurrent:  20,
		SubBlacklistAuto: SubBlacklistAutoConfig{
			MaxSuccessRate: 0.1,
			MinNodes:       5,
			FailRounds:     3,
			Cooldown:       "24h",
		},
	}
}

// globalConfig 保存当前生效配置快照。
// 约定：已发布的 *Config 只读、不可原地修改；热重载一律构造新对象后原子替换。
// 这样读侧 Get() 与写侧 Store() 之间不存在数据竞争，也不必为 163 处读取逐一加锁。
var globalConfig atomic.Pointer[Config]

func init() {
	globalConfig.Store(defaultConfig())
}

// Get 返回当前配置快照指针，读侧可安全并发访问。
func Get() *Config { return globalConfig.Load() }

// Store 原子发布一份新的配置快照，用于热重载与测试。
func Store(c *Config) { globalConfig.Store(c) }

// Default 返回一份全新的默认配置副本。
func Default() *Config { return defaultConfig() }

// cloneConfig 返回深拷贝后的配置副本：所有切片字段（含嵌套 DNS）都重新分配，
// 保证 Mutate 在副本上的任何修改（包括原地改切片元素）都不会影响已发布快照。
func cloneConfig(c *Config) *Config {
	if c == nil {
		return nil
	}
	cp := *c
	cp.SubUrlsRemote = slices.Clone(c.SubUrlsRemote)
	cp.SubUrls = slices.Clone(c.SubUrls)
	cp.SubBlacklist = slices.Clone(c.SubBlacklist)
	cp.SubWhitelist = slices.Clone(c.SubWhitelist)
	cp.RecipientUrl = slices.Clone(c.RecipientUrl)
	cp.Platforms = slices.Clone(c.Platforms)
	cp.NodeType = slices.Clone(c.NodeType)
	cp.Filter = slices.Clone(c.Filter)
	cp.DNS.Nameserver = slices.Clone(c.DNS.Nameserver)
	cp.DNS.ProxyServerNameserver = slices.Clone(c.DNS.ProxyServerNameserver)
	cp.DNS.DefaultNameserver = slices.Clone(c.DNS.DefaultNameserver)
	return &cp
}

// Mutate 在深拷贝副本上应用 fn 后原子发布，避免原地修改已发布快照。
func Mutate(fn func(*Config)) {
	for {
		old := globalConfig.Load()
		copyCfg := cloneConfig(old)
		fn(copyCfg)
		if globalConfig.CompareAndSwap(old, copyCfg) {
			return
		}
	}
}

//go:embed config.example.yaml
var DefaultConfigTemplate []byte
