package proxies

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	u "net/url"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/beck-8/subs-check/config"
	"github.com/beck-8/subs-check/utils"
	"github.com/metacubex/mihomo/common/convert"
	"github.com/metacubex/mihomo/component/resolver"
	"github.com/samber/lo"
	"gopkg.in/yaml.v3"
)

type subEntry struct {
	url    string
	source string
}

func GetProxies() ([]map[string]any, error) {
	// 开启本轮订阅源统计，供拉取阶段记录各源结果、检测结束后做自动黑名单判定
	beginSubRound()

	// 解析本地与远程订阅清单
	subUrls, localNum, remoteNum := resolveSubUrls()
	slog.Info("订阅链接数量", "本地", localNum, "远程", remoteNum, "总计", len(subUrls))

	if len(config.Get().NodeType) > 0 {
		slog.Info("只筛选用户设置的协议", "type", config.Get().NodeType)
	}

	var wg sync.WaitGroup
	// Subscription-fetch concurrency is decoupled from the alive-check
	// concurrency: most users want dozens of cheap HTTP fetches in parallel
	// even when the alive-check pool is tuned large. Falls back to 20 if
	// the user hasn't set it (zero value).
	subFetchConcurrency := config.Get().SubUrlsConcurrent
	if subFetchConcurrency <= 0 {
		subFetchConcurrency = 20
	}
	concurrentLimit := make(chan struct{}, subFetchConcurrency) // 限制并发数

	// 按订阅顺序预分配槽位,每个 goroutine 只写自己的下标,无竞争
	// 这样即便是并发获取,最终合并时仍能保持 subUrls 的顺序(本地在前,远程在后)
	buckets := make([][]map[string]any, len(subUrls))

	// 启动工作协程
	for idx, subUrl := range subUrls {
		wg.Add(1)
		concurrentLimit <- struct{}{} // 获取令牌

		go func(i int, e subEntry) {
			defer wg.Done()
			defer func() { <-concurrentLimit }() // 释放令牌

			url := e.url
			key := blacklistKey(url)
			data, err := GetDateFromSubs(url)
			if err != nil {
				noteFetch(key, err)
				slog.Error("获取订阅链接错误跳过", "source", e.source, "url", url, "err", err)
				return
			}

			var tag string
			if d, err := u.Parse(url); err == nil {
				tag = d.Fragment
			}

			var local []map[string]any

			var con map[string]any
			err = yaml.Unmarshal(data, &con)
			if err != nil {
				proxyList, err := convert.ConvertsV2Ray(data)
				if err != nil {
					noteFetch(key, err)
					slog.Error("解析proxy错误", "source", e.source, "url", url, "err", err)
					return
				}
				slog.Debug("获取订阅链接", "source", e.source, "url", url, "count", len(proxyList))
				local = make([]map[string]any, 0, len(proxyList))
				for _, proxy := range proxyList {
					// 只测试指定协议
					if t, ok := proxy["type"].(string); ok {
						if len(config.Get().NodeType) > 0 && !lo.Contains(config.Get().NodeType, t) {
							continue
						}
					}

					// 为每个节点添加订阅链接来源信息和备注
					proxy["sub_url"] = url
					if tag != "" {
						proxy["sub_tag"] = tag
					}
					local = append(local, proxy)
				}
				noteFetch(key, nil)
				buckets[i] = local
				return
			}

			proxyInterface, ok := con["proxies"]
			if !ok || proxyInterface == nil {
				noteFetch(key, errors.New("订阅链接没有proxies"))
				slog.Error("订阅链接没有proxies", "source", e.source, "url", url)
				return
			}

			proxyList, ok := proxyInterface.([]any)
			if !ok {
				noteFetch(key, errors.New("proxies 字段格式错误"))
				return
			}
			slog.Debug("获取订阅链接", "source", e.source, "url", url, "count", len(proxyList))
			local = make([]map[string]any, 0, len(proxyList))
			for _, proxy := range proxyList {
				if proxyMap, ok := proxy.(map[string]any); ok {
					if t, ok := proxyMap["type"].(string); ok {
						// 只测试指定协议
						if len(config.Get().NodeType) > 0 && !lo.Contains(config.Get().NodeType, t) {
							continue
						}
						// 虽然支持mihomo支持下划线，但是这里为了规范，还是改成横杠
						// todo: 不知道后边还有没有这类问题
						switch t {
						case "hysteria2", "hy2":
							if _, ok := proxyMap["obfs_password"]; ok {
								proxyMap["obfs-password"] = proxyMap["obfs_password"]
								delete(proxyMap, "obfs_password")
							}
						}
					}
					// 为每个节点添加订阅链接来源信息和备注
					proxyMap["sub_url"] = url
					if tag != "" {
						proxyMap["sub_tag"] = tag
					}
					local = append(local, proxyMap)
				}
			}
			noteFetch(key, nil)
			buckets[i] = local
		}(idx, subEntry{url: utils.WarpUrl(subUrl.url), source: subUrl.source})
	}

	// 等待所有工作协程完成
	wg.Wait()

	// 按订阅顺序合并,保证本地订阅在前、远程订阅在后,订阅内节点顺序也保留
	total := 0
	for _, b := range buckets {
		total += len(b)
	}
	mihomoProxies := make([]map[string]any, 0, total)
	for _, b := range buckets {
		mihomoProxies = append(mihomoProxies, b...)
	}

	return mihomoProxies, nil
}

// from 3k
// resolveSubUrls 合并本地与远程订阅清单并去重
func resolveSubUrls() ([]subEntry, int, int) {
	// 计数
	var localNum, remoteNum int
	localNum = len(config.Get().SubUrls)

	entries := make([]subEntry, 0, len(config.Get().SubUrls))
	// 本地配置
	for _, u := range config.Get().SubUrls {
		entries = append(entries, subEntry{url: u, source: "本地配置"})
	}

	// 远程清单
	if len(config.Get().SubUrlsRemote) != 0 {
		for _, d := range config.Get().SubUrlsRemote {
			if remote, err := fetchRemoteSubUrls(utils.WarpUrl(d)); err != nil {
				slog.Warn("获取远程订阅清单失败，已忽略", "url", d, "err", err)
			} else {
				remoteNum += len(remote)
				for _, u := range remote {
					entries = append(entries, subEntry{url: u, source: d})
				}
			}
		}
	}

	// 规范化判重 + 保留原始 URL 拉取：
	// ghproxy 前缀、refs/heads/main、尾斜杠等写法差异指向同一订阅源，
	// 但用户可能刻意用代理前缀加速，故实际请求仍用原始 URL，仅用规范化串做去重 key。
	seen := make(map[string]struct{}, len(entries))
	out := make([]subEntry, 0, len(entries))
	for _, e := range entries {
		s := strings.Trim(strings.TrimSpace(e.url), `"'`)
		if s == "" || strings.HasPrefix(s, "#") { // 跳过空行与注释
			continue
		}
		key := normSubURL(s)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, subEntry{url: s, source: e.source})
	}

	// 订阅源过滤：手动黑名单 > 白名单（仅豁免自动拉黑）> 自动黑名单（冷却期内排除）。
	// 放在去重之后，保持既有去重语义与 localNum/remoteNum 原始计数口径。
	filtered, fstats := filterSubEntries(out, time.Now())
	if fstats.any() {
		slog.Info("订阅源过滤",
			"保留", len(filtered),
			"手动黑名单", fstats.Manual,
			"自动黑名单", fstats.Auto,
			"白名单豁免", fstats.Whitelisted,
			"冷却重试", fstats.Retry)
	}
	return filtered, localNum, remoteNum
}

var (
	// ghproxy 公共镜像前缀，剥掉后指向同一上游 URL
	ghproxyPrefixes = []string{
		"https://ghproxy.net/",
		"https://gh-proxy.com/",
		"https://ghproxy.com/",
	}
	// /refs/heads/(main|master) 路径写法与直接写分支名指向同一文件，折叠时去掉 refs/heads/ 前缀。
	refsHeadsMiddleRe = regexp.MustCompile(`/refs/heads/(main|master)/`)
	refsHeadsEndRe    = regexp.MustCompile(`/refs/heads/(main|master)$`)
)

// normSubURL 规范化订阅 URL 用于去重判重，口径对齐体检脚本 core/sublib.py: norm()。
// 做：去空白/引号、补 https://、剥公共 ghproxy 前缀、折叠 /refs/heads/(main|master)
// 为 /(main|master)、去末尾 /。不改变实际发起请求的 URL。
func normSubURL(raw string) string {
	u := strings.TrimSpace(raw)
	u = strings.Trim(u, `"'`)
	u = strings.TrimSpace(u)
	if u == "" {
		return ""
	}
	if !strings.Contains(u, "://") {
		u = "https://" + u
	}
	for _, p := range ghproxyPrefixes {
		if strings.HasPrefix(u, p) && strings.Contains(u[len(p):], "://") {
			u = u[len(p):]
			break
		}
	}
	u = refsHeadsMiddleRe.ReplaceAllString(u, "/$1/")
	u = refsHeadsEndRe.ReplaceAllString(u, "/$1")
	return strings.TrimRight(u, "/")
}

// fetchRemoteSubUrls 从远程地址读取订阅URL清单
// 支持两种格式：
// 1) 纯文本，按换行分隔，支持以 # 开头的注释与空行
// 2) YAML/JSON 的字符串数组
func fetchRemoteSubUrls(listURL string) ([]string, error) {
	if listURL == "" {
		return nil, errors.New("empty list url")
	}
	data, err := GetDateFromSubs(listURL)
	if err != nil {
		return nil, err
	}

	// 优先尝试解析为字符串数组（YAML/JSON兼容）
	var arr []string
	if err := yaml.Unmarshal(data, &arr); err == nil && len(arr) > 0 {
		return arr, nil
	}

	// 回退为按行解析
	res := make([]string, 0, 16)
	scanner := bufio.NewScanner(bytes.NewReader(data))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		res = append(res, line)
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return res, nil
}

// 订阅链接中获取数据
func GetDateFromSubs(subUrl string) ([]byte, error) {
	maxRetries := config.Get().SubUrlsReTry
	if maxRetries < 1 {
		// 配置为 0/负数时至少尝试一次，否则必然返回空错误
		maxRetries = 1
	}
	// 重试间隔
	retryInterval := config.Get().SubUrlsRetryInterval
	if retryInterval == 0 {
		retryInterval = 1
	}
	// 超时时间
	timeout := config.Get().SubUrlsTimeout
	if timeout == 0 {
		timeout = 10
	}
	var lastErr error

	client := &http.Client{
		Timeout: time.Duration(timeout) * time.Second,
		Transport: getSubTransport(subTransportKey{
			skipTLSVerify: config.Get().SubUrlsSkipTLSVerify,
			dnsEnable:     config.Get().DNS.Enable,
			timeout:       timeout,
			proxyEnv:      os.Getenv("HTTP_PROXY") + "|" + os.Getenv("HTTPS_PROXY") + "|" + os.Getenv("NO_PROXY"),
		}),
	}

	for i := range maxRetries {
		if i > 0 {
			time.Sleep(time.Duration(retryInterval) * time.Second)
		}

		req, err := http.NewRequest("GET", subUrl, nil)
		if err != nil {
			lastErr = err
			continue
		}

		if config.Get().SubUrlsGetUA == "random" {
			req.Header.Set("User-Agent", convert.RandUserAgent())
		} else {
			req.Header.Set("User-Agent", config.Get().SubUrlsGetUA)
		}

		resp, err := client.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		if resp.StatusCode != 200 {
			resp.Body.Close()
			lastErr = fmt.Errorf("返回状态码: %d", resp.StatusCode)
			continue
		}

		// 限制单次订阅响应体大小，避免异常/恶意上游把内存打爆。
		const maxSubRespSize = 32 << 20 // 32 MiB
		body, err := io.ReadAll(io.LimitReader(resp.Body, maxSubRespSize+1))
		resp.Body.Close()
		if err != nil {
			lastErr = fmt.Errorf("读取响应数据错误: %w", err)
			continue
		}
		if len(body) > maxSubRespSize {
			lastErr = fmt.Errorf("订阅响应超过 %d MiB 上限", maxSubRespSize>>20)
			continue
		}
		return body, nil
	}

	return nil, fmt.Errorf("重试%d次后失败: %w", maxRetries, lastErr)
}

// subTransportKey captures every input that shapes the subscription HTTP transport.
// Caching by this key lets concurrent subscription fetches reuse TCP connections and
// TLS sessions instead of rebuilding a Transport (and its connection pool) per call.
type subTransportKey struct {
	skipTLSVerify bool
	dnsEnable     bool
	timeout       int
	proxyEnv      string
}

var (
	subTransportMu     sync.Mutex
	subTransportCached *http.Transport
	subTransportConfig subTransportKey
)

func getSubTransport(key subTransportKey) *http.Transport {
	subTransportMu.Lock()
	defer subTransportMu.Unlock()
	if subTransportCached != nil && subTransportConfig == key {
		return subTransportCached
	}
	// Config changed (e.g. hot reload): retire the old pool without interrupting
	// in-flight requests — CloseIdleConnections only touches idle connections.
	if subTransportCached != nil {
		subTransportCached.CloseIdleConnections()
	}
	t := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		TLSClientConfig: &tls.Config{
			// 默认校验订阅站 TLS 证书；仅当用户显式开启 sub-urls-skip-tls-verify 时跳过。
			InsecureSkipVerify: key.skipTLSVerify, //nolint:gosec
		},
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   20,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	// Route DNS through the configured mihomo resolver so subscription domains aren't leaked to system DNS.
	// Only when user enabled custom DNS — keeps default behavior unchanged for existing users.
	if key.dnsEnable {
		t.DialContext = newMihomoDialer(time.Duration(key.timeout) * time.Second)
	}
	subTransportCached = t
	subTransportConfig = key
	return t
}

// newMihomoDialer returns a DialContext that resolves via mihomo's global resolver
// (DoH when configured) then dials the resulting IP directly, avoiding the OS DNS path.
// dialTimeout is shared with the request-level timeout from SubUrlsTimeout.
func newMihomoDialer(dialTimeout time.Duration) func(ctx context.Context, network, addr string) (net.Conn, error) {
	d := &net.Dialer{Timeout: dialTimeout}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, err
		}
		// If addr is already an IP, skip resolution.
		if ip := net.ParseIP(host); ip != nil {
			return d.DialContext(ctx, network, addr)
		}
		ips, err := resolver.LookupIP(ctx, host)
		if err != nil {
			return nil, fmt.Errorf("resolve %s: %w", host, err)
		}
		if len(ips) == 0 {
			return nil, fmt.Errorf("no ip for %s", host)
		}
		// Try each IP in turn, returning on the first successful connection.
		var dialErr error
		for _, ip := range ips {
			conn, err := d.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
			if err == nil {
				return conn, nil
			}
			dialErr = err
		}
		return nil, fmt.Errorf("dial %s: %w", host, dialErr)
	}
}
