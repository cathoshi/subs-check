package check

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/beck-8/subs-check/check/platform"
	"github.com/beck-8/subs-check/config"
	proxyutils "github.com/beck-8/subs-check/proxy"
	"github.com/juju/ratelimit"
	"github.com/metacubex/mihomo/adapter"
	_ "github.com/metacubex/mihomo/config" // init() sets dns.ParseNameServer, required by ParseProxy
	"github.com/metacubex/mihomo/constant"
)

// Result 存储节点检测结果
type Result struct {
	Proxy      map[string]any
	Openai     *platform.OpenAIResult
	Youtube    string
	Netflix    *platform.NetflixResult
	Google     bool
	Cloudflare bool
	Disney     *platform.DisneyResult
	Gemini     string
	TikTok     string
	Claude     string
	Spotify    string
	IP         string
	IPRisk     string
	Country    string
	Speed      int // KB/s, 0 表示未测速或测速未通过

	// client 由 alive 阶段创建，沿流水线复用到 media / speed 阶段后统一关闭，
	// 避免同一节点在每个阶段重复解析代理、建 Transport、起 watchdog。
	// 不导出，不参与任何序列化。
	client *ProxyClient
}

// aliveResult 存活检测通过的中间结果
type aliveResult struct {
	Proxy  map[string]any
	client *ProxyClient
}

// ProxyChecker 处理代理检测的主要结构体
// Per-stage counts live on package-level atomics (Progress / Available /
// MediaDone / FilterPassed / SpeedDone / SpeedOk) so both the CLI progress
// UI and the web admin API can read them without plumbing through a pointer.
type ProxyChecker struct {
	results    []Result
	proxyCount int
	progress   int32 // alive-stage done count; shared with showProgress
	available  int32 // alive-stage pass count;  shared with showProgress
}

var Progress atomic.Uint32
var Available atomic.Uint32
var ProxyCount atomic.Uint32
var TotalBytes atomic.Uint64
var Phase atomic.Uint32 // 0=idle, 1=pipeline running

// Pipeline-wide live counters. These are 0 when idle and reflect
// how many items have cleared each stage during an active run.
// AliveDone/AliveOk mirror Progress/Available for backward-compat
// with the single-phase progress UI.
var (
	MediaDone    atomic.Uint32 // checkMedia completions (pass-through, never drops)
	FilterPassed atomic.Uint32 // items that matched the filter and entered speed/collector
	SpeedDone    atomic.Uint32 // checkSpeed completions (pass + fail)
	SpeedOk      atomic.Uint32 // checkSpeed passes (also equals collector input when hasSpeedTest)
)

// PhaseResult 保存单个阶段的最终结果
type PhaseResult struct {
	Available uint32 `json:"available"`
	Total     uint32 `json:"total"`
}

// PhaseResults 保存各阶段最终结果，供前端展示历史数据
var PhaseResults [4]atomic.Pointer[PhaseResult] // index 1-3 对应三个阶段

func SavePhaseResult(phase int, available, total uint32) {
	if phase >= 1 && phase <= 3 {
		PhaseResults[phase].Store(&PhaseResult{Available: available, Total: total})
	}
}

func GetPhaseResult(phase int) *PhaseResult {
	if phase >= 1 && phase <= 3 {
		return PhaseResults[phase].Load()
	}
	return nil
}

func ResetPhaseResults() {
	for i := 1; i <= 3; i++ {
		PhaseResults[i].Store(nil)
	}
}

var progressPaused atomic.Bool
var progressRendered atomic.Bool
var progressActive atomic.Bool

// progressPauseReq / progressPauseAck synchronise pauseProgress with the
// progress renderer: pauseProgress signals on Req and waits for Ack, so the
// renderer has definitely stopped drawing before logs are emitted. Replaces
// the old fixed sleep, which was shorter than the ANSI frame interval.
var progressPauseReq = make(chan struct{}, 1)
var progressPauseAck = make(chan struct{}, 1)

// activeCancelMu guards activeCancel.
var activeCancelMu sync.Mutex

// activeCancel cancels the currently running phase. nil when idle or
// between phases; the per-phase dispatcher installs and clears it.
var activeCancel context.CancelFunc

// RequestCancel aborts the currently running check phase, if any.
// Safe to call from any goroutine; no-op when idle.
// Phases installed after this call are unaffected (per-phase scope,
// matching the pre-context ForceClose-reset-between-phases behaviour).
//
// Deliberately silent: emitting a log here would land between the
// progress renderer's rows and get overwritten by the next frame's
// cursor-up escape. run() logs the cancellation after pauseProgress
// has parked the renderer.
func RequestCancel() {
	activeCancelMu.Lock()
	defer activeCancelMu.Unlock()
	if activeCancel != nil {
		activeCancel()
	}
}

// installPhaseCancel registers cancel as the active phase canceller
// and returns a cleanup closure that cancels and clears it.
// Call the returned closure from a defer in the phase function.
func installPhaseCancel(cancel context.CancelFunc) func() {
	activeCancelMu.Lock()
	activeCancel = cancel
	activeCancelMu.Unlock()
	return func() {
		activeCancelMu.Lock()
		activeCancel = nil
		activeCancelMu.Unlock()
		cancel()
	}
}

var Bucket *ratelimit.Bucket

// effectiveConcurrency 计算阶段实际并发数
func effectiveConcurrency(phaseConcurrency, fallback, itemCount int) int {
	c := phaseConcurrency
	if c <= 0 {
		c = fallback
	}
	if itemCount < c {
		c = itemCount
	}
	if c < 1 {
		c = 1
	}
	return c
}

// Check 执行代理检测的主函数。historyProxies 为 keep-days 加载的历史待测节点，
// 以显式参数传入，避免跨包共享全局可变切片。
func Check(historyProxies []map[string]any) ([]Result, error) {
	proxyutils.ResetRenameCounter()

	ProxyCount.Store(0)
	Available.Store(0)
	Progress.Store(0)
	Phase.Store(0)

	TotalBytes.Store(0)

	// keep-days 历史节点前置
	var proxies []map[string]any
	if len(historyProxies) > 0 {
		slog.Info(fmt.Sprintf("添加历史待测节点，数量: %d", len(historyProxies)))
		proxies = append(proxies, historyProxies...)
	}
	tmp, err := proxyutils.GetProxies()
	if err != nil {
		return nil, fmt.Errorf("获取节点失败: %w", err)
	}
	proxies = append(proxies, tmp...)
	slog.Info(fmt.Sprintf("获取节点数量: %d", len(proxies)))

	proxies = proxyutils.DeduplicateProxies(proxies)
	slog.Info(fmt.Sprintf("去重后节点数量: %d", len(proxies)))

	checker := &ProxyChecker{
		results: make([]Result, 0),
	}
	return checker.run(proxies)
}

// run drives the 4-stage pipeline: dispatch → alive → media+filter → speed → collect.
// Stages run concurrently, connected by channels. SuccessLimit cancels the whole
// pipeline as soon as the collector has gathered N passing items; in-flight work
// is drained and un-dispatched items are discarded.
func (pc *ProxyChecker) run(proxies []map[string]any) ([]Result, error) {
	if config.Get().TotalSpeedLimit != 0 {
		Bucket = ratelimit.NewBucketWithRate(float64(config.Get().TotalSpeedLimit*1024*1024), int64(config.Get().TotalSpeedLimit*1024*1024/10))
	} else {
		Bucket = ratelimit.NewBucketWithRate(float64(math.MaxInt64), int64(math.MaxInt64))
	}

	slog.Info("开始检测节点")
	slog.Info("当前参数", "timeout", config.Get().Timeout, "enable-speedtest", config.Get().SpeedTestUrl != "", "min-speed", config.Get().MinSpeed, "download-timeout", config.Get().DownloadTimeout, "download-mb", config.Get().DownloadMB, "total-speed-limit", config.Get().TotalSpeedLimit)

	ResetPhaseResults()

	done := make(chan bool)
	// 捕获一次 print-progress：showProgress 的启动与收尾必须成对，
	// 否则热重载改成 false 会让渲染协程永远收不到 done，progressActive 一直为 true。
	printProgress := config.Get().PrintProgress
	if printProgress {
		progressActive.Store(true)
		go pc.showProgress(done)
	}

	// Capture the speed-test URL once at pipeline start so the current run
	// stays consistent even if the user edits config mid-check. Otherwise
	// flipping the URL to empty mid-run would cause every in-flight speed
	// request to fail (no host) and silently drop nearly all results.
	speedTestURL := config.Get().SpeedTestUrl
	hasSpeedTest := speedTestURL != ""
	total := len(proxies)

	aliveConcurrency := effectiveConcurrency(config.Get().Concurrent, config.Get().Concurrent, total)
	mediaConcurrency := effectiveConcurrency(config.Get().MediaConcurrent, config.Get().Concurrent, total)
	speedConcurrency := effectiveConcurrency(config.Get().SpeedConcurrent, config.Get().Concurrent, total)
	slog.Info(fmt.Sprintf("启动流水线: 输入=%d, 并发(测活/媒体/测速)=%d/%d/%d", total, aliveConcurrency, mediaConcurrency, speedConcurrency))

	// showProgress keeps reading pc.progress / pc.available / pc.proxyCount;
	// the alive stage owns these counters throughout the pipeline run.
	pc.resetPhaseCounters(total)
	Phase.Store(1)
	resumeProgress()

	// Compile filter patterns once; media workers re-use the slice.
	patterns := CompileFilterPatterns()
	if len(patterns) > 0 {
		slog.Info(fmt.Sprintf("应用节点过滤规则，共 %d 个正则表达式", len(patterns)))
	}

	// Whole-pipeline cancellation: collector pulls the trigger on SuccessLimit,
	// RequestCancel pulls it on external SIGHUP / HTTP force-close.
	ctx, cancel := context.WithCancel(context.Background())
	defer installPhaseCancel(cancel)()

	// Channels sized to each stage's concurrency to keep buffering bounded.
	aliveIn := make(chan aliveTask, aliveConcurrency)
	mediaIn := make(chan mediaEntry, mediaConcurrency)
	speedIn := make(chan pipelineItem, speedConcurrency)
	collectIn := make(chan pipelineItem, speedConcurrency)

	if config.Get().ShuffleTestOrder {
		slog.Info("已打乱节点测试顺序，输出仍保持订阅原序")
	}

	// Dispatcher
	go pipelineDispatch(ctx, proxies, aliveIn)

	// Alive workers
	aliveWg := pc.startAliveWorkers(ctx, aliveConcurrency, aliveIn, mediaIn)
	go func() { aliveWg.Wait(); close(mediaIn) }()

	// Media workers (filter runs inline on each passing item)
	mediaWg := pc.startMediaWorkers(ctx, mediaConcurrency, mediaIn, speedIn, collectIn, hasSpeedTest, patterns)
	go func() {
		mediaWg.Wait()
		close(speedIn)
		if !hasSpeedTest {
			close(collectIn)
		}
	}()

	// Speed workers (optional)
	if hasSpeedTest {
		speedWg := pc.startSpeedWorkers(ctx, speedConcurrency, speedIn, collectIn, speedTestURL)
		go func() { speedWg.Wait(); close(collectIn) }()
	}

	// Collector: place items in pre-allocated slots to preserve subscription order.
	// The SuccessLimit hit notice is *not* logged here: emitting slog output
	// mid-render interleaves with the progress writer and breaks cursor-up
	// positioning. We remember whether we tripped the limit and log it after
	// pauseProgress has parked the renderer.
	out := make([]*Result, total)
	var finalPassed int32
	limitHit := false
	for item := range collectIn {
		r := item.r
		// Without speed test, the media stage hands off its client here.
		// With speed test it was already closed and cleared by the speed worker.
		if r.client != nil {
			r.client.Close()
			r.client = nil
		}
		out[item.idx] = &r
		finalPassed++
		if config.Get().SuccessLimit > 0 && finalPassed >= config.Get().SuccessLimit && !limitHit {
			limitHit = true
			cancel()
		}
	}

	pauseProgress()

	if limitHit {
		slog.Warn(fmt.Sprintf("达到成功数量限制: %d，已停止流水线", config.Get().SuccessLimit))
	} else if ctx.Err() != nil {
		// External cancel (RequestCancel via SIGHUP / HTTP force-close).
		// Logged here rather than in RequestCancel because emitting it
		// while the progress renderer is still drawing would let the
		// next frame's cursor-up escape overwrite the warn line.
		slog.Warn("收到取消信号，已停止流水线")
	}

	// Snapshot per-stage results. Totals cascade: alive counts against input,
	// media counts against alive, speed counts against filter-passed.
	aliveOk := Available.Load()
	mediaDone := MediaDone.Load()
	filterPassed := FilterPassed.Load()
	SavePhaseResult(1, aliveOk, uint32(total))
	SavePhaseResult(2, mediaDone, aliveOk)
	if hasSpeedTest {
		SavePhaseResult(3, SpeedOk.Load(), filterPassed)
	}

	// Flatten in subscription order, dropping empty slots.
	pc.results = make([]Result, 0, finalPassed)
	for _, r := range out {
		if r != nil {
			pc.results = append(pc.results, *r)
		}
	}

	if printProgress {
		done <- true
		progressActive.Store(false)
	}
	Phase.Store(0)

	slog.Info(fmt.Sprintf("存活节点数量: %d", aliveOk))
	if len(patterns) > 0 {
		slog.Info(fmt.Sprintf("过滤前节点数量: %d, 过滤后节点数量: %d", mediaDone, filterPassed))
	} else if hasSpeedTest {
		slog.Info(fmt.Sprintf("流媒体阶段通过数量: %d", filterPassed))
	}
	slog.Info(fmt.Sprintf("可用节点数量: %d", len(pc.results)))
	slog.Info(fmt.Sprintf("测试总消耗流量: %.3fGB", float64(TotalBytes.Load())/1024/1024/1024))

	// reliable = 本轮统计完整可用于自动黑名单判定：
	// 未取消，或虽然触发了 SuccessLimit 但全部输入节点都已收集完毕
	// （例如 SuccessLimit 恰好等于通过总数，取消实际上没有截断任何节点）。
	// 外部取消且仍有未收集节点时按不可靠处理，避免把未测完的源误判为低成功率。
	reliable := ctx.Err() == nil || int(finalPassed) >= total
	pc.checkSubscriptionSuccessRate(proxies, reliable)

	return pc.results, nil
}

// ======= Pipeline types =======

// aliveTask is an input proxy plus its original index (for order preservation).
type aliveTask struct {
	idx   int
	proxy map[string]any
}

// mediaEntry carries an alive-pass proxy into the media stage.
type mediaEntry struct {
	idx int
	a   aliveResult
}

// pipelineItem flows through filter, speed test, and the collector.
type pipelineItem struct {
	idx int
	r   Result
}

// closeResultClient releases the shared ProxyClient on a dropped item. When res
// is nil, fall back to the client carried by the stage input.
func closeResultClient(res *Result, fallback *ProxyClient) {
	if res != nil {
		if res.client != nil {
			res.client.Close()
		}
		return
	}
	if fallback != nil {
		fallback.Close()
	}
}

// drainMediaEntries / drainPipelineItems close clients still queued on cancel,
// so their watchdog goroutines and proxy connections don't linger until
// clientLifetime() expires.
func drainMediaEntries(in <-chan mediaEntry) {
	for e := range in {
		if e.a.client != nil {
			e.a.client.Close()
		}
	}
}

func drainPipelineItems(in <-chan pipelineItem) {
	for it := range in {
		if it.r.client != nil {
			it.r.client.Close()
		}
	}
}

// ======= Pipeline stages =======
//
// The pipeline runs alive / media+filter / speed concurrently, connected
// by channels. An idx field rides along each item so the collector can
// restore original subscription order before emitting the final slice.
//
// Cancellation: a single context.Context covers the entire pipeline.
// SuccessLimit causes the collector to cancel it once N passes have been
// gathered; goroutines then drain their inputs and exit.

// pipelineDispatch feeds proxies into the alive stage. By default it dispatches
// in subscription order; with shuffle-test-order on, it dispatches in a random
// permutation so same-airport / multi-protocol nodes don't cluster in one test
// window. Either way each task carries its original index, so the collector
// restores subscription order on output regardless of dispatch sequence.
// Closes out on exit and honours ctx cancellation.
func pipelineDispatch(ctx context.Context, proxies []map[string]any, out chan<- aliveTask) {
	defer close(out)

	order := make([]int, len(proxies))
	for i := range order {
		order[i] = i
	}
	if config.Get().ShuffleTestOrder {
		rand.Shuffle(len(order), func(a, b int) { order[a], order[b] = order[b], order[a] })
	}

	for _, i := range order {
		select {
		case <-ctx.Done():
			return
		case out <- aliveTask{idx: i, proxy: proxies[i]}:
		}
	}
}

// startAliveWorkers spawns n alive-check workers.
// Cancellation policy (middle stage): when cancel fires, workers stop
// pulling new items from their input queue *and* allow in-flight items
// to be dropped at the send boundary via a ctx-aware select. This
// prevents items queued at the time of cancel from triggering wasted
// work in the downstream media / speed stages.
// Items already classified as "passed speed" never get dropped — see
// startSpeedWorkers for the asymmetric policy at the last boundary.
func (pc *ProxyChecker) startAliveWorkers(ctx context.Context, n int, in <-chan aliveTask, out chan<- mediaEntry) *sync.WaitGroup {
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for t := range in {
				if ctx.Err() != nil {
					return
				}
				r := pc.checkAlive(t.proxy)
				pc.incrementProgress()
				if r == nil {
					continue
				}
				pc.incrementAvailable()
				select {
				case <-ctx.Done():
					if r.client != nil {
						r.client.Close()
					}
					return
				case out <- mediaEntry{idx: t.idx, a: *r}:
				}
			}
		}()
	}
	return &wg
}

// startMediaWorkers spawns n media-check workers.
// checkMedia always produces a Result; the worker applies the filter inline
// and forwards passing items to speedOut (hasSpeed) or collectOut (!hasSpeed).
// Cancellation policy:
//   - hasSpeed: middle stage, ctx-aware select on speedOut (drops on cancel
//     race so cancel-dropped items don't waste a ~10s speed test)
//   - !hasSpeed: last stage, unconditional send to collectOut so items
//     classified as passing the filter are never dropped at the final hop
func (pc *ProxyChecker) startMediaWorkers(
	ctx context.Context,
	n int,
	in <-chan mediaEntry,
	speedOut, collectOut chan<- pipelineItem,
	hasSpeed bool,
	patterns []*regexp.Regexp,
) *sync.WaitGroup {
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for entry := range in {
				if ctx.Err() != nil {
					if entry.a.client != nil {
						entry.a.client.Close()
					}
					drainMediaEntries(in)
					return
				}
				res := pc.checkMedia(entry.a)
				MediaDone.Add(1)
				if res == nil || !MatchesFilter(*res, patterns) {
					closeResultClient(res, entry.a.client)
					continue
				}
				FilterPassed.Add(1)
				if hasSpeed {
					select {
					case <-ctx.Done():
						if res.client != nil {
							res.client.Close()
						}
						drainMediaEntries(in)
						return
					case speedOut <- pipelineItem{idx: entry.idx, r: *res}:
					}
				} else {
					// last stage — collector always reads collectIn, so the
					// unconditional send never blocks; guarantees every
					// filter-passed item ends up in the output.
					// Client ownership passes to the collector.
					collectOut <- pipelineItem{idx: entry.idx, r: *res}
				}
			}
		}()
	}
	return &wg
}

// startSpeedWorkers spawns n speed-test workers.
// Last stage before the collector: items that pass min-speed are sent
// unconditionally so an item classified as "good" is never dropped at
// the final hop, even if cancel fires between SpeedOk.Add and the send.
// ctx.Err is only checked at the top of the loop to avoid starting a
// fresh ~10s speed test once we've already tripped SuccessLimit.
//
// speedTestURL is passed through (captured at pipeline start) so the
// run stays self-consistent even if the user edits SpeedTestUrl in
// the config file mid-check.
func (pc *ProxyChecker) startSpeedWorkers(ctx context.Context, n int, in <-chan pipelineItem, out chan<- pipelineItem, speedTestURL string) *sync.WaitGroup {
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for item := range in {
				if ctx.Err() != nil {
					if item.r.client != nil {
						item.r.client.Close()
					}
					drainPipelineItems(in)
					return
				}
				updated := pc.checkSpeed(item.r, speedTestURL)
				// speed is the last stage to use this client, regardless of pass/fail.
				if item.r.client != nil {
					item.r.client.Close()
				}
				SpeedDone.Add(1)
				if updated == nil {
					continue
				}
				SpeedOk.Add(1)
				updated.client = nil // already closed; avoid double-close downstream
				out <- pipelineItem{idx: item.idx, r: *updated}
			}
		}()
	}
	return &wg
}

// checkAlive 检测单个代理是否存活。
// 存活时把创建的 ProxyClient 交给下游 media / speed 阶段复用，不在此关闭；
// 未存活或创建失败时立即关闭，避免泄漏。
func (pc *ProxyChecker) checkAlive(proxy map[string]any) *aliveResult {
	if os.Getenv("SUB_CHECK_SKIP") != "" {
		return &aliveResult{Proxy: proxy}
	}

	httpClient := createProxyClient(proxy)
	if httpClient == nil {
		return nil
	}

	alive, err := platform.CheckAlive(httpClient.Client)
	if err != nil || !alive {
		httpClient.Close()
		return nil
	}

	return &aliveResult{Proxy: proxy, client: httpClient}
}

// checkSpeed 对已有的 Result 执行测速。
// 通过 min-speed 的节点填充 r.Speed 并返回;未通过的返回 nil。
// 不修改 proxy["name"]。
// speedTestURL 由调用方在流水线启动时冻结的快照,避免 config 热重载
// 把 URL 置空后把当前这一轮的所有测速请求打穿(no host error)。
func (pc *ProxyChecker) checkSpeed(r Result, speedTestURL string) *Result {
	if os.Getenv("SUB_CHECK_SKIP") != "" {
		r.Speed = 0
		return &r
	}

	httpClient := r.client
	if httpClient == nil {
		return nil
	}

	speed, _, err := platform.CheckSpeed(httpClient.Client, Bucket, httpClient.BytesRead, speedTestURL)
	if err != nil || speed < config.Get().MinSpeed {
		return nil
	}

	r.Speed = speed
	return &r
}

// checkMedia 执行流媒体检测和必要的国家查询。
// 不会丢弃节点,不会修改 proxy["name"];检测结果写入 Result 的结构化字段。
// 复用 alive 阶段创建的 ProxyClient 并随 Result 传给 speed 阶段；关闭由调用方负责。
// Counter updates are owned by the caller (media pipeline worker).
func (pc *ProxyChecker) checkMedia(a aliveResult) *Result {
	res := &Result{Proxy: a.Proxy, client: a.client}

	if os.Getenv("SUB_CHECK_SKIP") != "" {
		return res
	}

	httpClient := a.client
	if httpClient == nil {
		return res
	}

	if config.Get().MediaCheck {
		mediaTimeout := config.Get().MediaCheckTimeout
		if mediaTimeout <= 0 {
			mediaTimeout = 10
		}
		mediaClient := &http.Client{
			Transport: httpClient.Client.Transport,
			Timeout:   time.Duration(mediaTimeout) * time.Second,
		}

		// 并行检测所有平台
		var mediaWg sync.WaitGroup
		for _, plat := range config.Get().Platforms {
			switch plat {
			case "openai":
				mediaWg.Add(1)
				go func() {
					defer mediaWg.Done()
					res.Openai = platform.CheckOpenAI(mediaClient)
				}()
			case "youtube":
				mediaWg.Add(1)
				go func() {
					defer mediaWg.Done()
					if region, _ := platform.CheckYoutube(mediaClient); region != "" {
						res.Youtube = region
					}
				}()
			case "netflix":
				mediaWg.Add(1)
				go func() {
					defer mediaWg.Done()
					nf, _ := platform.CheckNetflix(mediaClient)
					res.Netflix = nf
				}()
			case "disney":
				mediaWg.Add(1)
				go func() {
					defer mediaWg.Done()
					d, _ := platform.CheckDisney(mediaClient)
					res.Disney = d
				}()
			case "gemini":
				mediaWg.Add(1)
				go func() {
					defer mediaWg.Done()
					if region, _ := platform.CheckGemini(mediaClient); region != "" {
						res.Gemini = region
					}
				}()
			case "claude":
				mediaWg.Add(1)
				go func() {
					defer mediaWg.Done()
					if region, _ := platform.CheckClaude(mediaClient); region != "" {
						res.Claude = region
					}
				}()
			case "spotify":
				mediaWg.Add(1)
				go func() {
					defer mediaWg.Done()
					if region, _ := platform.CheckSpotify(mediaClient); region != "" {
						res.Spotify = region
					}
				}()
			case "iprisk":
				mediaWg.Add(1)
				go func() {
					defer mediaWg.Done()
					country, ip := proxyutils.GetProxyCountry(mediaClient)
					if ip == "" {
						return
					}
					res.IP = ip
					res.Country = country
					risk, err := platform.CheckIPRisk(mediaClient, ip)
					if err == nil {
						res.IPRisk = risk
					} else {
						slog.Debug(fmt.Sprintf("查询IP风险失败: %v", err))
					}
				}()
			case "tiktok":
				mediaWg.Add(1)
				go func() {
					defer mediaWg.Done()
					if region, _ := platform.CheckTikTok(mediaClient); region != "" {
						res.TikTok = region
					}
				}()
			}
		}
		mediaWg.Wait()
	}

	// 如果没有通过 iprisk 得到 Country，而 RenameNode 开启，则显式查一次国家
	if res.Country == "" && config.Get().RenameNode {
		country, _ := proxyutils.GetProxyCountry(httpClient.Client)
		res.Country = country
	}

	return res
}

// ackProgressPaused 由渲染 goroutine 调用，确认已停在当前帧、不再输出。
func ackProgressPaused() {
	select {
	case progressPauseAck <- struct{}{}:
	default:
	}
}

// pauseProgress 暂停进度条并换行，确保后续日志不会与进度条混在一行。
// 通过 Req/Ack 与渲染 goroutine 握手，取代固定 sleep：既不用等满一个帧周期，
// 也不会因 sleep 短于帧间隔而抢在最后一帧之前输出日志。
func pauseProgress() {
	progressPaused.Store(true)
	if progressActive.Load() {
		select {
		case progressPauseReq <- struct{}{}:
		default:
		}
		select {
		case <-progressPauseAck:
		case <-time.After(2 * time.Second): // 兜底，避免渲染 goroutine 未启动时卡死
		}
	}
	if progressRendered.Load() {
		fmt.Println()                 // 仅在进度条实际输出过时才换行
		progressRendered.Store(false) // 标记换行已收尾,避免后续 done 信号重复换行
	}
}

// resumeProgress 恢复进度条显示
func resumeProgress() {
	// 清空上一轮的握手信号，避免残留的 Ack 让本次 pauseProgress 提前返回。
	select {
	case <-progressPauseReq:
	default:
	}
	select {
	case <-progressPauseAck:
	default:
	}
	progressRendered.Store(false)
	progressPaused.Store(false)
}

// 辅助方法
func (pc *ProxyChecker) incrementProgress() {
	atomic.AddInt32(&pc.progress, 1)
	Progress.Add(1)
}

func (pc *ProxyChecker) incrementAvailable() {
	atomic.AddInt32(&pc.available, 1)
	Available.Add(1)
}

func (pc *ProxyChecker) resetPhaseCounters(count int) {
	// Cancellation is scoped per-phase via installPhaseCancel, no reset needed here.
	pc.proxyCount = count
	atomic.StoreInt32(&pc.progress, 0)
	atomic.StoreInt32(&pc.available, 0)
	Progress.Store(0)
	Available.Store(0)
	ProxyCount.Store(uint32(count))

	// Reset downstream pipeline counters as well so a fresh run doesn't
	// inherit totals from a previous one (affects both the web admin UI
	// and the three-line CLI progress renderer).
	MediaDone.Store(0)
	FilterPassed.Store(0)
	SpeedDone.Store(0)
	SpeedOk.Store(0)
}

// checkSubscriptionSuccessRate 检查订阅成功率并发出警告。
// reliable=false 时（本轮检测被提前取消）不会触发订阅源自动黑名单判定。
func (pc *ProxyChecker) checkSubscriptionSuccessRate(allProxies []map[string]any, reliable bool) {
	// 统计每个订阅的节点总数和成功数
	subStats := make(map[string]struct {
		total   int
		success int
	})

	// 统计所有节点的订阅来源
	for _, proxy := range allProxies {
		if subUrl, ok := proxy["sub_url"].(string); ok {
			stats := subStats[subUrl]
			stats.total++
			subStats[subUrl] = stats
		}
	}

	// 统计成功节点的订阅来源
	for _, result := range pc.results {
		if result.Proxy != nil {
			if subUrl, ok := result.Proxy["sub_url"].(string); ok {
				stats := subStats[subUrl]
				stats.success++
				subStats[subUrl] = stats
			}
			delete(result.Proxy, "sub_url")
			// 可以保持127.0.0.1:8199/sub/all.yaml中的节点tag
			if subTag, ok := result.Proxy["sub_tag"].(string); ok {
				if subTag == "" {
					delete(result.Proxy, "sub_tag")
				}
			}
		}
	}

	// 检查成功率并发出警告
	for subUrl, stats := range subStats {
		if stats.total > 0 {
			successRate := float32(stats.success) / float32(stats.total)

			// 如果成功率低于x，发出警告
			if successRate < config.Get().SuccessRate {
				slog.Warn(fmt.Sprintf("订阅成功率过低: %s", subUrl),
					"总节点数", stats.total,
					"成功节点数", stats.success,
					"成功占比", fmt.Sprintf("%.2f%%", successRate*100))
			} else {
				slog.Debug(fmt.Sprintf("订阅节点统计: %s", subUrl),
					"总节点数", stats.total,
					"成功节点数", stats.success,
					"成功占比", fmt.Sprintf("%.2f%%", successRate*100))
			}
		}
	}

	// 把本轮统计交给 proxy 包更新自动黑名单状态（未开启时内部直接返回）。
	roundStats := make(map[string]proxyutils.SubStats, len(subStats))
	for subUrl, stats := range subStats {
		roundStats[subUrl] = proxyutils.SubStats{Total: stats.total, Success: stats.success}
	}
	proxyutils.FinishSubRound(roundStats, reliable)
}

// statsConn wraps net.Conn to count bytes read and apply rate limiting
type statsConn struct {
	net.Conn
	bytesRead *uint64
	bucket    *ratelimit.Bucket
}

func (c *statsConn) Read(b []byte) (n int, err error) {
	n, err = c.Conn.Read(b)
	// 按实际读取到的字节数限速与计数，而不是按缓冲区容量 len(b)：
	// 否则一次只读到少量字节也会扣掉整个缓冲区的令牌，导致全局限速远严于配置值。
	if n > 0 {
		if c.bucket != nil {
			c.bucket.Wait(int64(n))
		}
		atomic.AddUint64(c.bytesRead, uint64(n))
	}

	return n, err
}

// createProxyClient is a seam so tests can substitute a lightweight
// ProxyClient (no real proxy stack) and exercise the shared-client lifecycle
// end to end. Production always points at CreateClient.
var createProxyClient = CreateClient

// CreateClient creates and returns an http.Client with a Close function
type ProxyClient struct {
	*http.Client
	proxy     constant.Proxy
	BytesRead *uint64

	ctx    context.Context // done on Close, stops watchdog
	cancel context.CancelFunc
}

func CreateClient(mapping map[string]any) *ProxyClient {
	proxy, err := adapter.ParseProxy(mapping)
	if err != nil {
		slog.Debug("创建mihomo Client失败", "proxy", mapping["name"], "err", err)
		return nil
	}

	var bytesRead uint64
	baseTransport := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, err
			}
			var u16Port uint16
			if port, err := strconv.ParseUint(port, 10, 16); err == nil {
				u16Port = uint16(port)
			}
			conn, err := proxy.DialContext(ctx, &constant.Metadata{
				Host:    host,
				DstPort: u16Port,
			})
			if err != nil {
				return nil, err
			}
			return &statsConn{
				Conn:      conn,
				bytesRead: &bytesRead,
				bucket:    Bucket,
			}, nil
		},
		DisableKeepAlives: true,
	}

	ctx, cancel := context.WithCancel(context.Background())
	pc := &ProxyClient{
		Client: &http.Client{
			Timeout:   time.Duration(config.Get().Timeout) * time.Millisecond,
			Transport: baseTransport,
		},
		proxy:     proxy,
		BytesRead: &bytesRead,
		ctx:       ctx,
		cancel:    cancel,
	}
	go pc.watchdog(mapping["name"], clientLifetime())
	return pc
}

// clientLifetime is a hang backstop, not a request timeout:
// 10x the largest per-request timeout, at least 10 minutes.
func clientLifetime() time.Duration {
	d := time.Duration(config.Get().Timeout) * time.Millisecond
	d = max(d, time.Duration(config.Get().MediaCheckTimeout)*time.Second)
	d = max(d, time.Duration(config.Get().DownloadTimeout)*time.Second)
	return max(10*d, 10*time.Minute)
}

// watchdog closes the proxy every second after lifetime until Close is called.
// Some transports ignore request timeouts (e.g. mihomo gun stuck in initOnce)
// and gun rebuilds its transport after Close, so one Close is not enough.
func (pc *ProxyClient) watchdog(name any, lifetime time.Duration) {
	timer := time.NewTimer(lifetime)
	defer timer.Stop()
	select {
	case <-pc.ctx.Done():
		return
	case <-timer.C:
	}

	slog.Warn("节点检测超时仍未结束，强制关闭底层连接", "proxy", name)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		pc.proxy.Close()
		select {
		case <-pc.ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// Close closes the proxy client and cleans up resources
// 防止底层库有一些泄露，所以这里手动关闭
func (pc *ProxyClient) Close() {
	if pc.cancel != nil {
		pc.cancel()
	}

	if pc.Client != nil {
		pc.Client.CloseIdleConnections()
	}

	// 即使这里不关闭，底层GC的时候也会自动关闭
	// 这里及时的关闭，方便内存回收
	// 某些底层传输协议的 Close 可能阻塞，超时后放弃等待交由 GC 回收
	if pc.proxy != nil {
		proxy := pc.proxy
		done := make(chan struct{})
		go func() {
			proxy.Close()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			slog.Debug(fmt.Sprintf("关闭代理连接超时，交由GC回收: %v", proxy))
		}
	}
	pc.Client = nil

	if pc.BytesRead != nil {
		TotalBytes.Add(atomic.LoadUint64(pc.BytesRead))
		pc.BytesRead = nil
	}
}
