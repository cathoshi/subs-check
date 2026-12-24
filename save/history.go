package save

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/beck-8/subs-check/config"
	"github.com/beck-8/subs-check/save/method"
	"gopkg.in/yaml.v3"
)

const (
	historyDir          = "history"
	historyPrefix       = "all_"
	historyTimeFormat   = "2006-01-02_150405" // 精确到秒，避免同分钟内多次检测互相覆盖
	historyLegacyFormat = "2006-01-02_1504"   // 兼容旧版分钟级文件名
)

// historyConflictRe 匹配同秒多次保存追加的序号后缀，如 all_2026-04-07_143025_1.yaml
var historyConflictRe = regexp.MustCompile(`^(\d{4}-\d{2}-\d{2}_\d{6})_\d+$`)

// nextHistoryPath 返回同秒冲突时可用的快照路径：all_<ts>.yaml、all_<ts>_1.yaml…
// 仅当目标路径确定不存在时采用；Stat 返回其他错误（如权限）也直接返回该路径，
// 由后续 WriteFile 报错，避免在非常规错误上无限循环。
func nextHistoryPath(dir, base string) string {
	path := filepath.Join(dir, base+".yaml")
	for i := 1; ; i++ {
		if _, err := os.Stat(path); err != nil {
			return path
		}
		path = filepath.Join(dir, fmt.Sprintf("%s_%d.yaml", base, i))
	}
}

// SaveHistory 保存本次检测的节点快照，如 history/all_2026-04-07_143025.yaml
// 同秒重复保存时追加 _1、_2 序号，不覆盖已有快照。
func SaveHistory(yamlData []byte) {
	dir := getHistoryDir()
	if dir == "" {
		return
	}
	if err := os.MkdirAll(dir, 0755); err != nil {
		slog.Error(fmt.Sprintf("创建历史快照目录失败: %v", err))
		return
	}

	base := fmt.Sprintf("%s%s", historyPrefix, time.Now().Format(historyTimeFormat))
	path := nextHistoryPath(dir, base)
	if err := os.WriteFile(path, yamlData, 0644); err != nil {
		slog.Error(fmt.Sprintf("保存历史快照失败: %v", err))
		return
	}
	slog.Info(fmt.Sprintf("保存历史快照: %s", filepath.Base(path)))
}

// LoadHistoryProxies 加载最近 N 天的历史节点，并清理过期文件
func LoadHistoryProxies() []map[string]any {
	dir := getHistoryDir()
	if dir == "" {
		return nil
	}

	cutoff := time.Now().AddDate(0, 0, -config.Get().KeepDays)
	pattern := filepath.Join(dir, historyPrefix+"*.yaml")
	files, err := filepath.Glob(pattern)
	if err != nil {
		return nil
	}

	var allProxies []map[string]any
	for _, f := range files {
		t, ok := parseTimeFromFilename(filepath.Base(f))
		if !ok {
			continue
		}
		if t.Before(cutoff) {
			os.Remove(f)
			slog.Debug(fmt.Sprintf("清理过期历史文件: %s", filepath.Base(f)))
			continue
		}
		proxies := loadProxiesFromYaml(f)
		allProxies = append(allProxies, proxies...)
	}

	return allProxies
}

// parseTimeFromFilename 从文件名解析时间，兼容秒级(含同秒序号)与旧版分钟级两种格式。
// all_2026-04-07_143025.yaml / all_2026-04-07_143025_1.yaml / all_2026-04-07_1430.yaml
func parseTimeFromFilename(name string) (time.Time, bool) {
	name = strings.TrimPrefix(name, historyPrefix)
	name = strings.TrimSuffix(name, ".yaml")
	if m := historyConflictRe.FindStringSubmatch(name); m != nil {
		name = m[1]
	}
	for _, layout := range []string{historyTimeFormat, historyLegacyFormat} {
		if t, err := time.ParseInLocation(layout, name, time.Local); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

func loadProxiesFromYaml(path string) []map[string]any {
	data, err := os.ReadFile(path)
	if err != nil {
		slog.Warn(fmt.Sprintf("读取历史文件失败: %s, %v", filepath.Base(path), err))
		return nil
	}
	var doc struct {
		Proxies []map[string]any `yaml:"proxies"`
	}
	if err := yaml.Unmarshal(data, &doc); err != nil {
		slog.Warn(fmt.Sprintf("解析历史文件失败: %s, %v", filepath.Base(path), err))
		return nil
	}
	return doc.Proxies
}

func getHistoryDir() string {
	saver, err := method.NewLocalSaver()
	if err != nil {
		return ""
	}
	return filepath.Join(saver.OutputPath, historyDir)
}
