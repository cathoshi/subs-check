package config

import (
	"sync"
	"testing"

	"gopkg.in/yaml.v3"
)

// TestSnapshot_StoreDoesNotMutatePublished 验证原子替换不会原地改写已发布快照，
// 持有旧指针的读侧不会被热重载影响（无数据竞争的根本保证）。
func TestSnapshot_StoreDoesNotMutatePublished(t *testing.T) {
	old := Get()
	oldPort := old.ListenPort

	next := Default()
	next.ListenPort = ":9999"
	Store(next)
	t.Cleanup(func() { Store(old) })

	if Get().ListenPort != ":9999" {
		t.Fatalf("Store 后未生效: got %q", Get().ListenPort)
	}
	if old.ListenPort != oldPort {
		t.Fatalf("已发布快照被原地修改: %q -> %q", oldPort, old.ListenPort)
	}
}

// TestDefault_IndependentCopies 验证每次 Default() 返回独立对象与切片，
// 避免热重载与测试替换配置时共享底层数组。
func TestDefault_IndependentCopies(t *testing.T) {
	a, b := Default(), Default()
	a.Platforms[0] = "mutated"
	if b.Platforms[0] == "mutated" {
		t.Fatal("Default() 两次调用共享了 Platforms 底层数组")
	}
}

// TestMutate_ConcurrentWithReads 在 -race 下验证 Mutate/Get 并发无竞争，
// 且每次发布都是完整快照。
func TestMutate_ConcurrentWithReads(t *testing.T) {
	old := Get()
	t.Cleanup(func() { Store(old) })

	base := Default()
	Store(base)

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				Mutate(func(c *Config) { c.MinSpeed = i*200 + j })
				_ = Get().MinSpeed
			}
		}(i)
	}
	wg.Wait()
}

// TestDefault_SubBlacklistAutoDefaults 验证自动拉黑默认关闭且参数为约定默认值。
func TestDefault_SubBlacklistAutoDefaults(t *testing.T) {
	a := Default().SubBlacklistAuto
	if a.Enable {
		t.Error("自动拉黑应默认关闭")
	}
	if a.MaxSuccessRate != 0.1 || a.MinNodes != 5 || a.FailRounds != 3 || a.Cooldown != "24h" || a.StateFile != "" {
		t.Fatalf("默认值不符: %+v", a)
	}
}

// TestUnmarshal_PartialAutoBlockKeepsDefaults 验证配置里只写 auto 块的部分字段时，
// 未写的字段保留默认值（热重载从 Default() 反序列化也依赖这一行为）。
func TestUnmarshal_PartialAutoBlockKeepsDefaults(t *testing.T) {
	cfg := Default()
	if err := yaml.Unmarshal([]byte("sub-blacklist-auto:\n  enable: true\n"), cfg); err != nil {
		t.Fatal(err)
	}
	a := cfg.SubBlacklistAuto
	if !a.Enable {
		t.Fatal("enable 未生效")
	}
	if a.MaxSuccessRate != 0.1 || a.MinNodes != 5 || a.FailRounds != 3 || a.Cooldown != "24h" {
		t.Fatalf("未写的字段应保留默认值: %+v", a)
	}
}

// TestMutate_ClonesSlices 验证 Mutate 的副本不与已发布快照共享切片底层数组，
// 在 fn 里原地改切片元素也不会污染旧快照。
func TestMutate_ClonesSlices(t *testing.T) {
	old := Get()
	t.Cleanup(func() { Store(old) })

	base := Default()
	base.Platforms = []string{"openai", "youtube"}
	base.DNS.Nameserver = []string{"https://dns.alidns.com/dns-query"}
	Store(base)

	Mutate(func(c *Config) {
		c.Platforms[0] = "changed"
		c.DNS.Nameserver[0] = "changed"
		c.NodeType = append(c.NodeType, "ss")
	})

	if base.Platforms[0] != "openai" {
		t.Errorf("Mutate 修改了已发布快照的 Platforms 切片: %v", base.Platforms)
	}
	if base.DNS.Nameserver[0] != "https://dns.alidns.com/dns-query" {
		t.Errorf("Mutate 修改了已发布快照的 DNS.Nameserver: %v", base.DNS.Nameserver)
	}
	cur := Get()
	if cur.Platforms[0] != "changed" || cur.DNS.Nameserver[0] != "changed" || len(cur.NodeType) != 1 {
		t.Errorf("Mutate 修改未生效: %+v", cur)
	}
}
