package jobstore

import (
	"context"
	"sort"
	"strings"
)

// 排序字段，即 ListOptions.SortBy 的合法取值。
const (
	SortByName = "name" // 默认：按任务名称排序
	SortByID   = "id"   // 按任务 ID 排序
)

// MaxPageSize 是 ListOptions.Limit 的上限，避免单次请求拉取过多数据。
const MaxPageSize = 500

// ListOptions 描述一次任务列表查询。零值表示"不过滤、不分页、按名称升序"。
//
// 它同时是可选扩展接口 Pager 的查询参数：实现了 Pager 的存储（如 MySQL）
// 应当把过滤、排序、分页尽量下推到后端，而不是先取全量再在内存里切。
type ListOptions struct {
	Offset int    // 跳过的条数，<0 视为 0
	Limit  int    // 返回的最大条数，<=0 表示不限（负数归零）；超过 MaxPageSize 会被截断
	Query  string // 关键字，大小写不敏感地匹配任务 ID 或名称；空表示不过滤
	SortBy string // SortByName（默认）或 SortByID
	Desc   bool   // true 表示降序
}

// Normalize 返回规范化后的选项：SortBy 为空或非法时回退 SortByName，
// Offset 负数归零，Limit 负数归零（否则会被当成 make 的 cap 而 panic），
// Limit 超过 MaxPageSize 时截断。
// 自定义 Pager 实现建议先调用它，以保证与内存兜底实现的行为一致。
func (o ListOptions) Normalize() ListOptions {
	if o.SortBy != SortByID {
		o.SortBy = SortByName
	}
	if o.Offset < 0 {
		o.Offset = 0
	}
	if o.Limit < 0 {
		o.Limit = 0
	}
	if o.Limit > MaxPageSize {
		o.Limit = MaxPageSize
	}
	return o
}

// ListResult 是一次列表查询的结果。Total 是满足 Query 条件的任务总数
// （不受 Offset/Limit 影响），调用方据此计算总页数。
type ListResult struct {
	Jobs  []JobDef
	Total int
}

// Pager 是 Store 的可选扩展接口：实现它的存储可以自行完成过滤、排序与分页。
//
// Store 接口本身只要求 List 返回全量，因此已有的自定义实现无需任何改动：
// 没有实现 Pager 的存储会自动落到 AsPager 提供的内存分页实现上，效果等同于
// "先 List 全量，再在内存里过滤、排序、切页"。
//
//	// 具备 SQL 能力的存储，把分页下推给数据库
//	func (s *MyStore) ListPage(ctx context.Context, opts jobstore.ListOptions) (jobstore.ListResult, error) {
//		opts = opts.Normalize()
//		// ... SELECT ... WHERE ... ORDER BY ... LIMIT ? OFFSET ?, 外加一次 COUNT(*)
//	}
type Pager interface {
	ListPage(ctx context.Context, opts ListOptions) (ListResult, error)
}

// AsPager 返回 s 的分页能力：s 实现了 Pager 就直接返回，否则返回内存分页包装。
// 调用方只需依赖返回值，不必自己判断类型。
func AsPager(s Store) Pager {
	if p, ok := s.(Pager); ok {
		return p
	}
	return memoryPager{store: s}
}

// memoryPager 是未实现 Pager 的 Store 的兜底实现：全量 List 后在内存里处理。
type memoryPager struct{ store Store }

func (p memoryPager) ListPage(ctx context.Context, opts ListOptions) (ListResult, error) {
	defs, err := p.store.List(ctx)
	if err != nil {
		return ListResult{}, err
	}
	all := make([]JobDef, 0, len(defs))
	for _, d := range defs {
		if MatchJob(d, opts.Query) {
			all = append(all, d)
		}
	}
	opts = opts.Normalize()
	SortJobs(all, opts)
	return ListResult{Jobs: PaginateJobs(all, opts), Total: len(all)}, nil
}

// MatchJob 报告任务是否命中关键字：对 ID 和名称做大小写不敏感的包含匹配，
// 空关键字视为命中。自定义 Pager 实现可复用它与内存兜底保持一致的过滤语义。
func MatchJob(d JobDef, query string) bool {
	query = strings.TrimSpace(query)
	if query == "" {
		return true
	}
	q := strings.ToLower(query)
	return strings.Contains(strings.ToLower(d.ID), q) ||
		strings.Contains(strings.ToLower(d.Name), q)
}

// SortJobs 按 opts 原地排序。主字段由 SortBy 决定；主字段相同时固定按 ID 升序，
// 保证顺序稳定，使分页结果不重不漏。
//
// 注意：这里按 Go 字符串（字节序）比较，不同后端存储的排序规则（如 MySQL 的
// collation 对中文、大小写的处理）可能略有差异，排序语义最终由所用存储决定。
func SortJobs(jobs []JobDef, opts ListOptions) {
	opts = opts.Normalize()
	sort.SliceStable(jobs, func(i, j int) bool {
		a, b := jobs[i], jobs[j]
		if opts.SortBy == SortByID {
			if a.ID != b.ID {
				return a.ID < b.ID != opts.Desc // Desc 时取反
			}
			return false
		}
		if a.Name != b.Name {
			if opts.Desc {
				return a.Name > b.Name
			}
			return a.Name < b.Name
		}
		return a.ID < b.ID // 同名时按 ID 升序兜底
	})
}

// PaginateJobs 从已排序的切片中截取当前页。jobs 必须已由 SortJobs 排好序。
// 返回值是 jobs 的切片视图（不复制），调用方不应再修改其元素顺序。
func PaginateJobs(jobs []JobDef, opts ListOptions) []JobDef {
	opts = opts.Normalize()
	if opts.Offset >= len(jobs) {
		return []JobDef{}
	}
	jobs = jobs[opts.Offset:]
	if opts.Limit > 0 && opts.Limit < len(jobs) {
		jobs = jobs[:opts.Limit]
	}
	return jobs
}
