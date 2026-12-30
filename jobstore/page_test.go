package jobstore

import (
	"context"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestNormalizeClampsInvalidOptions(t *testing.T) {
	got := ListOptions{Limit: -1, Offset: -5, SortBy: "unknown"}.Normalize()
	if got.Limit != 0 || got.Offset != 0 || got.SortBy != SortByName {
		t.Fatalf("Normalize(-1,-5,unknown) = %+v", got)
	}
	if got := (ListOptions{Limit: MaxPageSize + 10}).Normalize(); got.Limit != MaxPageSize {
		t.Fatalf("Limit normalization = %d, want %d", got.Limit, MaxPageSize)
	}
}

func TestMemoryPagerFiltersAndPaginates(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()
	store := New(rdb)
	ctx := context.Background()
	for _, d := range []JobDef{
		{ID: "a1", Name: "alpha"},
		{ID: "a2", Name: "ALPHA-2"},
		{ID: "b1", Name: "beta"},
	} {
		if err := store.Put(ctx, d); err != nil {
			t.Fatal(err)
		}
	}
	res, err := AsPager(store).ListPage(ctx, ListOptions{Query: "alpha", Limit: 1, Offset: 1, SortBy: SortByName})
	if err != nil {
		t.Fatal(err)
	}
	if res.Total != 2 {
		t.Fatalf("Total = %d, want 2", res.Total)
	}
	// In-memory sorting uses Go byte order, so "ALPHA-2" (a2) sorts before
	// "alpha" (a1); offset 1 therefore returns a1.
	if len(res.Jobs) != 1 || res.Jobs[0].ID != "a1" {
		t.Fatalf("page = %+v, want [a1]", res.Jobs)
	}
}

func TestNegativeLimitNeverPanics(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()
	store := New(rdb)
	// The old behaviour passed a negative cap into make() inside mysqlstore.
	if _, err := AsPager(store).ListPage(context.Background(), ListOptions{Limit: -1}.Normalize()); err != nil {
		t.Fatal(err)
	}
}
