package kafka

import (
	"fmt"
	"testing"
)

func TestEveryPartitionHasExactlyOneShard(t *testing.T) {
	for _, total := range []int32{1, 12, 13} {
		for count := int32(1); count <= total; count++ {
			owners := make(map[int32]int)
			for index := int32(0); index < count; index++ {
				shard := Shard{Index: index, Count: count}
				for _, p := range shard.Partitions(total) {
					owners[p]++
					if !shard.Owns(p) {
						t.Fatalf("shard %d/%d lists partition %d it does not own", index, count, p)
					}
				}
			}
			for p := int32(0); p < total; p++ {
				if owners[p] != 1 {
					t.Fatalf("%d partitions, %d shards: partition %d has %d owners", total, count, p, owners[p])
				}
			}
		}
	}
}

func TestSingleShardOwnsEverything(t *testing.T) {
	if got := (Shard{Index: 0, Count: 1}).Partitions(12); len(got) != 12 {
		t.Fatalf("one shard owns %d of 12 partitions", len(got))
	}
}

func TestPartitionOfIsStableAndSpreadsKeys(t *testing.T) {
	seen := make(map[int32]bool)
	for i := range 500 {
		key := fmt.Sprintf("SYM%d/USD", i)
		p := PartitionOf(key, 12)
		if p < 0 || p >= 12 {
			t.Fatalf("%s -> partition %d of 12", key, p)
		}
		if again := PartitionOf(key, 12); again != p {
			t.Fatalf("%s -> %d, then %d: a symbol must always live in one partition", key, p, again)
		}
		seen[p] = true
	}
	if len(seen) != 12 {
		t.Fatalf("500 keys reached only %d of 12 partitions", len(seen))
	}
}
