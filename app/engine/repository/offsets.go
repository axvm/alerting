// Package repository stores the engine's durable state.
package repository

import (
	"context"
	"fmt"
)

// LoadOffsets returns the next offset to read for each partition of topic
// that has one stored.
func (s *Store) LoadOffsets(ctx context.Context, topic string) (map[int32]int64, error) {
	rows, err := s.pool.Query(ctx, `SELECT partition, next_offset FROM stream_offsets WHERE topic = $1`, topic)
	if err != nil {
		return nil, fmt.Errorf("engine store: load offsets: %w", err)
	}
	defer rows.Close()

	next := make(map[int32]int64)
	for rows.Next() {
		var partition int32
		var offset int64
		if err := rows.Scan(&partition, &offset); err != nil {
			return nil, fmt.Errorf("engine store: load offsets: %w", err)
		}
		next[partition] = offset
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("engine store: load offsets: %w", err)
	}
	return next, nil
}
