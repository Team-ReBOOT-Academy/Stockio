package postgres

import (
	"context"
	"database/sql"

	"github.com/Team-ReBOOT-Academy/Stockio/internal/core/domain"
)

func (s *Store) Checkpoints(ctx context.Context) ([]domain.KafkaPosition, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT topic,partition_id,next_offset FROM kafka_checkpoints WHERE scope=$1`, s.scope)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var positions []domain.KafkaPosition
	for rows.Next() {
		var position domain.KafkaPosition
		if err := rows.Scan(&position.Topic, &position.Partition, &position.NextOffset); err != nil {
			return nil, err
		}
		positions = append(positions, position)
	}
	return positions, rows.Err()
}

func (s *Store) InitCheckpoints(ctx context.Context, positions []domain.KafkaPosition) error {
	return s.transact(ctx, func(tx *sql.Tx) error {
		for _, position := range positions {
			if _, err := tx.ExecContext(ctx, `INSERT INTO kafka_checkpoints (scope,topic,partition_id,next_offset)
				VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING`, s.scope, position.Topic, position.Partition, position.NextOffset); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) advance(ctx context.Context, tx *sql.Tx, position *domain.KafkaPosition) error {
	if position == nil {
		return nil
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO kafka_checkpoints (scope,topic,partition_id,next_offset)
		VALUES ($1,$2,$3,$4) ON CONFLICT (scope,topic,partition_id)
		DO UPDATE SET next_offset=GREATEST(kafka_checkpoints.next_offset,EXCLUDED.next_offset)`,
		s.scope, position.Topic, position.Partition, position.NextOffset)
	return err
}
