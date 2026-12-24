package postgres

import (
	"context"
	"database/sql"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"

	"github.com/Team-ReBOOT-Academy/Stockio/internal/core/domain"
	"github.com/Team-ReBOOT-Academy/Stockio/internal/core/ports"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"
)

//go:embed migrations/*.sql
var migrations embed.FS

type Store struct {
	db    *sql.DB
	scope string
}

var _ ports.StrategyStore = (*Store)(nil)

func Open(ctx context.Context, dsn string, identity ...string) (*Store, error) {
	migrationFiles, err := fs.Sub(migrations, "migrations")
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, err
	}
	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		db.Close()
		return nil, err
	}
	provider, err := goose.NewProvider(goose.DialectPostgres, db, migrationFiles, goose.WithSessionLocker(locker))
	if err == nil {
		_, err = provider.Up(ctx)
	}
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("migrate strategy database: %w", err)
	}
	scope, err := json.Marshal(identity)
	if err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db: db, scope: string(scope)}, nil
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) SaveCandle(ctx context.Context, source domain.Envelope, candle domain.CandlePayload, build func(*domain.BreakoutState) (domain.Envelope, error)) (event domain.Envelope, published bool, err error) {
	err = s.transact(ctx, func(tx *sql.Tx) error {
		var saved []byte
		err := tx.QueryRowContext(ctx, `SELECT event, published_at IS NOT NULL FROM recommendations
			WHERE scope=$1 AND source_event_id=$2`, s.scope, source.EventID).Scan(&saved, &published)
		switch {
		case err == nil:
			if err := json.Unmarshal(saved, &event); err != nil {
				return err
			}
			return s.advance(ctx, tx, source.Position)
		case !errors.Is(err, sql.ErrNoRows):
			return err
		}

		state, err := s.readState(ctx, tx, candle.RunID, candle.Instrument.Ticker)
		if err != nil {
			return err
		}
		event, err = build(&state)
		if err != nil {
			return err
		}
		sourceJSON, err := json.Marshal(source)
		if err != nil {
			return err
		}
		eventJSON, err := json.Marshal(event)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO candles (scope,event_id,run_id,instrument,sequence_number,event)
			VALUES ($1,$2,$3,$4,$5,$6)`, s.scope, source.EventID, candle.RunID, candle.Instrument.Ticker, candle.SequenceNumber, sourceJSON); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO recommendations (scope,source_event_id,event_id,event)
			VALUES ($1,$2,$3,$4)`, s.scope, source.EventID, event.EventID, eventJSON); err != nil {
			return err
		}
		if err := s.writeState(ctx, tx, candle.RunID, candle.Instrument.Ticker, state); err != nil {
			return err
		}
		return s.advance(ctx, tx, source.Position)
	})
	return event, published, err
}

func (s *Store) SaveResult(ctx context.Context, result domain.RecommendationResultPayload) (matched bool, err error) {
	err = s.transact(ctx, func(tx *sql.Tx) error {
		err := tx.QueryRowContext(ctx, `SELECT EXISTS (
			SELECT 1 FROM recommendations r JOIN candles c ON (c.scope,c.event_id)=(r.scope,r.source_event_id)
			WHERE r.scope=$1 AND r.source_event_id=$2 AND r.event_id=$3
			AND c.run_id=$4 AND c.instrument=$5 AND c.sequence_number=$6
		)`, s.scope, result.SourceEventID, result.RecommendationID, result.RunID, result.Instrument, result.SequenceNumber).Scan(&matched)
		if err != nil {
			return err
		}
		if matched {
			state, err := s.readState(ctx, tx, result.RunID, result.Instrument)
			if err != nil {
				return err
			}
			state.ApplyResult(result)
			if err := s.writeState(ctx, tx, result.RunID, result.Instrument, state); err != nil {
				return err
			}
			if err := s.markPublished(ctx, tx, result.RecommendationID); err != nil {
				return err
			}
		}
		return s.advance(ctx, tx, result.Position)
	})
	return matched, err
}

func (s *Store) Pending(ctx context.Context, limit int) ([]domain.Envelope, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT r.event FROM recommendations r
		JOIN candles c ON (c.scope,c.event_id)=(r.scope,r.source_event_id)
		WHERE r.scope=$1 AND r.published_at IS NULL ORDER BY c.received_order LIMIT $2`, s.scope, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var events []domain.Envelope
	for rows.Next() {
		var data []byte
		var event domain.Envelope
		if err := rows.Scan(&data); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(data, &event); err != nil {
			return nil, err
		}
		events = append(events, event)
	}
	return events, rows.Err()
}

type executor interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

func (s *Store) MarkPublished(ctx context.Context, id string) error {
	return s.markPublished(ctx, s.db, id)
}

func (s *Store) markPublished(ctx context.Context, db executor, id string) error {
	_, err := db.ExecContext(ctx, `UPDATE recommendations SET published_at=clock_timestamp()
		WHERE scope=$1 AND event_id=$2 AND published_at IS NULL`, s.scope, id)
	return err
}

func (s *Store) LastSequence(ctx context.Context) (*int64, error) {
	var seq int64
	err := s.db.QueryRowContext(ctx, `SELECT sequence_number FROM candles WHERE scope=$1
		ORDER BY received_order DESC LIMIT 1`, s.scope).Scan(&seq)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return &seq, err
}

func (s *Store) readState(ctx context.Context, tx *sql.Tx, run, instrument string) (state domain.BreakoutState, err error) {
	var data []byte
	err = tx.QueryRowContext(ctx, `SELECT state FROM strategy_state WHERE scope=$1 AND run_id=$2 AND instrument=$3`,
		s.scope, run, instrument).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return state, nil
	}
	if err != nil {
		return state, err
	}
	err = json.Unmarshal(data, &state)
	return state, err
}

func (s *Store) writeState(ctx context.Context, tx *sql.Tx, run, instrument string, state domain.BreakoutState) error {
	data, err := json.Marshal(state)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO strategy_state (scope,run_id,instrument,state) VALUES ($1,$2,$3,$4)
		ON CONFLICT (scope,run_id,instrument) DO UPDATE SET state=EXCLUDED.state`, s.scope, run, instrument, data)
	return err
}

func (s *Store) transact(ctx context.Context, work func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Serialize changes to one strategy, including the first candle of a new window.
	if _, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", s.scope); err != nil {
		return err
	}
	if err := work(tx); err != nil {
		return err
	}
	return tx.Commit()
}
