package repo

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"
	"github.com/sunzhqr/kafka-orders-demo/internal/domain"
)

type Repo struct {
	Conn *pgx.Conn
}

func New(ctx context.Context, dsn string) (*Repo, error) {
	c, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return nil, err
	}
	return &Repo{Conn: c}, nil
}

func (r *Repo) InsertOrder(ctx context.Context, o domain.Order) error {
	b, _ := json.Marshal(o)
	_, err := r.Conn.Exec(ctx,
		`INSERT INTO orders(order_uid, date_created, payload)
		VALUES ($1, $2, $3::jsonb)
		ON CONFLICT (order_uid) DO NOTHING
		`, o.OrderUID, o.DateCreated, b,
	)
	return err
}

func (r *Repo) GetOrder(ctx context.Context, id string) (domain.Order, error) {
	var raw []byte
	err := r.Conn.QueryRow(
		ctx,
		`SELECT payload FROM orders WHERE order_uid = $1`,
		id,
	).Scan(&raw)
	if err != nil {
		return domain.Order{}, nil
	}
	var o domain.Order
	if err := json.Unmarshal(raw, &o); err != nil {
		return domain.Order{}, err
	}
	return o, nil
}

func (r *Repo) LoadRecent(ctx context.Context, limit int) ([]domain.Order, error) {
	rows, err := r.Conn.Query(
		ctx,
		`SELECT payload FROM orders ORDER BY date_created DESC LIMIT $1`,
		limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []domain.Order
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var o domain.Order
		if err := json.Unmarshal(raw, &o); err != nil {
			continue
		}
		out = append(out, o)
	}
	return out, rows.Err()
}
