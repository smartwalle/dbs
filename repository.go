package dbs

import (
	"context"
)

const (
	kRepositoryTraceDepth = kBuilderTraceDepth + 1
	kDefaultBatchSize     = 64
)

type Entity interface {
	TableName() string

	PrimaryKey() string
}

type Repository[E Entity] interface {
	TableName() string

	Database() Database

	InsertBuilder(ctx context.Context) *InsertBuilder

	DeleteBuilder(ctx context.Context) *DeleteBuilder

	UpdateBuilder(ctx context.Context) *UpdateBuilder

	SelectBuilder(ctx context.Context) *SelectBuilder

	Create(ctx context.Context, entity *E) (Result, error)

	CreateInBatches(ctx context.Context, batchSize int, entities ...*E) (Result, error)

	Delete(ctx context.Context, id any) (Result, error)

	Update(ctx context.Context, id any, values map[string]any) (Result, error)

	Find(ctx context.Context, id any, columns ...string) (*E, error)

	FindOne(ctx context.Context, columns, conds string, args ...any) (*E, error)

	FindList(ctx context.Context, columns, conds string, args ...any) ([]*E, error)

	FindOrderedList(ctx context.Context, columns, orderBy, conds string, args ...any) ([]*E, error)

	Tx(ctx context.Context, fn func(ctx context.Context) error, opts *TxOptions) error

	Transaction(ctx context.Context, fn func(ctx context.Context) error) error
}

type repository[E Entity] struct {
	entity E
	db     Database
}

func NewRepository[E Entity](db Database) Repository[E] {
	var r = &repository[E]{}
	r.db = db
	return r
}

func (r *repository[E]) TableName() string {
	return r.entity.TableName()
}

func (r *repository[E]) Database() Database {
	return r.db
}

func (r *repository[E]) session(ctx context.Context) Session {
	return r.db.Session(ctx)
}

func (r *repository[E]) InsertBuilder(ctx context.Context) *InsertBuilder {
	var ib = NewInsertBuilder()
	ib.UseSession(r.session(ctx))
	ib.Table(r.TableName())
	return ib
}

func (r *repository[E]) DeleteBuilder(ctx context.Context) *DeleteBuilder {
	var rb = NewDeleteBuilder()
	rb.UseSession(r.session(ctx))
	rb.Table(r.TableName())
	return rb
}

func (r *repository[E]) UpdateBuilder(ctx context.Context) *UpdateBuilder {
	var ub = NewUpdateBuilder()
	ub.UseSession(r.session(ctx))
	ub.Table(r.TableName())
	return ub
}

func (r *repository[E]) SelectBuilder(ctx context.Context) *SelectBuilder {
	var sb = NewSelectBuilder()
	sb.UseSession(r.session(ctx))
	sb.Table(r.TableName())
	return sb
}

func (r *repository[E]) Create(ctx context.Context, entity *E) (Result, error) {
	var fields, err = r.db.Mapper().Encode(entity)
	if err != nil {
		return nil, err
	}
	var columns = make([]string, 0, len(fields))
	var values = make([]any, 0, len(fields))

	for _, field := range fields {
		if field.UseDefault {
			continue
		}
		columns = append(columns, field.Name)
		values = append(values, field.Value)
	}

	var ib = r.InsertBuilder(ctx)
	ib.Columns(columns...)
	ib.Values(values...)
	return ib.Exec(withTraceDepth(ctx, kRepositoryTraceDepth))
}

func (r *repository[E]) CreateInBatches(ctx context.Context, batchSize int, entities ...*E) (Result, error) {
	if len(entities) == 0 {
		return insertResults(nil), nil
	}
	if batchSize <= 0 {
		batchSize = kDefaultBatchSize
	}

	var columns []string
	var rows = make([][]any, 0, len(entities))

	for idx, entity := range entities {
		var fields, err = r.db.Mapper().Encode(entity)
		if err != nil {
			return nil, err
		}

		if idx == 0 {
			columns = make([]string, len(fields))
		}

		var values = make([]any, len(fields))
		for i, field := range fields {
			if idx == 0 {
				columns[i] = field.Name
			}
			values[i] = field.Value
		}
		rows = append(rows, values)
	}

	var results insertResults
	var err = r.Transaction(ctx, func(ctx context.Context) error {
		for start := 0; start < len(rows); start += batchSize {
			var end = start + batchSize
			if end > len(rows) {
				end = len(rows)
			}

			var ib = r.InsertBuilder(ctx)
			ib.Columns(columns...)
			for _, values := range rows[start:end] {
				ib.Values(values...)
			}

			var result, err = ib.Exec(withTraceDepth(ctx, kRepositoryTraceDepth+2))
			if err != nil {
				return err
			}
			results = append(results, result)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return results, nil
}

func (r *repository[E]) Delete(ctx context.Context, id any) (Result, error) {
	var rb = r.DeleteBuilder(ctx)
	rb.Where(r.entity.PrimaryKey()+" = ?", id)
	return rb.Exec(withTraceDepth(ctx, kRepositoryTraceDepth))
}

func (r *repository[E]) Update(ctx context.Context, id any, values map[string]any) (Result, error) {
	var ub = r.UpdateBuilder(ctx)
	ub.SetValues(values)
	ub.Where(r.entity.PrimaryKey()+" = ?", id)
	return ub.Exec(withTraceDepth(ctx, kRepositoryTraceDepth))
}

func (r *repository[E]) Find(ctx context.Context, id any, columns ...string) (entity *E, err error) {
	var sb = r.SelectBuilder(ctx)
	if len(columns) > 0 {
		sb.Selects(columns...)
	} else {
		sb.Selects("*")
	}
	sb.Limit(1)
	sb.Where(r.entity.PrimaryKey()+" = ?", id)

	if err = sb.Scan(withTraceDepth(ctx, kRepositoryTraceDepth), &entity); err != nil {
		return nil, err
	}
	return entity, nil
}

func (r *repository[E]) FindOne(ctx context.Context, columns string, conds string, args ...any) (entity *E, err error) {
	var sb = r.SelectBuilder(ctx)
	if columns != "" {
		sb.Selects(columns)
	} else {
		sb.Selects("*")
	}
	sb.Limit(1)
	sb.Where(conds, args...)

	if err = sb.Scan(withTraceDepth(ctx, kRepositoryTraceDepth), &entity); err != nil {
		return nil, err
	}
	return entity, nil
}

func (r *repository[E]) FindList(ctx context.Context, columns, conds string, args ...any) (entityList []*E, err error) {
	var sb = r.SelectBuilder(ctx)
	if columns != "" {
		sb.Selects(columns)
	} else {
		sb.Selects("*")
	}
	sb.Where(conds, args...)

	if err = sb.Scan(withTraceDepth(ctx, kRepositoryTraceDepth), &entityList); err != nil {
		return nil, err
	}
	return entityList, nil
}

func (r *repository[E]) FindOrderedList(ctx context.Context, columns, orderBy, conds string, args ...any) (entityList []*E, err error) {
	var sb = r.SelectBuilder(ctx)
	if columns != "" {
		sb.Selects(columns)
	} else {
		sb.Selects("*")
	}
	sb.OrderBy(orderBy)
	sb.Where(conds, args...)

	if err = sb.Scan(withTraceDepth(ctx, kRepositoryTraceDepth), &entityList); err != nil {
		return nil, err
	}
	return entityList, nil
}

func (r *repository[E]) Tx(ctx context.Context, fn func(ctx context.Context) error, opts *TxOptions) (err error) {
	var tx, _ = SessionFromContext(ctx).(*Tx)
	if tx == nil {
		tx, err = r.db.BeginTx(ctx, opts)
		if err != nil {
			return err
		}
		defer func() {
			if err != nil {
				_ = tx.Rollback()
			}
		}()

		if err = fn(WithSession(ctx, tx)); err != nil {
			return err
		}
		return tx.Commit()
	}

	return fn(ctx)
}

func (r *repository[E]) Transaction(ctx context.Context, fn func(ctx context.Context) error) (err error) {
	return r.Tx(ctx, fn, nil)
}

type insertResults []Result

func (rs insertResults) LastInsertId() (int64, error) {
	if len(rs) == 0 {
		return 0, nil
	}
	return rs[len(rs)-1].LastInsertId()
}

func (rs insertResults) RowsAffected() (int64, error) {
	var rowsAffected int64
	for _, result := range rs {
		if result == nil {
			continue
		}
		var n, err = result.RowsAffected()
		if err != nil {
			return rowsAffected, err
		}
		rowsAffected += n
	}
	return rowsAffected, nil
}
