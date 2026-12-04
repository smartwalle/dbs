package dbs

import (
	"context"
	"errors"
	"sort"
)

type UpdateBuilder struct {
	dialect  Dialect
	session  Session
	prefixes *Clauses
	options  *Clauses
	table    string
	sets     []Set
	wheres   *Conds
	orderBys *Clauses
	limit    SQLClause
	suffixes *Clauses
}

func NewUpdateBuilder() *UpdateBuilder {
	var sb = &UpdateBuilder{}
	return sb
}

func (ub *UpdateBuilder) Reset() {
	ub.dialect = nil
	ub.session = nil
	ub.prefixes.reset()
	ub.options.reset()
	ub.table = ""
	ub.sets = ub.sets[:0]
	ub.wheres.reset()
	ub.orderBys.reset()
	ub.limit = nil
	ub.suffixes.reset()
}

func (ub *UpdateBuilder) UseDialect(dialect Dialect) *UpdateBuilder {
	ub.dialect = dialect
	return ub
}

func (ub *UpdateBuilder) UseSession(session Session) *UpdateBuilder {
	ub.session = session
	if ub.session != nil {
		ub.dialect = ub.session.Dialect()
	}
	return ub
}

func (ub *UpdateBuilder) Prefix(sql any, args ...any) *UpdateBuilder {
	if ub.prefixes == nil {
		ub.prefixes = NewClauses(' ')
	}
	ub.prefixes.Append(sql, args...)
	return ub
}

func (ub *UpdateBuilder) Option(sql any, args ...any) *UpdateBuilder {
	if ub.options == nil {
		ub.options = NewClauses(' ')
	}
	ub.options.Append(sql, args...)
	return ub
}

func (ub *UpdateBuilder) Table(table string) *UpdateBuilder {
	ub.table = table
	return ub
}

func (ub *UpdateBuilder) Set(column string, value any) *UpdateBuilder {
	if column != "" {
		ub.sets = append(ub.sets, NewSet(column, value))
	}
	return ub
}

func (ub *UpdateBuilder) SetValues(values map[string]any) *UpdateBuilder {
	if len(values) > 0 {
		var keys = make([]string, 0, len(values))
		for key := range values {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			ub.Set(key, values[key])
		}
	}
	return ub
}

func (ub *UpdateBuilder) Where(sql any, args ...any) *UpdateBuilder {
	if ub.wheres == nil {
		var conds = And()
		conds.ignoreBracket = true
		ub.wheres = conds
	}
	ub.wheres.Append(sql, args...)
	return ub
}

func (ub *UpdateBuilder) WhereIf(cond bool, sql any, args ...any) *UpdateBuilder {
	if !cond {
		return ub
	}
	return ub.Where(sql, args...)
}

func (ub *UpdateBuilder) OrderBy(sql any, args ...any) *UpdateBuilder {
	if ub.orderBys == nil {
		ub.orderBys = NewClauses(',')
	}
	ub.orderBys.Append(sql, args...)
	return ub
}

func (ub *UpdateBuilder) Limit(limit int64) *UpdateBuilder {
	ub.limit = NewClause(" LIMIT ?", limit)
	return ub
}

func (ub *UpdateBuilder) Suffix(sql any, args ...any) *UpdateBuilder {
	if ub.suffixes == nil {
		ub.suffixes = NewClauses(' ')
	}
	ub.suffixes.Append(sql, args...)
	return ub
}

func (ub *UpdateBuilder) Write(w Writer) (err error) {
	if len(ub.table) == 0 {
		return errors.New("dbs: update clause must specify a table")
	}
	if len(ub.sets) == 0 {
		return errors.New("dbs: update clause must specify set values")
	}
	if !ub.wheres.valid() {
		return errors.New("dbs: update clause must specify a where clause")
	}

	if ub.prefixes.valid() {
		if err = ub.prefixes.Write(w); err != nil {
			return err
		}
		if err = w.WriteByte(' '); err != nil {
			return err
		}
	}

	if _, err = w.WriteString("UPDATE "); err != nil {
		return err
	}

	if ub.options.valid() {
		if err = ub.options.Write(w); err != nil {
			return err
		}
		if err = w.WriteByte(' '); err != nil {
			return err
		}
	}

	if _, err = w.WriteString(ub.table); err != nil {
		return err
	}

	if _, err = w.WriteString(" SET "); err != nil {
		return err
	}

	for idx, expr := range ub.sets {
		if idx != 0 {
			if err = w.WriteByte(','); err != nil {
				return err
			}
		}
		if err = expr.Write(w); err != nil {
			return err
		}
	}

	if ub.wheres.valid() {
		if _, err = w.WriteString(" WHERE "); err != nil {
			return err
		}
		if err = ub.wheres.Write(w); err != nil {
			return err
		}
	}

	if ub.orderBys.valid() {
		if _, err = w.WriteString(" ORDER BY "); err != nil {
			return err
		}

		if err = ub.orderBys.Write(w); err != nil {
			return err
		}
	}

	if ub.limit != nil {
		if err = ub.limit.Write(w); err != nil {
			return err
		}
	}

	if ub.suffixes.valid() {
		if err = w.WriteByte(' '); err != nil {
			return err
		}
		if err = ub.suffixes.Write(w); err != nil {
			return err
		}
	}

	return nil
}

func (ub *UpdateBuilder) SQL() (string, []any, error) {
	var buffer = NewBuffer()
	defer buffer.Release()

	buffer.UseDialect(ub.dialect)
	buffer.UseInline(false)

	if err := ub.Write(buffer); err != nil {
		return "", nil, err
	}
	return buffer.String(), buffer.Arguments(), nil
}

func (ub *UpdateBuilder) Explain() (string, error) {
	var buffer = NewBuffer()
	defer buffer.Release()

	buffer.UseDialect(ub.dialect)
	buffer.UseInline(true)

	if err := ub.Write(buffer); err != nil {
		return "", err
	}
	return buffer.String(), nil
}

func (ub *UpdateBuilder) Scan(ctx context.Context, dest any) error {
	return scan(ctx, ub.session, ub, dest)
}

func (ub *UpdateBuilder) ScanRow(ctx context.Context, dest ...any) error {
	return scanRow(ctx, ub.session, ub, dest...)
}

func (ub *UpdateBuilder) Exec(ctx context.Context) (Result, error) {
	return exec(ctx, ub.session, ub)
}
