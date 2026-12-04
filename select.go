package dbs

import (
	"context"
	"errors"
)

type SelectBuilder struct {
	dialect  Dialect
	session  Session
	prefixes *Clauses
	options  *Clauses
	columns  *Clauses
	tables   *Clauses
	joins    *Clauses
	wheres   *Conds
	groupBys Parts
	having   *Conds
	orderBys *Clauses
	limit    SQLClause
	offset   SQLClause
	suffixes *Clauses
}

func NewSelectBuilder() *SelectBuilder {
	var sb = &SelectBuilder{}
	return sb
}

func (sb *SelectBuilder) Clone() *SelectBuilder {
	var nsb = &SelectBuilder{}
	nsb.dialect = sb.dialect
	nsb.session = sb.session
	nsb.prefixes = sb.prefixes.Clone()
	nsb.options = sb.options.Clone()
	nsb.columns = sb.columns.Clone()
	nsb.tables = sb.tables.Clone()
	nsb.joins = sb.joins.Clone()
	nsb.wheres = sb.wheres.Clone()
	nsb.groupBys = sb.groupBys.Clone()
	nsb.having = sb.having.Clone()
	nsb.orderBys = sb.orderBys.Clone()
	nsb.limit = sb.limit
	nsb.offset = sb.offset
	nsb.suffixes = sb.suffixes.Clone()
	return nsb
}

func (sb *SelectBuilder) Reset() {
	sb.dialect = nil
	sb.session = nil
	sb.prefixes.reset()
	sb.options.reset()
	sb.columns.reset()
	sb.tables.reset()
	sb.joins.reset()
	sb.wheres.reset()
	sb.groupBys = sb.groupBys[:0]
	sb.having.reset()
	sb.orderBys.reset()
	sb.limit = nil
	sb.offset = nil
	sb.suffixes.reset()
}

func (sb *SelectBuilder) UseDialect(dialect Dialect) *SelectBuilder {
	sb.dialect = dialect
	return sb
}

func (sb *SelectBuilder) UseSession(session Session) *SelectBuilder {
	sb.session = session
	if sb.session != nil {
		sb.dialect = sb.session.Dialect()
	}
	return sb
}

func (sb *SelectBuilder) Prefix(sql any, args ...any) *SelectBuilder {
	if sb.prefixes == nil {
		sb.prefixes = NewClauses(' ')
	}
	sb.prefixes.Append(sql, args...)
	return sb
}

func (sb *SelectBuilder) Option(sql any, args ...any) *SelectBuilder {
	if sb.options == nil {
		sb.options = NewClauses(' ')
	}
	sb.options.Append(sql, args...)
	return sb
}

func (sb *SelectBuilder) Selects(columns ...string) *SelectBuilder {
	return sb.Select(Parts(columns))
}

func (sb *SelectBuilder) Select(sql any, args ...any) *SelectBuilder {
	if sb.columns == nil {
		sb.columns = NewClauses(',')
	}
	sb.columns.Append(sql, args...)
	return sb
}

func (sb *SelectBuilder) Columns(columns ...string) *SelectBuilder {
	sb.columns = NewClauses(',', Parts(columns))
	return sb
}

func (sb *SelectBuilder) Table(table string, args ...any) *SelectBuilder {
	if sb.tables == nil {
		sb.tables = NewClauses(',')
	}
	sb.tables.Append(table, args...)
	return sb
}

func (sb *SelectBuilder) From(table string, args ...any) *SelectBuilder {
	return sb.Table(table, args...)
}

func (sb *SelectBuilder) Join(sql any, args ...any) *SelectBuilder {
	if sb.joins == nil {
		sb.joins = NewClauses(' ')
	}
	sb.joins.Append(sql, args...)
	return sb
}

func (sb *SelectBuilder) Where(sql any, args ...any) *SelectBuilder {
	if sb.wheres == nil {
		var conds = And()
		conds.ignoreBracket = true
		sb.wheres = conds
	}
	sb.wheres.Append(sql, args...)
	return sb
}

func (sb *SelectBuilder) WhereIf(cond bool, sql any, args ...any) *SelectBuilder {
	if !cond {
		return sb
	}
	return sb.Where(sql, args...)
}

func (sb *SelectBuilder) GroupBy(groupBys ...string) *SelectBuilder {
	sb.groupBys = append(sb.groupBys, groupBys...)
	return sb
}

func (sb *SelectBuilder) Having(sql any, args ...any) *SelectBuilder {
	if sb.having == nil {
		var conds = And()
		conds.ignoreBracket = true
		sb.having = conds
	}
	sb.having.Append(sql, args...)
	return sb
}

func (sb *SelectBuilder) OrderBy(sql any, args ...any) *SelectBuilder {
	if sb.orderBys == nil {
		sb.orderBys = NewClauses(',')
	}
	sb.orderBys.Append(sql, args...)
	return sb
}

func (sb *SelectBuilder) Limit(limit int64) *SelectBuilder {
	sb.limit = NewClause(" LIMIT ?", limit)
	return sb
}

func (sb *SelectBuilder) Offset(offset int64) *SelectBuilder {
	sb.offset = NewClause(" OFFSET ?", offset)
	return sb
}

func (sb *SelectBuilder) Suffix(sql any, args ...any) *SelectBuilder {
	if sb.suffixes == nil {
		sb.suffixes = NewClauses(' ')
	}
	sb.suffixes.Append(sql, args...)
	return sb
}

func (sb *SelectBuilder) Write(w Writer) (err error) {
	if !sb.columns.valid() {
		return errors.New("dbs: select clause must specify result columns")
	}

	if sb.prefixes.valid() {
		if err = sb.prefixes.Write(w); err != nil {
			return err
		}
		if err = w.WriteByte(' '); err != nil {
			return err
		}
	}

	if _, err = w.WriteString("SELECT "); err != nil {
		return err
	}

	if sb.options.valid() {
		if err = sb.options.Write(w); err != nil {
			return err
		}
		if err = w.WriteByte(' '); err != nil {
			return err
		}
	}

	if sb.columns.valid() {
		if err = sb.columns.Write(w); err != nil {
			return err
		}
	}

	if sb.tables.valid() {
		if _, err = w.WriteString(" FROM "); err != nil {
			return err
		}
		if err = sb.tables.Write(w); err != nil {
			return err
		}
	}

	if sb.joins.valid() {
		if err = w.WriteByte(' '); err != nil {
			return err
		}
		if err = sb.joins.Write(w); err != nil {
			return err
		}
	}

	if sb.wheres.valid() {
		if _, err = w.WriteString(" WHERE "); err != nil {
			return err
		}
		if err = sb.wheres.Write(w); err != nil {
			return err
		}
	}

	if len(sb.groupBys) > 0 {
		if _, err = w.WriteString(" GROUP BY "); err != nil {
			return err
		}
		if err = sb.groupBys.Write(w); err != nil {
			return err
		}
	}

	if sb.having.valid() {
		if _, err = w.WriteString(" HAVING "); err != nil {
			return err
		}
		if err = sb.having.Write(w); err != nil {
			return err
		}
	}

	if sb.orderBys.valid() {
		if _, err = w.WriteString(" ORDER BY "); err != nil {
			return err
		}
		if err = sb.orderBys.Write(w); err != nil {
			return err
		}
	}

	if sb.limit != nil {
		if err = sb.limit.Write(w); err != nil {
			return err
		}
	}

	if sb.offset != nil {
		if err = sb.offset.Write(w); err != nil {
			return err
		}
	}

	if sb.suffixes.valid() {
		if err = w.WriteByte(' '); err != nil {
			return err
		}
		if err = sb.suffixes.Write(w); err != nil {
			return err
		}
	}

	return nil
}

func (sb *SelectBuilder) SQL() (string, []any, error) {
	var buffer = NewBuffer()
	defer buffer.Release()

	buffer.UseDialect(sb.dialect)
	buffer.UseInline(false)

	if err := sb.Write(buffer); err != nil {
		return "", nil, err
	}
	return buffer.String(), buffer.Arguments(), nil
}

func (sb *SelectBuilder) Explain() (string, error) {
	var buffer = NewBuffer()
	defer buffer.Release()

	buffer.UseDialect(sb.dialect)
	buffer.UseInline(true)

	if err := sb.Write(buffer); err != nil {
		return "", err
	}
	return buffer.String(), nil
}

func (sb *SelectBuilder) Count() *SelectBuilder {
	var nsb = sb.Clone()
	nsb.limit = nil
	nsb.offset = nil
	nsb.orderBys = nil
	nsb.suffixes = nil
	nsb.Columns("COUNT(1)")
	return nsb
}

func (sb *SelectBuilder) CountDistinct(columns ...string) *SelectBuilder {
	var sub = sb.Clone()
	sub.limit = nil
	sub.offset = nil
	sub.orderBys = nil
	sub.suffixes = nil
	sub.options = NewClauses(' ', SQL("DISTINCT"))
	if len(columns) > 0 {
		sub.Columns(columns...)
	}
	return sb.countSubQuery(sub)
}

func (sb *SelectBuilder) CountGroupBy(columns ...string) *SelectBuilder {
	var sub = sb.Clone()
	sub.limit = nil
	sub.offset = nil
	sub.orderBys = nil
	sub.suffixes = nil
	if len(columns) > 0 {
		sub.Columns(columns...)
	}
	return sb.countSubQuery(sub)
}

func (sb *SelectBuilder) countSubQuery(subQuery *SelectBuilder) *SelectBuilder {
	var nsb = NewSelectBuilder()
	nsb.dialect = sb.dialect
	nsb.session = sb.session
	nsb.From("(?) AS count_query", subQuery)
	nsb.Columns("COUNT(1)")
	return nsb
}

func (sb *SelectBuilder) Scan(ctx context.Context, dest any) error {
	return scan(ctx, sb.session, sb, dest)
}

func (sb *SelectBuilder) ScanRow(ctx context.Context, dest ...any) error {
	return scanRow(ctx, sb.session, sb, dest...)
}
