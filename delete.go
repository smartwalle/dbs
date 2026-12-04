package dbs

import (
	"context"
	"errors"
)

type DeleteBuilder struct {
	dialect  Dialect
	session  Session
	prefixes *Clauses
	options  *Clauses
	table    string
	wheres   *Conds
	orderBys *Clauses
	limit    SQLClause
	suffixes *Clauses
}

func NewDeleteBuilder() *DeleteBuilder {
	var db = &DeleteBuilder{}
	return db
}

func (db *DeleteBuilder) Reset() {
	db.dialect = nil
	db.session = nil
	db.prefixes.reset()
	db.options.reset()
	db.table = ""
	db.wheres.reset()
	db.orderBys.reset()
	db.limit = nil
	db.suffixes.reset()
}

func (db *DeleteBuilder) UseDialect(dialect Dialect) *DeleteBuilder {
	db.dialect = dialect
	return db
}

func (db *DeleteBuilder) UseSession(session Session) *DeleteBuilder {
	db.session = session
	if db.session != nil {
		db.dialect = db.session.Dialect()
	}
	return db
}

func (db *DeleteBuilder) Prefix(sql any, args ...any) *DeleteBuilder {
	if db.prefixes == nil {
		db.prefixes = NewClauses(' ')
	}
	db.prefixes.Append(sql, args...)
	return db
}

func (db *DeleteBuilder) Option(sql any, args ...any) *DeleteBuilder {
	if db.options == nil {
		db.options = NewClauses(' ')
	}
	db.options.Append(sql, args...)
	return db
}

func (db *DeleteBuilder) Table(table string) *DeleteBuilder {
	db.table = table
	return db
}

func (db *DeleteBuilder) Where(sql any, args ...any) *DeleteBuilder {
	if db.wheres == nil {
		var conds = And()
		conds.ignoreBracket = true
		db.wheres = conds
	}
	db.wheres.Append(sql, args...)
	return db
}

func (db *DeleteBuilder) WhereIf(cond bool, sql any, args ...any) *DeleteBuilder {
	if !cond {
		return db
	}
	return db.Where(sql, args...)
}

func (db *DeleteBuilder) OrderBy(sql any, args ...any) *DeleteBuilder {
	if db.orderBys == nil {
		db.orderBys = NewClauses(',')
	}
	db.orderBys.Append(sql, args...)
	return db
}

func (db *DeleteBuilder) Limit(limit int64) *DeleteBuilder {
	db.limit = NewClause(" LIMIT ?", limit)
	return db
}

func (db *DeleteBuilder) Suffix(sql any, args ...any) *DeleteBuilder {
	if db.suffixes == nil {
		db.suffixes = NewClauses(' ')
	}
	db.suffixes.Append(sql, args...)
	return db
}

func (db *DeleteBuilder) Write(w Writer) (err error) {
	if len(db.table) == 0 {
		return errors.New("dbs: delete clause must specify a table")
	}
	if !db.wheres.valid() {
		return errors.New("dbs: delete clause must specify a where clause")
	}

	if db.prefixes.valid() {
		if err = db.prefixes.Write(w); err != nil {
			return err
		}
		if err = w.WriteByte(' '); err != nil {
			return err
		}
	}

	if _, err = w.WriteString("DELETE "); err != nil {
		return err
	}

	if db.options.valid() {
		if err = db.options.Write(w); err != nil {
			return err
		}
		if err = w.WriteByte(' '); err != nil {
			return err
		}
	}

	if _, err = w.WriteString("FROM "); err != nil {
		return err
	}
	if _, err = w.WriteString(db.table); err != nil {
		return err
	}

	if db.wheres.valid() {
		if _, err = w.WriteString(" WHERE "); err != nil {
			return err
		}
		if err = db.wheres.Write(w); err != nil {
			return err
		}
	}

	if db.orderBys.valid() {
		if _, err = w.WriteString(" ORDER BY "); err != nil {
			return err
		}
		if err = db.orderBys.Write(w); err != nil {
			return err
		}
	}

	if db.limit != nil {
		if err = db.limit.Write(w); err != nil {
			return err
		}
	}

	if db.suffixes.valid() {
		if err = w.WriteByte(' '); err != nil {
			return err
		}
		if err = db.suffixes.Write(w); err != nil {
			return err
		}
	}

	return nil
}

func (db *DeleteBuilder) SQL() (string, []any, error) {
	var buffer = NewBuffer()
	defer buffer.Release()

	buffer.UseDialect(db.dialect)
	buffer.UseInline(false)

	if err := db.Write(buffer); err != nil {
		return "", nil, err
	}
	return buffer.String(), buffer.Arguments(), nil
}

func (db *DeleteBuilder) Explain() (string, error) {
	var buffer = NewBuffer()
	defer buffer.Release()

	buffer.UseDialect(db.dialect)
	buffer.UseInline(true)

	if err := db.Write(buffer); err != nil {
		return "", err
	}
	return buffer.String(), nil
}

func (db *DeleteBuilder) Scan(ctx context.Context, dest any) error {
	return scan(ctx, db.session, db, dest)
}

func (db *DeleteBuilder) ScanRow(ctx context.Context, dest ...any) error {
	return scanRow(ctx, db.session, db, dest...)
}

func (db *DeleteBuilder) Exec(ctx context.Context) (Result, error) {
	return exec(ctx, db.session, db)
}
