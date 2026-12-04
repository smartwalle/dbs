package dbs

import (
	"database/sql/driver"
	"errors"
	"reflect"
	"strings"
	"time"
)

type SQLClause interface {
	Write(w Writer) error

	SQL() (string, []any, error)
}

var ErrMissingArgument = errors.New("dbs: missing argument")
var ErrTooManyArguments = errors.New("dbs: too many arguments")

type Clause struct {
	sql  any
	args []any
}

func NewClause(sql any, args ...any) Clause {
	return Clause{sql: sql, args: args}
}

func SQL(sql any, args ...any) Clause {
	return NewClause(sql, args...)
}

func (c Clause) Clone() Clause {
	var nc = Clause{}
	if raw, ok := c.sql.(SQLClause); ok {
		nc.sql = clone(raw)
	} else {
		nc.sql = c.sql
	}
	if len(c.args) > 0 {
		nc.args = make([]any, len(c.args))
		for i, arg := range c.args {
			if raw, ok := arg.(SQLClause); ok {
				nc.args[i] = clone(raw)
			} else {
				nc.args[i] = arg
			}
		}
	}
	return nc
}

func (c Clause) Write(w Writer) (err error) {
	var args = c.args
	switch raw := c.sql.(type) {
	case SQLClause:
		if err = raw.Write(w); err != nil {
			return err
		}
	case string:
		if args, err = buildClause(w, raw, args); err != nil {
			return err
		}
	default:
	}

	if len(args) > 0 {
		return ErrTooManyArguments
	}
	return nil
}

func (c Clause) SQL() (string, []any, error) {
	var buffer = NewBuffer()
	defer buffer.Release()

	if err := c.Write(buffer); err != nil {
		return "", nil, err
	}
	return buffer.String(), buffer.Arguments(), nil
}

func writeArgument(w Writer, arg any) (err error) {
	switch raw := arg.(type) {
	case SQLClause:
		if err = raw.Write(w); err != nil {
			return err
		}
	case driver.Valuer:
		if err = w.WriteArgument(raw); err != nil {
			return err
		}
	case bool, string,
		int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64, uintptr,
		float32, float64,
		time.Time, *time.Time:
		if err = w.WriteArgument(raw); err != nil {
			return err
		}
	default:
		var value = reflect.ValueOf(raw)
		var kind = value.Kind()
		if kind == reflect.Slice || kind == reflect.Array {
			if value.Len() == 0 {
				return errors.New("dbs: empty slice or array argument")
			}
			for idx := 0; idx < value.Len(); idx++ {
				if idx != 0 {
					if err = w.WriteByte(','); err != nil {
						return err
					}
				}
				if err = writeArgument(w, value.Index(idx).Interface()); err != nil {
					return err
				}
			}
		} else {
			if err = w.WriteArgument(raw); err != nil {
				return err
			}
		}
	}
	return nil
}

func buildClause(w Writer, sql string, args []any) ([]any, error) {
	var err error

	for len(sql) > 0 {
		var pos = strings.IndexByte(sql, '?')
		if pos == -1 {
			break
		}
		if _, err = w.WriteString(sql[:pos]); err != nil {
			return nil, err
		}

		if len(args) > 0 {
			if err = writeArgument(w, args[0]); err != nil {
				return nil, err
			}
			args = args[1:]
		} else {
			return nil, ErrMissingArgument
		}

		sql = sql[pos+1:]
	}

	if len(sql) > 0 {
		if _, err = w.WriteString(sql); err != nil {
			return nil, err
		}
	}
	return args, nil
}

type Clauses struct {
	sep     byte
	clauses []SQLClause
}

func NewClauses(sep byte, clauses ...SQLClause) *Clauses {
	return &Clauses{sep: sep, clauses: clauses}
}

func (cs *Clauses) Clone() *Clauses {
	if cs == nil {
		return nil
	}
	var ncs = &Clauses{}
	ncs.sep = cs.sep
	if len(cs.clauses) > 0 {
		ncs.clauses = make([]SQLClause, len(cs.clauses))
		for i, c := range cs.clauses {
			ncs.clauses[i] = clone(c)
		}
	}
	return ncs
}

func (cs *Clauses) Write(w Writer) (err error) {
	for idx, clause := range cs.clauses {
		if idx != 0 {
			if err = w.WriteByte(cs.sep); err != nil {
				return err
			}
		}
		if err = clause.Write(w); err != nil {
			return err
		}
	}
	return nil
}

func (cs *Clauses) SQL() (string, []any, error) {
	var buffer = NewBuffer()
	defer buffer.Release()

	if err := cs.Write(buffer); err != nil {
		return "", nil, err
	}
	return buffer.String(), buffer.Arguments(), nil
}

func (cs *Clauses) valid() bool {
	return cs != nil && len(cs.clauses) > 0
}

func (cs *Clauses) reset() {
	if cs != nil {
		cs.clauses = cs.clauses[:0]
	}
}

func (cs *Clauses) Append(sql any, args ...any) *Clauses {
	if raw, ok := sql.(SQLClause); ok {
		cs.clauses = append(cs.clauses, raw)
	} else {
		cs.clauses = append(cs.clauses, SQL(sql, args...))
	}
	return cs
}

type Conds struct {
	ignoreBracket bool
	sep           string
	clauses       []SQLClause
}

func NewConds(sep string, clauses ...SQLClause) *Conds {
	var cs = &Conds{sep: sep}
	for _, clause := range clauses {
		if isEmptyClause(clause) {
			continue
		}
		cs.clauses = append(cs.clauses, clause)
	}
	return cs
}

func (cs *Conds) Clone() *Conds {
	if cs == nil {
		return nil
	}
	var ncs = &Conds{}
	ncs.ignoreBracket = cs.ignoreBracket
	ncs.sep = cs.sep
	if len(cs.clauses) > 0 {
		ncs.clauses = make([]SQLClause, len(cs.clauses))
		for i, c := range cs.clauses {
			ncs.clauses[i] = clone(c)
		}
	}
	return ncs
}

func (cs *Conds) Write(w Writer) (err error) {
	var n = len(cs.clauses)
	if n == 0 {
		return nil
	}

	if n > 1 && !cs.ignoreBracket {
		if err = w.WriteByte('('); err != nil {
			return err
		}
	}
	for idx, clause := range cs.clauses {
		if idx != 0 {
			if _, err = w.WriteString(cs.sep); err != nil {
				return err
			}
		}
		if err = clause.Write(w); err != nil {
			return err
		}
	}
	if n > 1 && !cs.ignoreBracket {
		if err = w.WriteByte(')'); err != nil {
			return err
		}
	}
	return nil
}

func (cs *Conds) SQL() (string, []any, error) {
	var buffer = NewBuffer()
	defer buffer.Release()

	if err := cs.Write(buffer); err != nil {
		return "", nil, err
	}
	return buffer.String(), buffer.Arguments(), nil
}

func (cs *Conds) valid() bool {
	return cs != nil && len(cs.clauses) > 0
}

func (cs *Conds) reset() {
	if cs != nil {
		cs.clauses = cs.clauses[:0]
	}
}

func (cs *Conds) Append(sql any, args ...any) *Conds {
	if raw, ok := sql.(SQLClause); ok {
		if isEmptyClause(raw) {
			return cs
		}
		cs.clauses = append(cs.clauses, raw)
	} else {
		var clause = SQL(sql, args...)
		if isEmptyClause(clause) {
			return cs
		}
		cs.clauses = append(cs.clauses, clause)
	}
	return cs
}

// isEmptyClause 判断条款是否写不出任何内容。
// 只覆盖 AppendIf/WhereIf 流程会产生的情况：空的 And/Or 容器。
// 其余写法（空字符串、SQL("") 等）属于调用方自己的输入，库不做兜底。
func isEmptyClause(clause SQLClause) bool {
	switch raw := clause.(type) {
	case *Conds:
		return len(raw.clauses) == 0
	case *CaseClause:
		return len(raw.branches) == 0
	case Clause:
		if s, ok := raw.sql.(SQLClause); ok {
			return isEmptyClause(s)
		}
	}
	return false
}

func (cs *Conds) AppendIf(cond bool, sql any, args ...any) *Conds {
	if !cond {
		return cs
	}
	return cs.Append(sql, args...)
}

func And(clauses ...SQLClause) *Conds {
	return NewConds(" AND ", clauses...)
}

func Or(clauses ...SQLClause) *Conds {
	return NewConds(" OR ", clauses...)
}

type Set struct {
	column string
	value  any
}

func NewSet(column string, value any) Set {
	return Set{column: column, value: value}
}

func (sc Set) Clone() Set {
	var nsc = Set{}
	nsc.column = sc.column
	if raw, ok := sc.value.(SQLClause); ok {
		nsc.value = clone(raw)
	} else {
		nsc.value = sc.value
	}
	return nsc
}

func (sc Set) Write(w Writer) (err error) {
	if _, err = w.WriteString(sc.column); err != nil {
		return err
	}
	if err = w.WriteByte('='); err != nil {
		return err
	}
	return writeArgument(w, sc.value)
}

func (sc Set) SQL() (string, []any, error) {
	var buffer = NewBuffer()
	defer buffer.Release()

	if err := sc.Write(buffer); err != nil {
		return "", nil, err
	}
	return buffer.String(), buffer.Arguments(), nil
}

type Parts []string

func (ps Parts) Clone() Parts {
	var ncps = make([]string, len(ps))
	copy(ncps, ps)
	return ncps
}

func (ps Parts) Write(w Writer) (err error) {
	var written int
	for _, s := range ps {
		if len(s) == 0 {
			continue
		}

		if written != 0 {
			if err = w.WriteByte(','); err != nil {
				return err
			}
		}
		if _, err = w.WriteString(s); err != nil {
			return err
		}
		written++
	}
	return nil
}

func (ps Parts) SQL() (string, []any, error) {
	var buffer = NewBuffer()
	defer buffer.Release()

	if err := ps.Write(buffer); err != nil {
		return "", nil, err
	}
	return buffer.String(), buffer.Arguments(), nil
}

func clone(clause SQLClause) SQLClause {
	if clause == nil {
		return nil
	}
	switch raw := clause.(type) {
	case *Clauses:
		return raw.Clone()
	case *Conds:
		return raw.Clone()
	case Clause:
		return raw.Clone()
	case Set:
		return raw.Clone()
	case Parts:
		return raw.Clone()
	case *CaseClause:
		return raw.Clone()
	default:
		return clause
	}
}
