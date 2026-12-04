package dbs_test

import (
	"testing"

	"github.com/smartwalle/dbs"
)

func TestConds_AppendIf_And(t *testing.T) {
	var tests = []struct {
		Name       string
		Conds      *dbs.Conds
		ExpectSQL  string
		ExpectArgs []any
	}{
		{
			Name:      "空 And",
			Conds:     dbs.And(),
			ExpectSQL: "",
		},
		{
			Name:      "全部不满足",
			Conds:     dbs.And().AppendIf(false, "a = ?", 1).AppendIf(false, "b = ?", 2),
			ExpectSQL: "",
		},
		{
			Name:       "单个满足",
			Conds:      dbs.And().AppendIf(true, "a = ?", 1),
			ExpectSQL:  "a = ?",
			ExpectArgs: ExpectArgs(1),
		},
		{
			Name:       "两个都满足",
			Conds:      dbs.And().AppendIf(true, "a = ?", 1).AppendIf(true, "b = ?", 2),
			ExpectSQL:  "(a = ? AND b = ?)",
			ExpectArgs: ExpectArgs(1, 2),
		},
		{
			Name:       "部分满足",
			Conds:      dbs.And().AppendIf(true, "a = ?", 1).AppendIf(false, "b = ?", 2).AppendIf(true, "c = ?", 3),
			ExpectSQL:  "(a = ? AND c = ?)",
			ExpectArgs: ExpectArgs(1, 3),
		},
		{
			Name:       "满足条件参数字符串",
			Conds:      dbs.And().AppendIf(true, "name = ?", "jack"),
			ExpectSQL:  "name = ?",
			ExpectArgs: ExpectArgs("jack"),
		},
		{
			Name:       "SQLClause 类型",
			Conds:      dbs.And().AppendIf(true, dbs.SQL("a = ?", 1)),
			ExpectSQL:  "a = ?",
			ExpectArgs: ExpectArgs(1),
		},
		{
			Name:      "SQLClause 类型不满足",
			Conds:     dbs.And().AppendIf(false, dbs.SQL("a = ?", 1)),
			ExpectSQL: "",
		},
		{
			Name:       "SQLClause 类型混合",
			Conds:      dbs.And().AppendIf(true, dbs.SQL("a = ?", 1)).AppendIf(false, dbs.SQL("b = ?", 2)).AppendIf(true, dbs.SQL("c = ?", 3)),
			ExpectSQL:  "(a = ? AND c = ?)",
			ExpectArgs: ExpectArgs(1, 3),
		},
	}

	for _, test := range tests {
		t.Run(test.Name, func(t *testing.T) {
			checkClause(t, test.Conds, test.ExpectSQL, test.ExpectArgs)
		})
	}
}

func TestConds_AppendIf_Or(t *testing.T) {
	var tests = []struct {
		Name       string
		Conds      *dbs.Conds
		ExpectSQL  string
		ExpectArgs []any
	}{
		{
			Name:      "空 Or",
			Conds:     dbs.Or(),
			ExpectSQL: "",
		},
		{
			Name:      "全部不满足",
			Conds:     dbs.Or().AppendIf(false, "a = ?", 1).AppendIf(false, "b = ?", 2),
			ExpectSQL: "",
		},
		{
			Name:       "单个满足",
			Conds:      dbs.Or().AppendIf(true, "a = ?", 1),
			ExpectSQL:  "a = ?",
			ExpectArgs: ExpectArgs(1),
		},
		{
			Name:       "两个都满足",
			Conds:      dbs.Or().AppendIf(true, "a = ?", 1).AppendIf(true, "b = ?", 2),
			ExpectSQL:  "(a = ? OR b = ?)",
			ExpectArgs: ExpectArgs(1, 2),
		},
		{
			Name:       "部分满足",
			Conds:      dbs.Or().AppendIf(true, "a = ?", 1).AppendIf(false, "b = ?", 2).AppendIf(true, "c = ?", 3),
			ExpectSQL:  "(a = ? OR c = ?)",
			ExpectArgs: ExpectArgs(1, 3),
		},
		{
			Name:       "SQLClause 类型混合",
			Conds:      dbs.Or().AppendIf(true, dbs.SQL("a = ?", 1)).AppendIf(false, dbs.SQL("b = ?", 2)),
			ExpectSQL:  "a = ?",
			ExpectArgs: ExpectArgs(1),
		},
	}

	for _, test := range tests {
		t.Run(test.Name, func(t *testing.T) {
			checkClause(t, test.Conds, test.ExpectSQL, test.ExpectArgs)
		})
	}
}

func TestConds_AppendIf_Nested(t *testing.T) {
	var tests = []struct {
		Name       string
		Conds      *dbs.Conds
		ExpectSQL  string
		ExpectArgs []any
	}{
		{
			Name:       "And 中嵌套 Or",
			Conds:      dbs.And(dbs.Or().AppendIf(true, "a = ?", 1).AppendIf(true, "b = ?", 2)).AppendIf(true, "c = ?", 3),
			ExpectSQL:  "((a = ? OR b = ?) AND c = ?)",
			ExpectArgs: ExpectArgs(1, 2, 3),
		},
		{
			Name:       "Or 中嵌套 And",
			Conds:      dbs.Or(dbs.And().AppendIf(true, "a = ?", 1).AppendIf(true, "b = ?", 2)).AppendIf(true, "c = ?", 3),
			ExpectSQL:  "((a = ? AND b = ?) OR c = ?)",
			ExpectArgs: ExpectArgs(1, 2, 3),
		},
		{
			Name:       "嵌套层内部部分满足",
			Conds:      dbs.And(dbs.Or().AppendIf(true, "a = ?", 1).AppendIf(false, "b = ?", 2)).AppendIf(true, "c = ?", 3),
			ExpectSQL:  "(a = ? AND c = ?)",
			ExpectArgs: ExpectArgs(1, 3),
		},
		{
			Name:       "嵌套层内部仅一条满足",
			Conds:      dbs.And(dbs.Or().AppendIf(true, "a = ?", 1)).AppendIf(true, "c = ?", 3),
			ExpectSQL:  "(a = ? AND c = ?)",
			ExpectArgs: ExpectArgs(1, 3),
		},
		{
			Name:       "三层嵌套",
			Conds:      dbs.And(dbs.Or(dbs.And().AppendIf(true, "a = ?", 1)).AppendIf(true, "b = ?", 2)).AppendIf(true, "c = ?", 3),
			ExpectSQL:  "((a = ? OR b = ?) AND c = ?)",
			ExpectArgs: ExpectArgs(1, 2, 3),
		},
		{
			Name:       "嵌套层内部全部不满足但外层满足",
			Conds:      dbs.And(dbs.Or().AppendIf(false, "a = ?", 1)).AppendIf(true, "c = ?", 3),
			ExpectSQL:  "c = ?",
			ExpectArgs: ExpectArgs(3),
		},
		{
			Name:      "嵌套层内部全部不满足且外层也不满足",
			Conds:     dbs.And(dbs.Or().AppendIf(false, "a = ?", 1)).AppendIf(false, "c = ?", 3),
			ExpectSQL: "",
		},
		{
			Name:       "Or 嵌套 Or",
			Conds:      dbs.Or(dbs.Or().AppendIf(true, "a = ?", 1).AppendIf(true, "b = ?", 2)).AppendIf(true, "c = ?", 3),
			ExpectSQL:  "((a = ? OR b = ?) OR c = ?)",
			ExpectArgs: ExpectArgs(1, 2, 3),
		},
	}

	for _, test := range tests {
		t.Run(test.Name, func(t *testing.T) {
			checkClause(t, test.Conds, test.ExpectSQL, test.ExpectArgs)
		})
	}
}

func TestConds_AppendIf_Args(t *testing.T) {
	var conds = dbs.And()
	var same = conds.AppendIf(false, "a = ?", 1)
	if same != conds {
		t.Fatal("AppendIf 应返回自身")
	}
	checkClause(t, conds, "", nil)

	conds.AppendIf(true, "a = ?", 1).AppendIf(false, "b = ?", 2).AppendIf(true, "c = ?", 3)
	checkClause(t, conds, "(a = ? AND c = ?)", ExpectArgs(1, 3))
}

func TestConds_AppendIf_Builder(t *testing.T) {
	var sb = dbs.NewSelectBuilder()
	sb.Selects("id").Table("user")
	sb.Where(dbs.Or().AppendIf(true, "a = ?", 1).AppendIf(false, "b = ?", 2))
	sb.Where(dbs.And().AppendIf(true, "c = ?", 3).AppendIf(true, "d = ?", 4))
	checkClause(t, sb, "SELECT id FROM user WHERE a = ? AND (c = ? AND d = ?)", ExpectArgs(1, 3, 4))

	var ub = dbs.NewUpdateBuilder()
	ub.Table("user").Set("name", "x")
	ub.Where(dbs.And().AppendIf(true, "b = ?", 2))
	checkClause(t, ub, "UPDATE user SET name=? WHERE b = ?", ExpectArgs("x", 2))

	var rb = dbs.NewDeleteBuilder()
	rb.Table("user")
	rb.Where(dbs.And().AppendIf(true, "a = ?", 1))
	checkClause(t, rb, "DELETE FROM user WHERE a = ?", ExpectArgs(1))
}

// TestConds_AppendIf_EmptyNested 验证嵌套 Conds 全部条件不满足时的行为。
//
// 空条款在追加时就被丢弃 (NewConds / Append), 因此不会残留括号和分隔符,
// 也不会在 builder 层生成 "WHERE " 这种残缺子句。
func TestConds_AppendIf_EmptyNested(t *testing.T) {
	var tests = []struct {
		Name       string
		Conds      *dbs.Conds
		ExpectSQL  string
		ExpectArgs []any
	}{
		{
			Name:       "内层全部不满足",
			Conds:      dbs.And(dbs.Or().AppendIf(false, "a = ?", 1)).AppendIf(true, "c = ?", 3),
			ExpectSQL:  "c = ?",
			ExpectArgs: ExpectArgs(3),
		},
		{
			Name:       "内层全部不满足2",
			Conds:      dbs.And(dbs.Or().AppendIf(true, "a = ?", 1).AppendIf(true, "1=1")).AppendIf(true, "c = ?", 3).AppendIf(true, "d=?", 10),
			ExpectSQL:  "((a = ? OR 1=1) AND c = ? AND d=?)",
			ExpectArgs: ExpectArgs(1, 3, 10),
		},
		{
			Name:      "内层与外层全部不满足",
			Conds:     dbs.And(dbs.Or().AppendIf(false, "a = ?", 1)).AppendIf(false, "c = ?", 3),
			ExpectSQL: "",
		},
	}

	for _, test := range tests {
		t.Run(test.Name, func(t *testing.T) {
			checkClause(t, test.Conds, test.ExpectSQL, test.ExpectArgs)
		})
	}

	// 空嵌套 Conds 传给 builder 时, WHERE 子句整体不输出
	var sb = dbs.NewSelectBuilder()
	sb.Selects("id").Table("user")
	sb.Where(dbs.And().AppendIf(false, "a = ?", 1))
	checkClause(t, sb, "SELECT id FROM user", nil)

	// 空嵌套 Conds 后面还有正常条件时, 只保留正常条件
	var sb2 = dbs.NewSelectBuilder()
	sb2.Selects("id").Table("user")
	sb2.Where(dbs.And().AppendIf(false, "a = ?", 1))
	sb2.Where("b = ?", 2)
	checkClause(t, sb2, "SELECT id FROM user WHERE b = ?", ExpectArgs(2))

	// 空字符串属于调用方自己的输入, 库只兜底 AppendIf 产生的空 And/Or, 这里原样输出
	var sb3 = dbs.NewSelectBuilder()
	sb3.Selects("id").Table("user")
	sb3.Where("")
	checkClause(t, sb3, "SELECT id FROM user WHERE ", nil)

	// 纯空白字符串不算空条件, 原样输出
	var sb4 = dbs.NewSelectBuilder()
	sb4.Selects("id").Table("user")
	sb4.Where("   ")
	checkClause(t, sb4, "SELECT id FROM user WHERE    ", nil)

	// 空字符串条件后跟正常条件, 空字符串同样原样输出
	var sb5 = dbs.NewSelectBuilder()
	sb5.Selects("id").Table("user")
	sb5.Where("")
	sb5.Where("b = ?", 2)
	checkClause(t, sb5, "SELECT id FROM user WHERE  AND b = ?", ExpectArgs(2))

	// Clause 包着空 CaseClause 时也算空
	var sb6 = dbs.NewSelectBuilder()
	sb6.Selects("id").Table("user")
	sb6.Where(dbs.SQL(dbs.Case()))
	checkClause(t, sb6, "SELECT id FROM user", nil)

	// Update / Delete 没有有效 where 时应报错
	var ub = dbs.NewUpdateBuilder()
	ub.Table("user").Set("name", "x")
	ub.Where(dbs.And().AppendIf(false, "a = ?", 1))
	if _, _, err := ub.SQL(); err == nil {
		t.Fatal("UPDATE 没有有效 where 时应报错")
	}

	var rb = dbs.NewDeleteBuilder()
	rb.Table("user")
	rb.Where(dbs.And().AppendIf(false, "a = ?", 1))
	if _, _, err := rb.SQL(); err == nil {
		t.Fatal("DELETE 没有有效 where 时应报错")
	}
}
