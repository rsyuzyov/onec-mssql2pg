package main

import (
	"bufio"
	"bytes"
	"database/sql"
	"testing"
)

// withSourceSettings задаёт -pg-schema и -source-cp1251 на время теста.
func withSourceSettings(t *testing.T, schemaName string, cp1251 bool) {
	t.Helper()
	previousSchema, previousCP1251 := targetSchema, sourceCP1251
	targetSchema, sourceCP1251 = schemaName, cp1251
	t.Cleanup(func() { targetSchema, sourceCP1251 = previousSchema, previousCP1251 })
}

func TestQpgTableUsesTargetSchema(t *testing.T) {
	withSourceSettings(t, "complex2009_dbo", false)
	if got := qpgTable("_1ssystem"); got != `"complex2009_dbo"."_1ssystem"` {
		t.Fatalf("qpgTable = %s", got)
	}
	withSourceSettings(t, "", false)
	if got := qpgTable("_1ssystem"); got != `"_1ssystem"` {
		t.Fatalf("qpgTable без схемы = %s", got)
	}
}

func TestDdlTableNameStripsTargetSchema(t *testing.T) {
	withSourceSettings(t, "complex2009_dbo", false)
	statements := parseDDL("create index sc84_descr on complex2009_dbo.sc84 (descr);\nalter table public._1sconst add primary key (row_id);\n")
	if len(statements) != 2 || statements[0].table != "sc84" || statements[1].table != "_1sconst" {
		t.Fatalf("таблицы: %+v", statements)
	}
}

func TestCp1251SelectExpr(t *testing.T) {
	withSourceSettings(t, "complex2009_dbo", true)
	cases := map[string]Col{
		"cast([DESCR] as varbinary(100))":                       {MsName: "DESCR", MsType: "char", MsLen: 100},
		"cast([SP95] as varbinary(max))":                        {MsName: "SP95", MsType: "varchar", MsLen: -1},
		"cast(cast([SP101] as varchar(max)) as varbinary(max))": {MsName: "SP101", MsType: "text", MsLen: 16},
	}
	for expected, column := range cases {
		if !isCp1251Source(column) {
			t.Fatalf("%s: не признана cp1251-колонкой", column.MsName)
		}
		if got := cp1251SelectExpr(column); got != expected {
			t.Fatalf("%s: %s, ожидалось %s", column.MsName, got, expected)
		}
	}
	if isCp1251Source(Col{MsName: "NAME", MsType: "nvarchar", MsLen: 200}) {
		t.Fatal("nvarchar не должна читаться как cp1251")
	}
	withSourceSettings(t, "complex2009_dbo", false)
	if isCp1251Source(Col{MsName: "DESCR", MsType: "char", MsLen: 100}) {
		t.Fatal("без -source-cp1251 колонка не должна считаться cp1251")
	}
}

// «Рё» в cp1251 — D0 B8, это же корректный UTF-8 «и»: прежняя проверка utf8.Valid его пропускала.
func TestNormalizeTextDecodesUtf8LookingCp1251(t *testing.T) {
	withSourceSettings(t, "complex2009_dbo", true)
	column := Col{Name: "descr", MsName: "DESCR", MsType: "char", MsLen: 2, PgType: "bpchar"}
	encode, err := makeEncoder(column, 0, &fixes{})
	if err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	writer := bufio.NewWriter(&output)
	if err := encode(writer, []byte{0xD0, 0xB8}); err != nil {
		t.Fatal(err)
	}
	writer.Flush()
	if output.String() != "Рё" {
		t.Fatalf("получено %q, ожидалось «Рё»", output.String())
	}
}

func TestNormalizeTextKeepsDriverStrings(t *testing.T) {
	withSourceSettings(t, "complex2009_dbo", true)
	column := Col{Name: "descr", MsName: "DESCR", MsType: "char", MsLen: 10, PgType: "bpchar"}
	decoded, err := normalizeText(column, "Номенклатура")
	if err != nil || string(decoded) != "Номенклатура" {
		t.Fatalf("строка драйвера изменена: %q %v", decoded, err)
	}
}

func TestBinColCp1251(t *testing.T) {
	withSourceSettings(t, "complex2009_dbo", true)
	column := Col{Name: "descr", MsName: "DESCR", MsType: "char", MsLen: 2, PgType: "bpchar"}
	binaryColumn, err := makeBinCol(column, 0, &fixes{})
	if err != nil {
		t.Fatal(err)
	}
	if binaryColumn.expr != "cast([DESCR] as varbinary(2))" {
		t.Fatalf("expr = %s", binaryColumn.expr)
	}
	rawValue := binaryColumn.dest.(*sql.RawBytes)
	*rawValue = []byte{0xD0, 0xB8}
	var output bytes.Buffer
	writer := bufio.NewWriter(&output)
	if err := binaryColumn.enc(writer); err != nil {
		t.Fatal(err)
	}
	writer.Flush()
	expected := append([]byte{0, 0, 0, 4}, []byte("Рё")...)
	if !bytes.Equal(output.Bytes(), expected) {
		t.Fatalf("получено % x, ожидалось % x", output.Bytes(), expected)
	}
}
