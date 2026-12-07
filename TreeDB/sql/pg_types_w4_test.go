package sql_test

import (
	"context"
	"strings"
	"testing"
)

func TestPGW4CastTargets(t *testing.T) {
	db, _, cleanup := openPGDDLTestDB(t)
	defer cleanup()
	ctx := context.Background()

	valid := []struct{ expr, want string }{
		{`'192.168.1.5'::inet`, "192.168.1.5"},
		{`'192.168.1.5/24'::inet`, "192.168.1.5/24"},
		{`'192.168.1.5/32'::inet`, "192.168.1.5"},
		{`'::1'::inet`, "::1"},
		{`'10.1.0.0/16'::cidr`, "10.1.0.0/16"},
		{`'10.1.2.3'::cidr`, "10.1.2.3/32"},
		{`'2001:db8::/32'::cidr`, "2001:db8::/32"},
		{`'12:34:56'::timetz`, "12:34:56+00"},
		{`'12:34:56+05:30'::timetz`, "12:34:56+05:30"},
		{`'01:02:03.5-15:59:59'::timetz`, "01:02:03.5-15:59:59"},
		{`'12:00Z'::timetz`, "12:00+00"},
		{`'1234.5'::money`, "$1,234.50"},
		{`'$1,234,567.891'::money`, "$1,234,567.89"},
		{`'-$5'::money`, "-$5.00"},
		{`'($5.25)'::money`, "-$5.25"},
		{`42::money`, "$42.00"},
		{`'1 day 02:03:04'::interval`, "1 day 02:03:04"},
		{`'P1Y2M3DT4H5M6S'::interval`, "P1Y2M3DT4H5M6S"},
		{`' 3 hours '::interval`, "3 hours"},
		{`'public.my_table'::regclass`, "public.my_table"},
		{`'"My Table"'::regclass`, `"My Table"`},
		{`'int4'::regtype`, "int4"},
		{`'now'::regproc`, "now"},
		{`' pg_class '::regclass`, "pg_class"},
		{`'foo(int4, text)'::regproc`, "foo(int4, text)"},
		{`'12:34:56.123'::timetz(3)`, "12:34:56.123+00"},
		{`'24:00:00.000'::timetz`, "24:00:00.000+00"},
		{`'92233720368547758.07'::money`, "$92,233,720,368,547,758.07"},
		{`'-92233720368547758.08'::money`, "-$92,233,720,368,547,758.08"},
		{`9007199254740993::money`, "$9,007,199,254,740,993.00"},
		{`'1.005'::money`, "$1.01"},
		{`'$-5'::money`, "-$5.00"},
		{`'1 year 2 mons 3 days ago'::interval`, "1 year 2 mons 3 days ago"},
		{`'-1:30'::interval`, "-1:30"},
		{`'3d'::interval`, "3d"},
		{`'5'::interval`, "5"},
		{`inet '192.168.1.5'`, "192.168.1.5"},
		{`money '$5'`, "$5.00"},
		{`cidr '10.0.0.0/8'`, "10.0.0.0/8"},
		{`regclass 'my_tbl'`, "my_tbl"},
		{`'12:34:56+02'::time with time zone`, "12:34:56+02"},
		{`'12:34:56'::time(3) with time zone`, "12:34:56+00"},
		{`'16384'::regclass`, "16384"},
		{`23::regtype`, "23"},
	}
	for _, tc := range valid {
		var got string
		if err := db.QueryRowContext(ctx, "SELECT CAST("+tc.expr+" AS TEXT)").Scan(&got); err != nil {
			t.Errorf("%s: %v", tc.expr, err)
			continue
		}
		if got != tc.want {
			t.Errorf("%s = %q, want %q", tc.expr, got, tc.want)
		}
	}

	for _, expr := range []string{`'16384'::regclass`, `23::regtype`, `'123'::regproc`} {
		var got int64
		if err := db.QueryRowContext(ctx, "SELECT "+expr).Scan(&got); err != nil {
			t.Errorf("%s: %v", expr, err)
		}
	}

	invalid := []string{
		`'999.1.1.1'::inet`, `'abc'::inet`, `'1.2.3.4/33'::inet`, `''::inet`,
		`'10.1.2.3/16'::cidr`, `'1.2.3.4/99'::cidr`,
		`'25:00:00'::timetz`, `'24:00:00.5'::timetz`, `'12:34:60'::timetz`, `'12:61:00'::timetz`, `'12:00:00+16:00'::timetz`,
		`'noon'::timetz`, `'12'::timetz`,
		`'abc'::money`, `''::money`, `'1.2.3'::money`, `'(-5)'::money`, `'(+5)'::money`, `'-$-5'::money`, `'+$-5'::money`, `'12.3,4'::money`, `',,,1,,,'::money`, `'92233720368547758.08'::money`, `'184467440737095516.99'::money`, `'-184467440737095516.99'::money`, `'184467440737095516.155'::money`, `'12:00'::timetz(7)`,
		`''::interval`, `'   '::interval`, `'ago'::interval`, `'1 day;'::interval`, `'1 banana'::interval`, `'123abc'::interval`, `'1:2:3:4'::interval`, `'1.2.3'::interval`,
		`''::regclass`, `'   '::regtype`, `'"unterminated'::regproc`, `'99999999999'::regclass`, `'-1'::regclass`, `'+1'::regtype`, `'""'::regclass`, `'foo bar'::regclass`, `'func(a'::regproc`, `'public.'::regclass`,
	}
	for _, expr := range invalid {
		var got any
		if err := db.QueryRowContext(ctx, "SELECT "+expr).Scan(&got); err == nil {
			t.Errorf("%s: expected error, got %v", expr, got)
		}
	}

	for _, typ := range []string{"regclass", "regtype", "regproc", "money", "inet", "cidr", "timetz", "interval"} {
		var got any = "sentinel"
		if err := db.QueryRowContext(ctx, "SELECT CAST(NULL AS "+typ+")").Scan(&got); err != nil {
			t.Errorf("NULL::%s: %v", typ, err)
		} else if got != nil {
			t.Errorf("NULL::%s = %v, want NULL", typ, got)
		}
	}
}

func TestPGW4DDLColumnTypes(t *testing.T) {
	db, _, cleanup := openPGDDLTestDB(t)
	defer cleanup()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE pg_w4_types (
		id BIGINT PRIMARY KEY,
		iv INTERVAL,
		ip INET,
		net CIDR,
		tz TIMETZ,
		cash MONEY,
		rc REGCLASS,
		rt REGTYPE,
		rp REGPROC
	)`); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO pg_w4_types (id, iv, ip, net, tz, cash, rc, rt, rp)
		VALUES (1, '1 day', '10.0.0.1', '10.0.0.0/8', '12:00:00+01', '$9.99', '16384'::regclass, 'int4'::regtype, 'now'::regproc)`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO pg_w4_types (id) VALUES (2)`); err != nil {
		t.Fatalf("insert null: %v", err)
	}
	var iv, ip, netw, tz, cash string
	if err := db.QueryRowContext(ctx, `SELECT iv, ip, net, tz, cash FROM pg_w4_types WHERE id = 1`).Scan(&iv, &ip, &netw, &tz, &cash); err != nil {
		t.Fatalf("select: %v", err)
	}
	if iv != "1 day" || ip != "10.0.0.1" || netw != "10.0.0.0/8" || tz != "12:00:00+01" || cash != "$9.99" {
		t.Errorf("readback = %q %q %q %q %q", iv, ip, netw, tz, cash)
	}
	var rc, rt, rp string
	if err := db.QueryRowContext(ctx, `SELECT rc, rt, rp FROM pg_w4_types WHERE id = 1`).Scan(&rc, &rt, &rp); err != nil || rc != "16384" || rt != "int4" || rp != "now" {
		t.Errorf("reg readback = %q %q %q, %v", rc, rt, rp, err)
	}
	var n any = "x"
	if err := db.QueryRowContext(ctx, `SELECT ip FROM pg_w4_types WHERE id = 2`).Scan(&n); err != nil || n != nil {
		t.Errorf("null readback = %v, %v", n, err)
	}
	var cm, cz, ci string
	if err := db.QueryRowContext(ctx, `SELECT CAST(cash AS TEXT), CAST(tz AS TIMETZ), CAST(ip AS INET) FROM pg_w4_types WHERE id = 1`).Scan(&cm, &cz, &ci); err != nil || cm != "$9.99" || cz != "12:00:00+01" || ci != "10.0.0.1" {
		t.Errorf("table scan casts = %q %q %q, %v", cm, cz, ci, err)
	}
	var cast string
	if err := db.QueryRowContext(ctx, `SELECT CAST(ip AS TEXT) FROM pg_w4_types WHERE id = 1`).Scan(&cast); err != nil || !strings.Contains(cast, "10.0.0.1") {
		t.Errorf("cast readback = %q, %v", cast, err)
	}
}
