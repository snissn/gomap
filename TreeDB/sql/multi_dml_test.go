package sql_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"testing"

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func createMultiDMLTables(t *testing.T, db *stdsql.DB, rowEngine bool) {
	t.Helper()
	if rowEngine {
		if _, err := db.Exec(`CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL, price INT NOT NULL, tag TEXT) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE items (row): %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE adjustments (id INT PRIMARY KEY, item_id INT NOT NULL, delta INT NOT NULL, note TEXT) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE adjustments (row): %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE categories (item_id INT PRIMARY KEY, mult INT NOT NULL, cat TEXT NOT NULL) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE categories (row): %v", err)
		}
		if _, err := db.Exec(`INSERT INTO items (id, name, price, tag) VALUES (1, 'apple', 100, 'fruit'), (2, 'banana', 200, 'fruit'), (3, 'carrot', 300, 'veg')`); err != nil {
			t.Fatalf("seed items (row): %v", err)
		}
		if _, err := db.Exec(`INSERT INTO adjustments (id, item_id, delta, note) VALUES (10, 1, 25, 'promo'), (11, 2, -50, 'sale')`); err != nil {
			t.Fatalf("seed adjustments (row): %v", err)
		}
		if _, err := db.Exec(`INSERT INTO categories (item_id, mult, cat) VALUES (1, 2, 'fresh'), (3, 3, 'root')`); err != nil {
			t.Fatalf("seed categories (row): %v", err)
		}
		return
	}

	if _, err := db.Exec(`CREATE TABLE items WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE items (json): %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE adjustments WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE adjustments (json): %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE categories WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE categories (json): %v", err)
	}
	if _, err := db.Exec(`INSERT INTO items (_id, id, name, price, tag) VALUES ('i1', 1, 'apple', 100, 'fruit'), ('i2', 2, 'banana', 200, 'fruit'), ('i3', 3, 'carrot', 300, 'veg')`); err != nil {
		t.Fatalf("seed items (json): %v", err)
	}
	if _, err := db.Exec(`INSERT INTO adjustments (_id, id, item_id, delta, note) VALUES ('a1', 10, 1, 25, 'promo'), ('a2', 11, 2, -50, 'sale')`); err != nil {
		t.Fatalf("seed adjustments (json): %v", err)
	}
	if _, err := db.Exec(`INSERT INTO categories (_id, item_id, mult, cat) VALUES ('c1', 1, 2, 'fresh'), ('c3', 3, 3, 'root')`); err != nil {
		t.Fatalf("seed categories (json): %v", err)
	}
}

func TestMultiDML_Parser(t *testing.T) {
	cases := []struct {
		sql       string
		wantAlias string
		wantFrom  bool
		wantUsing bool
		wantJoins int
		wantRet   int
	}{
		{
			sql:       `UPDATE t SET x = 1 WHERE id = 2`,
			wantAlias: "",
		},
		{
			sql:       `UPDATE t AS a SET x = b.x FROM s AS b WHERE a.id = b.id RETURNING a.id, b.x`,
			wantAlias: "a",
			wantFrom:  true,
			wantRet:   2,
		},
		{
			sql:       `UPDATE t a SET x = b.x + c.y FROM s b, u c WHERE a.id = b.id AND b.id = c.id`,
			wantAlias: "a",
			wantFrom:  true,
			wantJoins: 1,
		},
		{
			sql:       `UPDATE t SET x = b.x FROM s AS b INNER JOIN u AS c ON b.id = c.id WHERE t.id = b.id`,
			wantFrom:  true,
			wantJoins: 1,
		},
		{
			sql:       `DELETE FROM t WHERE id = 1`,
			wantAlias: "",
		},
		{
			sql:       `DELETE FROM t AS a USING s AS b WHERE a.id = b.id RETURNING a.id, b.tag`,
			wantAlias: "a",
			wantUsing: true,
			wantRet:   2,
		},
		{
			sql:       `DELETE FROM t USING s, u WHERE t.id = s.id AND s.id = u.id RETURNING *`,
			wantUsing: true,
			wantJoins: 1,
			wantRet:   1,
		},
	}

	for _, tc := range cases {
		stmt, err := tdbsql.Parse(tc.sql)
		if err != nil {
			t.Fatalf("Parse(%q): unexpected error: %v", tc.sql, err)
		}
		switch s := stmt.(type) {
		case *tdbsql.UpdateStmt:
			if s.Alias != tc.wantAlias {
				t.Fatalf("Parse(%q): alias=%q, want %q", tc.sql, s.Alias, tc.wantAlias)
			}
			if (s.From != nil) != tc.wantFrom {
				t.Fatalf("Parse(%q): hasFrom=%v, want %v", tc.sql, s.From != nil, tc.wantFrom)
			}
			if len(s.FromJoins) != tc.wantJoins {
				t.Fatalf("Parse(%q): fromJoins=%d, want %d", tc.sql, len(s.FromJoins), tc.wantJoins)
			}
			if len(s.Returning) != tc.wantRet {
				t.Fatalf("Parse(%q): returning=%d, want %d", tc.sql, len(s.Returning), tc.wantRet)
			}
		case *tdbsql.DeleteStmt:
			if s.Alias != tc.wantAlias {
				t.Fatalf("Parse(%q): alias=%q, want %q", tc.sql, s.Alias, tc.wantAlias)
			}
			if (s.Using != nil) != tc.wantUsing {
				t.Fatalf("Parse(%q): hasUsing=%v, want %v", tc.sql, s.Using != nil, tc.wantUsing)
			}
			if len(s.UsingJoins) != tc.wantJoins {
				t.Fatalf("Parse(%q): usingJoins=%d, want %d", tc.sql, len(s.UsingJoins), tc.wantJoins)
			}
			if len(s.Returning) != tc.wantRet {
				t.Fatalf("Parse(%q): returning=%d, want %d", tc.sql, len(s.Returning), tc.wantRet)
			}
		default:
			t.Fatalf("Parse(%q): unexpected stmt type %T", tc.sql, stmt)
		}
	}
}

func TestMultiDML_Autocommit_UpdateFrom_And_DeleteUsing(t *testing.T) {
	for _, rowEngine := range []bool{false, true} {
		name := "json"
		if rowEngine {
			name = "row"
		}
		t.Run(name, func(t *testing.T) {
			db, cleanup := openNativeReturningTestDB(t)
			defer cleanup()
			createMultiDMLTables(t, db, rowEngine)

			// 1. UPDATE ... FROM with aliases, expressions, and bound parameter.
			res, err := db.Exec(
				`UPDATE items AS i SET price = i.price + a.delta + $1, tag = a.note FROM adjustments AS a WHERE i.id = a.item_id`,
				int64(5),
			)
			if err != nil {
				t.Fatalf("UPDATE FROM: %v", err)
			}
			if n, _ := res.RowsAffected(); n != 2 {
				t.Fatalf("UPDATE FROM RowsAffected = %d, want 2", n)
			}

			var p1, p2, p3 int64
			var t1, t2, t3 string
			if err := db.QueryRow(`SELECT price, tag FROM items WHERE id = 1`).Scan(&p1, &t1); err != nil {
				t.Fatalf("select item 1: %v", err)
			}
			if p1 != 130 || t1 != "promo" {
				t.Fatalf("item 1 = (%d, %q), want (130, 'promo')", p1, t1)
			}
			if err := db.QueryRow(`SELECT price, tag FROM items WHERE id = 2`).Scan(&p2, &t2); err != nil {
				t.Fatalf("select item 2: %v", err)
			}
			if p2 != 155 || t2 != "sale" {
				t.Fatalf("item 2 = (%d, %q), want (155, 'sale')", p2, t2)
			}
			if err := db.QueryRow(`SELECT price, tag FROM items WHERE id = 3`).Scan(&p3, &t3); err != nil {
				t.Fatalf("select item 3: %v", err)
			}
			if p3 != 300 || t3 != "veg" {
				t.Fatalf("item 3 unchanged = (%d, %q), want (300, 'veg')", p3, t3)
			}

			// 2. Multi-table comma FROM (a, b) with RETURNING referencing both target and source.
			rows, err := db.Query(
				`UPDATE items i SET price = i.price * c.mult FROM adjustments a, categories c WHERE i.id = a.item_id AND i.id = c.item_id RETURNING i.id, i.price, a.note, c.cat`,
			)
			if err != nil {
				t.Fatalf("UPDATE FROM comma + RETURNING: %v", err)
			}
			var gotID, gotPrice int64
			var gotNote, gotCat string
			count := 0
			for rows.Next() {
				if err := rows.Scan(&gotID, &gotPrice, &gotNote, &gotCat); err != nil {
					t.Fatalf("scan returning: %v", err)
				}
				count++
			}
			if err := rows.Close(); err != nil {
				t.Fatalf("close returning: %v", err)
			}
			if count != 1 || gotID != 1 || gotPrice != 260 || gotNote != "promo" || gotCat != "fresh" {
				t.Fatalf("comma UPDATE RETURNING = (count=%d, id=%d, price=%d, note=%q, cat=%q), want (1, 1, 260, 'promo', 'fresh')", count, gotID, gotPrice, gotNote, gotCat)
			}

			// 3. UPDATE ... FROM with explicit INNER JOIN and derived subquery.
			res, err = db.Exec(
				`UPDATE items SET tag = sub.new_tag FROM (SELECT item_id, cat AS new_tag FROM categories WHERE mult >= 3) AS sub WHERE items.id = sub.item_id`,
			)
			if err != nil {
				t.Fatalf("UPDATE FROM subquery: %v", err)
			}
			if n, _ := res.RowsAffected(); n != 1 {
				t.Fatalf("UPDATE FROM subquery RowsAffected = %d, want 1", n)
			}
			if err := db.QueryRow(`SELECT tag FROM items WHERE id = 3`).Scan(&t3); err != nil || t3 != "root" {
				t.Fatalf("item 3 tag = (%q, %v), want ('root', nil)", t3, err)
			}

			// 4. DELETE ... USING with RETURNING referencing both target and USING table.
			rows, err = db.Query(
				`DELETE FROM items AS i USING adjustments AS a WHERE i.id = a.item_id AND a.delta < 0 RETURNING i.id, i.name, a.note`,
			)
			if err != nil {
				t.Fatalf("DELETE USING RETURNING: %v", err)
			}
			var delID int64
			var delName, delNote string
			delCount := 0
			for rows.Next() {
				if err := rows.Scan(&delID, &delName, &delNote); err != nil {
					t.Fatalf("scan delete returning: %v", err)
				}
				delCount++
			}
			if err := rows.Close(); err != nil {
				t.Fatalf("close delete returning: %v", err)
			}
			if delCount != 1 || delID != 2 || delName != "banana" || delNote != "sale" {
				t.Fatalf("DELETE USING RETURNING = (count=%d, id=%d, name=%q, note=%q), want (1, 2, 'banana', 'sale')", delCount, delID, delName, delNote)
			}

			// 5. DELETE ... USING with explicit JOIN (no RETURNING).
			res, err = db.Exec(
				`DELETE FROM items USING adjustments INNER JOIN categories ON adjustments.item_id = categories.item_id WHERE items.id = adjustments.item_id`,
			)
			if err != nil {
				t.Fatalf("DELETE USING JOIN: %v", err)
			}
			if n, _ := res.RowsAffected(); n != 1 {
				t.Fatalf("DELETE USING JOIN RowsAffected = %d, want 1", n)
			}

			// Only item 3 should remain.
			var rem int64
			if err := db.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&rem); err != nil || rem != 1 {
				t.Fatalf("remaining items = (%d, %v), want (1, nil)", rem, err)
			}
		})
	}
}

func TestMultiDML_SelfJoin_And_DuplicateMatches(t *testing.T) {
	for _, rowEngine := range []bool{false, true} {
		name := "json"
		if rowEngine {
			name = "row"
		}
		t.Run(name, func(t *testing.T) {
			mgr, cleanup := openTestManager(t)
			defer cleanup()
			db := tdbsql.OpenDB(mgr)
			defer func() { _ = db.Close() }()

			if rowEngine {
				if _, err := db.Exec(`CREATE TABLE emp (id INT PRIMARY KEY, mgr_id INT, salary INT NOT NULL) ENGINE = row`); err != nil {
					t.Fatalf("create emp: %v", err)
				}
				if _, err := db.Exec(`INSERT INTO emp (id, mgr_id, salary) VALUES (1, 0, 1000), (2, 1, 500), (3, 1, 600)`); err != nil {
					t.Fatalf("seed emp: %v", err)
				}
				if _, err := db.Exec(`CREATE TABLE dup_src (id INT PRIMARY KEY, emp_id INT NOT NULL, bonus INT NOT NULL) ENGINE = row`); err != nil {
					t.Fatalf("create dup_src: %v", err)
				}
				if _, err := db.Exec(`INSERT INTO dup_src (id, emp_id, bonus) VALUES (1, 2, 10), (2, 2, 20), (3, 2, 30), (4, 3, 50)`); err != nil {
					t.Fatalf("seed dup_src: %v", err)
				}
			} else {
				if _, err := db.Exec(`CREATE TABLE emp WITH (document_format = 'json')`); err != nil {
					t.Fatalf("create emp: %v", err)
				}
				if _, err := db.Exec(`INSERT INTO emp (_id, id, mgr_id, salary) VALUES ('e1', 1, 0, 1000), ('e2', 2, 1, 500), ('e3', 3, 1, 600)`); err != nil {
					t.Fatalf("seed emp: %v", err)
				}
				if _, err := db.Exec(`CREATE TABLE dup_src WITH (document_format = 'json')`); err != nil {
					t.Fatalf("create dup_src: %v", err)
				}
				if _, err := db.Exec(`INSERT INTO dup_src (_id, id, emp_id, bonus) VALUES ('d1', 1, 2, 10), ('d2', 2, 2, 20), ('d3', 3, 2, 30), ('d4', 4, 3, 50)`); err != nil {
					t.Fatalf("seed dup_src: %v", err)
				}
			}

			// Self-join with aliases on both sides.
			res, err := db.Exec(`UPDATE emp AS e SET salary = CAST(m.salary / 2 AS INT) FROM emp AS m WHERE e.mgr_id = m.id`)
			if err != nil {
				t.Fatalf("self-join UPDATE: %v", err)
			}
			if n, _ := res.RowsAffected(); n != 2 {
				t.Fatalf("self-join RowsAffected = %d, want 2", n)
			}
			var s2, s3 int64
			if err := db.QueryRow(`SELECT salary FROM emp WHERE id = 2`).Scan(&s2); err != nil || s2 != 500 {
				t.Fatalf("emp 2 salary = (%d, %v), want (500, nil)", s2, err)
			}
			if err := db.QueryRow(`SELECT salary FROM emp WHERE id = 3`).Scan(&s3); err != nil || s3 != 500 {
				t.Fatalf("emp 3 salary = (%d, %v), want (500, nil)", s3, err)
			}

			// Self-join with aliased target and UNALIASED source (PostgreSQL rule: alias hides target's base name).
			res, err = db.Exec(`UPDATE emp AS e SET salary = emp.salary + 100 FROM emp WHERE e.mgr_id = emp.id AND e.id = 2`)
			if err != nil {
				t.Fatalf("self-join aliased target / unaliased source: %v", err)
			}
			if n, _ := res.RowsAffected(); n != 1 {
				t.Fatalf("self-join RowsAffected = %d, want 1", n)
			}
			if err := db.QueryRow(`SELECT salary FROM emp WHERE id = 2`).Scan(&s2); err != nil || s2 != 1100 {
				t.Fatalf("emp 2 salary = (%d, %v), want (1100, nil)", s2, err)
			}

			// Duplicate join matches in UPDATE ... FROM: emp 2 matches 3 rows in dup_src,
			// but must be updated AT MOST ONCE (RowsAffected = 2 total for emp 2 and emp 3).
			rows, err := db.Query(`UPDATE emp AS e SET salary = e.salary + d.bonus FROM dup_src AS d WHERE e.id = d.emp_id RETURNING e.id, e.salary`)
			if err != nil {
				t.Fatalf("dup UPDATE FROM RETURNING: %v", err)
			}
			seen := make(map[int64]int64)
			retCount := 0
			for rows.Next() {
				var id, sal int64
				if err := rows.Scan(&id, &sal); err != nil {
					t.Fatalf("scan dup update returning: %v", err)
				}
				seen[id] = sal
				retCount++
			}
			if err := rows.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
			if retCount != 2 || len(seen) != 2 {
				t.Fatalf("dup UPDATE RETURNING count=%d unique=%d, want 2 (each target row updated once)", retCount, len(seen))
			}
			// First match for emp 2 has bonus=10 (1100+10=1110), emp 3 has bonus=50 (500+50=550).
			if seen[2] != 1110 || seen[3] != 550 {
				t.Fatalf("dup UPDATE RETURNING salaries = %v, want {2:1110, 3:550}", seen)
			}

			// Duplicate join matches in DELETE ... USING: emp 2 matches 3 rows in dup_src,
			// must be deleted ONCE with RETURNING count = 2.
			rows, err = db.Query(`DELETE FROM emp AS e USING dup_src AS d WHERE e.id = d.emp_id RETURNING e.id`)
			if err != nil {
				t.Fatalf("dup DELETE USING RETURNING: %v", err)
			}
			delIDs := make(map[int64]bool)
			delCount := 0
			for rows.Next() {
				var id int64
				if err := rows.Scan(&id); err != nil {
					t.Fatalf("scan dup delete returning: %v", err)
				}
				delIDs[id] = true
				delCount++
			}
			if err := rows.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
			if delCount != 2 || !delIDs[2] || !delIDs[3] {
				t.Fatalf("dup DELETE USING RETURNING = (count=%d, ids=%v), want (2, {2, 3})", delCount, delIDs)
			}
		})
	}
}

func TestMultiDML_Transactions_RYOW_Savepoint_Snapshot_And_ReadOnly(t *testing.T) {
	for _, rowEngine := range []bool{false, true} {
		name := "json"
		if rowEngine {
			name = "row"
		}
		t.Run(name, func(t *testing.T) {
			db, cleanup := openNativeReturningTestDB(t)
			defer cleanup()
			createMultiDMLTables(t, db, rowEngine)

			// 1. RYOW + SAVEPOINT + ROLLBACK TO SAVEPOINT + COMMIT.
			tx, err := db.Begin()
			if err != nil {
				t.Fatalf("Begin: %v", err)
			}
			// Insert an uncommitted row into adjustments and items in this tx.
			if rowEngine {
				if _, err := tx.Exec(`INSERT INTO items (id, name, price, tag) VALUES (4, 'date', 400, 'dried')`); err != nil {
					t.Fatalf("tx insert item 4: %v", err)
				}
				if _, err := tx.Exec(`INSERT INTO adjustments (id, item_id, delta, note) VALUES (12, 4, 75, 'vip')`); err != nil {
					t.Fatalf("tx insert adj 12: %v", err)
				}
			} else {
				if _, err := tx.Exec(`INSERT INTO items (_id, id, name, price, tag) VALUES ('i4', 4, 'date', 400, 'dried')`); err != nil {
					t.Fatalf("tx insert item 4: %v", err)
				}
				if _, err := tx.Exec(`INSERT INTO adjustments (_id, id, item_id, delta, note) VALUES ('a3', 12, 4, 75, 'vip')`); err != nil {
					t.Fatalf("tx insert adj 12: %v", err)
				}
			}

			// Concurrent read-only snapshot opened before commit must NOT see uncommitted writes.
			roTx, err := db.BeginTx(context.Background(), &stdsql.TxOptions{ReadOnly: true})
			if err != nil {
				t.Fatalf("BeginTx read-only: %v", err)
			}
			defer func() { _ = roTx.Rollback() }()

			// Verify read-only tx rejects UPDATE ... FROM and DELETE ... USING fail-closed.
			if _, err := roTx.Exec(`UPDATE items SET price = items.price + a.delta FROM adjustments a WHERE items.id = a.item_id`); !errors.Is(err, tdbsql.ErrReadOnlyTransaction) {
				t.Fatalf("read-only UPDATE FROM err = %v, want ErrReadOnlyTransaction", err)
			}
			if _, err := roTx.Query(`UPDATE items SET price = items.price + a.delta FROM adjustments a WHERE items.id = a.item_id RETURNING items.id`); !errors.Is(err, tdbsql.ErrReadOnlyTransaction) {
				t.Fatalf("read-only UPDATE FROM RETURNING err = %v, want ErrReadOnlyTransaction", err)
			}
			if _, err := roTx.Exec(`DELETE FROM items USING adjustments a WHERE items.id = a.item_id`); !errors.Is(err, tdbsql.ErrReadOnlyTransaction) {
				t.Fatalf("read-only DELETE USING err = %v, want ErrReadOnlyTransaction", err)
			}
			if _, err := roTx.Query(`DELETE FROM items USING adjustments a WHERE items.id = a.item_id RETURNING items.id`); !errors.Is(err, tdbsql.ErrReadOnlyTransaction) {
				t.Fatalf("read-only DELETE USING RETURNING err = %v, want ErrReadOnlyTransaction", err)
			}

			// UPDATE ... FROM in tx must see the uncommitted item 4 and adjustment 12 (RYOW).
			rows, err := tx.Query(`UPDATE items AS i SET price = i.price + a.delta, tag = a.note FROM adjustments AS a WHERE i.id = a.item_id RETURNING i.id, i.price, a.note`)
			if err != nil {
				t.Fatalf("tx UPDATE FROM RETURNING: %v", err)
			}
			gotPrices := make(map[int64]int64)
			for rows.Next() {
				var id, price int64
				var note string
				if err := rows.Scan(&id, &price, &note); err != nil {
					t.Fatalf("scan tx update returning: %v", err)
				}
				gotPrices[id] = price
			}
			if err := rows.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
			if len(gotPrices) != 3 || gotPrices[1] != 125 || gotPrices[2] != 150 || gotPrices[4] != 475 {
				t.Fatalf("tx UPDATE FROM RYOW prices = %v, want {1:125, 2:150, 4:475}", gotPrices)
			}

			// Savepoint before DELETE ... USING, then ROLLBACK TO SAVEPOINT.
			if _, err := tx.Exec(`SAVEPOINT sp1`); err != nil {
				t.Fatalf("SAVEPOINT sp1: %v", err)
			}
			res, err := tx.Exec(`DELETE FROM items USING adjustments a WHERE items.id = a.item_id AND a.delta < 0`)
			if err != nil {
				t.Fatalf("tx DELETE USING: %v", err)
			}
			if n, _ := res.RowsAffected(); n != 1 {
				t.Fatalf("tx DELETE USING RowsAffected = %d, want 1", n)
			}
			var cntInTx int64
			if err := tx.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&cntInTx); err != nil || cntInTx != 3 {
				t.Fatalf("tx count after DELETE USING = (%d, %v), want (3, nil)", cntInTx, err)
			}
			if _, err := tx.Exec(`ROLLBACK TO SAVEPOINT sp1`); err != nil {
				t.Fatalf("ROLLBACK TO SAVEPOINT sp1: %v", err)
			}
			if err := tx.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&cntInTx); err != nil || cntInTx != 4 {
				t.Fatalf("tx count after ROLLBACK TO sp1 = (%d, %v), want (4, nil)", cntInTx, err)
			}

			// Now do a DELETE ... USING ... RETURNING that will commit.
			rows, err = tx.Query(`DELETE FROM items AS i USING categories AS c WHERE i.id = c.item_id AND c.mult = 3 RETURNING i.id, c.cat`)
			if err != nil {
				t.Fatalf("tx DELETE USING RETURNING: %v", err)
			}
			var delID int64
			var delCat string
			delCnt := 0
			for rows.Next() {
				if err := rows.Scan(&delID, &delCat); err != nil {
					t.Fatalf("scan tx delete returning: %v", err)
				}
				delCnt++
			}
			if err := rows.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
			if delCnt != 1 || delID != 3 || delCat != "root" {
				t.Fatalf("tx DELETE USING RETURNING = (cnt=%d, id=%d, cat=%q), want (1, 3, 'root')", delCnt, delID, delCat)
			}

			if err := tx.Commit(); err != nil {
				t.Fatalf("tx.Commit(): %v", err)
			}

			// Snapshot isolation: roTx still sees the pre-commit state (3 items, item 1 price=100).
			var roCnt, roPrice1 int64
			if err := roTx.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&roCnt); err != nil || roCnt != 3 {
				t.Fatalf("roTx count = (%d, %v), want (3, nil)", roCnt, err)
			}
			if err := roTx.QueryRow(`SELECT price FROM items WHERE id = 1`).Scan(&roPrice1); err != nil || roPrice1 != 100 {
				t.Fatalf("roTx item 1 price = (%d, %v), want (100, nil)", roPrice1, err)
			}
			_ = roTx.Rollback()

			// Fresh autocommit reads see committed state: items {1:125, 2:150, 4:475}, item 3 deleted.
			var postCnt, p4 int64
			if err := db.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&postCnt); err != nil || postCnt != 3 {
				t.Fatalf("post-commit count = (%d, %v), want (3, nil)", postCnt, err)
			}
			if err := db.QueryRow(`SELECT price FROM items WHERE id = 4`).Scan(&p4); err != nil || p4 != 475 {
				t.Fatalf("post-commit item 4 price = (%d, %v), want (475, nil)", p4, err)
			}

			// 2. Full ROLLBACK discards UPDATE ... FROM and DELETE ... USING.
			tx2, err := db.Begin()
			if err != nil {
				t.Fatalf("Begin tx2: %v", err)
			}
			if _, err := tx2.Exec(`UPDATE items SET price = 999 FROM adjustments a WHERE items.id = a.item_id`); err != nil {
				t.Fatalf("tx2 UPDATE FROM: %v", err)
			}
			if _, err := tx2.Exec(`DELETE FROM items USING adjustments a WHERE items.id = a.item_id`); err != nil {
				t.Fatalf("tx2 DELETE USING: %v", err)
			}
			if err := tx2.Rollback(); err != nil {
				t.Fatalf("tx2 Rollback: %v", err)
			}
			var afterRbCnt, p1 int64
			if err := db.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&afterRbCnt); err != nil || afterRbCnt != 3 {
				t.Fatalf("after rollback count = (%d, %v), want (3, nil)", afterRbCnt, err)
			}
			if err := db.QueryRow(`SELECT price FROM items WHERE id = 1`).Scan(&p1); err != nil || p1 != 125 {
				t.Fatalf("after rollback item 1 price = (%d, %v), want (125, nil)", p1, err)
			}
		})
	}
}

func TestMultiDML_AtomicStatementRollbackOnError(t *testing.T) {
	db, cleanup := openNativeReturningTestDB(t)
	defer cleanup()
	createMultiDMLTables(t, db, true) // ENGINE=row has NOT NULL on price

	// Add a source row with NULL delta (via nullable note or CASE) that triggers
	// a NOT NULL violation on item 2 while item 1 would succeed.
	// Neither row may be modified!
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	_, err = tx.Exec(`UPDATE items AS i SET price = CASE WHEN i.id = 2 THEN NULL ELSE i.price + a.delta END FROM adjustments AS a WHERE i.id = a.item_id`)
	if err == nil {
		t.Fatalf("expected NOT NULL error on UPDATE ... FROM, got nil")
	}

	// Verify item 1 was NOT partially updated inside the tx!
	var p1, p2 int64
	if err := tx.QueryRow(`SELECT price FROM items WHERE id = 1`).Scan(&p1); err != nil || p1 != 100 {
		t.Fatalf("item 1 after failed UPDATE FROM in tx = (%d, %v), want (100, nil)", p1, err)
	}
	if err := tx.QueryRow(`SELECT price FROM items WHERE id = 2`).Scan(&p2); err != nil || p2 != 200 {
		t.Fatalf("item 2 after failed UPDATE FROM in tx = (%d, %v), want (200, nil)", p2, err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}

	// Same check in autocommit!
	_, err = db.Exec(`UPDATE items AS i SET price = CASE WHEN i.id = 2 THEN NULL ELSE i.price + a.delta END FROM adjustments AS a WHERE i.id = a.item_id`)
	if err == nil {
		t.Fatalf("expected NOT NULL error on autocommit UPDATE ... FROM, got nil")
	}
	if err := db.QueryRow(`SELECT price FROM items WHERE id = 1`).Scan(&p1); err != nil || p1 != 100 {
		t.Fatalf("item 1 after failed autocommit UPDATE FROM = (%d, %v), want (100, nil)", p1, err)
	}
}

func TestMultiDML_ReturningStar_OnlyEmitsTargetColumns(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()
	createMultiDMLTables(t, db, true)

	rows, err := db.Query(`UPDATE items AS i SET price = i.price + a.delta FROM adjustments AS a WHERE i.id = a.item_id AND i.id = 1 RETURNING *`)
	if err != nil {
		t.Fatalf("UPDATE FROM RETURNING *: %v", err)
	}
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatalf("Columns(): %v", err)
	}
	if fmt.Sprint(cols) != "[id name price tag]" {
		t.Fatalf("RETURNING * columns = %v, want [id name price tag]", cols)
	}
	if !rows.Next() {
		t.Fatalf("expected 1 row from RETURNING *")
	}
	var id, price int64
	var name, tag string
	if err := rows.Scan(&id, &name, &price, &tag); err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if id != 1 || name != "apple" || price != 125 || tag != "fruit" {
		t.Fatalf("RETURNING * row = (%d, %q, %d, %q), want (1, 'apple', 125, 'fruit')", id, name, price, tag)
	}
}

func TestMultiDML_ReviewRegressions(t *testing.T) {
	db, cleanup := openNativeReturningTestDB(t)
	defer cleanup()
	createMultiDMLTables(t, db, true)

	// 1. P1 regression: INSERT -> tx.Exec(UPDATE ... FROM) (no RETURNING) -> SELECT
	// must read updated ENGINE=row value, not stale stagedTemplateJSON.
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO items (id, name, price, tag) VALUES (9, 'fig', 100, 'new')`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx INSERT item 9: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO adjustments (id, item_id, delta, note) VALUES (99, 9, 45, 'boost')`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx INSERT adj 99: %v", err)
	}
	if _, err := tx.Exec(`UPDATE items AS i SET price = i.price + a.delta FROM adjustments AS a WHERE i.id = a.item_id AND i.id = 9`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx Exec UPDATE FROM: %v", err)
	}
	var gotPrice int64
	if err := tx.QueryRow(`SELECT price FROM items WHERE id = 9`).Scan(&gotPrice); err != nil || gotPrice != 145 {
		_ = tx.Rollback()
		t.Fatalf("RYOW after tx.Exec UPDATE FROM: price=(%d, %v), want (145, nil)", gotPrice, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	// 2. P2: LATERAL in UPDATE FROM / DELETE USING fails closed with ErrUnsupportedSQL.
	if _, err := db.Exec(`UPDATE items AS i SET price = s.v FROM LATERAL (SELECT i.price + 1 AS v) AS s`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("UPDATE FROM LATERAL err = %v, want ErrUnsupportedSQL", err)
	}

	// 3. P2: DELETE ... USING ... RETURNING * emits only target columns.
	rows, err := db.Query(`DELETE FROM items AS i USING adjustments AS a WHERE i.id = a.item_id AND i.id = 9 RETURNING *`)
	if err != nil {
		t.Fatalf("DELETE USING RETURNING *: %v", err)
	}
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatalf("Columns(): %v", err)
	}
	if fmt.Sprint(cols) != "[id name price tag]" {
		t.Fatalf("DELETE RETURNING * columns = %v, want [id name price tag]", cols)
	}
	if !rows.Next() {
		t.Fatalf("expected 1 row from DELETE USING RETURNING *")
	}
	var id, price int64
	var name, tag string
	if err := rows.Scan(&id, &name, &price, &tag); err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if id != 9 || name != "fig" || price != 145 || tag != "new" {
		t.Fatalf("DELETE RETURNING * row = (%d, %q, %d, %q), want (9, 'fig', 145, 'new')", id, name, price, tag)
	}
}
