package pgwire

import "testing"

func TestPGWire_PartitionAttachDetachCommandTag(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	for _, q := range []string{
		`CREATE TABLE pg_part (id BIGINT NOT NULL, val TEXT) PARTITION BY RANGE (id)`,
		`CREATE TABLE pg_part_c1 (id BIGINT NOT NULL, val TEXT)`,
		`INSERT INTO pg_part_c1 (id, val) VALUES (5, 'ok')`,
	} {
		if res := c.simpleQuery(q); res.err != nil {
			t.Fatalf("%s: %v", q, res.err)
		}
	}

	// Violating bound over pgwire must return SQLSTATE 23514.
	res := c.simpleQuery(`ALTER TABLE pg_part ATTACH PARTITION pg_part_c1 FOR VALUES FROM (10) TO (20)`)
	if res.err == nil || res.err.Code != "23514" {
		t.Fatalf("expected SQLSTATE 23514 on out-of-range attach, got err=%+v", res.err)
	}

	// Valid ATTACH PARTITION must return command tag "ALTER TABLE".
	res = c.simpleQuery(`ALTER TABLE pg_part ATTACH PARTITION pg_part_c1 FOR VALUES FROM (0) TO (10)`)
	if res.err != nil {
		t.Fatalf("ATTACH PARTITION: %v", res.err)
	}
	if res.tag != "ALTER TABLE" {
		t.Fatalf("ATTACH PARTITION command tag = %q, want %q", res.tag, "ALTER TABLE")
	}

	// Valid DETACH PARTITION CONCURRENTLY must return command tag "ALTER TABLE".
	res = c.simpleQuery(`ALTER TABLE pg_part DETACH PARTITION pg_part_c1 CONCURRENTLY`)
	if res.err != nil {
		t.Fatalf("DETACH PARTITION: %v", res.err)
	}
	if res.tag != "ALTER TABLE" {
		t.Fatalf("DETACH PARTITION command tag = %q, want %q", res.tag, "ALTER TABLE")
	}
}
