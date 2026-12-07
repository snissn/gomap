package pgwire

import (
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/powerlossoracle"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func TestPGWire_DocumentCopyRootAcknowledgement(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode backenddb.DurabilityMode
	}{
		{"durable", backenddb.DurabilityDurable},
		{"durable_row_extended", backenddb.DurabilityDurable},
		{"durable_seal_error", backenddb.DurabilityDurable},
		{"relaxed", backenddb.DurabilityWALOnRelaxed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			// Match the bare durable/relaxed CLI paths. startTestServer uses a
			// different owner and a canonical no-WAL profile.
			db, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: tc.mode})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			mgr := collections.NewCollectionManager(db)
			t.Cleanup(func() { _ = mgr.Close() })
			srv := New(mgr, Config{DefaultEngine: "document", DefaultFormat: collections.DocumentFormatJSON})
			ln, err := srv.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				_ = srv.Close()
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- srv.Serve(ln) }()
			t.Cleanup(func() {
				_ = srv.Close()
				if err := <-done; err != nil {
					t.Error(err)
				}
			})
			c := dialPG(t, "tcp", ln.Addr().String(), false)
			t.Cleanup(c.close)
			if err := c.nc.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
				t.Fatal(err)
			}
			ddl := "CREATE TABLE copy_durable ENGINE = document"
			copySQL := "COPY copy_durable (_id, name) FROM STDIN (FORMAT text)"
			data := "k1\talice\n"
			extended := tc.name == "durable_row_extended"
			if extended {
				ddl = "CREATE TABLE copy_durable (id bigint NOT NULL PRIMARY KEY, name text NULL) ENGINE = row"
				copySQL = "COPY copy_durable FROM STDIN (FORMAT text)"
				data = "1\talice\n"
			}
			if res := c.simpleQuery(ddl); res.err != nil {
				t.Fatal(res.err)
			}
			// Finish all DDL before observing the physical seal of the only
			// subsequent mutation. Close or a post-COPY checkpoint could hide
			// a missing acknowledgement barrier.
			if err := db.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			var model *powerlossoracle.Model
			if tc.mode == backenddb.DurabilityDurable && tc.name != "durable_seal_error" {
				model, err = powerlossoracle.Capture(dir)
				if err != nil {
					t.Fatal(err)
				}
			}
			var observeMu sync.Mutex
			var stableAtSeal atomic.Pointer[powerlossoracle.Model]
			var attempted, sealed atomic.Bool
			allowSeal := make(chan struct{})
			sealErr := errors.New("injected COPY root publication failure")
			restore := sync.OnceFunc(durabilitycut.Install(func(e durabilitycut.Event) error {
				if model != nil {
					// Consume borrowed file handles in the callback. Serialize the
					// observation and clone so later I/O cannot enter this cut.
					observeMu.Lock()
					defer observeMu.Unlock()
					if err := model.Observe(dir, e); err != nil {
						return err
					}
				}
				if e.Root != dir || e.Resource != durabilitycut.ResourceMeta {
					return nil
				}
				switch e.Point {
				case durabilitycut.BeforeMetaWrite:
					attempted.Store(true)
					switch tc.name {
					case "durable_seal_error":
						return sealErr
					case "relaxed":
						<-allowSeal
					}
				case durabilitycut.AfterMetaSync:
					if model != nil {
						stableAtSeal.Store(model.Clone())
					}
					sealed.Store(true)
				}
				return nil
			}))
			defer restore()
			defer close(allowSeal)
			if extended {
				c.writeParse("copy_rows", copySQL, nil)
				c.writeBind("", "copy_rows", nil, nil, nil)
				c.writeExecute("", 0)
				c.writeSync()
				expectMsg(t, c, respParseComplete)
				expectMsg(t, c, respBindComplete)
			} else {
				if err := c.writeMsg(msgQuery, append([]byte(copySQL), 0)); err != nil {
					t.Fatal(err)
				}
				if err := c.w.Flush(); err != nil {
					t.Fatal(err)
				}
			}
			expectMsg(t, c, respCopyInResponse)
			if err := c.writeMsg(msgCopyData, []byte(data)); err != nil {
				t.Fatal(err)
			}
			if err := c.writeMsg(msgCopyDone, nil); err != nil {
				t.Fatal(err)
			}
			if err := c.w.Flush(); err != nil {
				t.Fatal(err)
			}
			if tc.name == "durable_seal_error" {
				typ, payload, err := c.readMsg()
				if err != nil || typ != respError {
					t.Fatalf("after failed root seal: got %q (%v), want ErrorResponse", typ, err)
				}
				pgErr := parseErrorPayload(payload)
				if pgErr.Code != SQLStateInternalError || !strings.Contains(pgErr.Message, "commit outcome ambiguous") || !strings.Contains(pgErr.Message, sealErr.Error()) {
					t.Fatalf("expected ambiguous COPY error with physical seal cause, got %v", pgErr)
				}
				if !attempted.Load() {
					t.Fatal("COPY failed before the injected physical seal error")
				}
				expectReady(t, c, 'I')
				return
			}
			expectCommandComplete(t, c, "COPY 1")
			image := stableAtSeal.Load()
			if got, want := sealed.Load(), tc.mode == backenddb.DurabilityDurable; got != want {
				t.Fatalf("at CommandComplete: physical root sealed = %v, want %v", got, want)
			}
			if extended {
				c.writeSync()
			}
			expectReady(t, c, 'I')
			if model != nil {
				restore()
				requireRecoveredCopy(t, image, extended)
			}
		})
	}
}

func requireRecoveredCopy(t *testing.T, image *powerlossoracle.Model, rowTable bool) {
	t.Helper()
	if image == nil {
		t.Fatal("COPY acknowledged without a stable root image")
	}
	dir := t.TempDir()
	if err := image.MaterializeStable(dir); err != nil {
		t.Fatal(err)
	}
	// Materialization created fresh inodes. Reopen with the physical
	// identities recorded by the stable image, as a real restart would.
	restoreIDs, err := image.InstallStableIdentityOverrides(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer restoreIDs()
	db, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable, ReadOnly: true})
	if err != nil {
		t.Fatalf("reopen acknowledged COPY image: %v", err)
	}
	defer func() { _ = db.Close() }()
	mgr := collections.NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()
	sqlDB := tdbsql.OpenDB(mgr)
	defer func() { _ = sqlDB.Close() }()
	query := "SELECT name FROM copy_durable WHERE _id = 'k1'"
	if rowTable {
		query = "SELECT name FROM copy_durable WHERE id = 1"
	}
	var name string
	if err := sqlDB.QueryRow(query).Scan(&name); err != nil || name != "alice" {
		t.Fatalf("recovered COPY row: name=%q err=%v", name, err)
	}
}
