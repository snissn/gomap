package pgwire

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/snissn/compress/gzip"
)

func ingestFilesWriteGzipPG(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	if _, err := gz.Write([]byte(content)); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func ingestFilesPGSimpleQuery(t *testing.T, c *pgClient, sqlStr string) (tag string, rows [][]string, errCode string) {
	t.Helper()
	payload := append([]byte(sqlStr), 0)
	if err := c.writeMsg(msgQuery, payload); err != nil {
		t.Fatalf("write Query: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatalf("flush Query: %v", err)
	}
	for {
		typ, body, err := c.readMsg()
		if err != nil {
			t.Fatalf("readMsg: %v", err)
		}
		switch typ {
		case respRowDescription:
		case respDataRow:
			nCols := int(body[0])<<8 | int(body[1])
			off := 2
			row := make([]string, nCols)
			for i := 0; i < nCols; i++ {
				l := int(int32(body[off])<<24 | int32(body[off+1])<<16 | int32(body[off+2])<<8 | int32(body[off+3]))
				off += 4
				if l < 0 {
					row[i] = "<NULL>"
				} else {
					row[i] = string(body[off : off+l])
					off += l
				}
			}
			rows = append(rows, row)
		case respCommandComplete:
			tag = strings.TrimRight(string(body), "\x00")
		case respError:
			for i := 0; i < len(body) && body[i] != 0; {
				field := body[i]
				i++
				end := bytes.IndexByte(body[i:], 0)
				if end < 0 {
					break
				}
				val := string(body[i : i+end])
				i += end + 1
				if field == 'C' {
					errCode = val
				}
			}
		case respReadyForQuery:
			return tag, rows, errCode
		}
	}
}

func TestPGWire_CopyFromFile_SecurityAndCommandTag(t *testing.T) {
	baseDir := t.TempDir()
	rootDir := filepath.Join(baseDir, "ingest")
	outsideDir := filepath.Join(baseDir, "outside")
	if err := os.MkdirAll(rootDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(outsideDir, 0o755); err != nil {
		t.Fatal(err)
	}

	var p1, p2 strings.Builder
	for i := 1; i <= 15; i++ {
		fmt.Fprintf(&p1, `{"id":%d,"tag":"a"}`+"\n", i)
		fmt.Fprintf(&p2, `{"id":%d,"tag":"b"}`+"\n", i+15)
	}
	p2.WriteString("malformed-json-line\n")
	ingestFilesWriteGzipPG(t, filepath.Join(rootDir, "part1.json.gz"), p1.String())
	ingestFilesWriteGzipPG(t, filepath.Join(rootDir, "part2.json.gz"), p2.String())
	if err := os.WriteFile(filepath.Join(outsideDir, "secret.json"), []byte(`{"id":999,"tag":"x"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// 1. Default server config (AllowCopyFromFile=false) fails closed with 42501.
	envClosed := startTestServer(t, Config{})
	cClosed := dialPG(t, "tcp", envClosed.addr, false)
	defer cClosed.close()

	_, _, code := ingestFilesPGSimpleQuery(t, cClosed, `CREATE TABLE events (id INT PRIMARY KEY, tag TEXT)`)
	if code != "" {
		t.Fatalf("CREATE TABLE failed: %s", code)
	}
	_, _, code = ingestFilesPGSimpleQuery(t, cClosed, fmt.Sprintf(`COPY events FROM '%s' (FORMAT json)`, filepath.Join(rootDir, "part1.json.gz")))
	if code != SQLStateInsufficientPrivilege {
		t.Fatalf("expected SQLSTATE %s when disabled, got %q", SQLStateInsufficientPrivilege, code)
	}

	// 2. Enabled server with CopyFromRoots returns `COPY 30` and rejects ../ traversal with 42501.
	envOpen := startTestServer(t, Config{
		AllowCopyFromFile: true,
		CopyFromRoots:     []string{rootDir},
	})
	cOpen := dialPG(t, "tcp", envOpen.addr, false)
	defer cOpen.close()

	_, _, code = ingestFilesPGSimpleQuery(t, cOpen, `CREATE TABLE events (id INT PRIMARY KEY, tag TEXT)`)
	if code != "" {
		t.Fatalf("CREATE TABLE failed: %s", code)
	}

	glob := filepath.Join(rootDir, "*.json.gz")
	tag, _, code := ingestFilesPGSimpleQuery(t, cOpen, fmt.Sprintf(`COPY events FROM '%s' (FORMAT json, ON_ERROR ignore, WORKERS 4, BATCH_SIZE 10)`, glob))
	if code != "" {
		t.Fatalf("COPY FROM glob failed with SQLSTATE %s", code)
	}
	if tag != "COPY 30" {
		t.Fatalf("command tag = %q, want %q", tag, "COPY 30")
	}

	_, rows, code := ingestFilesPGSimpleQuery(t, cOpen, `SELECT COUNT(*) FROM events`)
	if code != "" {
		t.Fatalf("SELECT COUNT(*) failed: %s", code)
	}
	if len(rows) != 1 || len(rows[0]) != 1 || rows[0][0] != "30" {
		t.Fatalf("unexpected COUNT(*) rows: %v", rows)
	}

	// Traversal outside rootDir must fail with 42501.
	traversal := filepath.Join(rootDir, "..", "outside", "secret.json")
	_, _, code = ingestFilesPGSimpleQuery(t, cOpen, fmt.Sprintf(`COPY events FROM '%s' (FORMAT json)`, traversal))
	if code != SQLStateInsufficientPrivilege {
		t.Fatalf("expected SQLSTATE %s for ../ traversal, got %q", SQLStateInsufficientPrivilege, code)
	}
}
