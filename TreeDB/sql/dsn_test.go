package sql

import (
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
)

func TestParseDSNWindowsFilePaths(t *testing.T) {
	cases := []struct {
		name           string
		dsn            string
		wantDir        string
		wantFormat     collections.DocumentFormat
		wantDurability string
	}{
		{
			name:       "windows_drive_backslash",
			dsn:        `file://C:\Users\runneradmin\AppData\Local\Temp\test001?format=template-v1`,
			wantDir:    `C:\Users\runneradmin\AppData\Local\Temp\test001`,
			wantFormat: collections.DocumentFormatTemplateV1,
		},
		{
			name:           "windows_triple_slash_drive_percent_decoded",
			dsn:            `file:///C:/Users/Jane%20Doe/Temp/test002?format=bson&durability=wal_off_relaxed`,
			wantDir:        `C:/Users/Jane Doe/Temp/test002`,
			wantFormat:     collections.DocumentFormatBSON,
			wantDurability: "wal_off_relaxed",
		},
		{
			name:       "posix_file_uri",
			dsn:        `file:///tmp/treedb-sql-test?format=template-v1`,
			wantDir:    `/tmp/treedb-sql-test`,
			wantFormat: collections.DocumentFormatTemplateV1,
		},
		{
			name:       "bare_path_with_query",
			dsn:        `/tmp/treedb-sql-test?format=json`,
			wantDir:    `/tmp/treedb-sql-test`,
			wantFormat: collections.DocumentFormatJSON,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotDir, gotFormat, gotDur, err := parseDSN(tc.dsn)
			if err != nil {
				t.Fatalf("parseDSN(%q): %v", tc.dsn, err)
			}
			if gotDir != tc.wantDir || gotFormat != tc.wantFormat || gotDur != tc.wantDurability {
				t.Fatalf("parseDSN(%q) = (%q, %q, %q), want (%q, %q, %q)",
					tc.dsn, gotDir, gotFormat, gotDur, tc.wantDir, tc.wantFormat, tc.wantDurability)
			}
		})
	}
}
