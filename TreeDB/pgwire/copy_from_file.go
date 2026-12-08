package pgwire

import (
	"context"

	"github.com/snissn/gomap/TreeDB/collections"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

// SQLStateInsufficientPrivilege is PostgreSQL SQLSTATE 42501 (insufficient_privilege).
const SQLStateInsufficientPrivilege = "42501"

func isCopyFromFileQuery(sqlStr string) bool {
	return tdbsql.IsCopyFromFileStatement(sqlStr)
}

// handleCopyFromFile executes `COPY <table> FROM '<path_or_glob>' (...)` via
// TreeDB/sql.ExecCopyFromFile / Collection.IngestFiles when Server Config
// enables AllowCopyFromFile (and enforces CopyFromRoots containment).
func (c *connHandler) handleCopyFromFile(ctx context.Context, sqlStr string) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, MapError(err)
	}
	if c.txState == 'E' {
		return 0, ErrInFailedTxn
	}
	if c.tx != nil {
		return 0, &PGError{
			Code:    SQLStateFeatureNotSupported,
			Message: "COPY FROM file cannot run inside an explicit transaction block",
		}
	}
	if c.implicitTx != nil {
		return 0, &PGError{
			Code:    SQLStateFeatureNotSupported,
			Message: "COPY FROM file cannot run inside an implicit transaction from earlier extended-protocol DML; send Sync to finish the pipeline before retrying",
		}
	}
	if c.srv.mgr == nil {
		return 0, &PGError{
			Code:    SQLStateFeatureNotSupported,
			Message: "COPY FROM file requires a CollectionManager",
		}
	}

	if !c.srv.cfg.AllowCopyFromFile {
		return 0, MapError(tdbsql.ErrCopyFromFileDisabled)
	}

	var rowsInserted int64
	if c.sqlConn != nil && c.srv.cfg.DB == nil {
		res, err := c.execDB(ctx, sqlStr)
		if err != nil {
			return 0, MapError(err)
		}
		rowsInserted, _ = res.RowsAffected()
	} else {
		res, err := tdbsql.ExecCopyFromFile(ctx, c.srv.mgr, c.srv.cfg.AllowCopyFromFile, c.srv.cfg.CopyFromRoots, sqlStr)
		if err != nil {
			return 0, MapError(err)
		}
		rowsInserted = res.RowsInserted
	}
	if rowsInserted > 0 {
		if err := c.srv.mgr.SealLegacyDurableWrite(); err != nil {
			return 0, MapError(&collections.CommitAmbiguousError{Operation: "COPY", Err: err})
		}
	}
	return rowsInserted, nil
}
