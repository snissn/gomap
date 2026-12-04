CREATE FUNCTION treedb_ipc_handler() RETURNS fdw_handler
AS 'MODULE_PATHNAME' LANGUAGE C STRICT;
CREATE FUNCTION treedb_ipc_validator(text[], oid) RETURNS void
AS 'MODULE_PATHNAME' LANGUAGE C STRICT;
CREATE FOREIGN DATA WRAPPER treedb_ipc HANDLER treedb_ipc_handler VALIDATOR treedb_ipc_validator;
CREATE FUNCTION treedb_ipc_probe(int,int) RETURNS text AS 'MODULE_PATHNAME' LANGUAGE C STRICT;
REVOKE ALL ON FUNCTION treedb_ipc_probe(int,int) FROM PUBLIC;
