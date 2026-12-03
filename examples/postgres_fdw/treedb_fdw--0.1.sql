CREATE FUNCTION treedb_fdw_handler() RETURNS fdw_handler
AS 'MODULE_PATHNAME' LANGUAGE C STRICT;
CREATE FUNCTION treedb_fdw_validator(text[], oid) RETURNS void
AS 'MODULE_PATHNAME' LANGUAGE C STRICT;
CREATE FUNCTION treedb_fdw_ffi_probe(id bigint, payload_bytes integer) RETURNS bytea
AS 'MODULE_PATHNAME' LANGUAGE C STRICT;
REVOKE ALL ON FUNCTION treedb_fdw_ffi_probe(bigint, integer) FROM PUBLIC;
CREATE FOREIGN DATA WRAPPER treedb_fdw HANDLER treedb_fdw_handler VALIDATOR treedb_fdw_validator;
