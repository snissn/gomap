# PGXS builds the C handler; the backend loads Go on first actual access.
EXTENSION = treedb_fdw
MODULE_big = treedb_fdw
OBJS = extension.o scan.o modify.o
DATA = treedb_fdw--0.1.sql
PG_CONFIG ?= pg_config
PG_CPPFLAGS += -I$(CURDIR)/build
SHLIB_LINK += -ldl
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)

.PHONY: bridge
bridge:
	mkdir -p build
	CGO_ENABLED=1 go build -tags postgres_fdw -trimpath -buildvcs=false -buildmode=c-shared -o build/libtreedb_fdw_go.so ./bridge

# Recompile the small C shim after regenerating the cgo ABI header, even when
# a developer only changed exported Go signatures since their last build.
$(OBJS) extension.bc scan.bc modify.bc: bridge
all: bridge
install: install-bridge
install-bridge: bridge
	$(MKDIR_P) '$(DESTDIR)$(pkglibdir)'
	$(INSTALL_SHLIB) build/libtreedb_fdw_go.so '$(DESTDIR)$(pkglibdir)/libtreedb_fdw_go.so'
