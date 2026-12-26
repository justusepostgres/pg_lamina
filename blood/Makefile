# The PostgreSQL extension: Blood as a static library, and the C side around it.
PG_CONFIG ?= pg_config
BLOOD ?= blood
DESTDIR ?=
SOURCES := $(shell find src -name '*.blood') package.blood
C := $(wildcard ext/*.c)
CFLAGS ?= -O2 -g
WARNINGS := -Wall -Wextra -Wno-unused-parameter -Wno-sign-compare -Wdeclaration-after-statement -Wshadow=compatible-local
INCLUDES = -Ibuild -Iext -I$(shell $(PG_CONFIG) --includedir-server)

all: build/pg_lamina.so

build/liblamina.a: $(SOURCES)
	@mkdir -p build
	$(BLOOD) build lamina.pg --emit staticlib --emit-header build/lamina.h -o $@ --release

# Only what PostgreSQL looks up is visible outside.
build/pg_lamina.so: build/liblamina.a $(C) ext/bridge.h
	$(CC) $(CFLAGS) $(WARNINGS) -fPIC -shared -fvisibility=hidden $(INCLUDES) $(C) build/liblamina.a -lpthread -lm -ldl -Wl,--exclude-libs,ALL -Wl,-Bsymbolic -o $@

install: all
	install -d $(DESTDIR)$(shell $(PG_CONFIG) --pkglibdir) $(DESTDIR)$(shell $(PG_CONFIG) --sharedir)/extension
	install -m 755 build/pg_lamina.so $(DESTDIR)$(shell $(PG_CONFIG) --pkglibdir)/
	install -m 644 ext/pg_lamina.control ext/sql/*.sql $(DESTDIR)$(shell $(PG_CONFIG) --sharedir)/extension/

clean:
	rm -rf build/liblamina.a build/lamina.h build/pg_lamina.so

.PHONY: all install clean
