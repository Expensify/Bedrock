# Set the optimization level from the environment, or default to -O2.
ifndef BEDROCK_OPTIM_COMPILE_FLAG
	BEDROCK_OPTIM_COMPILE_FLAG = -O2
endif

# Pull some variables from the git repo itself. Note that this means this build does not work if Bedrock isn't
# contained in a git repo.
GIT_REVISION := -DGIT_REVISION=$(shell git rev-parse HEAD | grep -o '^.\{10\}')
PROJECT := $(shell git rev-parse --show-toplevel)

# Set our include paths. We need this for the pre-processor to use to generate dependencies.
INCLUDE = -I$(PROJECT) -I$(PROJECT)/mbedtls/include -isystem $(PROJECT)/externalLib/rapidjson/include

# Set our standard C++ compiler flags
CXXFLAGS = -g -std=c++20 -fPIC -DSQLITE_ENABLE_NORMALIZE $(BEDROCK_OPTIM_COMPILE_FLAG) -Wall -Werror -Wformat-security -Wno-unqualified-std-cast-call -Wno-error=deprecated-declarations $(INCLUDE)

# Amalgamation flags
AMALGAMATION_FLAGS = -Wno-unused-but-set-variable -DSQLITE_ENABLE_FTS5 -DSQLITE_ENABLE_STAT4 -DSQLITE_ENABLE_JSON1 -DSQLITE_ENABLE_SESSION -DSQLITE_ENABLE_PREUPDATE_HOOK -DSQLITE_ENABLE_UPDATE_DELETE_LIMIT -DSQLITE_ENABLE_NOOP_UPDATE -DSQLITE_MUTEX_ALERT_MILLISECONDS=20 -DHAVE_USLEEP=1 -DSQLITE_MAX_MMAP_SIZE=17592186044416ull -DSQLITE_SHARED_MAPPING -DSQLITE_ENABLE_NORMALIZE -DSQLITE_MAX_PAGE_COUNT=4294967294 -DSQLITE_DISABLE_PAGECACHE_OVERFLOW_STATS -DSQLITE_DEFAULT_CACHE_SIZE=-51200 -DSQLITE_MAX_FUNCTION_ARG=32767 -DSQLITE_DEFAULT_WAL_SYNCHRONOUS=0 -DSQLITE_ENABLE_WAL_BIGHASH -DSQLITE_ENABLE_WAL2NOCKSUM -DSQLITE_ENABLE_COLUMN_METADATA -DSQLITE_ENABLE_PERCENTILE -DHAVE_BACKTRACE

# All our intermediate, dependency, object, etc files get hidden in here.
INTERMEDIATEDIR = .build

# We use the same library paths and required libraries for all binaries.
LIBPATHS =-L$(PROJECT) -Lmbedtls/library
LIBRARIES =-Wl,--exclude-libs,libjson.a -Wl,--start-group -lbedrock -lstuff -ljson -Wl,--end-group -ldl -lpcre2-8 -lpthread -lmbedtls -lmbedx509 -lmbedcrypto -lssl -lcrypto -lz -lzstd -lm

# These targets aren't actual files.
.PHONY: all test clustertest clean testplugin checkjsonsymbols compile_commands _compile_commands

# This sets our default by being the first target, and also sets `all` in case someone types `make all`.
all: bedrock bedrock-test-port-server test clustertest checkjsonsymbols
test: test/test
clustertest: test/clustertest/clustertest testplugin
testplugin: test/clustertest/testplugin/testplugin.so

clean:
	rm -rf $(INTERMEDIATEDIR)
	rm -rf libstuff.a
	rm -rf libjson.a
	rm -rf libbedrock.a
	rm -rf bedrock
	rm -rf bedrock-test-port-server
	rm -rf test/test
	rm -rf test/clustertest/clustertest
	rm -rf test/clustertest/testplugin/testplugin.so
	# The following two lines are unused but will remove old files that are no longer needed.
	rm -rf libstuff/libstuff.d
	rm -rf libstuff/libstuff.h.gch
	# If we've never run `make`, `mbedtls/Makefile` does not exist. Add a `test
	# -f` check and `|| true` so it doesn't cause `make clean` to exit nonzero
	(test -f mbedtls/Makefile && cd mbedtls && $(MAKE) clean) || true

# Rule to build mbedtls.
mbedtls/library/libmbedcrypto.a mbedtls/library/libmbedtls.a mbedtls/library/libmbedx509.a:
	# Fully reinitialize mbedtls submodule including nested submodules.
	git submodule sync
	git submodule update --init --recursive

	# Build mbedtls (skip tests).
	cd mbedtls && $(MAKE) lib

# We select all of the cpp files (and manually add sqlite3.c and qrf.c) that will be in libstuff.
# We then transform those file names into a list of object file name and dependency file names.
STUFFCPP = $(shell find libstuff -name '*.cpp' -not -path 'libstuff/JSON/*') libstuff/JSON/Metrics.cpp
STUFFOBJ = $(STUFFCPP:%.cpp=$(INTERMEDIATEDIR)/%.o) $(INTERMEDIATEDIR)/libstuff/qrf.o $(INTERMEDIATEDIR)/libstuff/sqlite3.o
STUFFDEP = $(STUFFCPP:%.cpp=$(INTERMEDIATEDIR)/%.d)
# Link this object directly into bedrock so dynamically loaded applications can resolve the metrics hook.
JSONMETRICSOBJ = $(INTERMEDIATEDIR)/libstuff/JSON/Metrics.o

# Keep the JSON implementation in a separate archive so embedding applications can provide their own JSON symbols during migration.
JSONCPP = $(shell find libstuff/JSON -name '*.cpp' -not -name 'Metrics.cpp')
JSONOBJ = $(JSONCPP:%.cpp=$(INTERMEDIATEDIR)/%.o)
JSONDEP = $(JSONCPP:%.cpp=$(INTERMEDIATEDIR)/%.d)

# The same for libbedrock.
LIBBEDROCKCPP = $(shell find * -name '*.cpp' -not -name main.cpp -not -path 'test*' -not -path 'libstuff*' -not -path 'benchmarks*')
LIBBEDROCKOBJ = $(LIBBEDROCKCPP:%.cpp=$(INTERMEDIATEDIR)/%.o)
LIBBEDROCKDEP = $(LIBBEDROCKCPP:%.cpp=$(INTERMEDIATEDIR)/%.d)

# And the same for the main binary (which is just adding main.cpp)
BEDROCKCPP = main.cpp
BEDROCKOBJ = $(BEDROCKCPP:%.cpp=$(INTERMEDIATEDIR)/%.o)
BEDROCKDEP = $(BEDROCKCPP:%.cpp=$(INTERMEDIATEDIR)/%.d)

# And the same for our tests. Exclude benchmarks from the unit test binary.
TESTCPP = $(shell find test -name '*.cpp' -not -path 'test/clustertest*' -not -path 'test/benchmarks*' -not -path 'test/portserver*')
TESTOBJ = $(TESTCPP:%.cpp=$(INTERMEDIATEDIR)/%.o)
TESTDEP = $(TESTCPP:%.cpp=$(INTERMEDIATEDIR)/%.d)

# And the same for the cluster tests (manually adding one file from `test`). Exclude benchmarks too.
CLUSTERTESTCPP = $(shell find test -name '*.cpp' -not -path 'test/tests*' -not -path 'test/benchmarks*' -not -path 'test/portserver*' -not -path "test/main.cpp")
CLUSTERTESTCPP += test/tests/jobs/JobTestHelper.cpp
CLUSTERTESTOBJ = $(CLUSTERTESTCPP:%.cpp=$(INTERMEDIATEDIR)/%.o)
CLUSTERTESTDEP = $(CLUSTERTESTCPP:%.cpp=$(INTERMEDIATEDIR)/%.d)

$(TESTOBJ) $(TESTDEP) $(CLUSTERTESTOBJ) $(CLUSTERTESTDEP): CXXFLAGS += -DTPUNITPP_ENABLE_NCURSES_OUTPUT

# And the same for the test plugin.
TESTPLUGINCPP = test/clustertest/testplugin/TestPlugin.cpp test/clustertest/testplugin/ExternPointer.cpp
TESTPLUGINOBJ = $(TESTPLUGINCPP:%.cpp=$(INTERMEDIATEDIR)/%.o)
TESTPLUGINTDEP = $(TESTPLUGINCPP:%.cpp=$(INTERMEDIATEDIR)/%.d)


# Rules to build our three static libraries.
libstuff.a: $(STUFFOBJ)
	ar crv $@ $(STUFFOBJ)
libjson.a: $(JSONOBJ)
	ar crv $@ $(JSONOBJ)
libbedrock.a: $(LIBBEDROCKOBJ)
	ar crv $@ $(LIBBEDROCKOBJ)

# The prerequisites for all binaries are the same. We only include one of the mbedtls libs to avoid building three
# times in parallel if it's out of date.
BINPREREQS = libbedrock.a libstuff.a libjson.a mbedtls/library/libmbedcrypto.a

# All of our binaries build in the same way.
bedrock: $(BEDROCKOBJ) $(JSONMETRICSOBJ) $(BINPREREQS) | bedrock-test-port-server
	$(CXX) -o $@ $(BEDROCKOBJ) $(JSONMETRICSOBJ) $(LIBPATHS) -rdynamic $(LIBRARIES)
bedrock-test-port-server: $(INTERMEDIATEDIR)/test/portserver/main.o $(INTERMEDIATEDIR)/test/portserver/PortServer.o
	$(CXX) -o $@ $^ -lpthread
test/test: $(TESTOBJ) $(BINPREREQS) bedrock-test-port-server
	$(CXX) -o $@ $(TESTOBJ) $(LIBPATHS) -rdynamic $(LIBRARIES) -lncursesw
test/clustertest/clustertest: $(CLUSTERTESTOBJ) $(BINPREREQS) bedrock-test-port-server
	$(CXX) -o $@ $(CLUSTERTESTOBJ) $(LIBPATHS) -rdynamic $(LIBRARIES) -lncursesw

checkjsonsymbols: bedrock
	@symbols="$$(nm -D --defined-only bedrock | c++filt | grep -E ' [TDBR] JSON::' || true)"; \
	if ! printf '%s\n' "$$symbols" | grep -q ' JSON::setMetricsObserver('; then \
		echo 'JSON::setMetricsObserver is not exported from bedrock'; \
		exit 1; \
	fi; \
	if ! printf '%s\n' "$$symbols" | grep -q ' JSON::reportMetrics('; then \
		echo 'JSON::reportMetrics is not exported from bedrock'; \
		exit 1; \
	fi; \
	if [ "$$(printf '%s\n' "$$symbols" | sed '/^$$/d' | wc -l)" -ne 2 ]; then \
		echo 'Unexpected strong JSON symbols exported from bedrock:'; \
		printf '%s\n' "$$symbols"; \
		exit 1; \
	fi

# Benchmarks binary (separate from unit tests) under top-level benchmarks/
BENCHCPP = $(shell find benchmarks -name '*.cpp') test/lib/tpunit++.cpp
BENCHOBJ = $(BENCHCPP:%.cpp=$(INTERMEDIATEDIR)/%.o)
BENCHDEP = $(BENCHCPP:%.cpp=$(INTERMEDIATEDIR)/%.d)
bench: $(BENCHOBJ) $(BINPREREQS)
	$(CXX) -o benchmarks/bench $(BENCHOBJ) $(LIBPATHS) -rdynamic $(LIBRARIES)

# Enumerate the editor's complete source set without building objects or dependencies.
COMPILE_COMMANDS_OBJECTS = $(sort $(STUFFOBJ) $(JSONOBJ) $(LIBBEDROCKOBJ) $(BEDROCKOBJ) $(TESTOBJ) $(CLUSTERTESTOBJ) $(TESTPLUGINOBJ) $(BENCHOBJ) $(INTERMEDIATEDIR)/test/portserver/main.o $(INTERMEDIATEDIR)/test/portserver/PortServer.o)
COMPILE_COMMANDS_MAKE = $(MAKE)
compile_commands:
	@python3 generate_compile_commands.py "$(COMPILE_COMMANDS_MAKE)"

ifeq ($(COMPILATION_DATABASE),1)
_compile_commands: $(COMPILE_COMMANDS_OBJECTS)
$(INTERMEDIATEDIR):
else
CPP_BUILD_PREREQUISITES = mbedtls/library/libmbedcrypto.a
endif

# The rule to build TestPlugin
test/clustertest/testplugin/testplugin.so : $(TESTPLUGINOBJ) $(TESTPLUGINCPP) $(TESTPLUGINTDEP) $(BINPREREQS)
	$(CXX) $(CXXFLAGS) $(INCLUDE) $(TESTPLUGINOBJ) $(LIBPATHS) -shared -o $@

# All of the following files (BedrockServer, main, MySQL) require GIT_REVISION so we will pass that variable into the compiler for these.
$(INTERMEDIATEDIR)/BedrockServer.d $(INTERMEDIATEDIR)/BedrockServer.o: BedrockServer.cpp
	$(CXX) $(CXXFLAGS) -MMD -MF $(INTERMEDIATEDIR)/BedrockServer.d -MT $(INTERMEDIATEDIR)/BedrockServer.o $(GIT_REVISION) -o $(INTERMEDIATEDIR)/BedrockServer.o -c BedrockServer.cpp

$(INTERMEDIATEDIR)/main.d $(INTERMEDIATEDIR)/main.o: main.cpp | $(INTERMEDIATEDIR)
	$(CXX) $(CXXFLAGS) -MMD -MF $(INTERMEDIATEDIR)/main.d -MT $(INTERMEDIATEDIR)/main.o $(GIT_REVISION) -o $(INTERMEDIATEDIR)/main.o -c main.cpp

$(INTERMEDIATEDIR)/plugins/MySQL.d $(INTERMEDIATEDIR)/plugins/MySQL.o: plugins/MySQL.cpp
	@mkdir -p $(dir $@)
	$(CXX) $(CXXFLAGS) -MMD -MF $(INTERMEDIATEDIR)/plugins/MySQL.d -MT $(INTERMEDIATEDIR)/plugins/MySQL.o $(GIT_REVISION) -o $(INTERMEDIATEDIR)/plugins/MySQL.o -c plugins/MySQL.cpp

# This builds both the dependencies and the object file from the cpp.
# We include one of the mbedtls files as a dependency because building it will cause our header files to get created,
# which many of our cpp files will reference.
$(INTERMEDIATEDIR)/%.d $(INTERMEDIATEDIR)/%.o: %.cpp | $(CPP_BUILD_PREREQUISITES)
	@mkdir -p $(dir $@)
	$(CXX) $(CXXFLAGS) -MMD -MF $(INTERMEDIATEDIR)/$*.d -MT $(INTERMEDIATEDIR)/$*.o -o $(INTERMEDIATEDIR)/$*.o -c $<

# Build c files. This is just for sqlite, so we don't bother with dependencies for it.
# SQLITE_MAX_MMAP_SIZE is set to 16TB.
$(INTERMEDIATEDIR)/%.o: %.c
	@mkdir -p $(dir $@)
	$(CC) -g $(BEDROCK_OPTIM_COMPILE_FLAG) -fPIC $(AMALGAMATION_FLAGS) -std=gnu23 -o $@ -c $<

# Bring in dependency files for the requested targets. Missing included dependency files are rebuilt along with their
# object files, so including test dependencies in a production-only build unnecessarily compiles the tests.
REQUESTED_GOALS := $(if $(strip $(MAKECMDGOALS)),$(MAKECMDGOALS),all)
DEPS_TO_INCLUDE := $(LIBBEDROCKDEP) $(STUFFDEP) $(JSONDEP) $(BEDROCKDEP)
DEPS_TO_INCLUDE += $(patsubst %.o,%.d,$(filter $(INTERMEDIATEDIR)/%.o,$(REQUESTED_GOALS)))

ifneq ($(filter all test test/test,$(REQUESTED_GOALS)),)
DEPS_TO_INCLUDE += $(TESTDEP)
endif
ifneq ($(filter all clustertest test/clustertest/clustertest,$(REQUESTED_GOALS)),)
DEPS_TO_INCLUDE += $(CLUSTERTESTDEP)
endif
ifneq ($(filter all bedrock test test/test clustertest test/clustertest/clustertest bedrock-test-port-server,$(REQUESTED_GOALS)),)
DEPS_TO_INCLUDE += $(INTERMEDIATEDIR)/test/portserver/main.d $(INTERMEDIATEDIR)/test/portserver/PortServer.d
endif
ifneq ($(filter all clustertest testplugin test/clustertest/testplugin/testplugin.so,$(REQUESTED_GOALS)),)
DEPS_TO_INCLUDE += $(TESTPLUGINTDEP)
endif
ifneq ($(filter bench,$(REQUESTED_GOALS)),)
DEPS_TO_INCLUDE += $(BENCHDEP)
endif

ifneq ($(COMPILATION_DATABASE),1)
ifeq ($(filter clean,$(REQUESTED_GOALS)),)
# Update metadata even for no-op builds, before an included dependency file can trigger compilation.
# Avoid changing query/touch/dry-run behavior or making those modes write metadata.
MAKE_RUN_FLAGS := $(filter-out --% %=%,$(firstword $(MAKEFLAGS)))
ifeq ($(strip $(foreach flag,n q t,$(findstring $(flag),$(MAKE_RUN_FLAGS)))),)
$(COMPILE_COMMANDS_OBJECTS) $(COMPILE_COMMANDS_OBJECTS:%.o=%.d) all bedrock bedrock-test-port-server test test/test clustertest test/clustertest/clustertest testplugin test/clustertest/testplugin/testplugin.so bench libstuff.a libjson.a libbedrock.a: | compile_commands
endif
ifneq ($(filter-out compile_commands,$(REQUESTED_GOALS)),)
-include $(sort $(DEPS_TO_INCLUDE))
endif
endif
endif
