POETRY = poetry

# The venv no longer carries an editable install of this project (GH #957):
# `lsms_library.pth` named ONE checkout -- the shared mirror -- so every
# `python <script>.py` and every console script silently imported that
# checkout no matter which tree the caller was working in.  With it gone,
# the caller must say which checkout to import, and `export` here does it
# once for every recipe rather than at ten call sites.
#
# It has to be an export, not a per-recipe prefix, because BOTH invocation
# styles below lose the repo without it:
#   - `poetry run pytest ...`         console script -> sys.path[0] is <venv>/bin
#   - `poetry run python bench/x.py`  script run     -> sys.path[0] is bench/
# Neither puts cwd on sys.path.  bench/matrix.py and scripts/gen_data_method_docs.py
# carry their own sys.path shims; bench/build_feature.py, bench/feature_audit/scan.py
# and scripts/api_surface_audit.py do not.
#
# Prepend, never overwrite: a caller may have set PYTHONPATH deliberately.
# $(CURDIR) is the WORKING directory, not this file's directory, so
# `make -f <repo>/Makefile` from elsewhere would export a PYTHONPATH
# naming a tree with no lsms_library in it -- or a different checkout
# that has one. GNU Make appends this file to MAKEFILE_LIST after
# any inherited MAKEFILES. Capture it now, before reading other files.
REPO_ROOT := $(abspath $(dir $(lastword $(MAKEFILE_LIST))))
export PYTHONPATH := $(REPO_ROOT)$(if $(PYTHONPATH),:$(PYTHONPATH),)

# Pytest worker count.
#
# Prefer $SLURM_CPUS_ON_NODE if set: it's the Slurm-authoritative,
# cgroup-correct count of cores actually allocated to this job.
# Otherwise use `nproc`, which is cgroup-aware on modern Linux.
# Both beat xdist's `-n auto`, which calls `os.cpu_count()` — that
# reads /sys/devices/system/cpu/ and reports the **physical node**
# count regardless of any cgroup affinity restriction.  On a 56-core
# node where Slurm gave us 8 logical CPUs, `os.cpu_count()` still
# returns 56, and `pytest -n auto` would oversubscribe by 7×.
PYTEST_WORKERS ?= $(or $(SLURM_CPUS_ON_NODE),$(shell nproc 2>/dev/null || echo 1))

# Default pytest args: run in parallel (requires pytest-xdist, in the
# test-group dependencies) and group tests from the same file into a
# single worker so file-scoped caches (e.g. test_sample.py's
# _sample_cache) and `make` invocations (test_uganda_tables.py) don't
# race across workers.
#
# Override via env or command-line to fall back to serial:
#   make test PYTEST_ARGS=""
#   make release v=0.6.0 PYTEST_ARGS="--tb=short"
#   make test PYTEST_WORKERS=4
PYTEST_ARGS ?= -n $(PYTEST_WORKERS) --dist=loadfile

# A make launched by pytest is a new build (#2010). Inherited flags and
# overrides change which sources the library can verify, and MAKELEVEL adds
# directory banners. Drop only Make's controls at the pytest boundary so
# project, worker, data and cache settings still reach the test process.
PYTEST_ENV := env -u MAKELEVEL -u MAKEFLAGS -u MFLAGS -u GNUMAKEFLAGS \
                  -u MAKEOVERRIDES -u MAKEFILES -u MAKE_TERMOUT -u MAKE_TERMERR

.PHONY: setup test test-full retest test-ff uganda-invariance build package-snapshot release clean help \
        profile profile-cold profile-cprofile matrix matrix-coverage \
	api-audit sentinel-audit docs-gen docs-check

# Use a stamp file in .make/ rather than .venv/pyvenv.cfg --- Poetry's
# default ``virtualenvs.in-project = false`` puts the venv under
# ``~/.cache/pypoetry/`` so .venv/ never exists in the project root,
# which made the previous ``touch .venv/pyvenv.cfg`` fail (the parent
# directory doesn't exist).  ``--with test`` explicitly installs the
# pytest-xdist / pytest-instafail / pytest-timeout group so a fresh
# clone never trips on ``unrecognized arguments: -n --dist=loadfile``.
#
# ``--no-root`` is required, not cosmetic: without it `poetry install` reinstalls
# this project as an editable root, recreating the `lsms_library.pth`
# that GH #957 removed -- so the next `make test` would silently undo
# that change.  The stamp's `poetry.lock` prerequisite means the rule
# fires whenever the lock moves, which is exactly when it would bite.
setup: .make/setup.stamp

.make/setup.stamp: pyproject.toml poetry.lock
	@mkdir -p $(@D)
	$(POETRY) install --no-root --no-interaction --with test
	@touch $@

test: setup
	$(PYTEST_ENV) $(POETRY) run pytest $(PYTEST_ARGS)

test-full: setup
	$(PYTEST_ENV) $(POETRY) run pytest $(PYTEST_ARGS) --rebuild-caches

# Read-only, strict baseline verification. The operator must supply an owned
# private L2 root; this target deliberately has NO setup/materialization step.
# Example: make uganda-invariance LSMS_DATA_DIR=/private/data
# INVARIANCE_ARGS may add --report /private/uganda-invariance.json.
uganda-invariance:
	@test -n "$(LSMS_DATA_DIR)" || { echo "Set LSMS_DATA_DIR to an explicit private data root" >&2; exit 2; }
	$(POETRY) run python scripts/check_uganda_invariance.py --data-root "$(LSMS_DATA_DIR)" --complete $(INVARIANCE_ARGS)

# Iterative-development test targets.  Both use pytest's cache at
# .pytest_cache/ to remember which tests failed on the previous run.
#
#   retest   — run ONLY last-failed tests, stop on the first failure.
#              Fast feedback loop when fixing a specific failure.
#   test-ff  — run last-failed tests first, then the rest.
#              Verify the fix and keep going.
#
# Both inherit PYTEST_ARGS for worker count + distribution.
retest: setup
	$(PYTEST_ENV) $(POETRY) run pytest $(PYTEST_ARGS) --lf -x

test-ff: setup
	$(PYTEST_ENV) $(POETRY) run pytest $(PYTEST_ARGS) --ff -x

build: setup package-snapshot
	$(POETRY) build
	python3 scripts/check_wheel_snapshot.py dist

# GH #2093: a wheel ships the coverage snapshot as package data.  The package
# copy is generated (git-ignored), so stage it from the committed journal
# immediately before every build; check_wheel_snapshot.py then fails a build
# whose wheel or sdist does not carry exactly these bytes.
package-snapshot:
	cp .coder/coverage/latest.csv lsms_library/coverage_snapshot.csv

# ── Release ───────────────────────────────────────────────
# Usage: make release v=0.8.0
#   1. Validates the tag doesn't already exist
#   2. Runs the test suite in parallel (see PYTEST_ARGS above)
#   3. Creates an annotated git tag (vX.Y.Z)
#   4. Builds the distribution locally as a SANITY check
#
# Publishing to PyPI is NOT done here — it is automated in CI
# (.github/workflows/publish.yml) via Trusted Publishing when a GitHub
# Release is published.  The version is derived from the tag by
# poetry-dynamic-versioning, so no files need editing.  See the
# `release` skill (.claude/skills/release/SKILL.md) for the full flow,
# the release-event gotcha, and the workflow_dispatch fallback.
#
# For a long release test run, prefer a compute node over the login
# node --- the test suite triggers cold country builds that can
# saturate a shared login node for 45+ minutes.
release:
ifndef v
	$(error Usage: make release v=0.8.0)
endif
	@if git rev-parse "v$(v)" >/dev/null 2>&1; then \
		echo "Error: tag v$(v) already exists"; exit 1; \
	fi
	$(PYTEST_ENV) $(POETRY) run pytest $(PYTEST_ARGS)
	git tag -a "v$(v)" -m "Release $(v)"
	@echo ""
	@echo "Tagged v$(v).  No local build: CI builds the sdist+wheel FROM THE TAG"
	@echo "(publish.yml, fetch-depth 0, with a guard that fails on 0.0.0), so a"
	@echo "local dist/ would never be published.  Tagging is the last step here"
	@echo "so a failure cannot leave a tag behind."
	@echo "To publish to PyPI (CI does the upload — no local twine):"
	@echo "  git push origin v$(v)"
	@echo "  gh release create v$(v) --title v$(v) --notes-file docs/releases/v$(v).md"
	@echo "  # if the release event doesn't fire (see release skill):"
	@echo "  gh workflow run publish.yml --ref master -f tag=v$(v)"

# Delegate country-specific targets to the inner Makefile.
# Usage: make country-test country=Uganda
#        make country-build country=Uganda
country-%: setup
	$(MAKE) -C lsms_library $* country=$(country)

# ── Profiling ─────────────────────────────────────────────
# Attribute CPU / I/O cost inside Country.<feature>() calls.  Requires the
# optional 'profile' poetry group: `poetry install --with profile`.
# See .claude/skills/profiling/SKILL.md for recipes and interpretation.
#
# Usage:
#   make profile           country=Niger feature=household_roster  # pyinstrument, whatever cache state
#   make profile-cold      country=Niger feature=household_roster  # force cold (LSMS_NO_CACHE=1)
#   make profile-cprofile  country=Niger feature=food_acquired     # deterministic, view with snakeviz
#
# Output: bench/results/{YYYY-MM-DD}/{Country}-{feature}-phase{3,4}-*.{html,prof}
# and an appended JSON record in bench/results/{YYYY-MM-DD}.jsonl
PROFILE_JSON = bench/results/$(shell date -u +%Y-%m-%d).jsonl

# Guard: fire a parse-time error BEFORE `setup` runs if the user invoked
# a profile target without supplying country=... feature=...
ifneq (,$(filter profile profile-cold profile-cprofile,$(MAKECMDGOALS)))
ifndef country
$(error Usage: make $(firstword $(filter profile profile-cold profile-cprofile,$(MAKECMDGOALS))) country=Niger feature=household_roster)
endif
ifndef feature
$(error Usage: make $(firstword $(filter profile profile-cold profile-cprofile,$(MAKECMDGOALS))) country=Niger feature=household_roster)
endif
endif

profile: setup
	$(POETRY) run python bench/build_feature.py $(country) $(feature) \
	    --profile pyinstrument --json $(PROFILE_JSON)

profile-cold: setup
	LSMS_NO_CACHE=1 $(POETRY) run python bench/build_feature.py $(country) $(feature) \
	    --profile pyinstrument --json $(PROFILE_JSON) --label cold

profile-cprofile: setup
	$(POETRY) run python bench/build_feature.py $(country) $(feature) \
	    --profile cprofile --json $(PROFILE_JSON)

# ---------------------------------------------------------------------------
# Coverage matrix --- country x feature x wave readiness readout.
# Writes a git-tracked snapshot (.coder/coverage/latest.csv) + a self-contained
# HTML readout (bench/results/<date>/matrix.html).  Scope with C=/F=, e.g.
#   make matrix C="Uganda Malawi"          # readiness for two countries
#   make matrix-coverage                   # coverage only, no builds, no auth
matrix: setup
	$(POETRY) run python bench/matrix.py \
	    $(if $(C),--countries $(C)) $(if $(F),--features $(F))

matrix-coverage: setup
	$(POETRY) run python bench/matrix.py --no-readiness \
	    $(if $(C),--countries $(C)) $(if $(F),--features $(F))

# Discoverability of the API surface (see docs/guide/data-methods.md).
#
# api-audit reports two blind spots that no ordinary search finds:
# data-method kwargs missing from the docs (the methods are generated at
# attribute-access time, so mkdocstrings cannot see them), and public
# machinery with no call site (invisible precisely because nothing calls
# it yet).  --strict makes the kwarg half fatal, which is what CI wants.
# NOT `: setup`.  These need the library importable, never a reinstall, and
# `setup` reruns `poetry install` whenever pyproject.toml is newer than
# .make/setup.stamp -- which on a Savio node writes into a READ-ONLY squashfs
# venv (.venv -> /local/jobNNN/venv_img) and hangs.  Cost of learning that:
# one `make api-audit` left running for 12 hours.
api-audit:
	$(POETRY) run python scripts/api_surface_audit.py $(if $(STRICT),--strict)

# Private field counts for the tracked input inventory. Never pull data here.
sentinel-audit:
	@test -n "$(SENTINEL_OUT)" || { echo "Set SENTINEL_OUT to a new private directory"; exit 2; }
	LSMS_SKIP_AUTH=1 $(POETRY) run python -m bench.sentinel_audit.scan --out-dir "$(SENTINEL_OUT)" $(SENTINEL_ARGS)

# Regenerate docs/guide/data-methods.md from the live docstrings.  The page
# is generated so it cannot drift from country.py's doc_parts; commit the
# result.  tests/test_api_discoverability.py fails when it is stale.
docs-gen:
	$(POETRY) run python scripts/gen_data_method_docs.py

# Install the optional docs group with `poetry install --no-root --with docs`.
docs-check: export LSMS_SKIP_AUTH := 1
docs-check:
	$(PYTEST_ENV) $(POETRY) run python -m pytest -q tests/test_api_discoverability.py \
	    tests/test_gh1455_no_cache_reducer.py::test_documented_hashless_cache_reads
	$(POETRY) run python -m mkdocs build --strict

clean:
	rm -rf dist/ build/ *.egg-info
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true

help:
	@echo "Top-level targets:"
	@echo "  uganda-invariance LSMS_DATA_DIR=/private/data  # read-only COMPLETE baseline check"
	@echo "  sentinel-audit SENTINEL_OUT=/private/new-dir  # offline raw input survey"
	@echo "  setup    Install dependencies via Poetry"
	@echo "  test       Run pytest suite (fast tier, uses L2 parquet cache)"
	@echo "  test-full  Run pytest with cold cache (--rebuild-caches: purges L1+L2)"
	@echo "  retest     Re-run only last-failed tests, stop on first failure"
	@echo "  test-ff    Run last-failed first, stop on first failure"
	@echo "  build      Build distribution"
	@echo "  docs-check Verify the generated reference, cache guide, and MkDocs site"
	@echo "  release  Tag & build a release (make release v=0.6.0)"
	@echo "  clean    Remove build artifacts"
	@echo ""
	@echo "Knobs:"
	@echo "  PYTEST_ARGS  Args passed to pytest (default: -n auto --dist=loadfile)"
	@echo "               Set empty to run serially: make test PYTEST_ARGS=\"\""
	@echo ""
	@echo "Country-specific (delegated to lsms_library/Makefile):"
	@echo "  make country-test  country=Uganda"
	@echo "  make country-build country=Uganda"
	@echo ""
	@echo "Or work directly:  make -C lsms_library help"
	@echo ""
	@echo "Coverage matrix (country x feature x wave readiness):"
	@echo "  make matrix                       # full cube (heavy first run; cache-cheap after)"
	@echo "  make matrix C=\"Uganda Malawi\"      # scope to countries (C=) / features (F=)"
	@echo "  make matrix-coverage              # coverage layer only (no builds, no auth)"
	@echo "  Outputs: .coder/coverage/latest.csv (committed) + bench/results/<date>/matrix.html"
	@echo ""
	@echo "Profiling (requires: poetry install --with profile):"
	@echo "  make profile          country=Niger feature=household_roster"
	@echo "  make profile-cold     country=Niger feature=household_roster  # LSMS_NO_CACHE=1"
	@echo "  make profile-cprofile country=Niger feature=food_acquired     # open with snakeviz"
	@echo "  See .claude/skills/profiling/SKILL.md for recipes."
