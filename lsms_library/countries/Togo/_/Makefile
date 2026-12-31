# Togo's country Makefile (GH #2748, modelled on Benin/_/Makefile, GH #1705).
#
# The panel crosswalk is regenerated only by a deliberate maintainer target,
# `make panel-ids`, as in every other panel country (CLAUDE.md, "The crosswalk
# is a committed SOURCE").  Because this Makefile exists, Wave.grab_data builds
# every `materialize: make` wave script by `make -s ../<wave>/_/<table>.parquet`,
# so every Togo wave script has an explicit pattern rule below.  Each recipe
# runs `(cd $(@D) && python <table>.py)` and writes under data_root() via
# `to_parquet`.

rounds := $(shell ls -d ../[12]*)

COUNTRY := $(shell basename "$$(cd .. && pwd)")
LSMS_DATA_ROOT ?= $(if $(LSMS_DATA_DIR),$(LSMS_DATA_DIR),$(if $(XDG_DATA_HOME),$(XDG_DATA_HOME),$(HOME)/.local/share)/lsms_library)
VAR_DIR ?= $(LSMS_DATA_ROOT)/$(COUNTRY)/var

# The wave-level script tables (materialize: make in data_scheme.yml).
tables := community_prices crop_production livestock nonfood_expenditures \
          people_last7days plot_features plot_inputs plot_labor
wave_scripts := $(foreach t,$(tables),$(wildcard $(addsuffix /_/$(t).py,$(rounds))))

all: $(wave_scripts:.py=.parquet)

# panel_ids.json / updated_ids.json are REVIEWED SOURCES, committed to the
# config tree -- NOT build products (GH #914, #894).  They deliberately carry
# no rule, and `clean` does not touch them.  Regenerating the crosswalk is a
# deliberate maintainer action, reviewed as a diff to the committed JSON:
#
#     make panel-ids
#
.PHONY: all panel-ids clean
panel-ids:
	python panel_ids.py

../%/_/community_prices.parquet: ../%/_/community_prices.py
	(cd $(@D) && python community_prices.py)

../%/_/crop_production.parquet: ../%/_/crop_production.py
	(cd $(@D) && python crop_production.py)

../%/_/livestock.parquet: ../%/_/livestock.py
	(cd $(@D) && python livestock.py)

../%/_/nonfood_expenditures.parquet: ../%/_/nonfood_expenditures.py
	(cd $(@D) && python nonfood_expenditures.py)

../%/_/people_last7days.parquet: ../%/_/people_last7days.py
	(cd $(@D) && python people_last7days.py)

../%/_/plot_features.parquet: ../%/_/plot_features.py
	(cd $(@D) && python plot_features.py)

../%/_/plot_inputs.parquet: ../%/_/plot_inputs.py
	(cd $(@D) && python plot_inputs.py)

../%/_/plot_labor.parquet: ../%/_/plot_labor.py
	(cd $(@D) && python plot_labor.py)

# The country-level _/plot_features.py concatenator has no rule: the framework
# runs it directly (try_script).

clean:
	-rm -f $(VAR_DIR)/*.parquet
