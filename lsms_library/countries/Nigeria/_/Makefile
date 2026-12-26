
rounds := $(shell ls -d ../2*-*)

source = $(shell find $(rounds) -name "*.py")
parquet := $(source:.py=.parquet)

COUNTRY := $(shell basename "$$(cd .. && pwd)")
LSMS_DATA_ROOT ?= $(if $(LSMS_DATA_DIR),$(LSMS_DATA_DIR),$(if $(XDG_DATA_HOME),$(XDG_DATA_HOME),$(HOME)/.local/share)/lsms_library)
VAR_DIR ?= $(LSMS_DATA_ROOT)/$(COUNTRY)/var

var = $(VAR_DIR)/food_acquired.parquet $(VAR_DIR)/food_expenditures.parquet $(VAR_DIR)/food_quantities.parquet \
	  $(VAR_DIR)/household_roster.parquet \
	  $(VAR_DIR)/interview_date.parquet

all: $(var)

# panel_ids.json / updated_ids.json are REVIEWED SOURCES, committed to the
# config tree -- NOT build products (GH #914, #894).  They deliberately carry
# no rule.  A rule here fires whenever panel_ids.py happens to be the newer
# file, and on a pip install which of the two is newer is decided by the
# millisecond the wheel was unpacked (measured on the real 0.13.0 wheel).  The
# recipe then writes into site-packages, which on any shared install is not
# writable by the user running the code -- PermissionError from three layers
# inside a `make` subprocess.  Regenerating the crosswalk is a deliberate
# maintainer action, reviewed as a diff to the committed JSON:
#
#     make panel-ids
#
# panel_ids.py reads each round's own cover and interview status (GH #1264).
.PHONY: panel-ids
panel-ids:
	python panel_ids.py

food_acquired = $(shell find $(rounds) -name food_acquired.py)
food_acquired_parquet := $(food_acquired:.py=.parquet)

$(VAR_DIR)/food_acquired.parquet: food_acquired.py $(food_acquired_parquet)
	python food_acquired.py

../2010-11/_/food_acquired.parquet: ../2010-11/_/food_acquired.py
	(cd ../2010-11/_; python food_acquired.py)

../2012-13/_/food_acquired.parquet: ../2012-13/_/food_acquired.py
	(cd ../2012-13/_; python food_acquired.py)

../2015-16/_/food_acquired.parquet: ../2015-16/_/food_acquired.py
	(cd ../2015-16/_; python food_acquired.py)

../2018-19/_/food_acquired.parquet: ../2018-19/_/food_acquired.py
	(cd ../2018-19/_; python food_acquired.py)

../2023-24/_/food_acquired.parquet: ../2023-24/_/food_acquired.py
	(cd ../2023-24/_; python food_acquired.py)

# GH #1840: the opt-in source view has one physical W4 producer for both
# logical visits. Wave still requests the legacy in-tree target spelling.
$(LSMS_DATA_ROOT)/$(COUNTRY)/2018-19/_/food_own_gift_7d.parquet: ../2018-19/_/food_own_gift_7d.py
	(cd $(<D) && python $(<F))

../2018-19/_/food_own_gift_7d.parquet: $(LSMS_DATA_ROOT)/$(COUNTRY)/2018-19/_/food_own_gift_7d.parquet
	@:

food_expenditures = $(shell find $(rounds) -name food_expenditures.py)
food_expenditures_parquet := $(food_expenditures:.py=.parquet)

$(VAR_DIR)/food_expenditures.parquet: food_expenditures.py $(food_expenditures_parquet)
	python food_expenditures.py

../2010-11/_/food_expenditures.parquet:
	(cd ../2010-11/_; python food_expenditures.py)

../2012-13/_/food_expenditures.parquet:
	(cd ../2012-13/_; python food_expenditures.py)

../2015-16/_/food_expenditures.parquet:
	(cd ../2015-16/_; python food_expenditures.py)

../2018-19/_/food_expenditures.parquet:
	(cd ../2018-19/_; python food_expenditures.py)

nonfood_expenditures = $(shell find $(rounds) -name nonfood_expenditures.py)
nonfood_expenditures_parquet := $(nonfood_expenditures:.py=.parquet)

$(VAR_DIR)/nonfood_expenditures.parquet: nonfood_expenditures.py $(nonfood_expenditures_parquet)
	python nonfood_expenditures.py

../2010-11/_/nonfood_expenditures.parquet: ../2010-11/_/nonfood_expenditures.py
	(cd ../2010-11/_; python nonfood_expenditures.py)

../2012-13/_/nonfood_expenditures.parquet: ../2012-13/_/nonfood_expenditures.py
	(cd ../2012-13/_; python nonfood_expenditures.py)

../2015-16/_/nonfood_expenditures.parquet: ../2015-16/_/nonfood_expenditures.py
	(cd ../2015-16/_; python nonfood_expenditures.py)

../2018-19/_/nonfood_expenditures.parquet: ../2018-19/_/nonfood_expenditures.py
	(cd ../2018-19/_; python nonfood_expenditures.py)

../2023-24/_/nonfood_expenditures.parquet: ../2023-24/_/nonfood_expenditures.py
	(cd ../2023-24/_; python nonfood_expenditures.py)


household_roster = $(shell find $(rounds) -name household_roster.py)
household_roster_parquet := $(household_roster:.py=.parquet)

$(VAR_DIR)/household_roster.parquet: household_roster.py $(household_roster_parquet)
	python household_roster.py

../2010-11/_/household_roster.parquet: ../2010-11/_/household_roster.py
	(cd ../2010-11/_ && python household_roster.py)

../2012-13/_/household_roster.parquet: ../2012-13/_/household_roster.py
	(cd ../2012-13/_ && python household_roster.py)

../2015-16/_/household_roster.parquet: ../2015-16/_/household_roster.py
	(cd ../2015-16/_ && python household_roster.py)

../2018-19/_/household_roster.parquet: ../2018-19/_/household_roster.py
	(cd ../2018-19/_ && python household_roster.py)

../2023-24/_/household_roster.parquet: ../2023-24/_/household_roster.py
	(cd ../2023-24/_ && python household_roster.py)

food_quantities = $(shell find $(rounds) -name food_expenditures.py)
food_quantities_parquet := $(food_quantities:.py=.parquet)

$(VAR_DIR)/food_quantities.parquet: food_quantities.py $(food_quantities_parquet)
	python food_quantities.py

../2010-11/_/food_quantities.parquet: ../2010-11/_/food_expenditures.py
	(cd ../2010-11/_; python food_expenditures.py)

../2012-13/_/food_quantities.parquet: ../2012-13/_/food_expenditures.py
	(cd ../2012-13/_; python food_expenditures.py)

../2015-16/_/food_quantities.parquet: ../2015-16/_/food_expenditures.py
	(cd ../2015-16/_; python food_expenditures.py)

../2018-19/_/food_quantities.parquet: ../2018-19/_/food_expenditures.py
	(cd ../2018-19/_; python food_expenditures.py)

../2010-11/_/interview_date.parquet: ../2010-11/_/interview_date.py
	(cd ../2010-11/_; python interview_date.py)

../2012-13/_/interview_date.parquet: ../2012-13/_/interview_date.py
	(cd ../2012-13/_; python interview_date.py)

../2015-16/_/interview_date.parquet: ../2015-16/_/interview_date.py
	(cd ../2015-16/_; python interview_date.py)

../2018-19/_/interview_date.parquet: ../2018-19/_/interview_date.py
	(cd ../2018-19/_; python interview_date.py)

# W5's script writes this managed path; reuse the strict Make parent's
# prepared physical input instead of rebuilding it at a relative target.
interview_date_w5 := $(LSMS_DATA_ROOT)/$(COUNTRY)/2023-24/_/interview_date.parquet
$(interview_date_w5): ../2023-24/_/interview_date.py
	(cd $(<D) && python $(<F))

../2023-24/_/interview_date.parquet: $(interview_date_w5)
	@:

interview_date = $(shell find $(rounds) -name interview_date.py)
# Only the verified private Country transaction passes this Make argument.
# Its Wave preparation already owns the managed files. The ordinary Country
# and relative Wave targets must still run their original recipes.
ifeq ($(origin LSMS_NIGERIA_DATE_PRIVATE_MAKE):$(LSMS_NIGERIA_DATE_PRIVATE_MAKE),command line:1)
interview_date_parquet := $(patsubst ../%/_/interview_date.py,$(LSMS_DATA_ROOT)/$(COUNTRY)/%/_/interview_date.parquet,$(interview_date))
$(filter-out $(interview_date_w5),$(interview_date_parquet)): $(LSMS_DATA_ROOT)/$(COUNTRY)/%/_/interview_date.parquet: ../%/_/interview_date.py
	(cd $(<D); python $(<F))
else
interview_date_parquet := $(patsubst ../2023-24/_/interview_date.parquet,$(interview_date_w5),$(interview_date:.py=.parquet))
endif

$(VAR_DIR)/interview_date.parquet: interview_date.py $(interview_date_parquet)
	python interview_date.py

housing = $(shell find $(rounds) -name housing.py)
housing_parquet := $(housing:.py=.parquet)

$(VAR_DIR)/housing.parquet: housing.py $(housing_parquet)
	python housing.py

# plot_features (GH #167).  The framework's grab_data calls
# `make ../<wave>/_/plot_features.parquet` from this `_/` dir; the
# pattern rule runs the wave script.  The VAR_DIR rule mirrors the
# household_roster country-level convention above.
plot_features = $(shell find $(rounds) -name plot_features.py)
# PP/PH share physical scripts. Make must name the actual redirected outputs,
# so country assembly reuses the strictly prepared managed wave prerequisites.
plot_features_parquet := $(patsubst ../%/_/plot_features.py,$(LSMS_DATA_ROOT)/$(COUNTRY)/%/_/plot_features.parquet,$(plot_features))

$(LSMS_DATA_ROOT)/$(COUNTRY)/%/_/plot_features.parquet: ../%/_/plot_features.py
	(cd $(<D) && python $(<F))

# Preserve the legacy target spelling as an alias, with one managed producer.
../%/_/plot_features.parquet: $(LSMS_DATA_ROOT)/$(COUNTRY)/%/_/plot_features.parquet
	@:

$(VAR_DIR)/plot_features.parquet: plot_features.py $(plot_features_parquet)
	python plot_features.py

# sample / cluster_features (GH #1120 D1).  Each wave script reads BOTH of its
# folder's cover pages -- the post-planting cover for the PP quarter, the
# post-harvest cover for the PH quarter -- and writes one wave parquet holding
# both rounds; the framework keeps the requested round.  No country-level
# rule: the framework concatenates the waves.
../%/_/sample.parquet: ../%/_/sample.py
	(cd $(@D) && python sample.py)

../%/_/cluster_features.parquet: ../%/_/cluster_features.py
	(cd $(@D) && python cluster_features.py)

# food_coping (#332, Family B).  Post-planting GHS section-9 coping
# day-count battery (W1-W3).  The framework's grab_data calls
# `make ../<wave>/_/food_coping.parquet` from this `_/` dir for each
# wired wave; the pattern rule runs the wave script.  The VAR_DIR rule
# concatenates them (mirrors plot_features above).
food_coping = $(shell find $(rounds) -name food_coping.py)
food_coping_parquet := $(food_coping:.py=.parquet)

../%/_/food_coping.parquet: ../%/_/food_coping.py
	(cd $(@D) && python food_coping.py)

$(VAR_DIR)/food_coping.parquet: food_coping.py $(food_coping_parquet)
	python food_coping.py

# individual_education (GHS section 2, post-harvest only).  The
# framework's grab_data calls `make ../<wave>/_/individual_education.parquet`
# from this `_/` dir; the pattern rule runs the wave script.
../%/_/individual_education.parquet: ../%/_/individual_education.py
	(cd $(@D) && python individual_education.py)

# anthropometry (GAP 5).  Single country-level script reads each wave's
# post-harvest anthropometry section (sect4a/sect4b_harvest) + roster
# (sect1_harvest, for Sex/Age) and concatenates to var/anthropometry.parquet.
$(VAR_DIR)/anthropometry.parquet: anthropometry.py
	python anthropometry.py

# community_prices (GAP C).  Wave-level scripts read each year folder's
# post-harvest community price module (Section C8, sectc8_harvest*) and,
# through pp_community_prices.py, its post-planting one (Section C2,
# sectc2_planting*; GH #587), and write a wave parquet holding both rounds
# at their own quarters (PH and PP); the country-level concatenator
# joins them to var/community_prices.parquet.  The wave-level split routes
# the build through the framework's wave path, preserving the (t, v, j, u)
# grain (the country-only fallback applies map_index(), which swaps a
# j-without-i index level to i and collapses the table).
community_prices = $(shell find $(rounds) -name community_prices.py)
community_prices_parquet := $(community_prices:.py=.parquet)

../%/_/community_prices.parquet: ../%/_/community_prices.py
	(cd $(@D) && python community_prices.py)

$(VAR_DIR)/community_prices.parquet: community_prices.py $(community_prices_parquet)
	python community_prices.py

../2010-11/_/housing.parquet: ../2010-11/_/housing.py
	(cd ../2010-11/_ && python housing.py)

../2012-13/_/housing.parquet: ../2012-13/_/housing.py
	(cd ../2012-13/_ && python housing.py)

../2015-16/_/housing.parquet: ../2015-16/_/housing.py
	(cd ../2015-16/_ && python housing.py)

../2018-19/_/housing.parquet: ../2018-19/_/housing.py
	(cd ../2018-19/_ && python housing.py)

../2023-24/_/housing.parquet: ../2023-24/_/housing.py
	(cd ../2023-24/_ && python housing.py)
