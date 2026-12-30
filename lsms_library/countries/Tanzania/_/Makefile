
rounds := $(shell ls -d ../2*-*)

source = $(shell find $(rounds) -name "*.py")
parquet := $(source:.py=.parquet)

COUNTRY := $(shell basename "$$(cd .. && pwd)")
LSMS_DATA_ROOT ?= $(if $(LSMS_DATA_DIR),$(LSMS_DATA_DIR),$(if $(XDG_DATA_HOME),$(XDG_DATA_HOME),$(HOME)/.local/share)/lsms_library)
VAR_DIR ?= $(LSMS_DATA_ROOT)/$(COUNTRY)/var

var = $(VAR_DIR)/shocks.parquet


all: panel_ids.json updated_ids.json $(parquet) $(var)

# panel_ids.json / updated_ids.json are REVIEWED SOURCES, committed to the
# config tree -- NOT build products (GH #914, #894).  They deliberately carry
# no rule.  A rule here fires whenever panel_ids.py happens to be the newer
# file, and on a pip install which of the two is newer is decided by the
# millisecond the wheel was unpacked (measured on the real 0.13.0 wheel: 5 of
# these 9 countries land with the script 1 ms ahead).  The recipe then writes
# into site-packages, which on any shared install is not writable by the user
# running the code -- PermissionError from three layers inside a `make`
# subprocess.  Regenerating the crosswalk is a deliberate maintainer action,
# reviewed as a diff to the committed JSON:
#
#     make panel-ids
#
.PHONY: panel-ids
panel-ids:
	python panel_ids.py

food_acquired = $(shell find $(rounds) -name food_acquired.py)
food_acquired_parquet := $(food_acquired:.py=.parquet)

../%/_/food_acquired.parquet: $(food_acquired)
	(cd $(@D) && python food_acquired.py)

# No country-level rule for $(VAR_DIR)/food_acquired.parquet (GH #836):
# the framework concatenates the canonical (t, i, j, u, s) wave parquets
# built by the rule above (ruling on #788 -- the framework is authoritative).
# The retired _/food_acquired.py could no longer run (it expected the
# pre-canonical (j, t, i) wave index) and was never reached on the default
# backend.

shocks = $(shell find $(rounds) -name shocks.py)
shocks_parquet := $(shocks:.py=.parquet)
# The private Country build has prepared the UPD script and both modern
# YAML waves. Running the relative recipes here overwrites those inputs.
ifeq ($(origin LSMS_TANZANIA_SHOCKS_PRIVATE_MAKE):$(LSMS_TANZANIA_SHOCKS_PRIVATE_MAKE),command line:1)
ifeq ($(sort $(shocks)),../2008-15/_/shocks.py ../2019-20/_/shocks.py ../2020-21/_/shocks.py)
shocks_parquet := $(patsubst ../%/_/shocks.py,$(LSMS_DATA_ROOT)/$(COUNTRY)/%/_/shocks.parquet,$(shocks))
endif
endif

$(VAR_DIR)/shocks.parquet: shocks.py $(shocks_parquet)
	python shocks.py

../%/_/shocks.parquet:
	(cd $(@D) && python shocks.py)

life_satisfaction = $(shell find $(rounds) -name life_satisfaction.py)
life_satisfaction_parquet := $(life_satisfaction:.py=.parquet)

$(VAR_DIR)/life_satisfaction.parquet: life_satisfaction.py $(life_satisfaction_parquet)
	python life_satisfaction.py

../%/_/life_satisfaction.parquet:
	(cd $(@D) && python life_satisfaction.py)

food_coping = $(shell find $(rounds) -name food_coping.py)
food_coping_parquet := $(food_coping:.py=.parquet)

$(VAR_DIR)/food_coping.parquet: food_coping.py $(food_coping_parquet)
	python food_coping.py

../%/_/food_coping.parquet:
	(cd $(@D) && python food_coping.py)

plot_features = $(shell find $(rounds) -name plot_features.py)
plot_features_parquet := $(plot_features:.py=.parquet)

$(VAR_DIR)/plot_features.parquet: plot_features.py $(plot_features_parquet)
	python plot_features.py

../%/_/plot_features.parquet:
	(cd $(@D) && python plot_features.py)

crop_production = $(shell find $(rounds) -name crop_production.py)
# Only the strict private Country transaction already owns these Wave files.
# Keep the stock relative Wave recipes, including ordinary Country Make.
ifeq ($(origin LSMS_TANZANIA_CROP_MONTH_PRIVATE_MAKE):$(LSMS_TANZANIA_CROP_MONTH_PRIVATE_MAKE),command line:1)
crop_production_parquet := $(patsubst ../%/_/crop_production.py,$(LSMS_DATA_ROOT)/$(COUNTRY)/%/_/crop_production.parquet,$(crop_production))
else
crop_production_parquet := $(crop_production:.py=.parquet)
endif

$(VAR_DIR)/crop_production.parquet: crop_production.py $(crop_production_parquet)
	python crop_production.py

../%/_/crop_production.parquet:
	(cd $(@D) && python crop_production.py)

plot_inputs = $(shell find $(rounds) -name plot_inputs.py)
plot_inputs_parquet := $(plot_inputs:.py=.parquet)

$(VAR_DIR)/plot_inputs.parquet: plot_inputs.py $(plot_inputs_parquet)
	python plot_inputs.py

../%/_/plot_inputs.parquet:
	(cd $(@D) && python plot_inputs.py)

livestock = $(shell find $(rounds) -name livestock.py)
livestock_parquet := $(livestock:.py=.parquet)
# The private Country runner has already prepared these two Wave outputs.
# Keep relative prerequisites for direct Make and any additional scripts.
ifeq ($(origin LSMS_TANZANIA_LIVESTOCK_PRIVATE_MAKE):$(LSMS_TANZANIA_LIVESTOCK_PRIVATE_MAKE),command line:1)
ifeq ($(sort $(livestock)),../2019-20/_/livestock.py ../2020-21/_/livestock.py)
livestock_parquet := $(patsubst ../%/_/livestock.py,$(LSMS_DATA_ROOT)/$(COUNTRY)/%/_/livestock.parquet,$(livestock))
endif
endif

$(VAR_DIR)/livestock.parquet: livestock.py $(livestock_parquet)
	python livestock.py

../%/_/livestock.parquet:
	(cd $(@D) && python livestock.py)

anthropometry = $(shell find $(rounds) -name anthropometry.py)
anthropometry_parquet := $(anthropometry:.py=.parquet)

$(VAR_DIR)/anthropometry.parquet: anthropometry.py $(anthropometry_parquet)
	python anthropometry.py

../%/_/anthropometry.parquet:
	(cd $(@D) && python anthropometry.py)

individual_education = $(shell find $(rounds) -name individual_education.py)
individual_education_parquet := $(individual_education:.py=.parquet)

$(VAR_DIR)/individual_education.parquet: individual_education.py $(individual_education_parquet)
	python individual_education.py

../%/_/individual_education.parquet:
	(cd $(@D) && python individual_education.py)

plot_labor = $(shell find $(rounds) -name plot_labor.py)
plot_labor_parquet := $(plot_labor:.py=.parquet)

$(VAR_DIR)/plot_labor.parquet: plot_labor.py $(plot_labor_parquet)
	python plot_labor.py

../%/_/plot_labor.parquet:
	(cd $(@D) && python plot_labor.py)

people_last7days = $(shell find $(rounds) -name people_last7days.py)
people_last7days_parquet := $(people_last7days:.py=.parquet)

$(VAR_DIR)/people_last7days.parquet: people_last7days.py $(people_last7days_parquet)
	python people_last7days.py

../%/_/people_last7days.parquet:
	(cd $(@D) && python people_last7days.py)


../%/_/community_prices.parquet:
	(cd $(@D) && python community_prices.py)

%.parquet: %.py CONTENTS.org tanzania.py
	(cd $(@D) && python ./$(<F))

clean:
	-rm $(parquet)
	-rm $(VAR_DIR)/*.parquet

# GH #449 / #2290: wave-only wave-folder outputs. Framework handles ID walk and concat.
../%/_/household_geovariables.parquet:
	(cd $(@D) && python household_geovariables.py)

../2008-15/_/plot_geovariables.parquet:
	(cd $(@D) && python plot_geovariables.py)
