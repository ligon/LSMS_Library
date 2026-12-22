rounds := $(shell ls -d ../[12]*)

COUNTRY := $(shell basename "$$(cd .. && pwd)")
LSMS_DATA_ROOT ?= $(if $(LSMS_DATA_DIR),$(LSMS_DATA_DIR),$(if $(XDG_DATA_HOME),$(XDG_DATA_HOME),$(HOME)/.local/share)/lsms_library)
VAR_DIR ?= $(LSMS_DATA_ROOT)/$(COUNTRY)/var

all: panel_ids.json

# Panel IDs are constructed from raw 2018-19 and 2021-22 cover sheets.
# See panel_ids.py for the EHCVM PanelHH-based linkage (mixed
# explicit/implicit panel structure).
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

# Wave-level plot_features (GH #167).  The framework's grab_data calls
# `make ../<wave>/_/plot_features.parquet` from this `_/` dir; this
# pattern rule runs the wave script that materializes it.
../%/_/plot_features.parquet: ../%/_/plot_features.py
	(cd $(@D) && python plot_features.py)

# food_coping (non-FIES rCSI day-counts, #332).  Only the EACI 2014-15
# wave carries the Section-17 coping battery.  The wave pattern rule
# materializes the wave parquet; the country-level concatenator
# (food_coping.py) aggregates into var/food_coping.parquet.
../%/_/food_coping.parquet: ../%/_/food_coping.py
	(cd $(@D) && python food_coping.py)

$(VAR_DIR)/food_coping.parquet: food_coping.py ../2014-15/_/food_coping.parquet
	python food_coping.py

# crop_production (item-level harvest, GAP 1 / parity loop).  All four waves
# carry a crop module: EACI 2014-15 and 2017-18, EHCVM 2018-19 and 2021-22
# (s16c / s16d, GH #824).  The wave pattern rule materializes each wave parquet;
# the country-level concatenator (crop_production.py) aggregates into
# var/crop_production.parquet.
../%/_/crop_production.parquet: ../%/_/crop_production.py
	(cd $(@D) && python crop_production.py)

# Only the reviewed strict transaction may substitute its original private
# physical Wave outputs for in-tree target names.
ifeq ($(origin LSMS_MALI_CROP_MONTH_PRIVATE_MAKE):$(LSMS_MALI_CROP_MONTH_PRIVATE_MAKE),command line:1)
mali_crop_inputs := $(addprefix $(LSMS_DATA_ROOT)/Mali/,$(addsuffix /_/crop_production.parquet,2014-15 2017-18 2018-19 2021-22))
else
mali_crop_inputs := ../2014-15/_/crop_production.parquet ../2017-18/_/crop_production.parquet ../2018-19/_/crop_production.parquet ../2021-22/_/crop_production.parquet
endif

$(VAR_DIR)/crop_production.parquet: crop_production.py $(mali_crop_inputs)
	python crop_production.py

# plot_inputs (item-level ag inputs, GAP 2 / parity loop).  The input
# modules are EACI plot rosters and EHCVM household s16b (GH #1483). The wave pattern
# rule materializes each wave parquet; the country-level concatenator
# (plot_inputs.py) aggregates into var/plot_inputs.parquet.
../%/_/plot_inputs.parquet: ../%/_/plot_inputs.py
	(cd $(@D) && python plot_inputs.py)

../2018-19/_/plot_inputs.parquet ../2021-22/_/plot_inputs.parquet: s16b_header_adapter.py

$(VAR_DIR)/plot_inputs.parquet: plot_inputs.py ../2014-15/_/plot_inputs.parquet ../2017-18/_/plot_inputs.parquet ../2018-19/_/plot_inputs.parquet ../2021-22/_/plot_inputs.parquet
	python plot_inputs.py

# livestock (item-level animal roster, GAP 4 / parity loop).  The livestock
# module lives in the EACI waves only (2014-15, 2017-18).  The wave pattern
# rule materializes each wave parquet; the country-level concatenator
# (livestock.py) aggregates into var/livestock.parquet.
../%/_/livestock.parquet: ../%/_/livestock.py
	(cd $(@D) && python livestock.py)

$(VAR_DIR)/livestock.parquet: livestock.py ../2014-15/_/livestock.parquet ../2017-18/_/livestock.parquet
	python livestock.py

# plot_labor (item-level plot labor by source, GAP 3a / parity loop).  All
# four waves: the EACI plot-labor rosters (2014-15, 2017-18) and the EHCVM
# s16a parcel grids (2018-19, 2021-22; GH #2009).  The wave pattern rule
# materializes each wave parquet; the country-level concatenator
# (plot_labor.py) aggregates into var/plot_labor.parquet.
../%/_/plot_labor.parquet: ../%/_/plot_labor.py
	(cd $(@D) && python plot_labor.py)

$(VAR_DIR)/plot_labor.parquet: plot_labor.py ../2014-15/_/plot_labor.parquet ../2017-18/_/plot_labor.parquet ../2018-19/_/plot_labor.parquet ../2021-22/_/plot_labor.parquet
	python plot_labor.py

# people_last7days (per-individual 7-day activity, GAP 3b / parity loop).
# The individual labor/time-use module lives in the EACI waves only
# (2014-15, 2017-18).  The wave pattern rule materializes each wave parquet;
# the country-level concatenator (people_last7days.py) aggregates into
# var/people_last7days.parquet.
../%/_/people_last7days.parquet: ../%/_/people_last7days.py
	(cd $(@D) && python people_last7days.py)

$(VAR_DIR)/people_last7days.parquet: people_last7days.py ../2014-15/_/people_last7days.parquet ../2017-18/_/people_last7days.parquet
	python people_last7days.py

# community_prices: the framework aggregates the native wave parquets (#788,
# #1091); there is no country-level script or var rule.  Retain this wave
# target for EAC-I 2014-15 and EHCVM 2018-19 (both s05 quotes, GH #821).
# 2017-18 and 2021-22 have no cluster-price module wired.
../%/_/community_prices.parquet: ../%/_/community_prices.py
	(cd $(@D) && python community_prices.py)

# farm_participation (GH #2211): no country concatenator; the framework stacks
# the wave parquets.  The wave target (Wave.grab_data's) and the data-root
# target (run_make_target's first, so a legacy build never falls through to a
# var/ parquet, GH #866) run the same script.
../%/_/farm_participation.parquet: ../%/_/farm_participation.py mali.py farm_participation_spine.json
	(cd $(@D) && python farm_participation.py)

$(LSMS_DATA_ROOT)/$(COUNTRY)/%/_/farm_participation.parquet: ../%/_/farm_participation.py mali.py farm_participation_spine.json
	(cd ../$(*)/_/ && python farm_participation.py)

clean:
	@echo "nothing to clean: panel_ids.json / updated_ids.json are committed"
	@echo "sources, not build products (GH #914).  Regenerate: make panel-ids"

.PHONY: all clean
