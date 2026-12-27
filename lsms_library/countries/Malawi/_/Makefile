rounds := $(shell ls -d ../[12]*)

source = $(shell find $(rounds) -name "*.py")
parquet := $(source:.py=.parquet)

COUNTRY := $(shell basename "$$(cd .. && pwd)")
LSMS_DATA_ROOT ?= $(if $(LSMS_DATA_DIR),$(LSMS_DATA_DIR),$(if $(XDG_DATA_HOME),$(XDG_DATA_HOME),$(HOME)/.local/share)/lsms_library)
VAR_DIR ?= $(LSMS_DATA_ROOT)/$(COUNTRY)/var

# food_{expenditures,prices,quantities} and household_characteristics are
# derived at API time via lsms_library.transformations._FOOD_DERIVED /
# _ROSTER_DERIVED — no country-level parquet is built or consulted.
# See GH #218.

all: $(parquet) food_acquired $(VAR_DIR)/food_coping.parquet $(VAR_DIR)/months_food_inadequate.parquet $(VAR_DIR)/crop_production.parquet $(VAR_DIR)/plot_inputs.parquet $(VAR_DIR)/livestock.parquet $(VAR_DIR)/anthropometry.parquet $(VAR_DIR)/plot_labor.parquet $(VAR_DIR)/people_last7days.parquet $(VAR_DIR)/community_prices.parquet

# Wave-level parquets live in data_root, not in-tree.
#
# GH #1237: every per-wave rule below names the wave's OWN script
# (../%/_/<table>.py) as a prerequisite, beside malawi.py and, where a
# malawi.py helper reads it by path, categorical_mapping.org.  Without the
# wave script, an edit to it never rebuilt an existing wave parquet under
# LSMS_BUILD_BACKEND=make (make judged the parquet current).  Same spelling
# as GhanaAHIES/_/Makefile's data-root rule.  Under a pattern rule a
# prerequisite that does not exist makes the rule inapplicable for that
# stem, so a wave with no script answers "No rule to make target" rather
# than running a recipe that cannot work: every wave named in a *_waves
# list below must carry the script (tests/test_gh1237_malawi_make_prereqs.py).
# A wave without the script is not asked for: a wave can be registered ahead
# of its tables (2024-25 was, GH #1275), and naming it here failed the whole
# target.
food_acquired_parquet := $(foreach r,$(rounds),$(if $(wildcard $(r)/_/food_acquired.py),$(LSMS_DATA_ROOT)/$(COUNTRY)/$(notdir $(r))/_/food_acquired.parquet))

# GH #1209: build the native waves here; Country assembles them through the
# existing no-country-builder route (ledger 1209-malawi-food-builder, section 2).
# This target does not write a country-level var/food_acquired.parquet.
.PHONY: food_acquired
food_acquired: $(food_acquired_parquet)

$(LSMS_DATA_ROOT)/$(COUNTRY)/%/_/food_acquired.parquet: ../%/_/food_acquired.py malawi.py categorical_mapping.org
	(cd ../$(*)/_/ && python food_acquired.py)

# 2024-25's script delegates to a wave-local helper that reads a wave-local
# dictionary (PR #1604, IHS5 factor borrowing).  Prerequisites only: the
# pattern rule above still supplies the recipe (GH #1237 class).
$(LSMS_DATA_ROOT)/$(COUNTRY)/2024-25/_/food_acquired.parquet: ../2024-25/_/food_borrowing.py ../2024-25/_/borrow_dictionaries.json

# GH #2369: three waves read the IHS3 kilogram factors, kept in 2010-11's
# folder.  Prerequisite only, as above.
$(foreach r,2010-11 2013-14 2016-17,$(LSMS_DATA_ROOT)/$(COUNTRY)/$(r)/_/food_acquired.parquet): ../2010-11/_/ihs3_conversions.csv

# GH #2398: each of these waves lists in its own folder which published food a
# household food reads.  Prerequisite only, as above.
$(foreach r,2010-11 2013-14 2016-17 2019-20,$(LSMS_DATA_ROOT)/$(COUNTRY)/$(r)/_/food_acquired.parquet): $(LSMS_DATA_ROOT)/$(COUNTRY)/%/_/food_acquired.parquet: ../%/_/kg_factor_items.csv

# --- non-FIES food security (GH #332) -------------------------------------
# food_coping and months_food_inadequate are built only for the four IHS3+/
# IHPS waves carrying Module H (2010-11, 2013-14, 2016-17, 2019-20).  Each
# wave script writes its parquet into data_root; the country script
# concatenates.  2004-05 is ABSENT (its Module H is a food-consumption
# recall, not the rCSI/months battery).
nonfies_waves := 2010-11 2013-14 2016-17 2019-20

food_coping_parquet := $(foreach r,$(nonfies_waves),$(LSMS_DATA_ROOT)/$(COUNTRY)/$(r)/_/food_coping.parquet)
months_food_inadequate_parquet := $(foreach r,$(nonfies_waves),$(LSMS_DATA_ROOT)/$(COUNTRY)/$(r)/_/months_food_inadequate.parquet)

$(LSMS_DATA_ROOT)/$(COUNTRY)/%/_/food_coping.parquet: ../%/_/food_coping.py malawi.py
	(cd ../$(*)/_/ && python food_coping.py)

$(LSMS_DATA_ROOT)/$(COUNTRY)/%/_/months_food_inadequate.parquet: ../%/_/months_food_inadequate.py malawi.py
	(cd ../$(*)/_/ && python months_food_inadequate.py)

$(VAR_DIR)/food_coping.parquet: food_coping.py $(food_coping_parquet)
	python food_coping.py

$(VAR_DIR)/months_food_inadequate.parquet: months_food_inadequate.py $(months_food_inadequate_parquet)
	python months_food_inadequate.py

# --- crop_production / harvest (GAP 1) ------------------------------------
# Harvest from the four IHS3+/IHPS waves plus rainy G/I and perennial P/Q in 2024-25.
# Each wave script writes its parquet into data_root; the country script
# concatenates.  2004-05 is ABSENT (household-level aggregated ag file).
crop_waves := 2010-11 2013-14 2016-17 2019-20 2024-25
crop_production_parquet := $(foreach r,$(crop_waves),$(LSMS_DATA_ROOT)/$(COUNTRY)/$(r)/_/crop_production.parquet)

$(LSMS_DATA_ROOT)/$(COUNTRY)/%/_/crop_production.parquet: ../%/_/crop_production.py malawi.py categorical_mapping.org
	(cd ../$(*)/_/ && python crop_production.py)

# The modern wave also depends on the exact source identities. Keep this
# target on the same implicit recipe as the historical waves.
crop_2024_sidecars := ../2024-25/Data/Cross_Sectional/hh_mod_a_filt.dta.dvc \
    ../2024-25/Data/Panel/hh_mod_a_filt_24.dta.dvc \
    ../2024-25/Data/Cross_Sectional/ag_mod_g.dta.dvc \
    ../2024-25/Data/Panel/ag_mod_g_24.dta.dvc \
    ../2024-25/Data/Cross_Sectional/ag_mod_i.dta.dvc \
    ../2024-25/Data/Panel/ag_mod_i_24.dta.dvc \
    ../2024-25/Data/Cross_Sectional/ag_mod_p.dta.dvc \
    ../2024-25/Data/Panel/ag_mod_p_24.dta.dvc \
    ../2024-25/Data/Cross_Sectional/ag_mod_q.dta.dvc \
    ../2024-25/Data/Panel/ag_mod_q_24.dta.dvc
$(LSMS_DATA_ROOT)/$(COUNTRY)/2024-25/_/crop_production.parquet: $(crop_2024_sidecars)
# 2019-20 weighs named units with its own crop factor files, by region (GH #2457).
crop_2019_sidecars := ../2019-20/Data/Cross_Sectional/ihs_seasonalcropconversion_factor_2020.dta.dvc \
    ../2019-20/Data/Cross_Sectional/ihs_treeconversion_factor_2020.dta.dvc \
    ../2019-20/Data/Cross_Sectional/hh_mod_a_filt.dta.dvc \
    ../2019-20/Data/Panel/hh_mod_a_filt_19.dta.dvc
$(LSMS_DATA_ROOT)/$(COUNTRY)/2019-20/_/crop_production.parquet: $(crop_2019_sidecars)

$(VAR_DIR)/crop_production.parquet: crop_production.py $(crop_production_parquet)
	python crop_production.py

# --- plot_inputs / agricultural inputs (GAP 2) ----------------------------
# IHS2 reports inputs per rainy plot and dimba garden. Later waves cover
# the rainy season and include household purchases (#2395).
input_waves := 2004-05 2010-11 2013-14 2016-17 2019-20 2024-25
plot_inputs_parquet := $(foreach r,$(input_waves),$(LSMS_DATA_ROOT)/$(COUNTRY)/$(r)/_/plot_inputs.parquet)

$(LSMS_DATA_ROOT)/$(COUNTRY)/%/_/plot_inputs.parquet: ../%/_/plot_inputs.py malawi.py categorical_mapping.org
	(cd ../$(*)/_/ && python plot_inputs.py)

# The plot files supply observation keys. Filters supplies household screens.
$(LSMS_DATA_ROOT)/$(COUNTRY)/2004-05/_/plot_inputs.parquet: ../2004-05/Data/sec_o.dta.dvc \
    ../2004-05/Data/sec_r.dta.dvc ../2004-05/Data/Filters.dta.dvc

# Source identity changes must also invalidate a direct modern Make target.
inputs_2024_sidecars := ../2024-25/Data/Cross_Sectional/hh_mod_a_filt.dta.dvc \
    ../2024-25/Data/Panel/hh_mod_a_filt_24.dta.dvc \
    ../2024-25/Data/Cross_Sectional/ag_mod_d.dta.dvc \
    ../2024-25/Data/Panel/ag_mod_d_24.dta.dvc \
    ../2024-25/Data/Cross_Sectional/ag_mod_g.dta.dvc \
    ../2024-25/Data/Panel/ag_mod_g_24.dta.dvc \
    ../2024-25/Data/Cross_Sectional/ag_mod_h.dta.dvc \
    ../2024-25/Data/Panel/ag_mod_h_24.dta.dvc \
    ../2024-25/Data/Cross_Sectional/ag_mod_f.dta.dvc \
    ../2024-25/Data/Panel/ag_mod_f_24.dta.dvc \
    ../2024-25/Data/Cross_Sectional/ag_mod_e2.dta.dvc \
    ../2024-25/Data/Panel/ag_mod_e2_24.dta.dvc
$(LSMS_DATA_ROOT)/$(COUNTRY)/2024-25/_/plot_inputs.parquet: $(inputs_2024_sidecars)

$(VAR_DIR)/plot_inputs.parquet: plot_inputs.py $(plot_inputs_parquet)
	python plot_inputs.py

# --- livestock (GAP 4) ----------------------------------------------------
# Item-level (t, i, animal) livestock roster for the IHS3+/IHPS waves.
# Each wave script writes its parquet into data_root; the country script
# concatenates.  2004-05 is ABSENT (household-level aggregated ag file, no
# Module R livestock roster).
livestock_waves := 2010-11 2013-14 2016-17 2019-20 2024-25
livestock_parquet := $(foreach r,$(livestock_waves),$(LSMS_DATA_ROOT)/$(COUNTRY)/$(r)/_/livestock.parquet)

$(LSMS_DATA_ROOT)/$(COUNTRY)/%/_/livestock.parquet: ../%/_/livestock.py malawi.py categorical_mapping.org
	(cd ../$(*)/_/ && python livestock.py)

# The modern wave also depends on the exact source identities (GH #1275).
livestock_2024_sidecars := ../2024-25/Data/Cross_Sectional/hh_mod_a_filt.dta.dvc \
    ../2024-25/Data/Panel/hh_mod_a_filt_24.dta.dvc \
    ../2024-25/Data/Cross_Sectional/ag_mod_r1.dta.dvc \
    ../2024-25/Data/Panel/ag_mod_r1_24.dta.dvc
$(LSMS_DATA_ROOT)/$(COUNTRY)/2024-25/_/livestock.parquet: $(livestock_2024_sidecars)

$(VAR_DIR)/livestock.parquet: livestock.py $(livestock_parquet)
	python livestock.py

# --- anthropometry (GAP 5) ------------------------------------------------
# Item-level (t, i, pid) body measures (Weight/Height/Age_months/Sex)
# for the four IHS3+/IHPS waves carrying Module V.  Each wave script writes
# its parquet into data_root; the country script concatenates.  2004-05
# (IHS2) is ABSENT (no Module V body-measurement roster).  z-scores /
# wasting / stunting are transformations, NOT stored.
anthropometry_waves := 2010-11 2013-14 2016-17 2019-20
anthropometry_parquet := $(foreach r,$(anthropometry_waves),$(LSMS_DATA_ROOT)/$(COUNTRY)/$(r)/_/anthropometry.parquet)

$(LSMS_DATA_ROOT)/$(COUNTRY)/%/_/anthropometry.parquet: ../%/_/anthropometry.py malawi.py
	(cd ../$(*)/_/ && python anthropometry.py)

$(VAR_DIR)/anthropometry.parquet: anthropometry.py $(anthropometry_parquet)
	python anthropometry.py

# --- plot_labor (GAP 3, plot grain) ---------------------------------------
# Item-level (t, i, plot, source) plot labor (PersonDays, Wage) for the four
# IHS3+/IHPS waves.  source in {family, hired, other}.  Each wave script
# writes its parquet into data_root; the country script concatenates.
# 2004-05 (IHS2) is ABSENT (household-level aggregated ag file, no
# plot-level labor roster).  total_*_labor_days / hired_labor_value are
# transformations, NOT stored.
plot_labor_waves := 2010-11 2013-14 2016-17 2019-20
plot_labor_parquet := $(foreach r,$(plot_labor_waves),$(LSMS_DATA_ROOT)/$(COUNTRY)/$(r)/_/plot_labor.parquet)

$(LSMS_DATA_ROOT)/$(COUNTRY)/%/_/plot_labor.parquet: ../%/_/plot_labor.py malawi.py categorical_mapping.org
	(cd ../$(*)/_/ && python plot_labor.py)

$(VAR_DIR)/plot_labor.parquet: plot_labor.py $(plot_labor_parquet)
	python plot_labor.py

# --- people_last7days (GAP 3, individual grain) ---------------------------
# Item-level (t, i, pid) 7-day individual time-use for the IHS3+/IHPS
# waves carrying the hh_mod_e labor module.  Each wave script writes its
# parquet into data_root; the country script concatenates.  2004-05 (IHS2)
# is ABSENT (predates the 7-day activity battery).  The six WB ind_* dummies
# collapse to one wage_industry label; per-industry dummies are transforms.
people_last7days_waves := 2010-11 2013-14 2016-17 2019-20 2024-25
people_last7days_parquet := $(foreach r,$(people_last7days_waves),$(LSMS_DATA_ROOT)/$(COUNTRY)/$(r)/_/people_last7days.parquet)

$(LSMS_DATA_ROOT)/$(COUNTRY)/%/_/people_last7days.parquet: ../%/_/people_last7days.py malawi.py
	(cd ../$(*)/_/ && python people_last7days.py)

# The modern wave also depends on the exact source identities (GH #1275).
people_2024_sidecars := ../2024-25/Data/Cross_Sectional/hh_mod_a_filt.dta.dvc \
    ../2024-25/Data/Panel/hh_mod_a_filt_24.dta.dvc \
    ../2024-25/Data/Cross_Sectional/hh_mod_e.dta.dvc \
    ../2024-25/Data/Panel/hh_mod_e_24.dta.dvc \
    ../2024-25/Data/Cross_Sectional/hh_mod_b.dta.dvc \
    ../2024-25/Data/Panel/hh_mod_b_24.dta.dvc
$(LSMS_DATA_ROOT)/$(COUNTRY)/2024-25/_/people_last7days.parquet: $(people_2024_sidecars)

$(VAR_DIR)/people_last7days.parquet: people_last7days.py $(people_last7days_parquet)
	python people_last7days.py

# --- community_prices (GAP C) ---------------------------------------------
# Item-level (t, v, j, u) Community/Market Module CK reference prices,
# collected in three of the five waves: 2010-11 (IHS3), 2013-14 (IHPS),
# 2019-20 (IHS5).  2016-17 (IHS4) ran a community questionnaire but DROPPED
# the Module CK price section; 2004-05 (IHS2) has no community price
# questionnaire -- both ABSENT.  Each wave script writes its parquet into
# data_root; the country script concatenates.  v is the community EA id on
# the sample().v keyspace (NATIVE -- no household i).  Per-unit prices and
# cross-cluster medians are transformations, NOT stored.
community_prices_waves := 2010-11 2013-14 2019-20
community_prices_parquet := $(foreach r,$(community_prices_waves),$(LSMS_DATA_ROOT)/$(COUNTRY)/$(r)/_/community_prices.parquet)

$(LSMS_DATA_ROOT)/$(COUNTRY)/%/_/community_prices.parquet: ../%/_/community_prices.py malawi.py categorical_mapping.org
	(cd ../$(*)/_/ && python community_prices.py)

$(VAR_DIR)/community_prices.parquet: community_prices.py $(community_prices_parquet)
	python community_prices.py

%.parquet: %.py malawi.py
	(cd $(@D) && python ./$(<F))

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
# panel_ids.py reads each wave's `panel_ids:` block in data_info.yml.
.PHONY: panel-ids
panel-ids:
	python panel_ids.py

clean:
	-rm $(parquet)
	-rm $(VAR_DIR)/*.parquet
