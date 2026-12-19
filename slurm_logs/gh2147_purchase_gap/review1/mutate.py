"""Apply one mutant at a time to a scratch tree; run the named tests; report
killed/survived.  argv[1] = the tree (a git archive of the head)."""
import os, re, subprocess, sys, pathlib, shutil, time
R = pathlib.Path(sys.argv[1])
TF = 'lsms_library/transformations.py'; CO = 'lsms_library/country.py'
FC = 'lsms_library/_food_expenditure_coverage.py'; DE = 'lsms_library/derivations.py'
PG = 'tests/test_purchase_gap_valuation.py'; OP = 'tests/test_own_production_valuation.py'
M = [
 ('control_noop', TF, "PURCHASE_GAP_MIN_HOUSEHOLDS = 3\n", "PURCHASE_GAP_MIN_HOUSEHOLDS = 3 \n",
  [f'{PG}::TestCellKeys']),
 ('donor_is_any_source', TF, "        donor, donor_detail = _purchase_gap_donors(df, pool)",
  "        donor, donor_detail = _purchase_gap_donors(df, np.isfinite(value) & (value > 0) & measurable)",
  [f'{PG}::TestCellKeys::test_only_purchases_donate']),
 ('drop_u_key', TF, "keys = {'_t': t[sel], '_j': jt[sel], '_u': u[sel]}", "keys = {'_t': t[sel], '_j': jt[sel]}",
  [f'{PG}::TestCellKeys::test_the_cell_is_keyed_on_the_unit']),
 ('null_v_pools', TF, "        ladder.append(('v', _geo_key_tokens(v)))\n",
  "        ladder.append(('v', pd.Series(v).astype(str).to_numpy()))\n",
  [f'{PG}::TestCellKeys::test_a_null_cluster_never_pools']),
 ('null_j_pools', TF, "    jt = _geo_key_tokens(_level_or_column(df, 'j'))\n",
  "    jt = pd.Series(_level_or_column(df, 'j')).astype(str).to_numpy()\n",
  [f'{PG}::TestCellKeys::test_a_null_item_never_pools']),
 ('filled_donates_at_next_rung', TF, "        pending[at] = False\n    return price, level, households, own_out, levels\n",
  "        pending[at] = False\n        value = value.copy(); donating = donating.copy()\n"
  "        value[at] = price[at] * qty[at]; donating[at] = hh[at] >= 0\n"
  "    return price, level, households, own_out, levels\n",
  [f'{PG}::TestComposition::test_a_filled_amount_never_donates']),
 ('district_bare_label', TF, "PURCHASE_GAP_QUALIFIED_GEO = {'District': 'Region'}\n",
  "PURCHASE_GAP_QUALIFIED_GEO = {}\n",
  [f'{PG}::TestLadder::test_a_district_label_shared_across_regions_does_not_pool',
   f'{PG}::TestLadder::test_a_null_region_leaves_the_district_step_to_fall_through']),
 ('null_region_still_keys', TF, "                absent = absent | pd.isna(qvals)\n", "",
  [f'{PG}::TestLadder::test_a_null_region_leaves_the_district_step_to_fall_through']),
 ('period_scale_removed', CO,
  "                                    derived = _scale_purchase_gap_fills(derived, self.name)\n",
  "                                    pass\n",
  [f'{PG}::TestCountryPath::test_period_rescales_the_fills_with_expenditure']),
 ('unlisting_removed', CO, "        _unlist_purchase_gap_entry(df, country, prior)\n", "        pass\n",
  [f'{PG}::TestCountryPath::test_a_call_without_the_rung_does_not_list_the_entry',
   f'{PG}::TestCountryPath::test_a_default_call_carries_no_record']),
 ('unlist_never_restores_prior', FC, "    else:\n        df.attrs[DERIVATIONS_KEY] = prior\n    return df\n",
  "    else:\n        df.attrs.pop(DERIVATIONS_KEY, None)\n    return df\n",
  [f'{PG}::TestUnlisting']),
 ('inputs_ignore_wave', FC, "              if wave is None or str(w) == str(wave)]\n", "              ]\n",
  [f'{PG}::TestRegistry::test_inputs_filter_by_wave']),
 ('call_inputs_never_bare', DE,
  "        elif (record.waves == \"all\"\n              and params[\"wave\"].default is not inspect.Parameter.empty):\n            return fn()\n",
  "",
  [f'{PG}::TestRegistry::test_inputs_filter_by_wave']),
 ('gap_wording_reverted', CO, "        gap_rung = any(r in PURCHASE_GAP_RUNGS for r in named)\n",
  "        gap_rung = False\n",
  [f'{OP}::TestDegradedLadder::test_a_gap_call_is_not_promised_an_unconditional_fallback']),
 ('wording_always_gap', CO, "        gap_rung = any(r in PURCHASE_GAP_RUNGS for r in named)\n",
  "        gap_rung = True\n",
  [f'{OP}::TestDegradedLadder::test_the_wording_is_unchanged_without_the_gap_rung']),
 ('median_price_qualified_district', TF, "            work[f'_g{k}'] = _geo_key_tokens(vals)\n",
  "            work[f'_g{k}'] = (_qualified_geo_tokens(vals, joined['Region'].to_numpy()) if str(col) == 'District' and 'Region' in joined else _geo_key_tokens(vals))\n",
  [f'{PG}::TestLadder::test_median_price_keeps_its_own_district_key']),
]
env = dict(os.environ, PYTHONPATH=str(R), LSMS_COUNTRIES_ROOT=str(R / 'lsms_library/countries'),
           OPENBLAS_NUM_THREADS='1', OMP_NUM_THREADS='1', MKL_NUM_THREADS='1', LSMS_BUILD_WORKERS='1')
py = os.environ['PY']
only = set(sys.argv[2:])
pristine = {}
for name, f, old, new, tests in M:
    if only and name not in only:
        continue
    p = R / f
    pristine.setdefault(f, p.read_text())
    s = pristine[f]
    if s.count(old) != 1:
        print(f'{name:32s} PATTERN x{s.count(old)} -- not applied', flush=True)
        continue
    p.write_text(s.replace(old, new))
    t = time.time()
    r = subprocess.run([py, '-m', 'pytest', '-q', '-p', 'no:cacheprovider', *tests],
                       cwd=R, env=env, capture_output=True, text=True)
    p.write_text(pristine[f])
    failed = re.findall(r'^(?:FAILED|ERROR) (\S+)', r.stdout, re.M)
    tail = [l for l in r.stdout.strip().splitlines() if l.strip()][-1:]
    verdict = 'KILLED' if r.returncode == 1 else 'SURVIVED' if r.returncode == 0 else f'rc{r.returncode}'
    print(f"{name:32s} {verdict} failed={len(failed)} {time.time()-t:.0f}s {tail} "
          f"{[x.split('::', 1)[1] for x in failed[:4] if '::' in x]}", flush=True)
for f, s in pristine.items():
    assert (R / f).read_text() == s
print('tree restored')
