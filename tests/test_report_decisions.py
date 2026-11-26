"""Smoke-pin for the narrative decision reporter (report_decisions.py):
one command must produce BOTH the text sections and the per-case
world-map PNGs under logs/<uid>/decisions/ — future agents rely on
"click go".  Runs the real CLI against a minimal synthetic run record
(a waste target with big-promise/no-movement pings and an audited
golden candidate), so it needs no cached experiment artifacts.
"""
import os
import pickle
import subprocess
import sys

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.join(HERE, '..')

TRUTH = (50.0, 80.0)          # target, Kazakhstan-ish
VP_A = (52.0, 77.0)           # near VP
VP_B = (48.9, 2.3)            # Paris VP
GOLD = (51.0, 79.0)           # the ignored golden VP


def build_fixture(tmp, uid):
    addr = {'tgt': TRUTH, 'vpA': VP_A, 'vpB': VP_B, 'gold': GOLD}
    meas = {'vpA': {'tgt': [16.8]}, 'vpB': {'tgt': [62.0]},
            'gold': {'tgt': [9.9]}}
    world_fn = os.path.join(tmp, f'world_{uid}.pkl')
    pickle.dump({'target_data': {'address_to_loc': addr,
                                 'loc_loc_meas': meas},
                 'meta': {}}, open(world_fn, 'wb'))

    # exploit pings promising >EMPTY_EXP_KM (500) each, moving nothing:
    # qualifies for the WASTED BUDGET section
    tracking = [
        {'target': 'tgt', 'src': 'vpA', 'ping_num': 1, 'explore': False,
         'expected_util': 900.0, 'actual_rtt': 16.8,
         'model_pred_rtt': 10.0, 'est_before': (10.0, 10.0),
         'est_after': (10.0, 10.0)},
        {'target': 'tgt', 'src': 'vpB', 'ping_num': 2, 'explore': False,
         'expected_util': 900.0, 'actual_rtt': 62.0,
         'model_pred_rtt': 40.0, 'est_before': (10.0, 10.0),
         'est_after': (10.1, 10.0)},
    ]
    strat = {'budgets': [2], 'errors': [0.0],
             'per_target': {2: {'tgt': 4000.0}},
             'estimates': {2: {'tgt': (10.1, 10.0)}},
             'utility_tracking': tracking}
    run_fn = os.path.join(tmp, f'geolocator_run_{uid}.pkl')
    pickle.dump({'plot_data': {'fakearm': strat}}, open(run_fn, 'wb'))

    # audit sidecar: golden candidate scored ~0 with a huge true gain
    audit = {'fakearm': {2: {
        'board': {'tgt': {'est': (10.1, 10.0), 'true_err': 4000.0,
                          'n_constraints': 2}},
        'audits': {'tgt': [('gold', 0.0, 3800.0)]},
    }}}
    audit_fn = os.path.join(tmp, f'audit_{uid}.pkl')
    pickle.dump(audit, open(audit_fn, 'wb'))
    return world_fn, run_fn, audit_fn


def test_click_go_produces_text_and_figures(tmp_path):
    uid = 'smoketest'
    world_fn, run_fn, audit_fn = build_fixture(str(tmp_path), uid)
    fig_dir = str(tmp_path / 'logs' / uid / 'decisions')
    out = subprocess.run(
        [sys.executable, os.path.join(ROOT, 'report_decisions.py'),
         '--run', run_fn, '--world', world_fn, '--audit', audit_fn,
         '--strategy', 'fakearm', '-n', '2', '--figdir', fig_dir],
        capture_output=True, text=True, cwd=ROOT, timeout=300)
    assert out.returncode == 0, out.stderr
    assert 'WASTED BUDGET' in out.stdout
    assert 'LEFT ON THE TABLE' in out.stdout
    pngs = os.listdir(fig_dir)
    assert any(f.startswith('fakearm_waste_1') for f in pngs), pngs
    assert any(f.startswith('fakearm_golden_1') for f in pngs), pngs
    # figure paths are advertised in the text output
    assert 'figure:' in out.stdout


def test_default_figdir_is_toplevel_logs(tmp_path):
    uid = 'smoketest2'
    world_fn, run_fn, audit_fn = build_fixture(str(tmp_path), uid)
    # run from a scratch cwd: default figures must land in ./logs/<uid>/
    out = subprocess.run(
        [sys.executable, os.path.join(ROOT, 'report_decisions.py'),
         '--run', run_fn, '--world', world_fn, '--audit', audit_fn,
         '--strategy', 'fakearm', '--uid', uid, '-n', '1'],
        capture_output=True, text=True, cwd=str(tmp_path), timeout=300)
    assert out.returncode == 0, out.stderr
    assert (tmp_path / 'logs' / uid / 'decisions').is_dir()
