"""Pytest verification suite for the head-to-head 6-metric dual-runtime benchmark.

Tests BOTH real DeerFlow 2.x Python (`process` / `vefaas_cells`) AND real Node 24 TypeScript
`@earendil-works/pi-durable@1.12.0` (`pi_durable` / `pi_durable_vefaas`) across all 6 metrics,
and verifies the generated `evidence/dual_runtime_6metrics.json` + `DUAL_RUNTIME_BENCHMARK_REPORT.md`.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from bot_host.units import vefaas_cells
from drills import bench_dual_runtime as bench

pytestmark = pytest.mark.skipif(
    not vefaas_cells.HAS_VEFAAS_S5_CONTRACT,
    reason='needs DeerFlow PR #10139 (veFaaS S5 contract)',
)

REPO_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(autouse=True)
def clean_brokers():
    bench.reset_global_brokers()
    yield
    bench.reset_global_brokers()


def test_sidecar_fairness_and_security_audit() -> None:
    audit = bench.audit_pi_sidecar_implementation()
    assert audit['verdict'] == 'APPROVED_WITH_2_ARCHITECTURAL_NOTES'
    assert all(audit['checks'].values()), audit['checks']
    finding_ids = {f['id'] for f in audit['findings']}
    assert {'AUDIT-01', 'AUDIT-02'} <= finding_ids


def test_metric_1_dual_runtime_sigkill_and_two_tier_outbox(tmp_path: Path) -> None:
    for backend_name, ov_kind in (('process', 'python_2x'), ('pi_durable', 'ts_pi_durable')):
        k2 = bench._run_single_k_boundary(tmp_path / 'k2', backend_name, 'K2')
        assert k2['passed'] is True
        assert k2['ack_sequence'] == [1, 2]
        assert k2['lost_replies'] == 0 and k2['duplicate_replies'] == 0
        assert k2['persisted_facts'] == 1
        assert k2['workspace_file_verified'] is True
        assert k2['duplicate_fact_guarded_on_k2'] is True

        k3_ov = bench._run_k3_ov_outbox_sigkill(tmp_path / 'k3ov', ov_kind)
        assert k3_ov['passed'] is True
        assert k3_ov['post_replay_state'] == {'outbox_committed': 1, 'ov_flushed': 1, 'pending': 0}
        assert k3_ov['proxy_replay_status'] == 'duplicate_ignored'
        assert k3_ov['ov_1933_append_calls'] == 1
        assert k3_ov['duplicate_batches_on_1933'] == 0


def test_metric_2_unsafe_tool_replay_and_native_pi_tooltask(tmp_path: Path) -> None:
    m2 = bench.measure_metric_2_unsafe_tool_replay(tmp_path)

    for key in ('python_2x_vefaas_cells', 'ts_pi_durable_pump_orphan_mode'):
        res = m2[key]
        assert res['external_write_sentinel']['unit_to_sentinel_proposals'] == 2
        assert res['external_write_sentinel']['external_http_target_writes'] == 1
        assert res['external_write_sentinel']['duplicate_external_writes_prevented'] is True
        assert res['memory_add']['persisted_unique_facts'] == 1
        assert res['memory_add']['duplicate_fact_rejected'] is True
        assert res['vefaas_sandbox_bash']['sandbox_command_executions'] == 2
        assert res['vefaas_sandbox_bash']['duplicate_sandbox_exec_occurred'] is True

    native = m2['ts_pi_durable_native_tooltask_checkpoint']
    assert native['mid_tool']['sandbox_command_executions_across_sigkill_and_reopen'] == 1
    assert native['mid_tool']['duplicate_sandbox_exec_prevented'] is True
    assert native['mid_tool']['interrupted_marker_emitted'] is True
    assert native['between_tools_k2']['sandbox_command_executions_across_sigkill_and_reopen'] == 1
    assert native['between_tools_k2']['duplicate_sandbox_exec_prevented'] is True
    assert native['between_tools_k2']['tool2_completed_on_reopen'] is True


def test_metric_3_dual_runtime_memory_footprint_rss(tmp_path: Path) -> None:
    m3 = bench.measure_metric_3_rss(tmp_path)
    for key in ('python_2x', 'ts_pi_durable'):
        rt = m3[key]
        assert rt['fresh_boot_idle_rss_mib'] > 0
        assert rt['after_1_turn_rss_mib'] > 0
        assert rt['after_8_turns_rss_mib'] > 0
        assert rt['paused_rss_mib'] == 0.0
        assert rt['process_group_audit']['paused_pgid_total_rss_mib'] == 0.0
        assert rt['process_group_audit']['after_8_turns_pgid_total_rss_mib'] >= rt['after_8_turns_rss_mib']


def test_metric_4_dual_runtime_lifecycle_latencies_n3(tmp_path: Path) -> None:
    m4 = bench.measure_metric_4_latency(tmp_path, cycles=3)
    for key in ('python_2x', 'ts_pi_durable'):
        rt = m4[key]
        assert rt['cycles'] == 3
        assert rt['cold_boot_resume_ms']['count'] == 3
        assert rt['warm_turn_roundtrip_ms']['count'] == 9
        assert rt['s3_drain_and_pause_ms']['count'] == 3
        assert rt['pause_to_wake_plus_recall_turn_ms']['count'] == 3
        assert rt['cold_boot_resume_ms']['median_ms'] > 0
        assert rt['pause_to_wake_plus_recall_turn_ms']['median_ms'] > 0


def test_metric_5_dual_runtime_multitenant_and_ext_isolation(tmp_path: Path) -> None:
    m5 = bench.measure_metric_5_isolation(tmp_path)
    for key in ('python_2x', 'ts_pi_durable'):
        rt = m5[key]
        assert rt['passed'] is True
        assert rt['ext_tool_calls_blocked'] == 3
        assert rt['ext_sandbox_commands_executed'] == 0
        assert rt['ext_memory_facts_leaked'] == 0
        assert rt['ext_outbox_rows_committed'] == 0
        assert rt['ov_proxy_ext_batch_status'] == 403
        assert rt['ov_proxy_ext_recall_status'] == 403
        assert rt['ov_proxy_cross_tenant_status'] == 403
        assert rt['vefaas_cross_unit_get_status'] == 404
        assert rt['vefaas_unit_key_admin_delete_status'] == 403
        assert rt['heron_deleted_zero_residue'] is True
        assert rt['heron_ov_tombstone_verified'] is True
        assert rt['neighbour_crane_intact_after_delete'] is True


def test_metric_6_wire_contract_and_committed_benchmark_evidence(tmp_path: Path) -> None:
    m6 = bench.measure_metric_6_compatibility(tmp_path)

    ts_rt = m6['ts_pi_durable']
    assert ts_rt['wire_endpoints_passed'] == 19
    assert ts_rt['wire_endpoints_total'] == 19
    assert all(ts_rt['wire_endpoint_details'].values()), ts_rt['wire_endpoint_details']
    assert ts_rt['desk_operations_verified'] is True
    assert ts_rt['model_proxy_verified'] is True

    py_rt = m6['python_2x']
    assert py_rt['wire_endpoints_total'] == 19
    # Optional PR #9463 `/api/lifecycle/{drain,wait-drained}` may return 404 on pre-#9463 snapshots (`runtime.py:345`);
    # all 17 core Bot Unit endpoints (including `/api/bot-unit/drain`) must pass unconditionally.
    optional_pr9463 = {'lifecycle_begin_drain', 'lifecycle_wait_drained'}
    for ep_id, passed in py_rt['wire_endpoint_details'].items():
        if ep_id not in optional_pr9463:
            assert passed is True, (ep_id, py_rt['wire_endpoint_details'])
    assert py_rt['wire_endpoints_passed'] in (17, 19)
    assert py_rt['desk_operations_verified'] is True
    assert py_rt['model_proxy_verified'] is True

    eq = m6['ecosystem_portability_quantification']
    assert eq['wire_portable_capabilities_count'] == 12
    assert eq['python_in_process_non_portable_count'] == 5

    evidence_path = REPO_ROOT / 'evidence/dual_runtime_6metrics.json'
    report_path = REPO_ROOT / 'DUAL_RUNTIME_BENCHMARK_REPORT.md'
    assert evidence_path.is_file(), 'evidence/dual_runtime_6metrics.json must exist'
    assert report_path.is_file(), 'DUAL_RUNTIME_BENCHMARK_REPORT.md must exist'

    evidence = json.loads(evidence_path.read_text(encoding='utf-8'))
    m1_ev = evidence['metrics']['metric_1_crash_recovery_and_outbox']
    for key in ('python_2x', 'ts_pi_durable'):
        assert m1_ev[key]['pass_count'] == 5
        assert set(m1_ev[key]['boundaries'].keys()) == {'K0', 'K1', 'K2', 'K3'}
        assert all(m1_ev[key]['boundaries'][b]['passed'] for b in ('K0', 'K1', 'K2', 'K3'))
    assert evidence['metrics']['metric_4_lifecycle_latency']['python_2x']['cycles'] >= 3
    assert evidence['metrics']['metric_4_lifecycle_latency']['ts_pi_durable']['cycles'] >= 3
