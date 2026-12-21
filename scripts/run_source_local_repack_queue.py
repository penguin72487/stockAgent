#!/usr/bin/env python3
"""Drain bounded fixed E or D-source repacks through the original owner."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from contextvars import ContextVar
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import threading
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from stockagent.data_sync import semantic_link_promotion, source_repack_bloat, staged_head_capacity_relief, stream_repack, workspace_volume
from stockagent.data_sync.immutable_replication import open_readonly_no_symlinks
from stockagent.data_sync.cold_primary import _check_d_primary_mount
from stockagent.data_sync.dataset_migration import private_history_root
from stockagent.data_sync.dataset_version_layout import version_policy
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json, validate_slug
from stockagent.data_sync.packed_snapshots import (
    ALIAS_ARCHIVE_FORMAT, ALIAS_SNAPSHOT_SCHEMA_VERSION, SOURCE_DATASET_PACK_LAYOUT,
    _canonical_json_bytes, resolve_latest_packed, resolve_packed_snapshot_id,
)
from scripts.publish_data_releases import DEFAULT_CATALOG, _load_catalog, _source_path

CONFIG = ROOT/'configs/data_sync/source_local_repack_queue.json'
GENERATION_HOLDS = ROOT/'configs/data_sync/source_local_repack_generation_holds.json'
CONTRACT = 'stockagent.source_local_repack_queue.v1'
DISCOVERY_CONTRACT = CONTRACT+'.discovery-v15'
# Fixed archived research is distinct from mutable provider workspaces. Only
# these exact dataset/root/role triples may cross the broad provider-name filter.
PUBLIC_RESEARCH_REPACK_COHORTS = {
    'tw-public-research-finlab-2014-v4': (
        'data_tw_public_research_finlab_2014_v4', 'private-owner-research-training-not-live-or-strict-pit'),
}
# These are already-archived, immutable research outputs, not preparation
# workspaces. Bind the exact original manifest as well as its source folder.
# The original writer still fences the current head and preserves every pin.
PUBLIC_FIXED_ARCHIVE_REPACKS = {'legacy-vast-return-0107af147fc2a62f9f821470': ('markets/tw_day_trade_factorized_values_20261006_no_basis_flat_bf16_tf32_b128_v1',
                                                 'b7b324b857d9df16094d4111dd939d66f5c941cff0a075ba84f2e1aafb7700df'),
 'legacy-vast-return-021695194f7408cd4350880e': ('markets/tw_day_trade_factorized_panel_20261004_v1/code-release-v12',
                                                 'f796e93a334efc03548707bbf0a4ea3fc0f903e64dac259712d3e9ce7da0874e'),
 'legacy-vast-return-0b1cec405d28d1a1e9eb05dd': ('markets/tw_day_trade_factorized_panel_20261004_v1/code-release-v5',
                                                 '675b52c60346afe1c2d48c02747b2be3d44247a6c5ca33061f43b592453e8a4d'),
 'legacy-vast-return-21a8ba4da886ffb400598126': ('markets/tw_day_trade_factorized_values_20261005_gaprepair_v4',
                                                 'c0535e587e6ba3e9b53f021a287bbc75035cdf089a22ec69e0d64946c6500168'),
 'legacy-vast-return-24fd9f9c77df5e6a31d905ee': ('markets/tw_day_trade_factorized_panel_20261004_v1/code-gaprepair-v14',
                                                 'dbc88d11420631d6f6ac956e597a1cfe12e61da533f6da0f32004933f2649ee4'),
 'legacy-vast-return-2ab4a2480adf5efa49896f8d': ('markets/tw_day_trade_factorized_panel_20261004_v1/prepared-v5',
                                                 '600a186cd1c774fb00a10f555d78832846457ab266452bd34ff6088462e29ffb'),
 'legacy-vast-return-2c67083efc3664ad7dc75b46': ('markets/tw_day_trade_factorized_panel_20261004_v1/runtime-cache',
                                                 '55ad7cac63252844b7d490945860436590f90dcd03e5a7b87ae6dc11e7ad7a95'),
 'legacy-vast-return-2e5193db3bb2a3635ee427e6': ('markets/tw_day_trade_factorized_panel_20261004_v1/prepared-v1',
                                                 'fc91f607b1e50e323cfe784b601f56a53f19970b113289176a8d0b639707a6b3'),
 'legacy-vast-return-313ab43ee3d6d9c4ae9e00f9': ('markets/tw_day_trade_factorized_panel_20261004_v1/code-v3',
                                                 '386275c4e94530b890415a1fb5626706f6dbef2f3b671cddf3d08b23381f258a'),
 'legacy-vast-return-326d3469d5ec40394b66fcd4': ('markets/tw_day_trade_factorized_panel_20261004_v1/prepared-v3',
                                                 'b17ae9baa029b0fffad935210b065f09c7897043b1ac85b6232b95034def23e2'),
 'legacy-vast-return-331b0138ec4b15f33a4bfce2': ('markets/tw_day_trade_factorized_panel_20261004_v1/code-v13',
                                                 '2220889b0d17c16e1e8992e504f2913944282759f2d516d5a214ed07441cb1c1'),
 'legacy-vast-return-335932ae06bf17c5bf2a0940': ('markets/tw_day_trade_factorized_panel_20261004_v1/training-operation-dtype-v3',
                                                 'baf7ee85690e03d2ed096cc3d5f97043d30611b0611d36a313830fdad15875d0'),
 'legacy-vast-return-339f2768b3eec059c8d80b38': ('markets/tw_day_trade_factorized_panel_20261004_v1/code-v12',
                                                 '0aab5d29cc5618953bad8b02e315bbe0448541fee7c226b17790ddddbd27d349'),
 'legacy-vast-return-46bca53f59b072f228080105': ('markets/tw_day_trade_factorized_panel_20261004_v1/code-v2',
                                                 '340dc13ba1fb52b73d6fddb2751f658a4f67c323073347abfc9571f32093da17'),
 'legacy-vast-return-57a1e28378d8c4c2b46760ab': ('markets/tw_day_trade_factorized_values_20261005_no_basis_saved_activations_v1',
                                                 'a06043de56d6fbd8811348154a5c0ecea3f9b09291b55f63635c288e1e002968'),
 'legacy-vast-return-5926eb54b2a35d1fdef2c28a': ('markets/tw_day_trade_factorized_panel_20261004_v1/code-release-v1',
                                                 '4373f99d5e64a23464ded3e44924d8a92d0182021b036e7d4e70bd9667a4ef8a'),
 'legacy-vast-return-5f9f067bd0b1ee051f99bcdf': ('markets/tw_day_trade_factorized_panel_20261005_gaprepair_v4',
                                                 '4815115a63b2fc6370f524b206e807ce7fa64b9d071626c0a2a204a8d343e57e'),
 'legacy-vast-return-5fd9307877de59671a1c3e32': ('markets/tw_day_trade_factorized_panel_20261004_v1/code-v4',
                                                 '80d9c5330476780e00cb14563f1983674dd8e83a2f0733d0e7adbe37abbaa379'),
 'legacy-vast-return-66daa4e0af6efbfc9a5658e2': ('markets/tw_day_trade_factorized_values_20261005_no_basis_v1',
                                                 '3e46e235c26b0321c1e7ebf503a0b42e5c7a8dd92e847235b25977ff8ab13f0a'),
 'legacy-vast-return-6bc70ac29a978fda46ac7052': ('markets/tw_day_trade_factorized_panel_20261004_v1/code-release-v9',
                                                 'ee3de9f34dd550c37d386f286163803ad7e95a0734786d9fa2c6d61ed27bbb92'),
 'legacy-vast-return-6d0524566b2bfebb3b32972c': ('markets/tw_day_trade_factorized_panel_20261004_v1/code-v9',
                                                 '945511ab39553a758a9fd9e697fedc4cd4f6c0b433567a24ea0bd5cea5a616fa'),
 'legacy-vast-return-70e9e38598e00a21ea6c7406': ('markets/tw_day_trade_factorized_panel_20261004_v1/code-v10',
                                                 '156d4b393939fe3c6b3c88d321adfae6542b6cd04135339f99935d1cb11679dd'),
 'legacy-vast-return-77b91b59ac61838cfbcd99c3': ('markets/tw_day_trade_factorized_panel_20261004_v1/prepared-v2',
                                                 '7c9250cba57f8179157f1d4c0405059e1029156d9b79fd018df0d1b482298bb6'),
 'legacy-vast-return-792509b6568d1a195f171315': ('markets/tw_day_trade_factorized_panel_20261004_v1/accepted-code-v1',
                                                 'a50d309ad814b4436037764474fa264adc610378076ec8e00b9e1cef084e1a2c'),
 'legacy-vast-return-9041aa2e79f9c07f6e7dab67': ('markets/tw_day_trade_factorized_panel_20261004_v1/training',
                                                 '35c000ad72c7d6ef59e087cbc82590256850653d36d29d8b01ee7fbd948991e7'),
 'legacy-vast-return-98149296f41bd86c2bbaa564': ('markets/tw_day_trade_factorized_panel_20261004_v1/code-release-v10',
                                                 '231462c8da5b54f897a873098a6d8c17104f9e26c3aa76578b5e548a99bc0f0e'),
 'legacy-vast-return-a0a49ea68a9c38126fba4dc5': ('markets/tw_day_trade_factorized_panel_20261004_v1/code-release-v13',
                                                 '33760cd967467bae5b3838b6b09d13b1c9936828c50fe60c5ee0cf534f71f57b'),
 'legacy-vast-return-a5401ddf91214224f2be78f1': ('markets/tw_day_trade_factorized_panel_20261004_v1/code-v5',
                                                 '3ccc57dba539a49adaf8773fdee03d57316c57c2d005a2a7ed9c1644ed1fc84d'),
 'legacy-vast-return-ac3f720fc38c4ce29f23852a': ('markets/tw_day_trade_factorized_values_20261005_no_basis_v2',
                                                 'b65d058c09c1f7613e2acfe0bb3f777c059da0eb33aa2bd068819922861ea4a1'),
 'legacy-vast-return-affde1fcdf1c5e267b6d353f': ('markets/tw_day_trade_factorized_panel_20261004_v1/code-v6',
                                                 'b3222635ec9e4618f6266e395091a2693af5d139ba63d58e2492f58f0046ac67'),
 'legacy-vast-return-b21ae5980e0de224584d52f8': ('markets/tw_day_trade_factorized_panel_20261004_v1/code-release-v4',
                                                 '25650ff26530ab3273e75059dae5e769ee33cfab78e4d12e1e837abd882d7c25'),
 'legacy-vast-return-bf16a7c244b0091206cb5d7c': ('markets/tw_day_trade_factorized_panel_20261004_v1/code-release-v2',
                                                 'd28c0894512ee6c6422cc7ea2d5ea06beec9052f173209a697bebfcc6b33d447'),
 'legacy-vast-return-c63645aae5fb229e91b8164f': ('markets/tw_day_trade_factorized_panel_20261004_v1/code-release-gaprepair-v14',
                                                 'cedda03fa7ce7275d07bf0b310be569fb1530d120dd566bbdc4a2fbf787c8a05'),
 'legacy-vast-return-c8778c5898d80ceaf3ecfe7e': ('markets/tw_day_trade_factorized_values_20261006_no_basis_flat_bf16_tf32_b128_scale_separated_cash_v1',
                                                 '18227f6a6ea172d98b22e33fdb02eeae1f0fcb9ca630f98d01cff3a6f4582015'),
 'legacy-vast-return-ca77234d81076faf50c4448c': ('markets/tw_day_trade_factorized_panel_20261004_v1/training-operation-dtype-v2',
                                                 'd66e8059a8ac6e5f7a62de98ebe4e8d735fefa9c67a0c1c21f7becc25c6fa99d'),
 'legacy-vast-return-e6f813e915ecbce65f5c4717': ('markets/tw_day_trade_factorized_panel_20261004_v1/training-operation-dtype-v4',
                                                 '6a2d88f38d44b3069d5a6a4bd1b36ba4794778e6a37f9e41eeffa87bfbfb80ac'),
 'legacy-vast-return-ea00c001706d21dd1290c171': ('markets/tw_day_trade_factorized_panel_20261004_v1/code-v7',
                                                 '27e001ef070706054faa842c91b6e46e8d2e4eafc47c89b93842d997828eb178'),
 'legacy-vast-return-ee1dab806e7da0b37c2f69b5': ('markets/tw_day_trade_factorized_panel_20261004_v1/code-release-v3',
                                                 '390220753da3d72d898db179af0c9992834c72606e68299447cdbf0e25b3b1a4'),
 'legacy-vast-return-efe8ef0543f2be38409fe3cf': ('markets/tw_day_trade_factorized_values_20261007_no_basis_scale_separated_cash_annual_v1',
                                                 'cbf04e6aff89133a8312bb7362e12c5ed1d468666d72348174ec8c5d7f0a73a7'),
 'legacy-vast-return-f23e1e701d48f51865e34a7f': ('markets/tw_day_trade_factorized_panel_20261004_v1/code-v11',
                                                 'ebb33d5ce60bfe22668093f1d97a18af778e4071a8bc32a99c1471a222a6d75e'),
 'legacy-vast-return-f36ad240682e817cdcaf7464': ('markets/tw_day_trade_factorized_values_20261005_no_basis_v3',
                                                 '208986a1577246ebf260c40a438d4a87c6ca1a760c12aace00ee8a22327b84ec'),
 'legacy-vast-return-fa8a5950ff1249394ab024ce': ('markets/tw_day_trade_factorized_panel_20261004_v1/code-release-v6',
                                                 '68d3126c32c9fc8e3de6c7b7ca210f5c85c38a43420aa5a2f98b3f378c4e8de9'),
 'legacy-vast-return-fb16f54ae9ca29efef1bd400': ('markets/tw_day_trade_factorized_values_20261005_svd32_v1',
                                                 '15f0b3a0009df11874b3217dce7130329360de95427e3cbe8392bb564e5cca29'),
 'legacy-vast-return-fc9f8ed330fb74d64d7c5893': ('markets/tw_day_trade_factorized_panel_20261004_v1/code-release-v7',
                                                 'e3cfa898b875cdcd1d63b20919e14921a7c6cd599919a6729e5c2d06495ebd41'),
 'legacy-vast-return-fed7f1fafa08f4361ab4f4b0': ('markets/tw_day_trade_factorized_panel_20261004_v1/code-release-v11',
                                                 '5adaea4ec124a442bae4414134d7b161a65dc64371991abd87f7d16edbbe289c'),
 'legacy-wsl-offline-6c8cda729fad5843d1be837c': (
     'benchmarks/running_services_20261013/factorized-block-reuse-20261016a',
     '5b3ecfbf34ee0c60a3fdfeff178b30a0a1ff978447ff21ea9bef56b319316271'),
 'legacy-wsl-offline-7365654ac777f12d8b847ba5': (
     'benchmarks/finlab-finmind-throughput-20261018/reservation',
     '3df72ab6cd419c83ebed66afc1034b563585647e721a13a97cd8bd7ce3b62a27'),
 'legacy-wsl-offline-929955edbf9d4b282cc02d0c': (
     'benchmarks/running_services_20261013/finmind_release_reserve_20261015.3tw97C',
     '90a52fdac7d566b92b7cb4824b32ac88b53311a837172ace1007b7b7353a4061'),
 'legacy-wsl-offline-ee749013dfa13e7dae5a446d': (
     'benchmarks/running_services_20261013/finmind-group-status-abba-v2-20261015-fixture',
     '7f3e684a0ec6dc3006b495fa1b5a711b1e3a9d7470e9425b6f11047077a05ee4')}

# These exact completed cold returns are immutable too, but use their original
# training-root/role contract rather than the legacy archive wrapper above.
PUBLIC_FIXED_TRAINING_REPACKS = {
    'artifact-auto-complete-fold-candidate-318b70f55bc2e3ad': (
        'markets/tw_day_trade_factorized_values_20261006_no_basis_runtime_optimized_v1/complete-fold-candidate',
        '327e4cd9631827602a152f1ba7319b7bb114c4f934d860358bee96cd34d25243'),
    'artifact-auto-complete-fold-candidate-6ea8a674cfb1f1ee': (
        'markets/tw_day_trade_factorized_values_20261005_no_basis_payload_cache_v1/complete-fold-candidate',
        '99a85582467d3b3feb3ac3da4dc00abad136ca1a744038c83e3cc964688b27db'),
    'artifact-auto-complete-fold-control-5c5513187d4945b9': (
        'markets/tw_day_trade_factorized_values_20261005_no_basis_payload_cache_v1/complete-fold-control',
        '0577b48d5c3457b0d3f123b9e2a14ab086c71a2c798942e76ad8aa66d51f9d5e'),
    'artifact-auto-engineering-fold11-3e-62c565ec2e10b49b': (
        'markets/tw_day_trade_factorized_values_20261005_no_basis_v3/engineering-fold11-3e',
        '115ce0bc6f4e34ef27163902ce6a9efc5e5e793fdeeab4a14d44a8d898a767c3'),
    'artifact-auto-smoke-bf16-v4-4d372a90653f6b5d': (
        'markets/tw_day_trade_factorized_values_20261005_gaprepair_v4/smoke-bf16-v4',
        'b27624a9205a58435365c3474f5e582f9282155e740cb1b87c0fd09697006a0b'),
    'artifact-auto-training-bf16-22d78a855c3a9835': (
        'markets/tw_day_trade_factorized_values_20261006_no_basis_flat_bf16_tf32_b128_scale_separated_cash_v1/training-bf16',
        '64d488f051d82e499aa4a5763aebb8988efb3f2ac6c337a930f888aab0420066'),
    'artifact-auto-training-bf16-6054a9ca8cef1ec9': (
        'markets/tw_day_trade_factorized_values_20261006_no_basis_flat_bf16_tf32_b128_v1/training-bf16',
        '1dc3cec69ff080c7e69079b2447df018f257a1ba6357191c564f04dae57a3d0d'),
    'artifact-auto-training-bf16-7095c3c9328488ff': (
        'markets/tw_day_trade_factorized_values_20261007_no_basis_scale_separated_cash_annual_v1/training-bf16',
        'e10b5b17ab0795b74f965695a8908975f0d6d953292c699136f3974dacc09cd5'),
}


def immutable_research_repack_registered(name: str) -> bool:
    return (name in PUBLIC_RESEARCH_REPACK_COHORTS or name in PUBLIC_FIXED_ARCHIVE_REPACKS
            or name in PUBLIC_FIXED_TRAINING_REPACKS)


def fixed_cold_discovery_catalog(catalog: list[dict]) -> list[dict]:
    """Prioritize exact immutable enrollments without changing export policy.

    These ephemeral entries select the public cold authority only. They are
    never published as a catalog, and an explicit catalog exclusion wins.
    """
    present = {item.get('dataset') for item in catalog}
    fixed = set(PUBLIC_RESEARCH_REPACK_COHORTS) | set(PUBLIC_FIXED_ARCHIVE_REPACKS) | set(PUBLIC_FIXED_TRAINING_REPACKS)
    return list(catalog) + [{'dataset': name, 'publish': True} for name in sorted(fixed-present)]


def immutable_research_repack_allowed(name: str, manifest: dict) -> bool:
    expected = PUBLIC_RESEARCH_REPACK_COHORTS.get(name)
    source, metadata = manifest.get('source'), manifest.get('metadata')
    if not isinstance(source, dict) or not isinstance(metadata, dict):
        return False
    fixed = PUBLIC_FIXED_ARCHIVE_REPACKS.get(name)
    if fixed is not None:
        relative, digest = fixed
        return (source.get('snapshot_root_name') == 'archive'
                and metadata.get('source_relative_root') == relative
                and hashlib.sha256(_canonical_json_bytes(manifest)).hexdigest() == digest)
    training = PUBLIC_FIXED_TRAINING_REPACKS.get(name)
    if training is not None:
        relative, digest = training
        return (source.get('snapshot_root_name') == Path(relative).name
                and metadata.get('artifact_relative_root') == relative
                and metadata.get('transport_role') == 'cold-full-run'
                and metadata.get('completion_contract') == 'training-lifecycle-v1'
                and hashlib.sha256(_canonical_json_bytes(manifest)).hexdigest() == digest)
    if expected is None:
        return False
    root, role = expected
    return (source.get('snapshot_root_name') == root and metadata.get('role') == role
            and all(metadata.get(key) in (None, root) for key in ('source_relative_root', 'artifact_relative_root')))


def valid_dataset_slug(value) -> bool:
    """Use the canonical archive alphabet without normalizing an identity."""
    if not isinstance(value, str):
        return False
    try:
        return validate_slug(value, 'dataset') == value
    except SnapshotError:
        return False


def missing_cold_inventory(stderr: str) -> bool:
    """Recognize a missing content-addressed D inventory, not an arbitrary I/O error."""
    match = re.search(r"FileNotFoundError: \[Errno 2\] No such file or directory: "
                      r"['\"]\/srv\/stockagent-packed\/objects\/inventories\/([0-9a-f]{2})\/"
                      r"([0-9a-f]{64})\.jsonl\.gz['\"]", stderr)
    return bool(match and match.group(2).startswith(match.group(1)))


def dataset_publication_owner_busy(stderr: str, dataset: str) -> bool:
    """Identify only this dataset's canonical lock, never a shared lock."""
    if not valid_dataset_slug(dataset):
        return False
    if dataset == 'retention-global':
        return False  # Its generated name collides with the shared owner.
    expected = f'PackedPublicationBusy: publication owner busy: publish-{dataset}.lock'
    owner_errors = [line.strip() for line in stderr.splitlines()
                    if line.strip().startswith('PackedPublicationBusy: publication owner busy: ')]
    return owner_errors == [expected]


def private_source_enrollment_sha() -> str:
    datasets = stream_repack.PRIVATE_REPACK_DATASETS
    if isinstance(datasets, stream_repack._PrivateRepackDatasets):
        # Policy identity is not another head census. The original discovery
        # owner still enumerates/validates candidates and their head generations.
        # Creating/removing/replacing a dataset directory changes this parent
        # epoch; rewriting a head inside it was never a policy change.
        import stat
        try:
            info = (stream_repack.PRIVATE_REPACK_ROOT/'heads').lstat()
            if not stat.S_ISDIR(info.st_mode):
                raise ValueError('private head namespace is redirected')
            namespace = ['directory-epoch-v1', info.st_dev, info.st_ino, info.st_mode,
                         info.st_uid, info.st_gid, info.st_mtime_ns, info.st_ctime_ns]
        except (OSError, ValueError) as error:
            namespace = ['unavailable', type(error).__name__]  # Discovery separately preserves its error.
    else:
        namespace = ['explicit-policy', *sorted(datasets)]
    values = ['policy-and-namespace-epoch-v1', stream_repack.PRIVATE_REPACK_POLICY,
              *stream_repack.PRIVATE_REPACK_EXCLUDED_TOKENS,
              json.dumps(namespace, separators=(',', ':')),
              json.dumps(stream_repack.PRIVATE_PROVIDER_ROOTS, sort_keys=True, separators=(',', ':')),
              json.dumps(stream_repack.PRIVATE_FIXED_SOURCE_REPACKS, sort_keys=True, separators=(',', ':')),
              json.dumps(PUBLIC_RESEARCH_REPACK_COHORTS, sort_keys=True, separators=(',', ':')),
              json.dumps(PUBLIC_FIXED_ARCHIVE_REPACKS, sort_keys=True, separators=(',', ':')),
              json.dumps(PUBLIC_FIXED_TRAINING_REPACKS, sort_keys=True, separators=(',', ':'))]
    return hashlib.sha256('\n'.join(values).encode()).hexdigest()


def testing_disposition():
    """Read the existing exact discard policy; invalid policy excludes nothing."""
    from stockagent.data_sync.testing_disposition import DEFAULT_POLICY, load_policy
    try:
        return load_policy(DEFAULT_POLICY) if DEFAULT_POLICY.exists() else None
    except (OSError, ValueError, TypeError, KeyError, SnapshotError) as error:
        print('testing disposition unavailable: '+type(error).__name__, file=sys.stderr)
        return None


def discovery_is_fresh(value, now: float, *, disposition=None) -> bool:
    if not isinstance(value, dict) or value.get('contract') != DISCOVERY_CONTRACT:
        return False
    next_scan = value.get('next_scan_epoch')
    return (value.get('private_source_enrollment_sha256') == private_source_enrollment_sha()
            and value.get('testing_disposition_identity_sha256') ==
                (disposition.get('identity_sha256') if disposition else None)
            and type(next_scan) in (int, float) and math.isfinite(next_scan) and next_scan > now)


def retained_head_changed(workspace: Path, cold: Path, queued: list[dict]) -> bool:
    """Wake a space-blocked queue when its current D head can be kept in place."""
    from stockagent.data_sync import retained_source_layout as retained

    for row in queued:
        if not isinstance(row, dict) or row.get('reason') != 'workspace_capacity':
            continue
        name = row.get('dataset')
        if not isinstance(name, str):
            continue
        scope = retained.SCOPES.get(name)
        if scope is None or scope != row.get('origin') or row.get('historical_snapshot_id'):
            continue
        try:
            expected = row['expected_manifest_sha256']
            if os.path.lexists(retained.stage_path(workspace, name, expected)):
                continue  # The exact old journal still has its own owner.
            authority = cold/'.local-state/private-history' if scope == 'private_cold' else cold
            current = resolve_latest_packed(authority, name, require_objects=False)
            if (current.manifest_sha256 != expected
                    and retained.eligible(retained.stage_path(workspace, name, current.manifest_sha256),
                                          name, current.manifest)):
                return True
        except (OSError, KeyError, TypeError, ValueError, SnapshotError):
            continue
    return False


# Large immutable catalogs can legitimately exceed 15 minutes on the HDD.
# The systemd maintenance window remains the outer bound; a shorter child
# timeout caused complete scans to restart without ever reaching deletion.
RETIRE_CHILD_TIMEOUT_SECONDS = 6900
HISTORY_ANCHOR_RECHECK_SECONDS = 15*60
HISTORY_SCHEDULING_SHA256 = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
MAX_CONSECUTIVE_DIRECT_RETIREMENTS = 4
# A positive observation only delays the exact pinned item; missing or stale
# hints always return to the original owner and its full locked checks.
PIN_HINT_MAX_AGE_SECONDS = 120
PIN_HINT_RETRY_SECONDS = 300
RETIRE_IMPLEMENTATION_SHA256 = hashlib.sha256(b''.join(path.read_bytes() for path in (
    ROOT/'scripts/retire_stream_repacked_release.py', ROOT/'scripts/retire_superseded_repack_history.py',
    ROOT/'scripts/retire_binance_archive_semantic.py', ROOT/'scripts/retire_latest_fixed_generation.py',
    ROOT/'scripts/promote_latest_fixed_generation.py',
    ROOT/'scripts/deduplicate_latest_fixed_generation.py', ROOT/'stockagent/data_sync/shared_object_dedup.py',
    ROOT/'stockagent/data_sync/semantic_link_retirement.py', ROOT/'stockagent/data_sync/semantic_link_promotion.py',
    ROOT/'stockagent/data_sync/latest_repack_successor.py',
    ROOT/'stockagent/data_sync/repack_retirement.py', ROOT/'stockagent/data_sync/superseded_repack_history.py',
    ROOT/'stockagent/data_sync/manifest_reference_cache.py',
    ROOT/'stockagent/data_sync/private_handoff_retirement.py',
    ROOT/'stockagent/data_sync/private_repack_history.py',
    ROOT/'stockagent/data_sync/ordinary_archive.py',
    ROOT/'stockagent/data_sync/packed_metadata.py',
    ROOT/'stockagent/data_sync/packed_snapshots.py',
    ROOT/'stockagent/data_sync/retained_source_layout.py',
))).hexdigest()


def run_observed(command, *, on_heartbeat, timeout=None, progress_probe=None):
    """Heartbeat a child; optionally bound inactivity rather than total time.

    Only callers with a source-bound progress probe may extend the deadline.
    A heartbeat or a rewritten timestamp alone never proves forward progress.
    """
    started = time.monotonic()
    last_progress = started
    previous = progress_probe() if progress_probe is not None else None
    with subprocess.Popen(command, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          text=True) as process:
        while True:
            basis = last_progress if progress_probe is not None else started
            remaining = None if timeout is None else timeout - (time.monotonic()-basis)
            if remaining is not None and remaining <= 0:
                process.kill()
                process.communicate()
                raise subprocess.TimeoutExpired(command, timeout)
            try:
                stdout, stderr = process.communicate(timeout=min(30, remaining) if remaining else 30)
                return subprocess.CompletedProcess(command, process.returncode, stdout, stderr)
            except subprocess.TimeoutExpired:
                if progress_probe is not None:
                    current = progress_probe()
                    if current is not None and current != previous:
                        previous, last_progress = current, time.monotonic()
                on_heartbeat()


def discover_fixed_sources(workspace: Path, cold: Path, *, catalog=None) -> list[dict]:
    """Find complete E copies with the same shape as a current D release.

    This is a cheap candidate search, not a content acceptance. The original
    publisher binds the D head and compares all names and SHA while packing.
    FinLab/FinMind/TEJ remain with their concurrent original migration owner.
    """
    catalog = _load_catalog(DEFAULT_CATALOG) if catalog is None else catalog
    if cold == Path('/srv/stockagent-packed'):
        _check_d_primary_mount(cold)
    owners = {str(_source_path(item).absolute()): item for item in catalog}
    root = workspace/'migration'
    intents = sorted(root.glob('*/intent.json'))
    if len(intents) > 4096:
        raise SnapshotError('too many E migration intents to discover safely')
    result = {}
    for path in intents:
        try:
            if path.is_symlink() or (path.parent/'copy-result.json').is_symlink():
                continue
            if path.stat().st_size > 128 * 1024 or (path.parent/'copy-result.json').stat().st_size > 128 * 1024:
                continue
            intent = json.loads(path.read_text())
            copied = json.loads((path.parent/'copy-result.json').read_text())
            if not isinstance(intent, dict) or not isinstance(copied, dict):
                continue
            item = owners.get(intent.get('source'))
            if not item:
                continue
            name = item.get('dataset', '')
            if any(token in name.lower() for token in ('finlab', 'finmind', 'tej')):
                continue
            source = Path(intent['destination'])
            if (copied.get('contract') != 'workspace_exact_relocation_v1'
                    or copied.get('state') != 'exact_destination_readback_verified'
                    or copied.get('excluded_subtrees', []) or copied.get('source_namespace_unchanged') is not True
                    or not source.is_absolute() or not source.is_relative_to(workspace)
                    or source.is_symlink() or source.resolve(strict=True) != source or not source.is_dir()):
                continue
            # Candidate discovery needs only the fixed head and manifest.
            # The actual publisher checks object presence after admission;
            # stat-ing every cold object every 15 minutes creates HDD seeks.
            latest = resolve_latest_packed(cold, name, require_objects=False)
            manifest = latest.manifest
            if (manifest['archive'].get('new_pack_layout') == 'source-dataset-v1'
                    or copied.get('files') != manifest['source']['files']
                    or copied.get('logical_bytes') != manifest['source']['logical_bytes']):
                continue
            stamp = copied.get('observed_at_epoch')
            stamp = float(stamp) if type(stamp) in (int, float) and 0 <= stamp < 2**53 else 0.0
            candidate = {'dataset': name, 'source': str(source),
                         'expected_manifest_sha256': latest.manifest_sha256}
            if name not in result or (stamp, str(source)) > (result[name][0], result[name][1]['source']):
                result[name] = (stamp, candidate)
        except (OSError, ValueError, RuntimeError, KeyError, TypeError):
            continue
    # Stable ordering makes the next candidate reproducible across scans.
    return [result[name][1] for name in sorted(result)]


def source_local_compaction_worthwhile(manifest: dict) -> bool:
    """Spot a large pack pinned by a tiny unchanged tail after an update.

    The arithmetic is only a scheduling heuristic; the original repacker and
    retirement owner still verify their fixed generation and all references.
    Data that compresses below its logical size is intentionally not guessed.
    """
    archive, source = manifest.get('archive', {}), manifest.get('source', {})
    logical, files = source.get('logical_bytes'), source.get('files')
    stored, reused = archive.get('stored_bytes'), archive.get('reused_files')
    if any(type(value) is not int or value < 0 for value in (logical, files, stored, reused)):
        return False
    return (archive.get('new_pack_layout') == 'source-dataset-v1' and files >= 10
            and reused > 0 and reused * 10 <= files and stored > logical * 3 // 2
            and stored - logical >= 64 * 1024**2)


def source_layout_confirmed(cold: Path, dataset: str, manifest: dict, *, limit=32,
                            workspace=Path('/srv/stockagent-workspace')) -> bool:
    """Use the shared format proof, independent of request scheduling policy."""
    from stockagent.data_sync.repack_generation_evidence import source_layout_confirmed as prove
    return prove(cold, dataset, manifest, limit=limit, workspace=workspace,
                 resolve_snapshot=resolve_packed_snapshot_id)


def source_alias_already_shared(manifest: dict) -> bool:
    """An automatic path-by-path repack must not expand a co-located alias encoding."""
    if manifest.get('schema_version') != ALIAS_SNAPSHOT_SCHEMA_VERSION:
        return False
    archive = manifest['archive']
    if (archive.get('format') != ALIAS_ARCHIVE_FORMAT
            or archive.get('new_pack_layout') != SOURCE_DATASET_PACK_LAYOUT):
        return False
    return any(item['kind'] == 'pack' and item['stored_file_count'] < item['file_count']
               for item in archive['objects'])


def discover_cold_sources(workspace: Path, cold: Path, *, catalog=None) -> list[dict]:
    """Find catalogued D heads without scanning their potentially huge object sets.

    Admission and content checks belong to the streaming publisher.  A broken
    or temporarily absent head must not prevent independent datasets from
    being scheduled. Other active provider migration owners remain excluded.
    """
    catalog = _load_catalog(DEFAULT_CATALOG) if catalog is None else catalog
    if cold == Path('/srv/stockagent-packed'):
        _check_d_primary_mount(cold)
    result = []
    for item in catalog:
        name = item.get('dataset')
        if (item.get('publish') is False or not isinstance(name, str)
                or (not immutable_research_repack_registered(name)
                    and any(token in name.lower() for token in ('finlab', 'finmind', 'tej')))):
            continue
        try:
            latest = resolve_latest_packed(cold, name, require_objects=False)
            manifest = latest.manifest
            if (immutable_research_repack_registered(name)
                    and not immutable_research_repack_allowed(name, manifest)):
                continue
            if (not source_local_compaction_worthwhile(manifest)
                    and source_layout_confirmed(cold, name, manifest)):
                continue
            logical = manifest['source']['logical_bytes']
            files = manifest['source']['files']
            if type(logical) is not int or logical < 0 or type(files) is not int or files < 0:
                raise SnapshotError('invalid source counts')
            result.append({'dataset': name,
                'source': str(workspace/'migration/stream-source-repack-v1'/name/latest.manifest_sha256),
                'expected_manifest_sha256': latest.manifest_sha256, 'origin': 'cold',
                'logical_bytes': logical, 'files': files})
        except (OSError, ValueError, RuntimeError, KeyError, TypeError):
            continue
    return sorted(result, key=lambda row: (row['logical_bytes'], row['files'], row['dataset']))


def private_state_pin_hint(private: Path, name: str, latest, cache: dict) -> bool:
    """Delay a state snapshot already fixed by a current parent, never authorize deletion."""
    match = re.fullmatch(r'(.+)-state-[a-f0-9]{12}', name)
    if match is None:
        return False
    try:
        from stockagent.data_sync.private_handoff_retirement import _pending_preparation_protections
        if _pending_preparation_protections(private, name).get(latest.manifest.get('snapshot_id')) == latest.manifest_sha256:
            return True
    except (OSError, ValueError, RuntimeError, KeyError, TypeError):
        pass  # This is only a hint; the retirement owner's final check is mandatory.
    parent = match.group(1)
    owners = [parent]
    from stockagent.data_sync import private_source_links as links
    if parent == links.TARGET_DATASET:
        owners.append('local-tw-futures')
    for owner in owners:
        if owner not in cache:
            try:
                cache[owner] = resolve_latest_packed(private, owner, require_objects=False)
            except (OSError, ValueError, RuntimeError, KeyError, TypeError):
                cache[owner] = None
        selected = cache[owner]
        if selected is None:
            continue
        try:
            raw = selected.manifest.get('metadata', {}).get('consistent_sqlite_bindings', '[]')
            bindings = json.loads(raw)
            if not isinstance(bindings, list) or len(bindings) > 100000:
                continue
            bindings.extend(links.source_link_dependencies(links.manifest_source_links(selected)))
            if any(isinstance(row, dict) and row.get('dataset') == name
                   and row.get('snapshot_id') == latest.manifest.get('snapshot_id')
                   and row.get('manifest_sha256') == latest.manifest_sha256 for row in bindings):
                return True
        except (OSError, ValueError, RuntimeError, KeyError, TypeError):
            continue
    return False


def frozen_sqlite_layout_can_advance(name: str, manifest: dict) -> bool:
    """A parent binds an immutable observation, not its publisher's moving head.

    The original streaming owner may publish a physical successor while the
    parent's exact old release remains protected. This grants neither parent
    rebinding nor retirement, and never captures a new live database state.
    """
    meta = manifest.get('metadata', {})
    return (re.fullmatch(r'[a-z0-9][a-z0-9-]*-state-[a-f0-9]{12}', name) is not None
            and isinstance(meta, dict)
            and meta.get('role') == 'private_consistent_sqlite_state'
            and meta.get('shared_export') == 'false' and meta.get('nas_export') == 'false'
            and isinstance(meta.get('source_relative'), str) and bool(meta['source_relative']))


def discover_private_sources(workspace: Path, cold: Path, *, private=None, cursor='', limit=128,
                             with_cursor=False, on_error=lambda _error: None):
    """Rotate bounded private heads under their original local-only owner."""
    if not isinstance(cursor, str) or type(limit) is not int or not 1 <= limit <= 512:
        raise SnapshotError('invalid private discovery cursor or batch limit')
    if private is None:
        try:
            private = private_history_root(cold, version_policy(ROOT), initialize=False)
        except (OSError, ValueError, RuntimeError) as error:
            # An unavailable private authority must not block public sources.
            print('private source discovery deferred: '+str(error), file=sys.stderr)
            on_error({'dataset': None, 'reason': 'private_authority_unavailable'})
            return ([], cursor, False) if with_cursor else []
    if isinstance(stream_repack.PRIVATE_REPACK_DATASETS, stream_repack._PrivateRepackDatasets):
        heads = Path(private)/'heads'
        try:
            if (Path(private).absolute() != stream_repack.PRIVATE_REPACK_ROOT
                    or heads.is_symlink() or not heads.is_dir() or heads.resolve(strict=True) != heads):
                raise SnapshotError('private head authority is unavailable or redirected')
        except (OSError, SnapshotError):
            on_error({'dataset': None, 'reason': 'private_authority_unavailable'})
            return ([], cursor, False) if with_cursor else []
    from stockagent.data_sync.private_handoff_retirement import check_dependency_metadata
    names = set(stream_repack.PRIVATE_REPACK_DATASETS)
    if isinstance(stream_repack.PRIVATE_REPACK_DATASETS, stream_repack._PrivateRepackDatasets):
        with os.scandir(heads) as entries:
            names.update(entry.name for entry in entries if stream_repack.frozen_provider_state(entry.name)
                         and entry.is_dir(follow_symlinks=False))
    names = sorted(names)
    start = next((index for index, name in enumerate(names) if name > cursor), 0)
    ordered = names[start:]+names[:start]
    result, parent_cache = [], {}
    last, examined = cursor, 0
    # Bad or already-converted heads must not turn one refresh into an
    # unbounded HDD census; the persisted cursor visits the remainder.
    for name in ordered[:max(128, limit*4)]:
        last, examined = name, examined+1
        try:
            latest = resolve_latest_packed(private, name, require_objects=False)
            manifest = latest.manifest
            provider_state = stream_repack.frozen_provider_state(name, manifest)
            if not provider_state and not stream_repack.private_repack_source_allowed(name, manifest):
                continue
            check_dependency_metadata(manifest)
            from stockagent.data_sync.packed_snapshots import sparse_pack_reference
            sparse_frozen = frozen_sqlite_layout_can_advance(name, manifest) and any(
                sparse_pack_reference(obj) for obj in manifest.get('archive', {}).get('objects', ()))
            stage = workspace/'migration/stream-source-repack-v1'/name/latest.manifest_sha256
            from stockagent.data_sync.retained_source_layout import completion
            if completion(workspace, name, latest.manifest_sha256) is not None:
                continue
            # A fixed or in-flight transaction still uses its existing owner.
            # Discovery alone must not schedule deduplicated packs to be
            # expanded into one member per logical path when base metadata ages out.
            if source_alias_already_shared(manifest) and not os.path.lexists(stage):
                continue
            if not sparse_frozen and (provider_state or source_layout_confirmed(private, name, manifest)):
                continue
            logical, files = manifest['source']['logical_bytes'], manifest['source']['files']
            if type(logical) is not int or logical < 0 or type(files) is not int or files < 0:
                raise SnapshotError('invalid private source counts')
            row = {'dataset': name,
                'source': str(stage),
                'expected_manifest_sha256': latest.manifest_sha256, 'origin': 'private_cold',
                'logical_bytes': logical, 'files': files}
            if (private_state_pin_hint(private, name, latest, parent_cache)
                    and not frozen_sqlite_layout_can_advance(name, manifest)):
                row['dependency_pin_hint'] = True
            result.append(row)
            if len(result) >= limit:
                break
        except (OSError, ValueError, RuntimeError, KeyError, TypeError) as error:
            on_error({'dataset': name, 'reason': ('private_dependency_contract_unknown'
                if 'unsupported private dependency metadata' in str(error) else 'private_head_unavailable')})
            continue
    return (result, last, examined < len(ordered)) if with_cursor else result


def discover_other_cold_sources(workspace: Path, cold: Path, *, catalog, cursor='', limit=16,
                                disposition=None, max_checked=128, with_cursor=False):
    """Rotate a bounded batch through other immutable D heads.

    This includes older per-folder and study releases without repeatedly
    reading every large manifest. Pins and live consumers are checked by the
    separate retirement owner before any old name is removed.
    """
    from stockagent.data_sync.testing_disposition import manifest_discarded
    if (type(max_checked) is not int or not 1 <= max_checked <= 128
            or type(limit) is not int or not 1 <= limit <= 1024 or type(with_cursor) is not bool):
        raise SnapshotError('invalid cold discovery bounds')
    registered = {item.get('dataset') for item in catalog}
    root = cold/'heads'
    if root.is_symlink() or not root.is_dir() or root.resolve(strict=True) != root:
        raise SnapshotError('cold head namespace is missing or redirected')
    names = sorted(item.name for item in root.iterdir() if not item.is_symlink() and item.is_dir())
    if len(names) > 100000:
        raise SnapshotError('cold head namespace exceeds the bounded sweep')
    start = next((index for index, name in enumerate(names) if name > cursor), len(names))
    if start == len(names):
        start = 0
    ordered = names[start:] if with_cursor else names[start:] + names[:start]
    result, last, checked = [], cursor, 0
    for name in ordered[:max_checked]:
        checked += 1
        last = name
        if (name in registered or not valid_dataset_slug(name)
                or (not immutable_research_repack_registered(name) and
                    any(token in name.lower() for token in ('finlab', 'finmind', 'tej', 'factorized')))):
            continue
        try:
            latest = resolve_latest_packed(cold, name, require_objects=False)
            manifest = latest.manifest
            if disposition and manifest_discarded(manifest, disposition):
                continue
            logical, files = manifest['source']['logical_bytes'], manifest['source']['files']
            origin = ' '.join(str(value).lower() for value in (
                manifest.get('source', {}).get('snapshot_root_name', ''),
                manifest.get('metadata', {}).get('source_relative_root', ''),
                manifest.get('metadata', {}).get('artifact_relative_root', '')))
            restricted = any(token in (name+' '+origin).lower() for token in ('finlab', 'finmind', 'tej', 'factorized'))
            if (source_layout_confirmed(cold, name, manifest)
                    or (restricted and not immutable_research_repack_allowed(name, manifest))
                    or type(logical) is not int or logical < 0 or type(files) is not int or files < 0):
                continue
            result.append({'dataset': name,
                'source': str(workspace/'migration/stream-source-repack-v1'/name/latest.manifest_sha256),
                'expected_manifest_sha256': latest.manifest_sha256, 'origin': 'cold',
                'logical_bytes': logical, 'files': files})
            if len(result) >= limit:
                break
        except (OSError, ValueError, RuntimeError, KeyError, TypeError):
            continue
    result.sort(key=lambda row: (row['logical_bytes'], row['files'], row['dataset']))
    if with_cursor:
        more = checked < len(ordered)
        return result, last if more else '', more
    return result, last


def validate_entries(rows, workspace: Path, *, allow_generations=False) -> list[dict]:
    if not isinstance(rows, list) or len(rows) > 1024:
        raise SnapshotError('invalid exact-repack queue')
    seen, names = set(), set()
    for row in rows:
        if not isinstance(row, dict):
            raise SnapshotError('invalid exact-repack queue member')
        name, sha, source = (row.get(k) for k in ('dataset', 'expected_manifest_sha256', 'source'))
        if (not valid_dataset_slug(name)
                or not isinstance(sha, str) or not re.fullmatch(r'[a-f0-9]{64}', sha)
                or not isinstance(source, str) or not Path(source).is_absolute()
                or not Path(source).is_relative_to(workspace) or '..' in Path(source).parts):
            raise SnapshotError('invalid exact-repack queue member')
        origin = row.get('origin', 'workspace')
        if origin not in ('workspace', 'cold', 'private_cold'):
            raise SnapshotError('invalid exact-repack queue origin')
        if (name, sha) in seen or name in names and not allow_generations:
            raise SnapshotError('invalid exact-repack queue member')
        if row.get('origin') in ('cold', 'private_cold'):
            expected_path = workspace/'migration/stream-source-repack-v1'/name/sha
            if (Path(source) != expected_path
                    or row.get('origin') == 'private_cold' and name not in stream_repack.PRIVATE_REPACK_DATASETS
                        and not stream_repack.frozen_provider_state(name)
                    or any(type(row.get(key)) is not int or row[key] < 0
                           for key in ('logical_bytes', 'files'))):
                raise SnapshotError('invalid streaming-repack queue member')
        if ('dependency_pin_hint' in row and
                (row['dependency_pin_hint'] is not True or origin != 'private_cold')):
            raise SnapshotError('invalid private dependency hint')
        if 'historical_snapshot_id' in row:
            if origin != 'cold':
                raise SnapshotError('historical source is not a public fixed cold generation')
            validate_slug(row['historical_snapshot_id'], 'historical snapshot')
        if 'historical_shared_content' in row and (row['historical_shared_content'] is not True
                or origin != 'cold' or not row.get('historical_snapshot_id')):
            raise SnapshotError('historical shared content is not a fixed public version')
        superseded = row.get('superseded_by_manifest_sha256')
        if superseded is not None and (not isinstance(superseded, str)
                or re.fullmatch(r'[a-f0-9]{64}', superseded) is None or superseded == sha):
            raise SnapshotError('invalid exact-repack superseding generation')
        seen.add((name, sha))
        names.add(name)
    return rows


def load_queue(path: Path, workspace: Path) -> list[dict]:
    value = json.loads(path.read_text())
    if not isinstance(value, dict) or value.get('contract') != CONTRACT:
        raise SnapshotError('invalid exact-repack queue')
    rows = validate_entries(value.get('entries'), workspace, allow_generations=True)
    ordinary = [row['dataset'] for row in rows if not row.get('historical_snapshot_id')]
    if len(set(ordinary)) != len(ordinary):
        raise SnapshotError('multiple moving-source generations in configured queue')
    return rows


def merge_configured_discovery(rows: list[dict], found: list[dict]) -> list[dict]:
    """A retained historical version never shadows future moving-source work."""
    moving = {row['dataset'] for row in rows if not row.get('historical_snapshot_id')}
    existing = {(row['dataset'],row['expected_manifest_sha256']) for row in rows}
    return rows+[row for row in found if row['dataset'] not in moving
                 and (row['dataset'],row['expected_manifest_sha256']) not in existing]


def prior_published(root: Path, row: dict) -> bool:
    from stockagent.data_sync import retained_source_layout, sealed_history_retirement
    if (row['dataset'] in sealed_history_retirement.SCOPES
            and sealed_history_retirement.SCOPES[row['dataset']] == row.get('origin')
            and not row.get('historical_snapshot_id')
            and sealed_history_retirement.completion(root.parent.parent, row['dataset'], row['expected_manifest_sha256'])):
        return True
    if (retained_source_layout.SCOPES.get(row['dataset']) == row.get('origin')
            and not row.get('historical_snapshot_id')):
        if retained_source_layout.completion(root.parent.parent, row['dataset'], row['expected_manifest_sha256']) is not None:
            return True
    directory = root/row['dataset']
    if not directory.is_dir() or directory.is_symlink():
        return False
    if row.get('origin') == 'private_cold' and not row.get('historical_snapshot_id'):
        digest = row['expected_manifest_sha256']
        compact = directory/('compact-'+digest+'.json')
        if re.fullmatch(r'[a-f0-9]{64}', digest) and compact.is_file() and not compact.is_symlink():
            proof = json.loads(compact.read_bytes())
            from stockagent.data_sync import frozen_sqlite_compaction as frozen
            member=frozen.members().get(row['dataset'])
            if member and member['manifest_sha256']==digest and (
                    proof.get('old_reconstructed_sha256')!=digest or
                    proof.get('new_reconstructed_sha256')!=proof.get('manifest_sha256') or
                    not (frozen.STATE/(digest+'.handoff.json')).is_file()):
                return False
            if (proof.get('contract') == 'stockagent.frozen_sqlite_compaction.v1'
                    and proof.get('dataset') == row['dataset'] and proof.get('old_manifest_sha256') == digest
                    and proof.get('original_consistent_state_unchanged') is True
                    and proof.get('old_release_removed') is False
                    and re.fullmatch('[a-f0-9]{64}', str(proof.get('manifest_sha256','')))
                    and proof['manifest_sha256'] != digest):
                return True
    receipts = list(directory.glob('*.json'))
    if len(receipts) > 256:
        raise SnapshotError('too many repack receipts for one dataset')
    for path in receipts:
        if path.is_symlink() or not re.fullmatch(r'[a-f0-9]{64}\.json', path.name):
            continue
        try:
            receipt = json.loads(path.read_text())
        except (OSError, ValueError):
            continue
        if not isinstance(receipt, dict):
            continue
        if (receipt.get('contract') == 'stockagent.source_local_exact_repack.v1'
                and receipt.get('state') in ('new_D_head_committed_from_exact_E_source',
                    'historical_D_version_committed_from_exact_E_source')
                and (receipt.get('moving_head_updated') is False) == ('historical_snapshot_id' in row)
                and receipt.get('dataset') == row['dataset']
                and (receipt.get('private') is True) == (row.get('origin') == 'private_cold')
                and receipt.get('old_manifest_sha256') == row['expected_manifest_sha256']
                and receipt.get('new_manifest_sha256') == path.stem):
            return True
    return False


_RECEIPT_ROWS = ContextVar("source_local_retirement_rows", default=None)


@contextmanager
def retirement_receipt_turn():
    """Only scheduling projections, never pins, heads, journals or delete authority."""
    token = _RECEIPT_ROWS.set({})
    try:
        yield
    finally:
        _RECEIPT_ROWS.reset(token)


def _copy_receipt_row(row):
    # Every field is scalar except the two small, scalar-only bindings.
    return {k: v.copy() if isinstance(v, dict) else v for k, v in row.items()}


def _receipt_generation(path):
    info = path.lstat()
    if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid != os.geteuid()
            or info.st_mode & 0o022 or info.st_size > 1024**2):
        return None
    return (info.st_dev, info.st_ino, info.st_size, info.st_mode, info.st_mtime_ns, info.st_ctime_ns)


def discover_pending_retirements(root: Path) -> list[dict]:
    """Only receipts produced by the streamed repacker can authorize this path."""
    result = []
    cache = _RECEIPT_ROWS.get()
    pending_cache = {}
    # Always enumerate E names; in-place edits do not touch parent timestamps.
    with os.scandir(root) as entries:
        directories = sorted(Path(e.path) for e in entries if e.is_dir(follow_symlinks=False))
    for directory in directories:
        if directory.is_symlink():
            continue
        try:
            with os.scandir(directory) as children:
                receipts = [Path(child.path) for child in children if child.name.endswith('.json')]
        except (FileNotFoundError, NotADirectoryError, PermissionError):
            continue
        if len(receipts) > 256:
            continue
        for path in receipts:
            if not re.fullmatch(r'[a-f0-9]{64}\.json', path.name):
                continue
            try:
                before = _receipt_generation(path) if cache is not None else None
                if before is None and path.is_symlink():
                    continue
                previous = cache.get(path) if before is not None else None
                if previous and previous[0] == before:
                    if len(pending_cache) < 4096:
                        pending_cache[path] = previous
                    if previous[1] <= time.time():
                        result.append(_copy_receipt_row(previous[2]))
                    continue
                next_epoch = 0
                value = json.loads(path.read_text())
                if not isinstance(value, dict):
                    continue
                old = value.get('old_manifest_sha256')
                size = value.get('logical_bytes')
                from stockagent.data_sync import private_subset_reuse as subset, repack_retirement
                legacy = repack_retirement.legacy_e_pair(value)
                if (value.get('contract') != 'stockagent.source_local_exact_repack.v1'
                        or value.get('state') not in ('new_D_head_committed_from_exact_E_source',
                            'historical_D_version_committed_from_exact_E_source')
                        or (not legacy and value.get('source_mode') not in {'D_streamed_to_E_dataset_pack', subset.SOURCE_MODE})
                        or (value.get('source_mode') == subset.SOURCE_MODE
                            and (value.get('private') is not True or directory.name not in subset.REVIEWED_PAIRS))
                        or (value.get('private') is True and directory.name not in stream_repack.PRIVATE_REPACK_DATASETS)
                        or value.get('dataset') != directory.name or value.get('new_manifest_sha256') != path.stem
                        or not isinstance(old, str) or not re.fullmatch(r'[a-f0-9]{64}', old)
                        or type(size) is not int or size < 0):
                    continue
                if value.get('old_release_removed') is False or (legacy and value.get('old_release_removed') is True):
                    mode = 'direct'
                elif value.get('old_release_removed') is True:
                    if value.get('state') == 'historical_D_version_committed_from_exact_E_source':
                        continue  # Retained research history is deliberately pinned, not a moving sweep anchor.
                    next_epoch = value.get('history_sweep_next_epoch', 0)
                    if type(next_epoch) not in (int, float) or next_epoch > time.time():
                        continue
                    mode = 'history'
                else:
                    continue
                row = {'dataset': directory.name, 'old_manifest_sha256': old,
                       'logical_bytes': size, 'mode': mode}
                if mode == 'history':
                    if valid_dataset_slug(value.get('new_snapshot_id')):
                        row['committed_history_head'] = {'snapshot_id':value['new_snapshot_id'],
                                                         'manifest_sha256':path.stem}
                    sweep = value.get('history_retirement') or {}
                    repair = sweep.get('missing_anchor_repair') if isinstance(sweep, dict) else None
                    if (isinstance(repair, dict) and repair.get('contract') ==
                            'stockagent.missing_anchor_exact_coverage_repair.v1'
                            and repair.get('apply') is True and repair.get('state') == 'no_unpinned_history'
                            and repair.get('repair_scope') == 'remaining_history'
                            and repair.get('original_release_removed') is True
                            and repair.get('dataset') == directory.name and repair.get('original_repack_sha256') == old
                            and repair.get('missing_anchor_manifest_sha256') == path.stem
                            and repair.get('identity_sha256') == stream_repack._identity(repair)
                            and valid_dataset_slug(repair.get('fixed_anchor_snapshot_id'))
                            and re.fullmatch('[a-f0-9]{64}', str(repair.get('fixed_anchor_manifest_sha256')))):
                        row['empty_history_repair'] = {key:repair[key] for key in (
                            'identity_sha256', 'fixed_anchor_manifest_sha256', 'fixed_anchor_snapshot_id')}
                if (mode == 'direct' and value.get('state') == 'historical_D_version_committed_from_exact_E_source'
                        and value.get('packed_format') == 'historical-shared-v1'
                        and re.fullmatch('[a-f0-9]{64}',str(value.get('streaming_D_readback','')))):
                    row['shared_historical_content'] = True
                if value.get('private') is True:
                    row['private'] = True
                if before is not None:
                    if before != _receipt_generation(path):
                        continue  # Changed during parsing. Let the next observation read the new generation.
                    if len(pending_cache) < 4096 and (type(next_epoch) is int or math.isfinite(next_epoch)):
                        pending_cache[path] = (before, next_epoch, _copy_receipt_row(row))
                result.append(row)
            except (OSError, ValueError, TypeError):
                continue
    if cache is not None:
        cache.clear()
        cache.update(pending_cache)
    # Give the largest newly superseded source a turn first: its source bytes
    # are an upper bound, not a promise of reclaimable encoded bytes. The
    # individual owner still checks actual shared objects, heads and pins.
    # Older histories keep ascending order for their round-robin cursor.
    return sorted(result, key=lambda row: (row['mode'] != 'direct',
        not row.get('shared_historical_content',False),
        -row['logical_bytes'] if row['mode'] == 'direct' else row['logical_bytes'],
        row['dataset'], row['old_manifest_sha256']))


def discover_prepared_history_retirements(root: Path) -> list[dict]:
    """Find sealed, capacity-deferred builds without occupying the build owner.

    The ordinary retirement worker owns these sweeps as well.  A running
    build is deliberately excluded: an older already-running queue may still
    do its own post-build sweep before publishing its final status.
    """
    source = root/'queue-status.json'
    if source.is_symlink():
        raise SnapshotError('prepared history source queue redirected')
    try:
        status = json.loads(source.read_text())
    except FileNotFoundError:
        return []
    if not isinstance(status, dict) or status.get('contract') != CONTRACT+'.status':
        return []
    entries = status.get('entries')
    if not isinstance(entries, list) or len(entries) > 1024:
        raise SnapshotError('prepared history source queue invalid')
    stage_root = root.parent/'stream-source-repack-v1'
    result = []
    for item in entries:
        if (not isinstance(item, dict) or item.get('origin') not in ('cold', 'private_cold')
                or item.get('state') not in ('waiting', 'retrying')
                or item.get('E_prepared') is not True):
            continue
        try:
            name, digest = item.get('dataset'), item.get('expected_manifest_sha256')
            if (not valid_dataset_slug(name)
                    or not isinstance(digest, str) or not re.fullmatch(r'[a-f0-9]{64}', digest)
                    or item['origin'] == 'private_cold' and name not in stream_repack.PRIVATE_REPACK_DATASETS):
                raise SnapshotError('invalid prepared history identity')
            # A stale upstream row may outlive the successful D receipt and
            # E-stage cleanup. Do not treat the deliberately removed stage
            # as an error or rediscover it as pending work.
            if prior_published(root, item):
                continue
            stage = stage_root/name/digest
            if stage.is_symlink() or stage.resolve(strict=True) != stage:
                raise SnapshotError('prepared history stage redirected')
            prepared = stream_repack._read_prepared(stage, name, digest)
            sweep = stage/'prepared-history-sweep.json'
            if sweep.is_symlink():
                raise SnapshotError('prepared history status redirected')
            if sweep.is_file():
                previous = json.loads(sweep.read_text())
                if (not isinstance(previous, dict)
                        or previous.get('contract') != 'stockagent.source_local_prepared_history.v1'
                        or previous.get('dataset') != name or previous.get('old_manifest_sha256') != digest):
                    raise SnapshotError('prepared history status identity differs')
                next_time = previous.get('history_sweep_next_epoch', 0)
                if type(next_time) not in (int, float):
                    raise SnapshotError('prepared history retry clock invalid')
                if next_time > time.time():
                    continue
            row = {'dataset': name, 'old_manifest_sha256': digest,
                   'logical_bytes': prepared['logical_bytes'], 'mode': 'prepared_history'}
            if item['origin'] == 'private_cold':
                row['private'] = True
            result.append(row)
        except (OSError, ValueError, TypeError, KeyError, SnapshotError) as error:
            # One broken stage cannot block unrelated completed generations.
            print('prepared history discovery deferred: '+type(error).__name__, file=sys.stderr)
    return sorted(result, key=lambda row: (row['logical_bytes'], row['dataset'], row['old_manifest_sha256']))


def discover_semantic_retirements(root: Path) -> list[dict]:
    """Schedule the enrolled fixed superset through the same retirement owner."""
    directory = root.parent/'handoff-index-archive-v1/binance-public-archive'
    if directory.is_symlink() or not directory.is_dir():
        return []
    paths = list(directory.glob('semantic-promotion-*.json'))
    if len(paths) > 64:
        raise SnapshotError('semantic promotion receipt set exceeds its bound')
    result = []
    for path in paths:
        try:
            if path.is_symlink() or path.stat().st_size > 1024**2:
                continue
            value = json.loads(path.read_bytes())
            old = value.get('old_manifest_sha256')
            comparison = value.get('comparison_identity_sha256')
            size = value.get('manifest', {}).get('source', {}).get('logical_bytes')
            if (value.get('contract') != 'stockagent.semantic_link_promotion.v1'
                    or value.get('state') != 'committed' or value.get('dataset') != 'binance-public-archive'
                    or value.get('old_sources_deleted') is not False
                    or not isinstance(old, str) or re.fullmatch('[a-f0-9]{64}', old) is None
                    or not isinstance(comparison, str) or path.name != 'semantic-promotion-'+comparison+'.json'
                    or re.fullmatch('[a-f0-9]{64}', comparison) is None or type(size) is not int or size < 0):
                continue
            result.append({'dataset': 'binance-public-archive', 'old_manifest_sha256': old,
                           'logical_bytes': size, 'mode': 'semantic'})
        except (OSError, ValueError, TypeError):
            continue
    return result


def discover_latest_retirements(root: Path) -> list[dict]:
    """Retire only an explicitly selected and committed newer source head."""
    result = []
    for dataset in sorted(semantic_link_promotion.FAST_LATEST_DATASETS):
        directory = root.parent/'handoff-index-archive-v1'/dataset
        if directory.is_symlink() or not directory.is_dir():
            continue
        paths = list(directory.glob('latest-promotion-*.json'))
        if len(paths) > 64:
            raise SnapshotError('latest fixed promotion receipt set exceeds its bound')
        for path in paths:
            try:
                if path.is_symlink() or path.stat().st_size > 1024**2:
                    continue
                value = json.loads(path.read_bytes())
                old, comparison = value.get('old_manifest_sha256'), value.get('comparison_identity_sha256')
                size = value.get('manifest', {}).get('source', {}).get('logical_bytes')
                conflicts = value.get('uncompared_changed_members')
                if (value.get('contract') != 'stockagent.latest_fixed_link_promotion.v1'
                        or value.get('state') != 'committed' or value.get('dataset') != dataset
                        or value.get('old_sources_deleted') is not False
                        or value.get('changed_member_values_compared') is not False
                        or value.get('old_historical_value_coverage') != 'not_compared'
                        or not isinstance(old, str) or re.fullmatch('[a-f0-9]{64}', old) is None
                        or not isinstance(comparison, str) or path.name != 'latest-promotion-'+comparison+'.json'
                        or re.fullmatch('[a-f0-9]{64}', comparison) is None
                        or type(size) is not int or size < 0 or type(conflicts) is not int or conflicts < 0):
                    continue
                result.append({'dataset': dataset, 'old_manifest_sha256': old,
                               'logical_bytes': size, 'mode': 'latest', 'uncompared_changed_members': conflicts})
            except (OSError, ValueError, TypeError):
                continue
    return result


def discover_latest_shared_objects(root: Path) -> list[dict]:
    """Resume the fixed duplicate transaction under the existing queue owner."""
    result = []
    for dataset in sorted(semantic_link_promotion.FAST_LATEST_DATASETS):
        directory = root.parent/'handoff-index-archive-v1'/dataset
        if directory.is_symlink() or not directory.is_dir():
            continue
        paths = list(directory.glob('latest-promotion-*.json'))
        if len(paths) > 64:
            raise SnapshotError('latest fixed promotion receipt set exceeds its bound')
        for path in paths:
            try:
                if path.is_symlink() or path.stat().st_size > 1024**2:
                    continue
                value = json.loads(path.read_bytes())
                old, comparison = value.get('old_manifest_sha256'), value.get('comparison_identity_sha256')
                pending = value.get('duplicate_encoded_bytes_pending')
                if (value.get('contract') != 'stockagent.latest_fixed_link_promotion.v1'
                        or value.get('state') != 'committed' or value.get('dataset') != dataset
                        or value.get('old_sources_deleted') is not True
                        or not isinstance(old, str) or re.fullmatch('[a-f0-9]{64}', old) is None
                        or not isinstance(comparison, str) or re.fullmatch('[a-f0-9]{64}', comparison) is None
                        or path.name != 'latest-promotion-'+comparison+'.json'
                        or type(pending) is not int or pending < 0):
                    continue
                journal = directory/('shared-objects-'+comparison+'.json')
                unfinished = False
                if journal.exists() or journal.is_symlink():
                    if journal.is_symlink() or journal.stat().st_size > 4*1024**2:
                        raise SnapshotError('shared-object journal is redirected or oversized')
                    record = json.loads(journal.read_bytes())
                    unfinished = record.get('state') != 'completed'
                if pending or unfinished:
                    result.append({'dataset': dataset, 'old_manifest_sha256': old,
                                   'logical_bytes': pending, 'mode': 'dedup'})
            except (OSError, ValueError, TypeError):
                continue
    return result


def run_one_retirement(root: Path, *, on_selected=None, positive_pin_hints=None,
                       observe_publication_scopes=None, batch_heads=None, refresh_positive_pins=None,
                       private_history_heartbeat=None) -> bool:
    """Let either scheduler attempt one retirement under the same local owner."""
    root = Path(root).absolute()
    if root.is_symlink() or not root.is_dir() or root.resolve(strict=True) != root:
        raise SnapshotError('retirement queue root is missing or redirected')
    descriptor = os.open(root/'retirement-queue-owner.lock',
                         os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
    try:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return False
        return _run_one_retirement_owned(root, on_selected=on_selected,
                                         positive_pin_hints=positive_pin_hints,
                                         observe_publication_scopes=observe_publication_scopes,
                                         refresh_positive_pins=refresh_positive_pins,
                                         private_history_heartbeat=private_history_heartbeat,
                                         batch_heads=batch_heads)
    finally:
        os.close(descriptor)


def _selected_prefetch_with_heartbeat(callback, selected, save, *, interval=20.0):
    """Keep queue liveness distinct from byte progress while preparing a hint."""
    stop = threading.Event()
    failures = []
    def pulse():
        while not stop.wait(interval):
            try:
                save()
            except (OSError, ValueError) as error:
                failures.append(error)
                break
    worker = threading.Thread(target=pulse, name='retirement-prefetch-heartbeat', daemon=True)
    worker.start()
    try:
        callback(dict(selected))
    finally:
        stop.set()
        worker.join()
    if failures:
        raise failures[0]


def retirement_cooldown_active(row: dict, now: float) -> bool:
    """Use only a finite retry from this exact retirement implementation."""
    retry = row.get('retry_after_epoch') if isinstance(row, dict) else None
    if type(retry) not in (int, float) or row.get('execution_sha256') != RETIRE_IMPLEMENTATION_SHA256:
        return False
    try:
        return math.isfinite(retry) and retry > now
    except OverflowError:
        return False  # Malformed metadata must not hide a ready item.


def positive_pin_hint_applies(hints, row: dict, now: float) -> bool:
    """Use a fresh exact positive only for scheduling, never as deletion proof."""
    if not isinstance(hints, dict):
        return False
    scope = 'private_keys' if row.get('private') is True else 'keys'
    stamp, keys = hints.get('observed_at_epoch'), hints.get(scope)
    if (type(stamp) not in (int, float) or not isinstance(keys, frozenset) or len(keys) > 4096
            or row.get('mode') != 'direct'):
        return False
    try:
        if not math.isfinite(stamp) or not 0 <= now-stamp <= PIN_HINT_MAX_AGE_SECONDS:
            return False
    except OverflowError:
        return False
    return (row.get('dataset'), row.get('old_manifest_sha256')) in keys


_RETIREMENT_HEAD_BLOCKED_HINTS = set()


def handoff_completed_identity(workspace: Path, dataset: str, old_sha: str) -> str | None:
    """A completed exact peer handoff wakes one pin retry, never authorizes it."""
    try:
        from stockagent.data_sync import authoritative_head_handoff as handoff, packed_snapshots
        name = packed_snapshots.validate_slug(dataset, 'dataset')
        digest = packed_snapshots._validate_hash(old_sha, 'old manifest SHA')
        stage = Path(workspace)/'migration/authoritative-head-handoffs'/name/digest
        path = stage/'journal.json'
        if path.is_symlink() or not path.is_file() or path.stat().st_size > 65536:
            return None
        value = json.loads(path.read_text())
        request = value.get('request') if isinstance(value, dict) else None
        if (not isinstance(request, dict) or request.get('dataset') != name
                or request.get('old_manifest_sha256') != digest):
            return None
        checked = handoff._record(stage, request)
        return checked['identity_sha256'] if checked['state'] == 'completed' else None
    except (OSError, ValueError, TypeError, KeyError, SnapshotError):
        return None


def retirement_head_released_hint(workspace: str, cold: str, dataset: str, old_sha: str) -> bool:
    """Wake an old-head cooldown on a new head; the child still owns retirement.

    This is a per-process scheduling hint, not an authorization. A new timer
    invocation observes the heads again. Any unavailable or malformed metadata
    keeps the ordinary cooldown and the original owner still rechecks pins,
    references, readers and locks before touching data.
    """
    key = (workspace, cold, dataset, old_sha)
    if key in _RETIREMENT_HEAD_BLOCKED_HINTS:
        return False
    try:
        from stockagent.data_sync import packed_snapshots, repack_retirement
        name = packed_snapshots.validate_slug(dataset, 'dataset')
        digest = packed_snapshots._validate_hash(old_sha, 'old manifest SHA')
        stage = Path(workspace)/'migration/stream-source-repack-v1'/name/digest
        if stage.is_symlink() or stage.resolve(strict=True) != stage:
            return False
        prepared = stream_repack._prepared_metadata(stage, name, digest)
        old_id = packed_snapshots.validate_slug(prepared['old_snapshot_id'], 'old snapshot')
        repack_retirement._require_not_current_head(Path(cold), name, digest, old_id)
        return True  # Do not cache a release: a head may reappear before the child runs.
    except (OSError, ValueError, TypeError, KeyError, SnapshotError):
        if len(_RETIREMENT_HEAD_BLOCKED_HINTS) >= 2048:
            _RETIREMENT_HEAD_BLOCKED_HINTS.clear()
        _RETIREMENT_HEAD_BLOCKED_HINTS.add(key)
        return False


def _retirement_publication_scopes(row: dict) -> frozenset[str]:
    """Identify owner domains for a scheduling hint, not an unlink authority."""
    if row.get('mode') in {'latest', 'dedup', 'semantic'}:
        return frozenset({'public', 'private'})
    return frozenset({'private' if row.get('private') is True else 'public'})


def prior_ordinary_retirement(root: Path, row: dict, *, cached=None):
    """Read a prior owner's exact completion; never authorize new deletion."""
    if row.get('mode') != 'direct':
        return None
    try:
        from scripts.retire_stream_repacked_release import completed_ordinary_retirement
        cold = Path('/srv/stockagent-packed')
        private = row.get('private') is True
        if private:
            cold = cold/'.local-state/private-history'
        stage = root.parent/'stream-source-repack-v1'/row['dataset']/row['old_manifest_sha256']
        return completed_ordinary_retirement(cold, stage, row['dataset'], row['old_manifest_sha256'],
                                            private=private, cached=cached)
    except (OSError, ValueError, KeyError, TypeError, SnapshotError):
        # An absent/unverified proof restores the original full owner path.
        return None


def _fixed_pair_retirement(root, row, *, cold=Path('/srv/stockagent-packed')):
    """Recognise the two pre-streaming D retirements without re-running apply.

    These releases have legacy-pair.json instead of install.json. Recheck the
    existing transaction and both manifest names on every queue observation.
    This is scheduling evidence only and never credits additional freed bytes.
    """
    from stockagent.data_sync import packed_snapshots as packed, repack_retirement as retirement
    from stockagent.data_sync.packed_object_placement import regular_document

    name, old = row['dataset'], row['old_manifest_sha256']
    pair = retirement.LEGACY_E_PAIRS.get(name)
    if not pair or old != pair[0] or row.get('private') or row['mode'] != 'direct':
        return None
    stage = root.parent/'stream-source-repack-v1'/name/old
    receipt_path = root/name/(pair[1]+'.json')
    journal_path = stage/'retirement.json'
    if not os.path.lexists(journal_path):
        return None
    try:
        if stage.resolve(strict=True) != stage or receipt_path.resolve(strict=True) != receipt_path:
            raise SnapshotError('fixed pair path redirected')
        stamp = regular_document(journal_path)
        if stamp.get('state') != 'completed':
            return None  # Let the original owner resume its partial transaction.
        digest = packed._validate_hash(stamp['plan_sha256'], 'retirement plan')
        paths = (receipt_path, stage/'legacy-pair.json', journal_path, stage/f'retirement-plan-{digest}.json')
        before = [stream_repack._signature(path) for path in paths]
        receipt = regular_document(receipt_path)
        if receipt.get('old_release_removed') is False:
            # The child may have stopped between finishing its journal and
            # publishing the receipt. Only that child may finish the handoff.
            return None
        binding = regular_document(paths[1])
        journal = retirement.load_journal(journal_path)
        plan = journal['plan']
        result = receipt['retirement']
        original = packed.validate_slug(receipt['old_snapshot_id'], 'old snapshot')
        replacement = packed.validate_slug(receipt['new_snapshot_id'], 'new snapshot')
        relative = f'manifests/{name}/{original}.json'
        removed = [item['relative'] for item in plan['items']]
        if (not retirement.legacy_e_pair(receipt) or receipt.get('old_release_removed') is not True
                or result.get('apply') is not True or result.get('legacy_fixed_inventories_compared') is not True
                or result.get('replacement_encoded_sha_checked') is not True
                or any(value.get('dataset') != name or value.get('old_manifest_sha256') != old
                       or value.get('new_manifest_sha256') != pair[1] for value in (binding, result, journal))
                or binding.get('contract') != retirement.CONTRACT+'.legacy_fixed_pair.v1'
                or binding.get('authority') != str(cold)
                or binding['identity_sha256'] != stream_repack._identity(binding)
                or binding['identity_sha256'] != journal.get('prepared_sha256')
                or any(value.get('old_snapshot_id') != original or value.get('new_snapshot_id') != replacement
                       for value in (binding, plan))
                or result.get('state') != 'completed' or journal.get('state') != 'completed'
                or journal.get('contract') != retirement.CONTRACT or journal.get('pending') is not None
                or journal.get('plan_ref') != paths[3].name or digest != stream_repack._identity(plan)
                or len(set(removed)) != len(removed) or journal['removed'] != removed or relative not in removed):
            raise SnapshotError('fixed retirement completion differs')
        fixed = packed.resolve_packed_snapshot_id(cold, name, replacement, require_objects=False)
        old_path = cold/relative
        if fixed.manifest_sha256 != pair[1] or old_path.parent.resolve(strict=True) != old_path.parent:
            raise SnapshotError('fixed replacement changed')
        try:
            old_path.lstat()
        except FileNotFoundError:
            pass
        else:
            raise SnapshotError('retired manifest reappeared')
        if before != [stream_repack._signature(path) for path in paths]:
            raise SnapshotError('fixed retirement proof changed')
        return {**row, 'state': 'completed', 'completed_legacy_plan': digest,
                'deleted_bytes': 0, 'deleted_objects': 0, 'estimated_reclaimed_bytes': 0}
    except (OSError, ValueError, KeyError, TypeError, AttributeError, SnapshotError):
        return {**row, 'state': 'waiting_retry', 'reason': 'retirement_metadata_retry',
                'retry_after_epoch': time.time()+60, 'execution_sha256': RETIRE_IMPLEMENTATION_SHA256}


def _scheduled_signature(info):
    """Same identity as stream_repack._signature for opened or enumerated controls."""
    return [info.st_dev, info.st_ino, info.st_mode, info.st_size,
            info.st_mtime_ns, info.st_ctime_ns, info.st_nlink]


def _sole_member_generation(directories, expected):
    """List the exact observed directories, rejecting redirected ancestors."""
    result = []
    for directory, signature in zip(directories, expected, strict=True):
        fd = open_readonly_no_symlinks(directory)
        try:
            if _scheduled_signature(os.fstat(fd)) != signature or not stat.S_ISDIR(signature[2]):
                return None
            with os.scandir(fd) as children:
                files = (child for child in children if child.name.endswith('.json'))
                only = next(files, None)
                if only is None or next(files, None) is not None:
                    return None
                member = _scheduled_signature(only.stat(follow_symlinks=False))
                if not stat.S_ISREG(member[2]) or member[-1] != 1:
                    return None
                result.append((only.name, member))
        finally:
            os.close(fd)
    return result


def _scheduled_control(directory, member, *, read=True):
    """Bind the actual nonblocking FD to the observed generation even on a cache hit."""
    name, signature = member
    fd = open_readonly_no_symlinks(directory/name)
    try:
        if (not stat.S_ISREG(signature[2]) or signature[-1] != 1
                or _scheduled_signature(os.fstat(fd)) != signature):
            raise SnapshotError('scheduled control changed before observation')
        if not read:
            return
        with os.fdopen(fd, 'rb', closefd=False) as stream:
            data = stream.read()
        if len(data) != signature[3] or _scheduled_signature(os.fstat(fd)) != signature:
            raise SnapshotError('scheduled control changed during observation')
        return data
    finally:
        os.close(fd)


def _resolve_scheduled_singleton(authority, name, directories, members):
    """Validate a single observed D head for scheduling, never for deletion.

    _sole_member_generation already listed both directories and checked the
    sole files' types and link counts. Read the exact names once. Keep the
    packed reader's schema, canonical name, time, checksum and HLC fences.
    The caller re-lists both directories and re-stats the files afterwards.
    """
    from stockagent.data_sync import packed_snapshots as packed

    (head_name, _), (manifest_name, _) = members
    head = json.loads(_scheduled_control(directories[0], members[0]).decode('utf-8'))
    if not isinstance(head, dict):
        return None
    stamp = packed.HLC.from_mapping(head.get('hlc', {}))
    if (int(head.get('schema_version', -1)) != packed.PACKED_HEAD_SCHEMA_VERSION
            or validate_slug(str(head.get('dataset', '')), 'head dataset') != name
            or head_name != validate_slug(str(head.get('node_id', '')), 'head node_id') + '.json'
            or stamp.physical_ns - time.time_ns() > packed.DEFAULT_MAX_CLOCK_SKEW_SECONDS * 1_000_000_000):
        return None
    manifest_path = directories[1]/manifest_name
    if packed._path_under(authority, str(head.get('manifest_relpath', '')), 'manifest relpath') != manifest_path:
        return None
    digest = packed._validate_hash(head.get('manifest_sha256'), 'manifest SHA-256')
    data = _scheduled_control(directories[1], members[1])
    if hashlib.sha256(data).hexdigest() != digest:
        return None
    manifest = json.loads(data.decode('utf-8'))
    if (not isinstance(manifest, dict) or packed._validate_manifest(manifest) != stamp
            or manifest.get('dataset') != name or manifest.get('snapshot_id') != head.get('snapshot_id')
            or manifest.get('snapshot_id') != manifest_path.stem):
        return None
    return {'snapshot_id': manifest['snapshot_id'], 'manifest_sha256': digest}


def _warm_scheduled_members(directories, previous):
    # An opened control is also its own identity probe. No second pathname lookup.
    before, members, sole = previous
    for directory, prior, member in zip(directories, before, members, strict=True):
        fd = open_readonly_no_symlinks(directory)
        try:
            if _scheduled_signature(os.fstat(fd)) != prior:
                return None
            with os.scandir(fd) as children:
                files = (entry for entry in children if entry.name.endswith('.json'))
                only = next(files, None)
                if (only is None or next(files, None) is not None
                        or only.name != member[0] or not only.is_file(follow_symlinks=False)):
                    return None
                _scheduled_control(directory, member, read=False)
        finally:
            os.close(fd)
    return sole


def _empty_history_namespace(stage, authority, name, expected, heads, batch_heads=None, *, primary=None):
    from stockagent.data_sync import superseded_repack_history
    from stockagent.data_sync.packed_object_placement import regular_document
    key = (authority,name)
    if key not in heads:
        directories = (authority/'heads'/name,authority/'manifests'/name)
        previous = batch_heads.pop(key, None) if batch_heads is not None else None
        if previous:
            before, members, _ = previous
            sole = _warm_scheduled_members(directories, previous)
        else:
            before = [stream_repack._signature(d) for d in directories]
            if not all(stat.S_ISDIR(info[2]) for info in before):
                return False
            # Only the validated singleton D head is reusable, inside this bounded
            # batch. Every selection re-lists both namespaces, checks the two
            # files and directories and independently walks the E journals below.
            members = _sole_member_generation(directories, before) if batch_heads is not None else None
            if batch_heads is None:
                sole = superseded_repack_history._sole_current_head(authority,name)
            elif members is None:
                sole = None
            else:
                sole = _resolve_scheduled_singleton(authority, name, directories, members)
                if sole and _sole_member_generation(directories, before) != members:
                    sole = None
        heads[key] = sole if before==[stream_repack._signature(d) for d in directories] else None
        if members and heads[key] and len(batch_heads) < 4096:
            batch_heads[key] = (before, members, sole)
    if heads[key] != expected or stage.resolve(strict=True) != stage:
        return False
    repairs = stage/'missing-anchor-repair'
    if repairs.is_symlink():
        return False
    for directory in (stage, *(sorted(repairs.iterdir()) if repairs.exists() else ())):
        if directory.is_symlink() or not directory.is_dir():
            return False
        for journal in directory.glob('*retirement*.json'):
            if journal.name.startswith('retirement-plan-'):
                continue
            capture = primary is not None and journal == stage/'retirement.json'
            if capture:
                signature = stream_repack._signature(journal)
            state = regular_document(journal)
            if state.get('state') != 'completed':
                return False
            if capture:
                # Only this same call consumes the result. Re-open every journal on every pass.
                primary.append((signature, state))
    return True


def completed_head_only_sweep(root,row,heads,prior,*,cold=Path('/srv/stockagent-packed'),batch_heads=None):
    """Recheck the D namespace, reusing only a fully verified, unchanged direct retirement plan."""
    from stockagent.data_sync import repack_retirement
    from stockagent.data_sync.packed_object_placement import regular_document

    head = row.get('committed_history_head')
    if row.get('mode')!='history' or not isinstance(head,dict) or row.get('empty_history_repair'):
        return None
    try:
        name = validate_slug(row['dataset'],'history dataset')
        old, new = row['old_manifest_sha256'], head['manifest_sha256']
        if (not all(re.fullmatch('[a-f0-9]{64}',sha) for sha in (old,new)) or old==new
                or not valid_dataset_slug(head['snapshot_id'])):
            return None
        stage = root.parent/'stream-source-repack-v1'/name/old
        authority = cold/'.local-state/private-history' if row.get('private') is True else cold
        primary = []
        if not _empty_history_namespace(stage,authority,name,head,heads,batch_heads,primary=primary):
            return None
        journal = stage/'retirement.json'
        if len(primary) != 1:
            return None
        journal_signature, stamp = primary[0]
        sha = stamp.get('plan_sha256')
        if (stamp.get('contract')!=repack_retirement.CONTRACT or stamp.get('state')!='completed'
                or stamp.get('dataset')!=name or stamp.get('old_manifest_sha256')!=old
                or stamp.get('new_manifest_sha256')!=new or not re.fullmatch('[a-f0-9]{64}',str(sha))
                or stamp.get('plan_ref')!='retirement-plan-'+sha+'.json'):
            return None
        plan = stage/stamp['plan_ref']
        if plan.resolve(strict=True)!=plan:
            return None
        signatures = [stream_repack._signature(p) for p in (journal,plan)]
        if signatures[0] != journal_signature:
            return None
        token = stream_repack._identity({'dataset':name,'old':old,'head':head,'plan':sha,'files':signatures})
        if token!=prior:
            full = repack_retirement.load_journal(journal)
            if (full.get('plan_sha256')!=sha or full['plan'].get('new_snapshot_id')!=head['snapshot_id']
                    or not valid_dataset_slug(full['plan'].get('old_snapshot_id'))
                    or full['plan']['old_snapshot_id']==head['snapshot_id']
                    or len(full['removed'])!=len(full['plan']['items'])
                    or signatures!=[stream_repack._signature(p) for p in (journal,plan)]):
                return None
        return token
    except (OSError,ValueError,TypeError,KeyError,SnapshotError):
        return None


def still_empty_repaired_history(root, row, heads, *, cold=Path('/srv/stockagent-packed'), batch_heads=None):
    """Reuse a completed empty sweep only while the single D generation still agrees."""
    from stockagent.data_sync import packed_snapshots
    from stockagent.data_sync.packed_object_placement import regular_document

    binding = row.get('empty_history_repair')
    if row.get('mode') != 'history' or not isinstance(binding, dict):
        return False
    try:
        name = validate_slug(row['dataset'], 'empty history dataset')
        old = packed_snapshots._validate_hash(row['old_manifest_sha256'], 'empty history original')
        expected = packed_snapshots._validate_hash(binding['fixed_anchor_manifest_sha256'], 'empty history head')
        snapshot = validate_slug(binding['fixed_anchor_snapshot_id'], 'empty history snapshot')
        stage = root.parent/'stream-source-repack-v1'/name/old
        fixed = stage/'missing-anchor-repair'/expected
        if fixed.resolve(strict=True) != fixed:
            return False
        proof = regular_document(fixed/'repair.json')
        if (proof.get('identity_sha256') != binding['identity_sha256']
                or stream_repack._identity(proof) != binding['identity_sha256']
                or proof.get('fixed_anchor_manifest_sha256') != expected
                or proof.get('fixed_anchor_snapshot_id') != snapshot or proof.get('original_repack_sha256') != old
                or proof.get('dataset') != name or proof.get('state') != 'no_unpinned_history'):
            return False
        # A manifest may already be gone while a transaction still has object
        # unlinks to finish. Its original owner must drain that journal first.
        authority = cold/'.local-state/private-history' if row.get('private') is True else cold
        return _empty_history_namespace(stage,authority,name,{'snapshot_id':snapshot,'manifest_sha256':expected},
                                        heads,batch_heads)
    except (OSError, ValueError, KeyError, TypeError, SnapshotError):
        return False


def _reconcile_completed_retirements(root, pending, prior, *, batch_heads=None):
    """Check independent D namespaces concurrently before choosing one retirement."""
    groups = {}
    for index, row in enumerate(pending):
        if row['mode'] in {'direct', 'history'}:
            groups.setdefault((row['dataset'], row.get('private') is True), []).append((index, row))

    def check_group(entries):
        heads = {}
        complete = {}
        for index, row in entries:
            previous = prior.get((row['dataset'], row['old_manifest_sha256'], row['mode']), {})
            if row['mode'] == 'direct':
                fixed = _fixed_pair_retirement(root, row)
                if fixed is not None:
                    complete[index] = fixed
                    continue
                cached = previous.get('prior_ordinary_retirement')
                proof = prior_ordinary_retirement(root, row, cached=cached if isinstance(cached, dict) else None)
                if proof is not None:
                    complete[index] = reconciled_retirement_state(row, proof)
                continue
            plan = completed_head_only_sweep(root, row, heads, previous.get('completed_direct_plan'),
                                             batch_heads=batch_heads)
            if plan or still_empty_repaired_history(root, row, heads, batch_heads=batch_heads):
                complete[index] = {**row, 'state': 'completed', 'reason': 'no_unpinned_history',
                                   **({'completed_direct_plan': plan} if plan else {}),
                                   'deleted_bytes': 0, 'deleted_objects': 0, 'estimated_reclaimed_bytes': 0}
        return complete

    if len(groups) < 2:
        return check_group(next(iter(groups.values()), ()))
    from stockagent.data_sync.repack_retirement import MANIFEST_STAT_WORKERS
    # A dataset and its authority stay together so repeated receipts share
    # the same observation. Child retirement and its owner checks stay serial.
    with ThreadPoolExecutor(max_workers=MANIFEST_STAT_WORKERS, thread_name_prefix='retirement-history') as pool:
        return {index: row for completed in pool.map(check_group, groups.values())
                for index, row in completed.items()}


def reconciled_retirement_state(row: dict, proof: dict) -> dict:
    return {**row, 'state': 'completed', 'prior_ordinary_retirement': proof,
            'deleted_bytes': 0, 'deleted_objects': 0, 'estimated_reclaimed_bytes': 0}


def _history_anchor_metadata(root: Path, row: dict, *, cold=Path('/srv/stockagent-packed')):
    """Bind one public history request for scheduling only, never for unlink."""
    if row.get('mode') != 'history' or row.get('private') is True:
        return None
    from stockagent.data_sync.packed_member_stream import read_stable_bytes
    name = validate_slug(row.get('dataset'), 'history dataset')
    old = row.get('old_manifest_sha256')
    if not isinstance(old, str) or re.fullmatch('[a-f0-9]{64}', old) is None:
        raise SnapshotError('history scheduling generation differs')
    stage = root.parent/'stream-source-repack-v1'/name/old
    if stage.is_symlink() or stage.resolve(strict=True) != stage:
        raise SnapshotError('history scheduling stage redirected')
    install = json.loads(read_stable_bytes(stage/'install.json', maximum=1024**2))
    new = install.get('new_manifest_sha256') if isinstance(install, dict) else None
    if (not isinstance(new, str) or re.fullmatch('[a-f0-9]{64}', new) is None
            or install.get('contract') != stream_repack.CONTRACT+'.install'
            or install.get('dataset') != name or install.get('old_manifest_sha256') != old):
        raise SnapshotError('history scheduling install identity differs')
    path = root/name/(new+'.json')
    receipt = json.loads(read_stable_bytes(path, maximum=1024**2))
    if (not isinstance(receipt, dict) or receipt.get('contract') != 'stockagent.source_local_exact_repack.v1'
            or receipt.get('state') != 'new_D_head_committed_from_exact_E_source'
            or receipt.get('dataset') != name or receipt.get('old_manifest_sha256') != old
            or receipt.get('new_manifest_sha256') != new or receipt.get('old_release_removed') is not True):
        raise SnapshotError('history scheduling receipt identity differs')
    snapshot = validate_slug(receipt.get('new_snapshot_id'), 'history replacement')
    if install.get('snapshot_id') != snapshot:
        raise SnapshotError('history scheduling replacement differs')
    return {'stage': stage, 'cold': Path(cold), 'dataset': name, 'old_sha': old,
            'anchor': Path(cold)/'manifests'/name/(snapshot+'.json')}


def history_anchor_missing(root: Path, row: dict, *, cold=Path('/srv/stockagent-packed')) -> bool:
    """A positive missing-name hint can avoid prefetch; unknown retains fallback."""
    try:
        bound = _history_anchor_metadata(root, row, cold=cold)
        return bound is not None and not os.path.lexists(bound['anchor'])
    except (OSError, ValueError, KeyError, TypeError, SnapshotError):
        return False


def history_dependency_generation(root: Path, row: dict, *, cold=Path('/srv/stockagent-packed')):
    """Observe bounded metadata dependencies, not raw data or recovery evidence.

    Head/name and original successor-proof changes wake an unchanged failure.
    A periodic full retry also covers dependencies outside this observation.
    Unknown, busy, redirected or oversized namespaces never extend the wait.
    """
    try:
        bound = _history_anchor_metadata(root, row, cold=cold)
        if bound is None:
            return None
        name, stage = bound['dataset'], bound['stage']
        paths = [(bound['cold']/'manifests'/name, 0), (bound['cold']/'heads'/name, 0),
                 (stage, 0), (root/name, 0),
                 (root.parent/'handoff-index-archive-v1'/name, 2)]
        observed, count = [], 0
        def visit(path, depth, descend=True):
            nonlocal count
            count += 1
            if count > 1024:
                raise SnapshotError('history scheduling metadata exceeds bounds')
            try:
                before = path.lstat()
            except FileNotFoundError:
                observed.append([str(path), None]); return
            if path.is_symlink() or path.resolve(strict=True) != path:
                raise SnapshotError('history scheduling dependency redirected')
            signature = [before.st_dev, before.st_ino, before.st_mode, before.st_size,
                         before.st_mtime_ns, before.st_ctime_ns]
            observed.append([str(path), signature])
            if stat.S_ISDIR(before.st_mode) and descend:
                with os.scandir(path) as entries:
                    children = []
                    for entry in entries:
                        if len(children)+count >= 1024:
                            raise SnapshotError('history scheduling namespace exceeds bounds')
                        children.append(Path(entry.path))
                for child in sorted(children):
                    visit(child, depth-1, descend=depth > 0)
            elif not stat.S_ISDIR(before.st_mode) and not stat.S_ISREG(before.st_mode):
                raise SnapshotError('history scheduling dependency is not metadata')
            after = path.lstat()
            if [after.st_dev, after.st_ino, after.st_mode, after.st_size,
                    after.st_mtime_ns, after.st_ctime_ns] != signature:
                raise SnapshotError('history scheduling dependency changed during observation')
        for path, depth in paths:
            visit(path, depth)
        value = {'contract': CONTRACT+'.history-retry-dependency.v1', 'dataset': name,
                 'old_manifest_sha256': bound['old_sha'], 'metadata': observed,
                 'scheduling_sha256': HISTORY_SCHEDULING_SHA256}
        return hashlib.sha256(_canonical_json_bytes(value)).hexdigest()
    except (OSError, ValueError, KeyError, TypeError, SnapshotError):
        return None


def _history_turns(previous):
    """Ordered scheduling cursors only. Neither a receipt nor a retirement approval."""
    saved = previous.get('history_dataset_turns')
    if not isinstance(saved, list) or len(saved) > 4096:
        saved = []
    turns = {}
    for key in [*saved, previous.get('last_history_sort_key')]:
        if (isinstance(key, list) and len(key) == 3 and type(key[0]) is int and key[0] >= 0
                and valid_dataset_slug(key[1]) and isinstance(key[2], str)
                and re.fullmatch('[a-f0-9]{64}', key[2])):
            turns.pop(key[1], None)
            turns[key[1]] = key
    return turns


def _next_history_turn(ready, turns):
    """Alternate datasets before advancing another anchor in the same cold tree."""
    # A large recipe family may have dozens of adjacent anchors of similar
    # sizes. Each can re-examine the same set of unique versions for minutes.
    # Rotate between eligible families and also within each family. A locked
    # family retains its cursor and cannot block the rest of the rotation.
    rank = {name: i for i, name in enumerate(turns)}
    def priority(item):
        name = item['dataset']
        key = [item['logical_bytes'], name, item['old_manifest_sha256']]
        return rank.get(name, -1), name in turns and key <= turns[name], key
    return min(ready, key=priority)


def _run_one_retirement_owned(root: Path, *, on_selected=None, positive_pin_hints=None,
                              observe_publication_scopes=None, batch_heads=None, refresh_positive_pins=None,
                              private_history_heartbeat=None) -> bool:
    """Perform one exact retirement using the canonical storage owners."""
    from stockagent.data_sync import local_migration_window as window

    path = root/'retirement-queue-status.json'
    previous = window._receipt_document(path)
    if not isinstance(previous, dict) or previous.get('contract') != CONTRACT+'.retirement-status':
        previous = {}
    # A recent, already blocked queue cannot release anything while both
    # publication domains are occupied. Avoid a full HDD namespace walk.
    # Do not refresh the observation or any proof. A released lock wakes
    # normal discovery immediately, and a new census is due within five minutes.
    if observe_publication_scopes is not None:
        observed = window._observed_entries(previous, CONTRACT+'.retirement-status', time.time(), freshness=300)
        if (observed and not any(row.get('state') == 'running' for row in observed)
                and any(row.get('state') == 'waiting_retry' and row.get('reason') == 'd_e_owner_busy'
                        for row in observed)
                and observe_publication_scopes() == {'public', 'private'}):
            return False
    pending = (discover_latest_retirements(root) + discover_latest_shared_objects(root)
               + discover_semantic_retirements(root) + discover_pending_retirements(root)
               + discover_prepared_history_retirements(root))
    previous_entries = previous.get('entries', [])
    if not isinstance(previous_entries, list) or len(previous_entries) > 4096:
        previous_entries = []
    prior = {(row.get('dataset'), row.get('old_manifest_sha256'), row.get('mode', 'direct')): row
             for row in previous_entries if isinstance(row, dict) and isinstance(row.get('dataset'), str)
             and isinstance(row.get('old_manifest_sha256'), str) and isinstance(row.get('mode', 'direct'), str)}
    states = []
    turns = _history_turns(previous)
    last_history = next(reversed(turns.values()), None)
    direct_streak = previous.get('consecutive_direct_attempts', 0)
    if type(direct_streak) is not int or not 0 <= direct_streak <= MAX_CONSECUTIVE_DIRECT_RETIREMENTS:
        direct_streak = 0
    completed_sweeps = _reconcile_completed_retirements(root, pending, prior, batch_heads=batch_heads)
    # The public or private writer may have changed during the D census.
    busy_publication_scopes = observe_publication_scopes() if observe_publication_scopes is not None else None
    if busy_publication_scopes is not None and (not isinstance(busy_publication_scopes, (set, frozenset))
            or not busy_publication_scopes.issubset({'public', 'private'})):
        raise SnapshotError('invalid retirement publication scheduling hint')
    # An ordinary archive, a writer wait or the history census can outlive
    # the initial pin sample. Refresh *after* those steps, before selection.
    if refresh_positive_pins is not None and busy_publication_scopes is not None:
        positive_pin_hints = refresh_positive_pins(busy_publication_scopes)
    now = time.time()
    for index, row in enumerate(pending):
        if index in completed_sweeps:
            states.append(completed_sweeps[index])
            continue
        old = prior.get((row['dataset'], row['old_manifest_sha256'], row['mode']), {})
        retry = old.get('retry_after_epoch')
        cooling = retirement_cooldown_active(old, now)
        dependency = None
        if cooling and old.get('reason') == 'history_anchor_missing':
            recorded = old.get('dependency_recorded_at_epoch')
            bounded = (type(recorded) in (int, float) and math.isfinite(recorded)
                       and 0 <= now-recorded < HISTORY_ANCHOR_RECHECK_SECONDS
                       and retry <= recorded+HISTORY_ANCHOR_RECHECK_SECONDS)
            dependency = history_dependency_generation(root, row) if bounded else None
            if dependency is None or dependency != old.get('retirement_dependency_sha256'):
                cooling = False
        hinted_scopes = _retirement_publication_scopes(row)
        if (cooling and old.get('reason') == 'd_e_owner_busy'
                and old.get('owner_lock') == 'publication_scope_hint'
                and busy_publication_scopes is not None and not (hinted_scopes & busy_publication_scopes)):
            # A fresh observation may wake this item immediately. It cannot
            # authorize retirement; the child still takes every original lock.
            cooling = False
        if (cooling and row['mode'] == 'direct' and row.get('private') is not True
                and old.get('reason') == 'retirement_current_head'
                and retirement_head_released_hint(str(root.parent.parent), '/srv/stockagent-packed',
                                                  row['dataset'], row['old_manifest_sha256'])):
            cooling = False
        if (cooling and row['mode'] == 'direct' and row.get('private') is not True
                and old.get('reason') == 'retirement_pinned'):
            identity = handoff_completed_identity(root.parent.parent, row['dataset'], row['old_manifest_sha256'])
            if identity and old.get('handoff_recheck_identity') != identity:
                cooling = False
        pinned = not cooling and positive_pin_hint_applies(positive_pin_hints, row, now)
        if pinned:
            # The exact original release was observed pinned in this batch.
            # Recheck soon; no worker, lock, pin, or payload is changed here.
            cooling, retry = True, now + PIN_HINT_RETRY_SECONDS
        if cooling:
            item = {**row, 'state': 'waiting_retry',
                    'reason': 'retirement_pinned' if pinned else old.get('reason', 'repack_temporary_failure'),
                    'retry_after_epoch': retry, 'execution_sha256': RETIRE_IMPLEMENTATION_SHA256}
            if isinstance(old.get('missing_anchor_repair'), dict):
                item.update(missing_anchor_repair=old['missing_anchor_repair'],
                    retained_unique_versions=old.get('retained_unique_versions', 0),
                    protected_versions=old.get('protected_versions', 0))
            if isinstance(old.get('handoff_recheck_identity'), str):
                item['handoff_recheck_identity'] = old['handoff_recheck_identity']
            if not pinned and old.get('owner_lock') in {'publish_retention_global', 'publication_scope_hint'}:
                item['owner_lock'] = old['owner_lock']
            if dependency is not None:
                item.update(retirement_dependency_sha256=dependency, dependency_checked_at_epoch=now,
                            dependency_recorded_at_epoch=old['dependency_recorded_at_epoch'])
        elif busy_publication_scopes is not None and hinted_scopes & busy_publication_scopes:
            # Other authority domains remain runnable; never repeatedly spawn
            # children that all need the same currently occupied owner.
            item = {**row, 'state': 'waiting_retry', 'reason': 'd_e_owner_busy',
                    'owner_lock': 'publication_scope_hint', 'retry_after_epoch': now+30,
                    'execution_sha256': RETIRE_IMPLEMENTATION_SHA256}
        else:
            item = {**row, 'state': 'waiting'}
        states.append(item)
    ready = [item for item in states if item['state'] == 'waiting']
    chosen = next((item for item in ready if item['mode'] == 'latest'), None)
    if chosen is None:
        chosen = next((item for item in ready if item['mode'] == 'dedup'), None)
    if chosen is None:
        chosen = next((item for item in ready if item['mode'] == 'semantic'), None)
    history = [item for item in ready if item['mode'] == 'history']
    # Direct retirements normally release newly duplicated bytes first. Do
    # not starve existing histories when repacks keep adding direct items:
    # one ready history gets a turn after four direct attempts. The child
    # still performs all of its own current-head, pin and reference checks.
    history_due = bool(history and direct_streak >= MAX_CONSECUTIVE_DIRECT_RETIREMENTS)
    if chosen is None and not history_due:
        chosen = next((item for item in ready if item['mode'] == 'direct'), None)
    if chosen is None and not history_due:
        chosen = next((item for item in ready if item['mode'] == 'prepared_history'), None)
    if chosen is None:
        if history:
            # A just-retired head may have freed little because older
            # revisions still share its objects. Give its history one pass
            # immediately, then return to the round-robin cursor. The exact
            # reference, research-pin and reader checks are unchanged.
            just_retired = {(item.get('dataset'), item.get('old_manifest_sha256'))
                            for item in previous_entries if isinstance(item, dict)
                            and isinstance(item.get('dataset'), str)
                            and isinstance(item.get('old_manifest_sha256'), str)
                            and item.get('mode') == 'direct' and item.get('state') == 'completed'}
            chosen = next((item for item in history
                           if (item['dataset'], item['old_manifest_sha256']) in just_retired), None)
            if chosen is None:
                chosen = _next_history_turn(history, turns)
    last_attempt = None
    def save():
        atomic_write_json(path, {'contract': CONTRACT+'.retirement-status', 'entries': states,
                                 'last_history_sort_key': last_history,
                                 'history_dataset_turns': list(turns.values())[-4096:],
                                 'consecutive_direct_attempts': direct_streak,
                                 **({'last_attempt': last_attempt} if last_attempt is not None else {}),
                                 'observed_at_epoch': time.time()}, durable=True)
    if chosen is None:
        save()
        return False
    chosen['state'] = 'running'
    if chosen['mode'] == 'history':
        last_history = [chosen['logical_bytes'], chosen['dataset'], chosen['old_manifest_sha256']]
        turns.pop(chosen['dataset'], None)
        turns[chosen['dataset']] = last_history
        direct_streak = 0
    elif chosen['mode'] == 'direct':
        direct_streak = min(MAX_CONSECUTIVE_DIRECT_RETIREMENTS, direct_streak+1)
    save()
    proof = prior_ordinary_retirement(root, chosen)
    if proof is not None:
        chosen.update(reconciled_retirement_state(chosen, proof))
        last_attempt = {key: chosen[key] for key in ('dataset', 'old_manifest_sha256', 'mode', 'state')}
        save()
        return True
    if on_selected is not None and not history_anchor_missing(root, chosen):
        try:
            _selected_prefetch_with_heartbeat(on_selected, chosen, save)
        except (OSError, ValueError, KeyError, TypeError, SnapshotError) as error:
            # A cache hint is never an authorization or prerequisite. Keep
            # the original child as the complete graph / lock fallback.
            print('retirement prefetch deferred: '+type(error).__name__, file=sys.stderr)
    script = ('retire_latest_fixed_generation.py' if chosen['mode'] == 'latest' else
              'deduplicate_latest_fixed_generation.py' if chosen['mode'] == 'dedup' else
              'retire_binance_archive_semantic.py' if chosen['mode'] == 'semantic' else
              'retire_superseded_repack_history.py' if chosen['mode'] == 'prepared_history'
              or chosen['mode'] == 'history' and not chosen.get('private')
              else 'retire_stream_repacked_release.py')
    command = [sys.executable, str(ROOT/'scripts'/script),
               '--dataset', chosen['dataset'], '--old-manifest-sha256', chosen['old_manifest_sha256'], '--apply']
    if chosen.get('private') is True:
        command.append('--private-source')
        if chosen['mode'] == 'history':
            command.append('--history')
    if chosen['mode'] == 'prepared_history':
        command.append('--prepared-only')

    def heartbeat():
        save()
        # The child and its queue lease continue across a scheduling handoff.
        # Never equate heartbeats with progress or extend the child deadline.
        if (private_history_heartbeat is not None and chosen['mode'] == 'history'
                and chosen.get('private') is True):
            private_history_heartbeat()

    try:
        result = run_observed(command, on_heartbeat=heartbeat, timeout=RETIRE_CHILD_TIMEOUT_SECONDS)
        if result.returncode == 0:
            value = json.loads(result.stdout)
            if (value.get('state') not in {'completed', 'no_unpinned_history', 'retained_unique_history'}
                    or value.get('dataset') != chosen['dataset']
                    or chosen['mode'] in {'latest', 'semantic', 'dedup'} and (
                        value.get('state') != 'completed' or value.get('apply') is not True
                        or value.get('old_manifest_sha256') != chosen['old_manifest_sha256'])
                    or chosen['mode'] == 'latest' and (
                        value.get('changed_member_values_compared') is not False
                        or value.get('old_historical_value_coverage') != 'not_compared')
                    or chosen['mode'] == 'prepared_history' and (
                        value.get('current_D_head_preserved') is not True
                        or value.get('old_manifest_sha256') != chosen['old_manifest_sha256'])):
                raise ValueError('retirement result identity differs')
            chosen.update(state='completed', deleted_bytes=value['object_bytes'],
                          deleted_objects=value.get('object_count', value.get('versions_removed', 0)),
                          estimated_reclaimed_bytes=value.get('estimated_allocated_bytes_reclaimed'))
            if value.get('missing_anchor_repair') is not None:
                repair = value['missing_anchor_repair']
                if (chosen['mode'] not in {'history', 'direct'} or not isinstance(repair, dict)
                        or repair.get('contract') != 'stockagent.missing_anchor_exact_coverage_repair.v1'
                        or repair.get('identity_sha256') != stream_repack._identity(repair)
                        or repair.get('dataset') != chosen['dataset']
                        or repair.get('original_repack_sha256') != chosen['old_manifest_sha256']
                        or repair.get('original_anchor_recovered') is not False or repair.get('apply') is not True
                        or repair.get('coverage_contract') != 'stockagent.fixed_inventory_path_coverage.v1.values'
                        or chosen['mode'] == 'direct' and (
                            type(repair.get('original_release_removed')) is not bool
                            or value.get('original_release_removed') is not repair['original_release_removed'])):
                    raise ValueError('missing-anchor repair result scope differs')
                chosen.update(missing_anchor_repair=repair,
                    retained_unique_versions=value.get('coverage_protected_versions', 0),
                    protected_versions=value.get('protected_versions', 0))
                if chosen['mode'] == 'direct' and repair.get('original_release_removed') is False:
                    chosen.update(state='waiting_retry', reason='retirement_original_retained',
                        retry_after_epoch=time.time()+3600, execution_sha256=RETIRE_IMPLEMENTATION_SHA256)
        else:
            stderr = result.stderr[-2048:]
            reason = ('retirement_source_replication_busy' if 'source-replication-owner.lock' in stderr else
                      'retirement_backup_cycle_busy' if 'cycle.lock' in stderr else
                      'retirement_process_references' if 'running process' in stderr else
                      'retirement_current_head' if 'still a current head' in stderr else
                      'retirement_drive_return' if 'parked on Drive; exact return requested' in stderr else
                      'history_anchor_missing' if chosen['mode'] == 'history'
                          and 'replacement release missing without a verified fixed successor' in stderr else
                      'prepared_history_head_changed' if 'prepared history current D head changed' in stderr else
                      'retirement_pinned' if 'pinned' in stderr else
                      'retirement_workspace_capacity' if any(text in stderr for text in
                          ('E workspace lacks physical/guest verification headroom',
                           'packed metadata scratch is below its free-space reserve')) else
                      'd_e_owner_busy' if any(text in stderr.lower() for text in
                          ('busy', 'lock', 'blockingioerror', 'temporarily unavailable')) else
                      'retirement_metadata_retry')
            # This timer normally fires once a minute. Retrying a blocked
            # shared-object transition every minute would win priority at
            # every tick and starve unrelated D retirement work.
            retry_delay = (180 if chosen['mode'] == 'dedup' and reason == 'd_e_owner_busy' else
                           60 if reason in {'d_e_owner_busy', 'retirement_drive_return',
                              'retirement_source_replication_busy', 'retirement_backup_cycle_busy'} else 3600
                           if reason in {'retirement_pinned', 'retirement_current_head'} else 300)
            chosen.update(state='waiting_retry', reason=reason,
                          retry_after_epoch=time.time()+retry_delay,
                          execution_sha256=RETIRE_IMPLEMENTATION_SHA256)
            if reason == 'history_anchor_missing':
                dependency = history_dependency_generation(root, chosen)
                if dependency is not None:
                    recorded = time.time()
                    chosen.update(retirement_dependency_sha256=dependency,
                                  dependency_checked_at_epoch=recorded,
                                  dependency_recorded_at_epoch=recorded,
                                  retry_after_epoch=recorded+HISTORY_ANCHOR_RECHECK_SECONDS)
            if chosen['mode'] == 'direct' and reason == 'retirement_pinned' and chosen.get('private') is not True:
                identity = handoff_completed_identity(root.parent.parent, chosen['dataset'], chosen['old_manifest_sha256'])
                if identity:
                    chosen['handoff_recheck_identity'] = identity
            if (reason == 'd_e_owner_busy' and ('retirement owner busy: publication' in stderr
                    or 'publish-retention-global.lock' in stderr)):
                chosen['owner_lock'] = 'publish_retention_global'
            print(stderr, file=sys.stderr)
    except (OSError, ValueError, KeyError, subprocess.TimeoutExpired) as error:
        chosen.update(state='waiting_retry', reason='retirement_metadata_retry', retry_after_epoch=time.time()+300,
                      execution_sha256=RETIRE_IMPLEMENTATION_SHA256)
        print(str(error), file=sys.stderr)
    last_attempt = {key: chosen[key] for key in ('dataset', 'old_manifest_sha256', 'mode', 'state',
                                                 'reason', 'owner_lock') if key in chosen}
    save()
    return True


def retirement_has_ready_work(root: Path, free_bytes: int) -> bool:
    if free_bytes >= 64 * 1024**3:
        return False
    status = json.loads((root/'retirement-queue-status.json').read_text())
    now = time.time()
    return any(item.get('state') == 'waiting' or
               (item.get('state') == 'waiting_retry' and item.get('reason') in {'d_e_owner_busy',
                'retirement_source_replication_busy', 'retirement_backup_cycle_busy'}
                and type(item.get('retry_after_epoch')) in (int, float)
                and item['retry_after_epoch'] <= now+60)
               for item in status.get('entries', []) if isinstance(item, dict))


def idle_queue_recheck(now: float, retries: list[float]) -> float:
    """Leave time to validate the queue before the 900 s monitor expiry.

    Only the small, registered queue is rechecked. The independent discovery
    cursor and each generation's retry clock keep their original deadlines.
    """
    return min(now + 600, min(retries, default=now + 600))


def next_discovery_scan(now: float, retries: list[float]) -> float:
    """Rotate a blocked batch on the next timer even if its retry is later."""
    return min([now+30, *retries]) if retries else now+1


def run_prepared_history_retirement(row, *, on_heartbeat):
    """Free unpinned old versions only after this exact E source build exists."""
    stage = Path(row['source'])
    status = stage/'prepared-history-sweep.json'
    if status.is_symlink():
        raise SnapshotError('prepared history status redirected')
    if status.is_file():
        previous = json.loads(status.read_text())
        if (previous.get('contract') != 'stockagent.source_local_prepared_history.v1'
                or previous.get('dataset') != row['dataset']
                or previous.get('old_manifest_sha256') != row['expected_manifest_sha256']):
            raise SnapshotError('prepared history status identity differs')
        if previous.get('history_sweep_next_epoch', 0) > time.time():
            return previous.get('history_retirement', {})
    command = [sys.executable, str(ROOT/'scripts/retire_superseded_repack_history.py'),
               '--dataset', row['dataset'], '--old-manifest-sha256', row['expected_manifest_sha256'],
               '--prepared-only', '--apply']
    if row.get('origin') == 'private_cold':
        command.append('--private-source')
    result = run_observed(command, on_heartbeat=on_heartbeat, timeout=RETIRE_CHILD_TIMEOUT_SECONDS)
    if result.returncode:
        print(result.stderr[-2048:], file=sys.stderr)
        return {}
    summary = json.loads(result.stdout)
    if (summary.get('dataset') != row['dataset'] or summary.get('old_manifest_sha256') != row['expected_manifest_sha256']
            or summary.get('current_D_head_preserved') is not True):
        raise SnapshotError('prepared history result identity differs')
    return summary


def capacity_observation(value: dict, dataset: str, expected: str) -> dict:
    """Keep the last actual D admission figures, separate from current free space."""
    if not isinstance(value, dict):
        return {}
    progress = value.get('progress')
    if (value.get('contract') != 'stockagent.stream_source_local_repack.v1.progress'
            or value.get('dataset') != dataset or value.get('expected_manifest_sha256') != expected
            or not isinstance(progress, dict) or progress.get('stage') != 'waiting_D_capacity'):
        return {}
    required, free, reserve = (progress.get(key) for key in
                              ('encoded_bytes_remaining', 'D_free_bytes', 'D_reserve_bytes'))
    stamp = value.get('observed_at_epoch')
    if (any(type(item) is not int or item < 0 for item in (required, free, reserve))
            or type(stamp) not in (int, float) or stamp < 0):
        return {}
    extra = {}
    if 'D_install_batch_bytes' in progress:
        batch = progress['D_install_batch_bytes']
        if type(batch) is not int or not 0 < batch <= (required+65535)//65536*65536:
            return {}
        extra = {'D_install_batch_bytes': batch, 'encoded_bytes_remaining': required}
        required = batch
    return {'D_required_bytes': required, 'D_observed_free_bytes': free, 'D_reserve_bytes': reserve,
            'D_shortfall_bytes': max(0, required+reserve-free), 'D_capacity_observed_epoch': stamp, **extra}


def workspace_capacity_observation(value: dict, dataset: str, expected: str, *, now: float) -> dict:
    progress = value.get('progress')
    stamp = value.get('observed_at_epoch')
    if (value.get('contract') != stream_repack.CONTRACT+'.progress' or value.get('dataset') != dataset
            or value.get('expected_manifest_sha256') != expected or type(stamp) not in (int, float)
            or not -5 <= now-stamp <= 180 or not isinstance(progress, dict)
            or progress.get('stage') != 'waiting_E_capacity'):
        return {}
    # A lease can end before the next turn. Cache the fixed lower bound only.
    required = progress.get('E_base_required_available_bytes')
    available = progress.get('E_available_bytes')
    if progress.get('E_capacity_contract') != stream_repack.WORKSPACE_CAPACITY_CONTRACT:
        return {}
    if type(required) is not int or type(available) is not int or not 0 <= available < required < 2**63:
        return {}  # Transient concurrent leases are not a persistent floor.
    return {'E_required_available_bytes': required, 'E_shortfall_bytes': required-available,
            'E_capacity_contract': stream_repack.WORKSPACE_CAPACITY_CONTRACT,
            **({'E_migration_scratch_checked': True}
               if progress.get('E_migration_scratch_checked') is True else {}),
            **({'E_migration_scratch_floor_bytes': floor}
               if type(floor := progress.get('E_migration_scratch_floor_bytes')) is int and 0 < floor <= required
               else {})}


def source_subset_owns_stage(row: dict) -> bool:
    from stockagent.data_sync import private_subset_reuse as subset

    donor = subset.REVIEWED_PAIRS.get(row['dataset'])
    if donor is None or row.get('origin') != 'private_cold':
        return False
    try:
        intent = subset._stable_document(Path(row['source'])/'intent.json', limit=16384)
        fixed = intent.get('subset_donor_manifest_sha256')
        return (isinstance(fixed, str) and re.fullmatch(r'[a-f0-9]{64}', fixed) is not None
                and intent == {'contract': stream_repack.CONTRACT+'.intent', 'dataset': row['dataset'],
                               'old_manifest_sha256': row['expected_manifest_sha256'], 'subset_donor': donor,
                               'subset_donor_manifest_sha256': fixed})
    except (OSError, ValueError, SnapshotError):
        return False


def prepared_source_observation(row: dict) -> dict:
    """Expose a sealed E source after any retryable post-build failure."""
    if row.get('origin') not in ('cold', 'private_cold'):
        return {}
    try:
        stage = Path(row['source'])
        if stage.is_symlink() or stage.resolve(strict=True) != stage:
            return {}
        prepared = stream_repack._read_prepared(stage, row['dataset'], row['expected_manifest_sha256'])
        return {'E_prepared': True, 'prepared_files': prepared['files'],
                'prepared_logical_bytes': prepared['logical_bytes']}
    except (OSError, ValueError, SnapshotError, KeyError, TypeError):
        return {}


def reusable_prior(previous: dict, name: str, expected: str) -> dict:
    """Reset an abandoned run without forgetting its sealed E checkpoint."""
    prior = previous.get((name, expected), {})
    if not isinstance(prior, dict) or prior.get('expected_manifest_sha256') != expected:
        return {}
    if prior.get('state') == 'running':
        if prior.get('E_prepared') is not True:
            return {}
        # This is a scheduling hint, not a new proof: the canonical stream
        # worker still validates prepared metadata and the source identity.
        # Never carry the abandoned owner, reason, or retry clock forward.
        return {key: prior[key] for key in
                ('E_prepared', 'prepared_files', 'prepared_logical_bytes', 'E_foreign_head_staged')
                if key in prior}
    return prior


def prepared_installer_busy(root: Path) -> bool:
    """Observe the existing install owner without waiting or changing its lock."""
    path = root/'prepared-install-queue-owner.lock'
    try:
        descriptor = os.open(path, os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC)
    except FileNotFoundError:
        return False
    try:
        info = os.fstat(descriptor)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or not os.path.samestat(info, path.lstat()):
            raise SnapshotError('prepared install owner lock changed')
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        fcntl.flock(descriptor, fcntl.LOCK_UN)
        return False
    finally:
        os.close(descriptor)


def defer_sealed_install(row: dict, prior: dict, *, installer_busy: bool, now: float):
    """Leave sealed builds to the occupied independent installer for this turn."""
    if (not installer_busy or row.get('origin') not in ('cold', 'private_cold')
            or prior.get('E_prepared') is not True or prior.get('state') != 'retrying'
            or prior.get('reason') not in {'d_e_owner_busy', 'repack_D_capacity', 'repack_temporary_failure'}):
        return None
    return {**prior, 'state': 'retrying', 'reason': 'd_e_owner_busy', 'retry_after_epoch': now+60}


_FOREIGN_HEAD_STILL_HELD = set()


def foreign_head_wait_observation(row: dict, prior: dict, cold: Path) -> str:
    """Check a sealed public generation before rerunning its foreign-head block.

    Only a still-held observation is cached for this bounded scheduler process.
    Missing/changed E evidence or unknown D metadata falls back to the original
    cooldown and child; a released head always goes through the original child.
    """
    if (row.get('origin') != 'cold' or prior.get('state') != 'retrying'
            or prior.get('reason') != 'repack_foreign_head_wait' or prior.get('E_prepared') is not True):
        return 'not_applicable'
    try:
        from scripts.run_stream_packed_repack import foreign_source_head
        name, digest = row['dataset'], row['expected_manifest_sha256']
        stage = Path(row['source'])
        if stage.is_symlink() or stage.resolve(strict=True) != stage:
            return 'unknown'
        stream_repack._read_prepared(stage, name, digest)
        key = (str(cold), name, digest)
        if key in _FOREIGN_HEAD_STILL_HELD:
            return 'held'
        if foreign_source_head(cold, name, digest, 'penguin'):
            if len(_FOREIGN_HEAD_STILL_HELD) >= 2048:
                _FOREIGN_HEAD_STILL_HELD.clear()
            _FOREIGN_HEAD_STILL_HELD.add(key)
            return 'held'
        return 'released'
    except (OSError, ValueError, TypeError, KeyError, SnapshotError):
        return 'unknown'


def load_generation_holds(path: Path = GENERATION_HOLDS) -> set[tuple[str, str]]:
    """Hold only the measured fixed generations until their packer is upgraded.

    A hold is not a claim that any data was packed, copied, or lost.  It lets
    independent queue entries proceed, and removing it automatically makes
    the exact generation eligible again without discarding its E checkpoint.
    """
    if not os.path.lexists(path):
        return set()
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 256 * 1024:
        raise SnapshotError('source-local generation holds are redirected or oversized')
    value = json.loads(path.read_text())
    if (not isinstance(value, dict) or value.get('contract') != CONTRACT+'.generation-holds-v1'
            or not isinstance(value.get('entries'), list) or len(value['entries']) > 1024):
        raise SnapshotError('source-local generation holds have an invalid contract')
    result = set()
    for item in value['entries']:
        if not isinstance(item, dict):
            raise SnapshotError('invalid source-local generation hold')
        name, digest, reason = item.get('dataset'), item.get('expected_manifest_sha256'), item.get('reason')
        if (not isinstance(name, str) or re.fullmatch(r'[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}', name) is None
                or not isinstance(digest, str) or re.fullmatch(r'[a-f0-9]{64}', digest) is None
                or reason != 'source_duplicate_bloat'):
            raise SnapshotError('invalid source-local generation hold')
        key = (name, digest)
        if key in result:
            raise SnapshotError('duplicate source-local generation hold')
        result.add(key)
    return result


def effective_generation_holds(workspace: Path) -> set[tuple[str, str]]:
    return load_generation_holds() | source_repack_bloat.auto_holds(workspace)


def generation_hold(row: dict, holds: set[tuple[str, str]], *, now: float):
    if (row.get('origin') not in ('cold', 'private_cold')
            or (row.get('dataset'), row.get('expected_manifest_sha256')) not in holds):
        return None
    return {'dataset': row['dataset'], 'expected_manifest_sha256': row['expected_manifest_sha256'],
            'state': 'retrying', 'reason': 'source_duplicate_bloat', 'retry_after_epoch': now+300}


def prioritize_E_only(rows: list[dict], states: list[dict], E_only: set[tuple[str, str]], *,
                      installer_busy: bool, current):
    """Do not let a different dataset consume D while its head is E-only."""
    if not E_only:
        return current
    if installer_busy:
        return None
    urgent = [row for row in rows if (row['dataset'], row['expected_manifest_sha256']) in E_only]
    if not urgent:
        return None
    selected = min(urgent, key=lambda row: row['dataset'])
    for state in states:
        if (state['dataset'], state['expected_manifest_sha256']) == (
                selected['dataset'], selected['expected_manifest_sha256']):
            state.update(state='waiting', reason='repack_E_first_install_waiting')
            state.pop('retry_after_epoch', None)
            break
    return selected


def carry_prepared_stages(rows: list[dict], previous_entries, workspace: Path,
                          E_only: set[tuple[str, str]], *, holds=frozenset(),
                          cold: Path | None = None) -> list[dict]:
    """Keep recorded sealed or dedup-planned generations across D scan rotation."""
    if not isinstance(previous_entries, list) or len(previous_entries) > 1024:
        return rows
    carried = list(rows)
    # Only discoveries (not restored E-only emergency rows) suggest which
    # generation is currently selected. The worker rechecks the real head.
    discovered = {row['dataset']: row for row in rows
                  if (row['dataset'], row['expected_manifest_sha256']) not in E_only}
    for previous in previous_entries:
        if not isinstance(previous, dict):
            continue
        name, digest = previous.get('dataset'), previous.get('expected_manifest_sha256')
        if not isinstance(name, str) or not isinstance(digest, str):
            continue
        if (previous.get('origin') not in ('cold', 'private_cold')
                or previous.get('state') == 'published' or
                (previous.get('E_prepared') is not True and previous.get('E_dedup_planned') is not True
                 and (name, digest) not in holds)):
            continue
        candidate = {'dataset': name, 'expected_manifest_sha256': digest, 'origin': previous['origin'],
                     'source': str(workspace/'migration/stream-source-repack-v1'/name/digest),
                     'files': previous.get('files'), 'logical_bytes': previous.get('logical_bytes')}
        try:
            validate_entries([candidate], workspace)
        except (TypeError, ValueError, SnapshotError):
            continue  # Invalid telemetry cannot create a storage operation.
        if not any(row['dataset'] == name and row['expected_manifest_sha256'] == digest for row in carried):
            if len(carried) >= 1024:
                raise SnapshotError('too many retained E prepared generations for one queue')
            current = discovered.get(name)
            if (current is not None and current.get('origin') == candidate['origin']
                    and (name, digest) not in E_only):
                candidate['superseded_by_manifest_sha256'] = current['expected_manifest_sha256']
            elif current is None and cold is not None and (name, digest) not in E_only:
                # A converted current head exits discovery. Its old sealed E
                # stage must not become installable again merely because no
                # replacement remains in that work list. Read only canonical
                # head metadata; this grants no historical retirement proof.
                try:
                    authority = (private_history_root(cold, version_policy(ROOT), initialize=False)
                                 if candidate['origin'] == 'private_cold' else cold)
                    latest = resolve_latest_packed(authority, name, require_objects=False)
                    if latest.manifest_sha256 != digest:
                        candidate['superseded_by_manifest_sha256'] = latest.manifest_sha256
                except (OSError, ValueError, RuntimeError, KeyError, TypeError):
                    pass  # Unknown heads return to the original locked worker.
            carried.append(candidate)
    return carried


def catalog_source_preparing(workspace: Path, version_root=None) -> str | None:
    """Avoid a second E build for a source its original catalog owner is publishing."""
    from scripts.run_private_subset_reuse_queue import LIFECYCLE, _current_operation
    from stockagent.data_sync.archive_schedule import RESUMABLE_SOURCE_PUBLICATIONS
    from stockagent.data_sync.dataset_migration import migration_process_identity

    if version_root is None and workspace != Path('/srv/stockagent-workspace'):
        return None
    try:
        _, progress = _current_operation(version_root if version_root is not None else LIFECYCLE)
        owner = progress['runtime_owner']
        name, attempt = owner['active_dataset'], owner['active_attempt_id']
        if name not in RESUMABLE_SOURCE_PUBLICATIONS or not attempt:
            return None
        source = progress['datasets'][name]
        if (source.get('state') == 'processing' and source.get('attempt_id') == attempt
                and source.get('domain') == 'host_private'
                and all(owner.get(k) == v for k, v in migration_process_identity(owner['pid']).items())):
            return name
    except (OSError, ValueError, TypeError, AttributeError, KeyError, IndexError, SnapshotError):
        pass
    return None


def _approved_scratch_row(row, *, borrow_reserve=False):
    from scripts.run_stream_packed_repack import private_E_scratch_scope

    if row.get('historical_snapshot_id'):
        return False
    return (borrow_reserve and row.get('origin') in {'cold', 'private_cold'}
            or private_E_scratch_scope(row['dataset'], row['expected_manifest_sha256'],
                                       private=row.get('origin') == 'private_cold'))


def main(*, on_result=None) -> int:
    config = workspace_volume.configuration()
    workspace_volume.check(c=config)
    workspace = Path(config['mount_point'])
    root = workspace/'migration/source-local-exact-repack'
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    if root.is_symlink() or root.resolve(strict=True) != root:
        raise SnapshotError('repack queue root is redirected')
    rows = load_queue(CONFIG, workspace)
    lock = os.open(root/'queue-owner.lock', os.O_CREAT | os.O_RDWR | os.O_CLOEXEC | os.O_NOFOLLOW, 0o600)
    try:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return 0
        # The independent retirement timer shares the canonical retirement
        # owner. An unrelated busy replication owner must never make this E
        # build wait through several full retirement retry windows.
        discovery_path = root/'discovered-sources.json'
        disposition = testing_disposition()
        cold = Path('/srv/stockagent-packed')
        state_path = root/'queue-status.json'
        try:
            old = json.loads(state_path.read_text()) if not state_path.is_symlink() else {}
        except (OSError, ValueError):
            old = {}
        if not isinstance(old, dict):
            old = {}
        old_entries = old.get('entries')
        if (old.get('contract') != CONTRACT+'.status'
                or not isinstance(old_entries, list) or len(old_entries) > 1024):
            old_entries = []
        try:
            discovery = json.loads(discovery_path.read_text()) if not discovery_path.is_symlink() else {}
            if (not discovery_is_fresh(discovery, time.time(), disposition=disposition)
                    or retained_head_changed(workspace, cold, old_entries)):
                raise ValueError('refresh discovery')
            found = validate_entries(discovery.get('entries'), workspace)
        except (OSError, ValueError, SnapshotError):
            catalog = _load_catalog(DEFAULT_CATALOG)
            fixed = discover_fixed_sources(workspace, cold, catalog=catalog)
            private_errors = []
            private, private_cursor, private_more = discover_private_sources(
                workspace, cold, cursor=str(discovery.get('private_cursor', '')), with_cursor=True,
                on_error=lambda error: private_errors.append(error) if len(private_errors) < 128 else None)
            private_names = {row['dataset'] for row in private}
            found = private + [row for row in fixed if row['dataset'] not in private_names]
            fixed_names = {row['dataset'] for row in found}
            cold_catalog = fixed_cold_discovery_catalog(catalog)
            found += [row for row in discover_cold_sources(workspace, cold, catalog=cold_catalog)
                             if row['dataset'] not in fixed_names]
            others, cursor, extra_more = discover_other_cold_sources(workspace, cold, catalog=cold_catalog,
                                                        cursor=str(discovery.get('extra_cursor', '')),
                                                        disposition=disposition, with_cursor=True)
            present = {row['dataset'] for row in found}
            found = validate_entries(found + [row for row in others if row['dataset'] not in present], workspace)
            atomic_write_json(discovery_path, {'contract': DISCOVERY_CONTRACT, 'entries': found,
                'private_source_enrollment_sha256': private_source_enrollment_sha(),
                'testing_disposition_identity_sha256': disposition.get('identity_sha256') if disposition else None,
                'extra_cursor': cursor, 'extra_has_more': extra_more,
                'private_cursor': private_cursor, 'private_has_more': private_more,
                'private_errors': private_errors,
                'observed_at_epoch': time.time(), 'next_scan_epoch': time.time()+900}, durable=True)
            discovery = {'extra_cursor': cursor, 'extra_has_more': extra_more,
                         'private_cursor': private_cursor, 'private_has_more': private_more,
                         'private_errors': private_errors, 'next_scan_epoch': time.time()+900}
        rows = validate_entries(merge_configured_discovery(rows,found), workspace,
                                allow_generations=True)
        discovered = {(row['dataset'], row['expected_manifest_sha256']) for row in rows}
        E_only = staged_head_capacity_relief.E_only_pending_generations(workspace)
        from stockagent.data_sync import frozen_sqlite_compaction as frozen
        for fixed in frozen.pending_selections(workspace):
            identity=fixed['dataset'],fixed['expected_manifest_sha256']
            if identity not in discovered:
                validate_entries([fixed],workspace)
                rows.append(fixed)
                discovered.add(identity)
        # A bounded discovery cursor may have moved past an interrupted
        # generation. Recover its exact original prepared identity directly.
        for name, digest in sorted(E_only):
            stage = workspace/'migration/stream-source-repack-v1'/name/digest
            prepared = stream_repack._prepared_metadata(stage, name, digest)
            relief = staged_head_capacity_relief.load(stage, name, digest, prepared)
            if relief is None:
                raise SnapshotError('E-only recovery journal disappeared')
            origin = 'private_cold' if relief.get('private') is True else 'cold'
            matching = [row for row in rows if row['dataset'] == name
                        and row['expected_manifest_sha256'] == digest]
            if any(row.get('origin') != origin for row in matching):
                raise SnapshotError('E-only recovery journal authority differs from queue')
            if not matching:
                rows.append({'dataset': name, 'expected_manifest_sha256': digest, 'origin': origin,
                             'source': str(stage), 'files': prepared['files'],
                             'logical_bytes': prepared['logical_bytes']})
        for planned in source_repack_bloat.auto_hold_rows(workspace):
            if len(rows) >= 960:  # Preserve room for carried in-flight generations.
                break
            name, digest = planned['dataset'], planned['expected_manifest_sha256']
            if prior_published(root, planned):
                continue
            if any(row['dataset'] == name and row['expected_manifest_sha256'] == digest for row in rows):
                continue
            # Discovery can be older than the exact head that created this
            # hold. Do not infer supersession from its cached generation; the
            # canonical publisher checks the current head before any change.
            rows.append(planned)
        holds = effective_generation_holds(workspace)
        rows = validate_entries(carry_prepared_stages(rows, old_entries, workspace, E_only, holds=holds,
                                cold=Path('/srv/stockagent-packed')), workspace,
                                allow_generations=True)
        queue_identity = hashlib.sha256(json.dumps({'rows': rows, 'holds': sorted(holds),
            'private_errors': discovery.get('private_errors', [])},
            sort_keys=True, separators=(',', ':')).encode()).hexdigest()
        if (old.get('contract') == CONTRACT+'.status' and old.get('queue_identity') == queue_identity
                and isinstance(old.get('next_scan_epoch'), (int, float))
                and old['next_scan_epoch'] > time.time() and not E_only):
            return 0
        previous = {(item.get('dataset'), item.get('expected_manifest_sha256')): item for item in old_entries
                    if isinstance(item, dict) and isinstance(item.get('dataset'), str)
                    and isinstance(item.get('expected_manifest_sha256'), str)} \
            if old.get('contract') == CONTRACT+'.status' else {}
        states = []
        chosen = None
        now = time.time()
        catalog_source = catalog_source_preparing(workspace)
        installer_busy = prepared_installer_busy(root)
        scratch_floor = (workspace_volume.scratch_write_reserve(config, migration=True)
                         if workspace == Path('/srv/stockagent-workspace') else None)
        borrow_reserve = scratch_floor is not None and scratch_floor < config['minimum_free_bytes']
        E_available = shutil.disk_usage(workspace).free
        physical_E = Path('/mnt/e')
        if (workspace == Path('/srv/stockagent-workspace') and not physical_E.is_symlink()
                and physical_E.is_mount()):
            E_available = min(E_available, shutil.disk_usage(physical_E).free)
        for row in rows:
            name, expected = row['dataset'], row['expected_manifest_sha256']
            prior = reusable_prior(previous, name, expected)
            scratch_candidate = _approved_scratch_row(row, borrow_reserve=borrow_reserve)
            if prior_published(root, row):
                item = {'dataset': name, 'expected_manifest_sha256': expected, 'state': 'published'}
            elif (name, expected) not in E_only and source_subset_owns_stage(row):
                item = {'dataset': name, 'expected_manifest_sha256': expected, 'state': 'retrying',
                        'reason': 'subset_pending_turn', 'retry_after_epoch': now+60}
            elif (name == catalog_source and row.get('origin') == 'private_cold'
                  and not row.get('historical_snapshot_id') and (name, expected) not in E_only
                  and not (Path(row['source'])/'prepared.json').is_file()):
                # Closing an existing sealed generation can still free E. Only
                # defer another unprepared encoding of the same working source.
                item = {'dataset': name, 'expected_manifest_sha256': expected, 'state': 'retrying',
                        'reason': 'source_publication_owner_busy', 'retry_after_epoch': now+60}
            elif (row.get('dependency_pin_hint') is True and (name, expected) not in E_only
                  and prior.get('E_prepared') is not True):
                # A positive fixed-parent hint prevents writing a duplicate
                # before the original reference owner can retire it. A missing
                # hint never authorizes deletion, and discovery refreshes it.
                item = {'dataset': name, 'expected_manifest_sha256': expected, 'state': 'retrying',
                        'reason': 'relief_pinned', 'retry_after_epoch': now+900}
            elif row.get('superseded_by_manifest_sha256') and (name, expected) not in E_only and not row.get('historical_snapshot_id'):
                # Preserve the old sealed source and work on the newly
                # discovered head. It is never installed over a newer head.
                item = {'dataset': name, 'expected_manifest_sha256': expected, 'state': 'blocked_mismatch',
                        'reason': 'source_head_advanced', 'retry_after_epoch': now+1800,
                        'superseded_by_manifest_sha256': row['superseded_by_manifest_sha256']}
            elif (name, expected) not in E_only and (deferred := generation_hold(row, holds, now=now)):
                item = deferred
            elif prior.get('reason') == 'source_head_advanced' and ((name, expected) in discovered or row.get('historical_snapshot_id')):
                # A future discovery may select this exact generation again.
                # Let the canonical worker check the current head immediately.
                item = {'dataset': name, 'expected_manifest_sha256': expected, 'state': 'waiting'}
                if chosen is None:
                    chosen = row
            elif prior.get('reason') == 'source_duplicate_bloat':
                # Removing the exact hold is the release signal, not its old
                # five-minute display clock. Never delete its E checkpoint.
                item = {'dataset': name, 'expected_manifest_sha256': expected, 'state': 'waiting'}
                if chosen is None:
                    chosen = row
            elif (prior.get('reason') == 'relief_pinned' and row.get('origin') == 'private_cold'
                  and row.get('dependency_pin_hint') is not True and (name, expected) in discovered):
                # A fresh exact discovery has removed the scheduling hint.
                # Do not keep sleeping on its old fifteen-minute display
                # deadline; the child still fences the source and all owners.
                item = {'dataset': name, 'expected_manifest_sha256': expected, 'state': 'waiting'}
                if chosen is None:
                    chosen = row
            elif ((name, expected) not in E_only and
                  (head_wait := foreign_head_wait_observation(row, prior, Path('/srv/stockagent-packed')))
                  in {'held', 'released'}):
                if head_wait == 'held':
                    # Keep the original generation visible to the prepared
                    # installer without restarting its already-sealed child.
                    item = {**prior, 'state': 'retrying', 'reason': 'repack_foreign_head_wait',
                            'retry_after_epoch': now+60}
                else:
                    item = {'dataset': name, 'expected_manifest_sha256': expected, 'state': 'waiting'}
                    if chosen is None:
                        chosen = row
            elif (prior.get('state') == 'blocked_mismatch'
                  and isinstance(prior.get('retry_after_epoch'), (int, float))
                  and prior['retry_after_epoch'] > now):
                item = prior
            elif (prior.get('reason') == 'workspace_capacity' and scratch_candidate
                  and (prior.get('E_migration_scratch_floor_bytes') != scratch_floor if borrow_reserve
                       else prior.get('E_migration_scratch_checked') is not True)
                  and type(prior.get('E_required_available_bytes')) is int):
                # Ordinary-floor evidence (including floor + measured growth)
                # cannot veto a scoped loan. The exact child measures D return
                # and E admission again; a dynamic denial retains its cooldown.
                item = {'dataset': name, 'expected_manifest_sha256': expected, 'state': 'waiting'}
                if chosen is None:
                    chosen = row
            elif (prior.get('reason') == 'workspace_capacity' and (name, expected) not in E_only
                  and not (not borrow_reserve and prior.get('E_migration_scratch_checked') is True and scratch_candidate)
                  and (row.get('origin') not in ('cold', 'private_cold')
                       or prior.get('E_capacity_contract') == stream_repack.WORKSPACE_CAPACITY_CONTRACT)
                  and type(required := prior.get('E_required_available_bytes')) is int
                  and 0 < required < 2**63 and not (Path(row['source'])/'prepared.json').is_file()):
                if E_available < required:
                    item = {**prior, 'E_shortfall_bytes': required-E_available, 'retry_after_epoch': now+60}
                else:
                    item = {'dataset': name, 'expected_manifest_sha256': expected, 'state': 'waiting'}
                    if chosen is None:
                        chosen = row
            elif isinstance(prior.get('retry_after_epoch'), (int, float)) and prior['retry_after_epoch'] > now:
                item = prior
            elif deferred := defer_sealed_install(row, prior, installer_busy=installer_busy, now=now):
                item = deferred
            else:
                item = {'dataset': name, 'expected_manifest_sha256': expected, 'state': 'waiting'}
                if chosen is None:
                    chosen = row
            if prior.get('E_prepared') is True and item.get('state') != 'published':
                item.update(E_prepared=True,
                            prepared_files=prior.get('prepared_files'),
                            prepared_logical_bytes=prior.get('prepared_logical_bytes'))
                if prior.get('E_foreign_head_staged') is True or prior.get('reason') == 'repack_foreign_head_wait':
                    item['E_foreign_head_staged'] = True
            if prior.get('E_dedup_planned') is True and item.get('state') != 'published':
                item['E_dedup_planned'] = True
            item.update({key: row[key] for key in ('origin', 'logical_bytes', 'files', 'historical_snapshot_id',
                                                  'historical_shared_content') if key in row})
            states.append(item)
        frozen_choice=frozen.prioritized(rows,states)
        scratch_choice = min((row for row, status in zip(rows, states)
                              if _approved_scratch_row(row, borrow_reserve=borrow_reserve)
                              and status['state'] == 'waiting'),
                             key=lambda row: row.get('logical_bytes', 2**63), default=None)
        chosen = prioritize_E_only(rows, states, E_only, installer_busy=installer_busy,
                                   current=frozen_choice or scratch_choice or chosen)
        def save(*, next_scan_epoch=None):
            atomic_write_json(state_path, {'contract': CONTRACT+'.status', 'entries': states,
                'observed_at_epoch': time.time(), 'scope': 'registered_and_bounded_other_D_heads',
                'private_discovery_errors': discovery.get('private_errors', []),
                'private_discovery_next_scan_epoch': discovery.get('next_scan_epoch'),
                'queue_identity': queue_identity,
                **({'next_scan_epoch': next_scan_epoch} if next_scan_epoch is not None else {})}, durable=True)
        if chosen is None:
            retries = [item['retry_after_epoch'] for item in states
                       if isinstance(item.get('retry_after_epoch'), (int, float)) and item['retry_after_epoch'] > now]
            if discovery.get('extra_has_more') or discovery.get('private_has_more'):
                # A bounded batch may contain only temporarily blocked large
                # datasets. Rotate past it instead of letting its cooldowns
                # indefinitely hide unrelated datasets later in the census.
                current = json.loads(discovery_path.read_text())
                next_scan = next_discovery_scan(now, retries)
                current['next_scan_epoch'] = next_scan
                atomic_write_json(discovery_path, current, durable=True)
                save(next_scan_epoch=next_scan)
            else:
                save(next_scan_epoch=idle_queue_recheck(now, retries))
            return 0
        item = next(value for value in states if value['dataset'] == chosen['dataset']
                    and value['expected_manifest_sha256'] == chosen['expected_manifest_sha256'])
        if (chosen is not frozen_choice and not _approved_scratch_row(chosen, borrow_reserve=borrow_reserve)
                and not (Path(chosen['source'])/'prepared.json').is_file()):
            try:
                workspace_volume.admit(0, c=config)
            except workspace_volume.WorkspaceHeadroom as error:
                required = error.minimum_free_bytes + error.requested_growth_bytes
                available = min(error.guest_available_bytes, error.physical_available_bytes)
                item.update(state='retrying', reason='workspace_capacity',
                            E_required_available_bytes=required, E_shortfall_bytes=required-available,
                            E_capacity_contract=stream_repack.WORKSPACE_CAPACITY_CONTRACT,
                            retry_after_epoch=time.time()+60)
                save()
                return 0
        item['state'] = 'running'
        save()
        if chosen.get('origin') in ('cold', 'private_cold'):
            command = [sys.executable, str(ROOT/'scripts/run_stream_packed_repack.py'),
                       '--dataset', chosen['dataset'],
                       '--expected-manifest-sha256', chosen['expected_manifest_sha256'],
                       '--progress-file', str(workspace/'migration/stream-source-repack-v1/queue-progress.json')]
            if chosen.get('origin') == 'private_cold':
                command.append('--private-source')
            if chosen.get('historical_snapshot_id'):
                command.extend(['--historical-snapshot-id', chosen['historical_snapshot_id']])
            if chosen.get('historical_shared_content'):
                command.append('--historical-shared-content')
        else:
            command = [sys.executable, str(ROOT/'scripts/repack_fixed_release_on_e.py'),
                       '--dataset', chosen['dataset'], '--source', chosen['source'],
                       '--expected-manifest-sha256', chosen['expected_manifest_sha256'],
                       '--progress-file', str(root/'queue-progress.json')]
        try:
            # A large dataset may legitimately need longer than two hours;
            # killing it would throw away its in-progress sequential build.
            result = run_observed(command, on_heartbeat=save)
            stderr = result.stderr[-2048:]
            if result.returncode == 0 and prior_published(root, chosen):
                item.update(state='published')
            elif 'duplicate source content queued for E dedup candidate' in stderr:
                item.update(state='retrying', reason='source_duplicate_bloat', E_dedup_planned=True,
                            retry_after_epoch=time.time()+300)
            elif chosen.get('origin') in ('cold', 'private_cold') and missing_cold_inventory(stderr):
                # This exact dataset lacks an inventory. Keep it visible and
                # retry later, but allow the batch to work on unrelated heads.
                item.update(state='blocked_mismatch', reason='repack_source_inventory_missing',
                            retry_after_epoch=time.time()+300)
            elif 'another publisher current head prevents old-source retirement; E prepared' in stderr:
                item.update(state='retrying', reason='repack_foreign_head_wait', retry_after_epoch=time.time()+300)
                try:
                    prepared = stream_repack._prepared_metadata(Path(chosen['source']), chosen['dataset'],
                                                                chosen['expected_manifest_sha256'])
                    item.update(E_foreign_head_staged=True, E_prepared=True, prepared_files=prepared['files'],
                                prepared_logical_bytes=prepared['logical_bytes'])
                except (OSError, ValueError, SnapshotError, KeyError) as error:
                    print('foreign-head E proof deferred: '+str(error), file=sys.stderr)
            elif any(text in stderr for text in ('source content or metadata differs',
                    'different member set', 'source file changed while packing',
                    'fixed release is no longer the current dataset head', 'original head changed',
                    'streaming repack fixed head changed')):
                item.update(state='blocked_mismatch', reason='source_or_head_mismatch',
                            retry_after_epoch=time.time()+1800)
            elif 'D needs space for this dataset' in stderr or 'D reserve reached' in stderr:
                item.update(state='retrying', reason='repack_D_capacity', retry_after_epoch=time.time()+300)
                if chosen.get('origin') in ('cold', 'private_cold'):
                    try:
                        progress_path = workspace/'migration/stream-source-repack-v1/queue-progress.json'
                        if not progress_path.is_symlink() and progress_path.is_file():
                            item.update(capacity_observation(json.loads(progress_path.read_text()),
                                                            chosen['dataset'], chosen['expected_manifest_sha256']))
                        if (Path(chosen['source'])/'prepared.json').is_file():
                            prepared = stream_repack._prepared_metadata(Path(chosen['source']), chosen['dataset'],
                                                                        chosen['expected_manifest_sha256'])
                            item.update(E_prepared=True, prepared_files=prepared['files'],
                                        prepared_logical_bytes=prepared['logical_bytes'])
                            # The separate retirement timer sees the sealed source
                            # in this status after save(). It takes the very same
                            # retirement owner and does not hold up the next build.
                            item['prepared_history_queued'] = True
                    except (OSError, ValueError, SnapshotError, KeyError, subprocess.TimeoutExpired) as error:
                        print('prepared history deferred: '+str(error), file=sys.stderr)
            elif 'day-trade priority window' in stderr.lower():
                item.update(state='retrying', reason='tw_day_trade_priority_window', retry_after_epoch=time.time()+60)
            elif any(text in stderr.lower() for text in ('placed archive reader rollout','sqlite block decoder awaits')):
                item.update(state='retrying',reason='repack_reader_rollout',retry_after_epoch=time.time()+60)
            elif 'd capacity reserve prevents' in stderr.lower():
                item.update(state='retrying',reason='frozen_D_capacity',retry_after_epoch=time.time()+60)
            elif 'packed metadata scratch is below its free-space reserve' in stderr.lower():
                item.update(state='retrying', reason='repack_metadata_capacity', retry_after_epoch=time.time()+120)
            elif any(text in stderr.lower() for text in ('no space left', 'capacity reserve', 'insufficient capacity',
                     'filesystem_headroom_exhausted', 'e workspace lacks physical/guest verification headroom')):
                item.update(state='retrying', reason='workspace_capacity', retry_after_epoch=time.time()+300)
                try:
                    from stockagent.data_sync.packed_object_placement import regular_document
                    observed = regular_document(workspace/'migration/stream-source-repack-v1/queue-progress.json')
                    item.update(workspace_capacity_observation(observed, chosen['dataset'],
                                                                chosen['expected_manifest_sha256'], now=time.time()))
                except (OSError, ValueError, SnapshotError):
                    pass
            elif any(text in stderr.lower() for text in ('checksum mismatch', 'sha-256 mismatch', 'digest mismatch')):
                item.update(state='blocked_mismatch', reason='repack_source_integrity',
                            retry_after_epoch=time.time()+1800)
            elif any(name in stderr for name in ('source-local-retirement-turn.lock', 'source-local-retirement-intent.lock')):
                item.update(state='retrying', reason='repack_retirement_turn', retry_after_epoch=time.time()+30)
            elif 'lock' in stderr.lower() or 'busy' in stderr.lower():
                item.update(state='retrying', reason='d_e_owner_busy', retry_after_epoch=time.time()+60)
                if dataset_publication_owner_busy(stderr, chosen['dataset']):
                    item['owner_lock'] = 'dataset_publication'
            else:
                item.update(state='retrying', reason='repack_temporary_failure', retry_after_epoch=time.time()+300)
            if item.get('state') == 'retrying':
                item.update(prepared_source_observation(chosen))
            if result.returncode:
                print(stderr, file=sys.stderr)
        except OSError as error:
            item.update(state='retrying', reason='repack_temporary_failure', retry_after_epoch=time.time()+300)
            print(str(error), file=sys.stderr)
        save()
        # Notify the outer scheduler only after the individual state and its
        # fixed publication receipt have been recorded. A busy owner, an idle
        # queue, or a retry never counts as forward progress.
        if on_result is not None:
            on_result('source_inventory_missing' if item.get('reason') == 'repack_source_inventory_missing'
                      else 'duplicate_preflight' if item.get('reason') == 'source_duplicate_bloat'
                      else 'foreign_head_staged' if item.get('reason') == 'repack_foreign_head_wait'
                      else 'dataset_owner_busy' if not E_only and item.get('owner_lock') == 'dataset_publication'
                      else item['state'])
        return 0
    finally:
        os.close(lock)


def run_ready_batch(*, run=main, guard=lambda: None, monotonic=time.monotonic,
                    max_items=4, max_seconds=180):
    """Continue past independent blockers and completed publications.

    Each iteration releases the original queue and publication locks before
    the next. The time bound limits starting further work, not an in-flight
    dataset, whose resumable journal and trading-window timeout remain in force.
    """
    if (type(max_items) is not int or max_items <= 0 or
            type(max_seconds) not in (int, float) or not math.isfinite(max_seconds) or max_seconds <= 0):
        raise ValueError('invalid source-local repack batch limits')
    started = monotonic()
    attempted = published = 0
    reason = 'batch_limit'
    while attempted < max_items and (not attempted or monotonic()-started < max_seconds):
        try:
            guard()
        except SnapshotError as error:
            if 'day-trade priority window' not in str(error).lower():
                raise
            reason = 'trading_priority'
            break
        outcome = []
        code = run(on_result=outcome.append)
        attempted += 1
        if code != 0:
            return {'attempted': attempted, 'published': published, 'reason': 'owner_error', 'exit_code': code}
        if outcome in (['source_inventory_missing'], ['duplicate_preflight'], ['foreign_head_staged'], ['dataset_owner_busy']):
            continue
        if outcome != ['published']:
            reason = 'no_publication'
            break
        published += 1
    else:
        reason = 'batch_limit' if attempted >= max_items else 'time_limit'
    return {'attempted': attempted, 'published': published, 'reason': reason, 'exit_code': 0}


if __name__ == '__main__':
    try:
        from scripts.run_bounded_storage_maintenance import TradingPriorityGuard
        result = run_ready_batch(guard=TradingPriorityGuard().check)
        print({'source_local_repack_batch': result}, flush=True)
        raise SystemExit(result['exit_code'])
    except (OSError, ValueError, SnapshotError) as error:
        print(f'{type(error).__name__}: {error}', file=sys.stderr)
        raise SystemExit(1)
