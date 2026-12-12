"""Stage public assets for testing without changing the currently served bytes."""
import json

import pytest

from stockagent.live import service_code_release as release
from test_service_code_release import workspace  # noqa: F401


def test_reviewed_assets_freeze_without_publishing_or_following_workspace_churn(workspace):
    name = 'services/public_dashboards/app.js'
    original = workspace/name
    original.parent.mkdir(parents=True,exist_ok=True)
    original.write_text('original')
    reviewed = workspace/'artifacts/operations/reviewed-assets'
    staged = reviewed/name
    staged.parent.mkdir(parents=True)
    staged.write_text('candidate')
    receipt = release.freeze_probe_inputs(workspace,roots=('services/public_dashboards',),
        include_files=(name,),include_root=reviewed)
    assert original.read_text() == 'original'
    assert (receipt.parent/'source'/name).read_text() == 'candidate'
    staged.write_text('later change')
    assert release.verify_probe_inputs(receipt,workspace)['files'] == json.loads(receipt.read_bytes())['files']


@pytest.mark.parametrize('bad', ['implicit','outside','root_symlink','member_symlink','secret','nonmember'])
def test_reviewed_inputs_keep_root_member_and_role_boundaries(workspace,tmp_path,bad):
    name = 'services/public_dashboards/app.js'
    original = workspace/name
    original.parent.mkdir(parents=True,exist_ok=True)
    original.write_text('original')
    reviewed = workspace/'artifacts/operations/reviewed-assets'
    staged = reviewed/name
    staged.parent.mkdir(parents=True)
    staged.write_text('candidate')
    selected = (name,)
    if bad == 'implicit':selected = None
    if bad == 'outside':reviewed = tmp_path
    if bad == 'root_symlink':
        alias = reviewed.parent/'alias'
        alias.symlink_to(reviewed,target_is_directory=True)
        reviewed = alias
    if bad == 'member_symlink':
        staged.unlink()
        staged.symlink_to(original)
    if bad == 'secret':selected = ('.env',)
    if bad == 'nonmember':selected = ('services/public_dashboards/not-enrolled.js',)
    with pytest.raises((ValueError,OSError)):
        release.freeze_probe_inputs(workspace,roots=('services/public_dashboards',),
            include_files=selected,include_root=reviewed)
