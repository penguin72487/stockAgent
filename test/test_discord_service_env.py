from pathlib import Path
import subprocess


def test_shared_env_is_data_and_receipt_control_does_not_receive_credentials(tmp_path):
    helper=Path(__file__).resolve().parents[1]/'scripts/service_env_data.sh'
    fixture=tmp_path/'settings'
    fixture.write_text('UNRELATED_DOWNLOAD_USER = not shell\n'
        'DISCORD_BOT_TOKEN=fixture-only # ignored comment\nFINMIND_TOKEN="fixture token" # no evaluation\n'
        'STOCKAGENT_DEFAULT_MARKET="a # b"\n'
        'DISCORD_LITERAL=$(false)\nset -e; false\nexport FINLAB_KEY=literal\n')
    program=r'''
set -euo pipefail
source "$1"
stockagent_service_env "$2" control
[[ "$STOCKAGENT_DEFAULT_MARKET" == "a # b" && ! -v UNRELATED_DOWNLOAD_USER && ! -v FINMIND_TOKEN && ! -v DISCORD_BOT_TOKEN ]]
stockagent_service_env "$2" quotes
[[ "$FINMIND_TOKEN" == "fixture token" && "$FINLAB_KEY" == literal && ! -v DISCORD_BOT_TOKEN ]]
stockagent_service_env "$2" discord
[[ "$DISCORD_BOT_TOKEN" == fixture-only && "$DISCORD_LITERAL" == '$(false)' ]]
'''
    result=subprocess.run(['bash','-c',program,'test',str(helper),str(fixture)],
                          env={'PATH':'/usr/bin:/bin'},capture_output=True)
    assert result.returncode==0 and result.stdout==result.stderr==b''


def test_only_a_matching_native_release_can_use_a_scoped_warm_clock(tmp_path):
    helper=Path(__file__).resolve().parents[1]/'scripts/service_env_data.sh'
    fixture=tmp_path/'settings'; previous='2020-01-01T00:00:00+08:00'
    fixture.write_text(f'STOCKAGENT_DEPLOYMENT_WARMUP_UNTIL={previous}\nDISCORD_CHANNEL_ID=fixture\n')
    original=fixture.read_bytes(); pin='/private/target/release.json'; newer='2026-11-29T23:21:00+08:00'
    program='set -eu; source "$1"; stockagent_discord_runtime_env "$2"; [[ "$DISCORD_CHANNEL_ID" == fixture ]]; printf "%s" "$STOCKAGENT_DEPLOYMENT_WARMUP_UNTIL"'
    for request,clock,expected in [(pin,newer,newer),('/other/release.json',newer,previous),
                                   ('',newer,previous),(pin,'$(false)',previous)]:
        env={'PATH':'/usr/bin:/bin','STOCKAGENT_SERVICE_CODE_RELEASE':pin,
             'STOCKAGENT_SCOPED_WARMUP_RELEASE':request,'STOCKAGENT_DEPLOYMENT_WARMUP_UNTIL':clock}
        result=subprocess.run(['bash','-c',program,'test',str(helper),str(fixture)],
                              env=env,capture_output=True,text=True,check=True)
        assert result.stdout==expected and not result.stderr and fixture.read_bytes()==original


def test_python_reloading_the_same_dotenv_preserves_only_native_scoped_clock(tmp_path,monkeypatch):
    import os
    from services.discord_bot import bot
    pin="/releases/current/release.json";new="2026-11-29T23:11:00+08:00";old="2020-01-01T00:00:00+08:00"
    cfg=tmp_path/"config";cfg.write_text("STOCKAGENT_DEPLOYMENT_WARMUP_UNTIL="+old+"\nDISCORD_LITERAL=from-file\n")
    monkeypatch.setenv("STOCKAGENT_SERVICE_CODE_RELEASE",pin)
    for requested,value,expected in [(pin,new,new),("/other/release.json",new,old),(pin,"bogus",old)]:
        monkeypatch.setenv("STOCKAGENT_SCOPED_WARMUP_RELEASE",requested)
        monkeypatch.setenv("STOCKAGENT_DEPLOYMENT_WARMUP_UNTIL",value)
        monkeypatch.setenv("DISCORD_LITERAL","from-process")
        bot._load_env_file(cfg);assert os.environ["STOCKAGENT_DEPLOYMENT_WARMUP_UNTIL"]==expected
        assert os.environ["DISCORD_LITERAL"]=="from-file"
