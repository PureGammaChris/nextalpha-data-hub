import sys
from importlib.metadata import version

import pytest

from nextalpha_market_watcher import __version__, cli


def test_cli_version_matches_installed_package(monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["nextalpha-watcher", "--version"])
    with pytest.raises(SystemExit) as exit_info:
        cli.main()
    assert exit_info.value.code == 0
    assert __version__ == version("nextalpha-market-watcher")
    assert capsys.readouterr().out == f"nextalpha-watcher {__version__}\n"
