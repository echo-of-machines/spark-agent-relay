"""Install or refresh only Spark Session Relay's Antigravity sidecar. Requires user consent."""
import json
import os
from pathlib import Path
import shutil
import tempfile


class ConfigurationChanged(RuntimeError):
    pass


def install(home):
    config = home / '.gemini/config/config.json'
    original = config.read_bytes()
    data = json.loads(original)
    sidecars = data.setdefault('sidecars', {})
    directory = config.parent / 'sidecars/spark-session-relay'
    directory.mkdir(exist_ok=True, parents=True, mode=0o700)
    if directory.is_symlink():
        raise ValueError('Unexpected sidecar directory')
    for name in ('sidecar.py', 'sidecar.json'):
        dest = directory / name
        if dest.is_symlink():
            raise ValueError('Unexpected sidecar file')
        shutil.copyfile(Path(__file__).with_name(name), dest)
    entry = sidecars.setdefault('spark-session-relay', {})
    if entry.get('enabled') is True:
        return
    entry['enabled'] = True
    with tempfile.NamedTemporaryFile(dir=config.parent, delete=False) as f:
        f.write((json.dumps(data, ensure_ascii=False, indent=2) + '\n').encode())
    if config.read_bytes() != original:
        Path(f.name).unlink()
        raise ConfigurationChanged('Antigravity configuration changed during installation')
    os.replace(f.name, config)


def main():
    try:
        install(Path.home())
    except ConfigurationChanged:
        raise SystemExit('Antigravity configuration changed during installation. Your edits were preserved. '
                         'Finish editing the configuration and run the installer again.')
    except FileNotFoundError:
        raise SystemExit('Open Antigravity Desktop once and check that ~/.gemini/config/config.json exists. '
                         'Run this installer from a complete checkout.')
    except (ValueError, AttributeError, TypeError):
        raise SystemExit('Check the configuration and helper directory before installing. '
                         'The existing configuration was left unchanged.')


if __name__ == '__main__':
    main()
