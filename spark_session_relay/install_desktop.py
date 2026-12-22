"""Register the native monitor for this user. Run from the checkout with python3 -m spark_session_relay.install_desktop."""
import os
from pathlib import Path
import shutil
import subprocess

from spark_session_relay.desktop_feed import APP_ID

ROOT = Path(__file__).resolve().parent.parent


def desktop_entry(root):
    # Desktop Entry quoting has a second escape pass for the Exec field.
    script = str(root / 'open-spark-session-relay.py')
    if '\n' in script or '\r' in script:
        raise ValueError('The launcher path must be on one line')
    for char in ('\\', '"', '$', '`'):
        script = script.replace(char, '\\' + char)
    script = script.replace('\\', '\\\\').replace('%', '%%')
    return f"""[Desktop Entry]
Type=Application
Name=Spark Session Relay
Comment=Monitor Claude, Codex and Antigravity connections
Exec=/usr/bin/python3 "{script}"
Icon={APP_ID}
StartupWMClass={APP_ID}
Terminal=false
Categories=Network;Monitor;
Keywords=Relay;Claude;Codex;Antigravity;
"""


def install(data_home, root=ROOT):
    applications = data_home / 'applications'
    icons = data_home / 'icons' / 'hicolor' / 'scalable' / 'apps'
    for directory in (icons, applications):
        directory.mkdir(parents=True, exist_ok=True)
    icon = f'{APP_ID}.svg'
    shutil.copyfile(root / 'spark_session_relay' / 'icons' / icon, icons / icon)
    entry = applications / f'{APP_ID}.desktop'
    entry.write_text(desktop_entry(root), encoding='utf-8')
    return entry


if __name__ == '__main__':
    data_dir = Path(os.environ.get('XDG_DATA_HOME') or Path.home() / '.local/share')
    path = install(data_dir)
    if shutil.which('update-desktop-database'):
        subprocess.run(['update-desktop-database', str(path.parent)], check=True)
    print(path)
