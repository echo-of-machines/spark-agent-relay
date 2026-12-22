"""Read Codex's desktop mode and text sizes at launch. No running Codex app is required."""
from string import Template
import tomllib


def appearance(path):
    try:
        with path.open('rb') as stream:
            desktop = tomllib.load(stream).get('desktop')
    except (OSError, ValueError, RecursionError):
        desktop = None
    if not isinstance(desktop, dict):
        desktop = {}

    def size(key, default):
        value = desktop.get(key)
        return value if type(value) in (int, float) and 8 <= value <= 32 else default

    mode = desktop.get('appearanceTheme')
    return (mode if mode in ('dark', 'light') else 'system',
            size('sansFontSize', 14), size('codeFontSize', 12))


# Color pairs for light and dark mode. GTK 4.14 lacks CSS variables and media queries.
_PALETTE = {
    'window_bg_color': ('#ffffff', '#181818'),
    'window_fg_color': ('#1a1c1f', '#dfdfdf'),
    'card_bg_color': ('#ffffff', '#202020'),
    'dialog_bg_color': ('#ffffff', '#303030'),
    'dim_label_color': ('#606164', '#bcbcbc'),
    'border_color': ('rgba(26, 28, 31, .10)', 'rgba(255, 255, 255, .085)'),
    'ink': ('#1a1c1f', '#ffffff'),
    'button_bg': ('#f2f2f2', '#404040'),
    'button_hover': ('#e8e8e8', '#494949'),
    'button_pressed': ('#dddddd', '#535353'),
    'primary_hover': ('#37383a', '#e8e8e8'),
    'primary_pressed': ('#4d4f51', '#d5d5d5'),
    'accent_bg_color': ('#0285ff', '#339cff'),
    'success_bg_color': ('#00a240', '#40c977'),
    'error_bg_color': ('#ba2623', '#fa5552'),
    'warning_bg_color': ('#d97706', '#e8a43b'),
    'warning_color': ('#935209', '#f5b95e'),
}


def stylesheet(source, ui_size, code_size, dark, high_contrast):
    colors = {name: pair[int(dark)] for name, pair in _PALETTE.items()}
    if high_contrast:
        for name in ('border_color', 'window_fg_color', 'dim_label_color'):
            colors[name] = colors['ink']
    return Template(source).substitute(colors, ui_size=f'{ui_size}px', code_size=f'{code_size}px')
