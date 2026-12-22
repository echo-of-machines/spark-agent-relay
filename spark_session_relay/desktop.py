"""Native GTK 4 connection monitor. Closing the window never stops the relay."""
from pathlib import Path
import time

import gi

gi.require_version('Gtk', '4.0')
gi.require_version('Adw', '1')
from gi.repository import Adw, Gdk, GLib, Gtk, Pango

from spark_session_relay import desktop_notice
from spark_session_relay.config import Paths
from spark_session_relay.desktop_feed import APP_ID, APPS, Feed, age
from spark_session_relay.desktop_style import appearance, stylesheet

HERE = Path(__file__).resolve().parent
VERTICAL = Gtk.Orientation.VERTICAL
CENTER = Gtk.Align.CENTER


def label(text='', style='', *, wrap=False):
    item = Gtk.Label(label=text, xalign=0)
    if style:
        item.add_css_class(style)
    if wrap:
        item.set_wrap(True)
        item.set_wrap_mode(Pango.WrapMode.WORD_CHAR)
        item.set_max_width_chars(1)  # share available width evenly, regardless of title length
        item.set_hexpand(True)
    return item


def icon(name, size):
    image = Gtk.Image.new_from_file(str(HERE / 'icons' / (name + '.svg')))
    image.set_pixel_size(size)
    image.set_valign(CENTER)
    return image


def indicator(name, tone, state='', compact=False):
    box = Gtk.Box(spacing=7, valign=CENTER, halign=CENTER)
    box.append(Gtk.Box(valign=CENTER, css_classes=['dot', tone]))
    labels = Gtk.Box(orientation=VERTICAL if compact else Gtk.Orientation.HORIZONTAL,
                     spacing=1 if compact else 4)
    labels.append(label(name, 'app-name'))
    if state:
        labels.append(label(state, 'secondary'))
    box.append(labels)
    return box


def endpoint(app, title, compact):
    row = Gtk.Box(spacing=12, hexpand=True, valign=CENTER)
    row.append(icon(app, 25 if compact else 30))
    names = Gtk.Box(orientation=VERTICAL, spacing=2, hexpand=True)
    names.append(label(app.capitalize(), 'secondary'))
    names.append(label(title, 'session', wrap=True))
    row.append(names)
    return row


def wire():
    row = Gtk.Box(valign=CENTER, css_classes=['wire'])
    row.append(Gtk.Box(css_classes=['pin']))
    row.append(Gtk.Separator(hexpand=True, valign=CENTER))
    row.append(Gtk.Box(css_classes=['pin']))
    return row


def clear(box):
    while child := box.get_first_child():
        box.remove(child)


class Monitor(Adw.ApplicationWindow):
    def __init__(self, app):
        super().__init__(application=app, title='Spark Session Relay', default_width=874, default_height=464)
        self.set_size_request(330, 250)
        self.add_css_class('relay')
        self.set_icon_name(APP_ID)
        self.data = None
        self.mode = 'connecting'
        self.ages = []
        self.compact = False
        self.last_update = ''

        bar = Adw.HeaderBar()
        bar.set_show_title(False)
        bar.pack_start(icon(APP_ID, 28))
        title = label('Spark Session Relay', 'brand')
        title.set_ellipsize(Pango.EllipsizeMode.END)
        bar.pack_start(title)
        self.health = Gtk.Box(valign=CENTER)
        bar.pack_end(self.health)
        view = Adw.ToolbarView()
        view.add_top_bar(bar)
        self.set_content(view)
        scroll = Gtk.ScrolledWindow(hscrollbar_policy=Gtk.PolicyType.NEVER)
        view.set_content(scroll)
        clamp = Adw.Clamp(maximum_size=968, tightening_threshold=890)
        scroll.set_child(clamp)
        self.page = Gtk.Box(orientation=VERTICAL, spacing=16, css_classes=['content-area'])
        clamp.set_child(self.page)

        heading = Gtk.Box(spacing=10, valign=CENTER)
        heading.append(label('Connections', 'heading'))
        self.count = label('', 'count')
        self.count.set_hexpand(True)
        heading.append(self.count)
        self.updated = label('', 'secondary')
        heading.append(self.updated)
        self.page.append(heading)
        self.note = label('', 'alert', wrap=True)
        self.page.append(self.note)
        self.groups = Gtk.Box(orientation=VERTICAL, spacing=20)
        self.page.append(self.groups)
        self.apps = Gtk.Box(halign=CENTER, spacing=24, css_classes=['apps'])
        self.page.append(self.apps)

        narrow = Adw.Breakpoint.new(Adw.BreakpointCondition.parse('max-width: 680px'))
        narrow.connect('apply', self._resize, True)
        narrow.connect('unapply', self._resize, False)
        self.add_breakpoint(narrow)
        self.connect('close-request', self._on_close_request)
        self.draw()

    def _on_close_request(self, window):
        if self.get_visible_dialog() is not None:
            return True
        preference = Paths.default().close_notice
        if desktop_notice.hidden(preference):
            return False

        body = 'Only this window will close. The relay will keep running in the background.'
        if self.mode in ('offline', 'connecting'):
            body = 'Closing this window doesn’t stop the background relay or end any connections.'
        dialog = Adw.AlertDialog.new('Close the monitor?', body)
        hide = Gtk.CheckButton(label='Don’t show this again for a month', halign=CENTER)
        dialog.set_extra_child(hide)
        dialog.add_response('cancel', 'Cancel')
        dialog.add_response('close', 'Close Window')
        dialog.set_close_response('cancel')
        dialog.set_default_response('close')
        dialog.set_response_appearance('close', Adw.ResponseAppearance.SUGGESTED)

        def respond(dialog, response):
            if response == 'close':
                if hide.get_active():
                    desktop_notice.hide_for_month(preference)
                self.destroy()

        dialog.connect('response', respond)
        dialog.present(self)
        return True

    def _resize(self, breakpoint, compact):
        self.compact = compact
        if compact:
            self.page.add_css_class('compact')
        else:
            self.page.remove_css_class('compact')
        self.draw()

    def update(self, mode, snapshot):
        if snapshot:
            self.last_update = time.strftime('%H:%M:%S')
        if mode == self.mode and (snapshot is None or snapshot == self.data):
            self._stamp()
            return
        self.mode = mode
        if snapshot:
            self.data = snapshot
        self.draw()

    def _stamp(self):
        prefix = '' if self.compact else 'Updated '
        self.updated.set_text(prefix + self.last_update if self.last_update else '')

    def tick(self):
        if self.mode != 'offline':
            now = time.time()
            for item, since in self.ages:
                item.set_text(age(since, now))
        return GLib.SOURCE_CONTINUE

    def _connection(self, link):
        compact = self.compact
        block = Gtk.Box(orientation=VERTICAL, spacing=10, css_classes=['connection'])
        grid = Gtk.Grid(column_spacing=16 if compact else 34, row_spacing=12)
        (a, left), (b, right) = link.endpoints
        grid.attach(endpoint(a, left, compact), 0, 0, 1, 1)
        details = Gtk.Box(orientation=VERTICAL, spacing=5, valign=CENTER)
        details.set_hexpand(False)
        code = label(link.code, 'code')
        code.set_xalign(1 if compact else .5)
        details.append(code)
        if not compact:
            details.append(wire())
        duration = label(age(link.since, time.time()), 'secondary')
        duration.set_xalign(1 if compact else .5)
        details.append(duration)
        self.ages.append((duration, link.since))
        grid.attach(details, 1, 0, 1, 2 if compact else 1)
        grid.attach(endpoint(b, right, compact), 0 if compact else 2, 1 if compact else 0, 1, 1)
        block.append(grid)
        if link.alert or link.waiting:
            note = label(link.alert or f'Awaiting reply from {link.waiting}',
                         'alert' if link.alert else 'secondary', wrap=True)
            note.set_xalign(.5)
            block.append(note)
        return block

    def _group(self, group):
        block = Gtk.Box(orientation=VERTICAL, spacing=9)
        if group.title:
            heading = Gtk.Box(spacing=10)
            heading.append(label(group.title, 'group-title'))
            missing = label(group.missing, 'secondary', wrap=True)
            missing.set_xalign(1)
            heading.append(missing)
            block.append(heading)
        links = Gtk.Box(orientation=VERTICAL, css_classes=['sheet'])
        for i, link in enumerate(group.links):
            if i:
                links.append(Gtk.Separator())
            links.append(self._connection(link))
        block.append(links)
        return block

    def draw(self):
        data = self.data
        offline = self.mode == 'offline'
        if offline:
            name, tone = 'Offline', 'bad'
            note = 'Showing the last known connections.' if data else 'Spark Session Relay is unavailable.'
        elif data and data.degraded:
            name, tone, note = 'Degraded', 'bad', 'Connection status is unavailable.'
        elif data and data.paused:
            name, tone, note = 'Paused', 'warn', 'Delivery is paused.'
        elif not data:
            name, tone, note = 'Connecting…', 'unknown', ''
        elif self.mode == 'polling':
            name, tone, note = 'Updating every 5 s', 'unknown', ''
        else:
            name, tone, note = 'Live', 'ok', ''
        clear(self.health)
        self.health.append(indicator(name, tone))
        self.note.set_text(note)
        self.note.set_visible(bool(note))
        self._stamp()
        self.ages.clear()
        clear(self.apps)
        clear(self.groups)
        self.count.set_text('')
        self.apps.set_visible(bool(data and not data.degraded and not offline))
        if not data or data.degraded:
            return
        self.count.set_text(str(data.count))
        if not data.groups:
            self.groups.append(Gtk.Label(label='No active connections', css_classes=['sheet', 'empty']))
        for group in data.groups:
            self.groups.append(self._group(group))
        self.apps.set_spacing(12 if self.compact else 24)
        for name, (state, tone) in zip(APPS, data.apps):
            self.apps.append(indicator(name.capitalize(), tone, state, self.compact))


def apply_style(css, config):
    mode, ui_size, code_size = appearance(config)
    schemes = {'dark': Adw.ColorScheme.FORCE_DARK, 'light': Adw.ColorScheme.FORCE_LIGHT}
    manager = Adw.StyleManager.get_default()
    manager.set_color_scheme(schemes.get(mode, Adw.ColorScheme.DEFAULT))
    source = (HERE / 'desktop.css').read_text(encoding='utf-8')

    def refresh(provider, *_):
        provider.load_from_string(stylesheet(source, ui_size, code_size, manager.get_dark(),
                                             manager.get_high_contrast()))

    for prop in ('dark', 'high-contrast'):
        manager.connect_object('notify::' + prop, refresh, css)
    refresh(css)
    Gtk.StyleContext.add_provider_for_display(Gdk.Display.get_default(), css,
                                               Gtk.STYLE_PROVIDER_PRIORITY_APPLICATION)


class Application(Adw.Application):
    def __init__(self):
        super().__init__(application_id=APP_ID)
        self.feed = None
        self.timer = None

    def do_startup(self):
        Adw.Application.do_startup(self)
        apply_style(Gtk.CssProvider(), Paths.default().codex_home / 'config.toml')

    def do_activate(self):
        window = self.get_active_window()
        if window is None:
            window = Monitor(self)
            self.feed = Feed(lambda mode, data: GLib.idle_add(window.update, mode, data))
            self.feed.start()
            self.timer = GLib.timeout_add_seconds(15, window.tick)
        window.present()

    def do_shutdown(self):
        if self.feed:
            self.feed.stop()
        if self.timer:
            GLib.source_remove(self.timer)
        Adw.Application.do_shutdown(self)


def run():
    GLib.set_prgname(APP_ID)
    GLib.set_application_name('Spark Session Relay')
    return Application().run([APP_ID])
