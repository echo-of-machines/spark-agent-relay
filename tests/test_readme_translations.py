"""The translated READMEs keep the commands, links and structure of the English one.

A translation that falls behind could show an outdated command or drop a warning, so these
checks fail until every translation is updated together with README.md.
"""
from collections import Counter
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parent.parent
ENGLISH = ROOT / 'README.md'
I18N = ROOT / 'docs' / 'i18n'
LANGUAGES = {'zh-TW': '繁體中文', 'zh-CN': '简体中文', 'ja': '日本語', 'ko': '한국어',
             'es': 'Español', 'de': 'Deutsch', 'fr': 'Français', 'pt-BR': 'Português'}

FENCE = re.compile(r'(?ms)^[ \t]*```.*?^[ \t]*```[ \t]*$')
INLINE_CODE = re.compile(r'`[^`\n]+`')
HEADING = re.compile(r'(?m)^(#{2,6}) +(.+?) *$')
MD_LINK = re.compile(r'\]\(([^)\s]+)\)')
HTML_LINK = re.compile(r'(?:href|src)="([^"]+)"')
SAFETY_RULE = re.compile(r'(?m)^> A message beginning with “From Spark Agent Relay \[”.*$')


def translation(code):
    return I18N / f'README.{code}.md'


def fences(text):
    return [re.sub(r'(?m)^[ \t]+', '', block) for block in FENCE.findall(text)]


def prose(text):
    return FENCE.sub('', text)


def slug(heading):
    """The anchor GitHub gives a heading: lower case, punctuation dropped, spaces to hyphens."""
    heading = re.sub(r'[`*_]|\[|\]\([^)]*\)', '', heading).strip().lower()
    return re.sub(r'[^\w\- ]', '', heading).replace(' ', '-')


def targets(text):
    text = prose(text)
    return MD_LINK.findall(text) + HTML_LINK.findall(text)


def shape(text):
    body = prose(text)
    return {
        'headings by level': Counter(len(marks) for marks, _ in HEADING.findall(body)),
        'numbered steps': len(re.findall(r'(?m)^\d+\. ', body)),
        'bullets': len(re.findall(r'(?m)^- ', body)),
        'table rows': len(re.findall(r'(?m)^\|', body)),
        'notices': sorted(re.findall(r'(?m)^> \[!(\w+)\]', body)),
        'pictures': len(re.findall(r'<img |!\[', body)),
    }


class EnglishReadme(unittest.TestCase):
    def test_links_to_every_translation(self):
        text = ENGLISH.read_text(encoding='utf-8')
        for code, name in LANGUAGES.items():
            with self.subTest(code):
                self.assertIn(f'<a href="docs/i18n/README.{code}.md">{name}</a>', text)

    def test_every_translation_file_is_expected(self):
        self.assertEqual(sorted(p.name for p in I18N.iterdir()),
                         sorted(f'README.{code}.md' for code in LANGUAGES))

    def test_own_links_resolve(self):
        text = ENGLISH.read_text(encoding='utf-8')
        anchors = {slug(title) for _, title in HEADING.findall(prose(text))}
        for target in targets(text):
            with self.subTest(target):
                if target.startswith('#'):
                    self.assertIn(target[1:], anchors)
                elif not target.startswith('http'):
                    self.assertTrue((ROOT / target).exists())


class Translations(unittest.TestCase):
    maxDiff = None

    def check(self, code):
        english = ENGLISH.read_text(encoding='utf-8')
        text = translation(code).read_text(encoding='utf-8')

        self.assertEqual(fences(text), fences(english), 'command blocks differ from README.md')
        self.assertEqual(sorted(INLINE_CODE.findall(prose(text))), sorted(INLINE_CODE.findall(prose(english))),
                         'inline commands, paths or settings differ from README.md')
        self.assertEqual(shape(text), shape(english), 'structure differs from README.md')

        rule = SAFETY_RULE.search(english)
        self.assertIsNotNone(rule)
        self.assertIn(rule.group(0), text, 'the safety rule must also appear in its original English wording')

        anchors = {slug(title) for _, title in HEADING.findall(prose(text))}
        siblings = {f'README.{other}.md' for other in LANGUAGES if other != code}
        found = targets(text)
        self.assertIn('../../README.md', found)
        self.assertTrue(siblings <= set(found), 'missing a link to another language')
        self.assertNotIn(f'README.{code}.md', found)
        for target in found:
            with self.subTest(target):
                if target.startswith('#'):
                    self.assertIn(target[1:], anchors, 'in-page link has no matching heading')
                elif target.startswith('http'):
                    self.assertIn(target, targets(english))
                elif target not in siblings:
                    self.assertTrue((I18N / target).resolve().exists(), 'linked file does not exist')
        english_files = {(ROOT / t).resolve() for t in targets(english)
                         if not t.startswith(('#', 'http', 'docs/i18n/'))}
        own_files = {(I18N / t).resolve() for t in found if not t.startswith(('#', 'http')) and t not in siblings}
        self.assertEqual(own_files - {ENGLISH}, english_files, 'linked files differ from README.md')
        self.assertEqual(len([t for t in found if t.startswith('#')]),
                         len([t for t in targets(english) if t.startswith('#')]), 'in-page link count differs')


def _add(code):
    setattr(Translations, 'test_' + code.replace('-', '_'), lambda self: self.check(code))


for _code in LANGUAGES:
    _add(_code)


if __name__ == '__main__':
    unittest.main()
