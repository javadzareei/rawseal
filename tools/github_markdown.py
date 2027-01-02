"""Markdown extension for the documentation site: read docs/ the way GitHub does.

The pages in docs/ are written for GitHub, and Python-Markdown, which the site
generator uses, differs from GitHub in two places that matter here:

1. Inline math as $`x`$. GitHub renders both $x$ and $`x`$; pymdownx.arithmatex
   knows only the first, so the second would show up as a dollar sign around
   inline code. It becomes the same <span class="arithmatex">\\(x\\)</span>
   that arithmatex writes for $x$, which MathJax then renders.
2. Indentation inside lists. GitHub keeps a paragraph, formula, code block or
   nested list in a list item when it is indented as far as the item's text
   (2 spaces after "- ", 3 after "1. "). Python-Markdown wants 4 spaces per
   level and otherwise ends the list, so formulas fell out of their bullets and
   numbered lists started again at 1. Such lines are re-indented before parsing.

Not part of the package: mkdocs.yml loads it when tools/ is on PYTHONPATH.
"""

from __future__ import annotations

import re
import xml.etree.ElementTree as etree

from markdown import Extension, Markdown
from markdown.inlinepatterns import InlineProcessor
from markdown.preprocessors import Preprocessor
from markdown.util import AtomicString

# Higher than the backtick pattern (190), so the code span inside the dollars
# is read as math, not as code.
MATH_PRIORITY = 195
# Not after a backtick or backslash, so code spans such as `$` or `$` and an
# escaped \$ stay as they are. The first alternative takes a code span of two
# or more backticks, such as `` $`x`$ ``, whole, so a formula inside it stays
# text: this pattern runs before the one for code spans.
MATH_PATTERN = (
    r"(?P<code>(?<!`)(?P<ticks>`{2,})(?!`).+?(?<!`)(?P=ticks)(?!`))"
    r"|(?<![`\\])\$`(?P<math>[^`\n]+?)`\$(?!`)"
)

# After whitespace normalisation (30), before fenced blocks are taken out (25).
LIST_PRIORITY = 28
INDENT = 4
_ITEM = re.compile(r"^(?P<indent> *)(?P<marker>[-*+]|\d{1,9}[.)])(?P<gap> +|$)")
_FENCE = re.compile(r"^ *(?P<fence>`{3,}|~{3,}|\$\$)")


def _closes(text: str, fence: str) -> bool:
    if fence == "$$":
        return text.rstrip().endswith("$$")
    return text.startswith(fence) and not text[len(fence) :].strip()


class _GitHubInlineMath(InlineProcessor):
    def handleMatch(self, m, data):  # type: ignore[override]
        if m.group("code") is not None:
            # Let the code span processor build the code span, as it would
            # without this extension.
            code = self.md.inlinePatterns["backtick"]
            found = code.compiled_re.match(data, m.start("code"))
            if found is None:
                return None, None, None
            return code.handleMatch(found, data)
        span = etree.Element("span", {"class": "arithmatex"})
        span.text = AtomicString("\\(" + m.group("math") + "\\)")
        return span, m.start(0), m.end(0)


class _ListIndent(Preprocessor):
    """Move list-item content to multiples of four spaces."""

    def run(self, lines: list[str]) -> list[str]:
        out: list[str] = []
        # One entry per open list item: (marker column, content column on GitHub).
        stack: list[tuple[int, int]] = []
        fence: str | None = None
        fence_shift = 0
        previous_blank = True
        # True while the text belongs to a later paragraph or block of an item,
        # not to the paragraph that starts on the marker line.
        later_block = False

        for line in lines:
            if not line.strip():
                out.append(line)
                previous_blank = True
                continue
            indent = len(line) - len(line.lstrip(" "))
            text = line[indent:]

            if fence is not None:
                # Inside a fenced block or a $$ formula: move it with the line
                # that opened it.
                out.append(" " * max(0, indent + fence_shift) + text)
                if _closes(text, fence):
                    fence = None
                previous_blank = False
                continue

            block_start = stack[-1][1] if stack else 0
            if indent >= block_start + INDENT:
                # An indented code block (or a lazy line indented that far):
                # never a list item or a fence. Inside an item it moves with
                # the item's content.
                if stack:
                    new_indent = INDENT * len(stack) + indent - stack[-1][1]
                    later_block = later_block or previous_blank
                else:
                    new_indent = indent
                out.append(" " * new_indent + text)
                previous_blank = False
                continue

            item = _ITEM.match(line)
            if item:
                if later_block and not previous_blank:
                    # GitHub starts the next item here; Python-Markdown would
                    # read the marker as text of the block above without a
                    # blank line.
                    out.append("")
                later_block = False
                while stack and indent < stack[-1][1]:
                    stack.pop()
                gap = len(item.group("gap")) or 1
                if gap > 4:  # "-     code": content is an indented code block
                    gap = 1
                stack.append((indent, indent + len(item.group("marker")) + gap))
                new_indent = INDENT * (len(stack) - 1)
            elif stack and indent < stack[-1][1] and not previous_blank:
                # A lazy continuation line of the paragraph above: leave it.
                new_indent = indent
            else:
                while stack and indent < stack[-1][1]:
                    stack.pop()
                if stack:
                    new_indent = INDENT * len(stack) + indent - stack[-1][1]
                    later_block = later_block or previous_blank
                else:
                    new_indent = indent
                    later_block = False

            opened = _FENCE.match(line)
            # A one-line $$...$$ formula opens nothing.
            if opened and not (opened.group("fence") == "$$" and text.rstrip() != "$$"):
                fence = opened.group("fence")
                fence_shift = new_indent - indent
                later_block = later_block or bool(stack)
            out.append(" " * new_indent + text)
            previous_blank = False
        return out


class GitHubMarkdownExtension(Extension):
    def extendMarkdown(self, md: Markdown) -> None:
        md.inlinePatterns.register(
            _GitHubInlineMath(MATH_PATTERN, md), "github_inline_math", MATH_PRIORITY
        )
        md.preprocessors.register(_ListIndent(md), "github_list_indent", LIST_PRIORITY)


def makeExtension(**kwargs: object) -> GitHubMarkdownExtension:  # noqa: N802 (Markdown's name)
    return GitHubMarkdownExtension(**kwargs)
