"""Check the built documentation site in site/ (run after `zensical build`).

Fails when the home page is missing, when a Markdown file in docs/ has no page
or no place in the sidebar (nav in mkdocs.yml), when GitHub's inline math
$`...`$ was left unrendered, or when a relative link or asset points to a file
that the build did not produce. `zensical build
--strict` already checks links between Markdown pages and their anchors; this
also covers links to anything else, such as files outside docs/.

Usage: python tools/check_docs_site.py [site_dir] [docs_dir]
(run from the repository root, where mkdocs.yml is)
"""

from __future__ import annotations

import re
import sys
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote, urlsplit

# Folders and files that mkdocs.yml leaves out of the site; none here.
EXCLUDED: tuple[str, ...] = ()


class _Links(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.links: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        for name, value in attrs:
            if value and (name == "href" or (name == "src" and tag in ("img", "script"))):
                self.links.append(value)


def _page_for(markdown: Path, docs: Path, site: Path) -> Path:
    relative = markdown.relative_to(docs).with_suffix("")
    if relative.name == "index":
        return site / relative.parent / "index.html"
    return site / relative / "index.html"


def _base_path(config: Path) -> str:
    """The path part of site_url, e.g. /overfit-audit/; 404.html links from it."""
    if config.is_file():
        match = re.search(r"^site_url:\s*(\S+)", config.read_text(encoding="utf-8"), re.M)
        if match:
            return urlsplit(match.group(1)).path.rstrip("/") + "/"
    return "/"


def _nav_pages(config: Path) -> set[str] | None:
    """The Markdown files that the nav of mkdocs.yml lists, or None without one."""
    if not config.is_file():
        return None
    text = config.read_text(encoding="utf-8")
    nav = re.search(r"^nav:\n((?:[ \t]+.*\n|\n)*)", text, re.M)
    if nav is None:
        return None
    return set(re.findall(r":\s*(\S+\.md)\s*$", nav.group(1), re.M))


def check(site: Path, docs: Path, base: str = "/") -> list[str]:
    problems: list[str] = []
    site = site.resolve()
    if not (site / "index.html").is_file():
        return [f"{site}/index.html is missing: the site has no home page"]

    in_nav = _nav_pages(Path("mkdocs.yml"))
    for markdown in sorted(docs.rglob("*.md")):
        name = markdown.relative_to(docs).as_posix()
        if any(name.startswith(prefix) for prefix in EXCLUDED):
            continue
        if not _page_for(markdown, docs, site).is_file():
            problems.append(f"no page was built for docs/{name}")
        if in_nav is not None and name not in in_nav:
            problems.append(f"docs/{name} is not under nav in mkdocs.yml, so the sidebar misses it")

    for page in sorted(site.rglob("*.html")):
        html = page.read_text(encoding="utf-8")
        # $`x`$ that no extension read comes out as $<code>x</code>$; a lone
        # \$ before a code span, as in \$`HOME`, is fine.
        if re.search(r"\$<code>[^<]*</code>\$", html):
            problems.append(f"{page.relative_to(site)}: unrendered inline math $`...`$")
        parser = _Links()
        parser.feed(html)
        for link in parser.links:
            parts = urlsplit(link)
            if parts.scheme or parts.netloc or link.startswith(("#", "mailto:", "data:")):
                continue
            path = unquote(parts.path)
            if not path:
                continue
            if path.startswith("/"):
                if not path.startswith(base):
                    problems.append(f"{page}: link outside the site {link}")
                    continue
                target = site / path[len(base) :]
            else:
                target = page.parent / path
            target = target.resolve()
            if target.is_dir():
                target = target / "index.html"
            # A link that leaves site/ (for example ../examples/x.py) works on
            # GitHub but not on the published site.
            if not target.is_relative_to(site) or not target.exists():
                problems.append(f"{page.relative_to(site)}: broken link {link}")
    return problems


def main(argv: list[str]) -> int:
    site = Path(argv[1]) if len(argv) > 1 else Path("site")
    docs = Path(argv[2]) if len(argv) > 2 else Path("docs")
    problems = check(site, docs, _base_path(Path("mkdocs.yml")))
    for problem in problems:
        print(problem)
    if problems:
        print(f"{len(problems)} problem(s) in the built site")
        return 1
    pages = sum(1 for _ in site.rglob("index.html"))
    print(f"site OK: {pages} pages, home page present, all relative links resolve")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
