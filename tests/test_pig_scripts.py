"""Static checks of the Pig Latin scripts (no Hadoop needed).

The regexes inside parse.pig must be the ones in spec/parsing_spec.md byte for byte once
Pig has unescaped the string literal (Pig, like Java, turns "\\\\" into "\\"), prefixed with
"(?d)" (Java UNIX_LINES, see pipelines/hive/hiveql.py for why).
"""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SCRIPTS = ROOT / "pipelines" / "pig" / "scripts"


def _spec_regexes() -> list[str]:
    spec = (ROOT / "spec" / "parsing_spec.md").read_text(encoding="utf-8")
    return re.findall(r"```regex\n(.*?)\n```", spec, re.S)


def _pig_literals(text: str) -> list[str]:
    """All single-quoted Pig string literals, unescaped (full-line "--" comments ignored)."""
    code = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("--"))
    out = []
    for m in re.finditer(r"'((?:[^'\\]|\\.)*)'", code):
        out.append(re.sub(r"\\(.)", r"\1", m.group(1)))
    return out


def test_parse_pig_uses_spec_regexes():
    literals = _pig_literals((SCRIPTS / "parse.pig").read_text(encoding="utf-8"))
    line_re, request_re = _spec_regexes()
    assert "(?d)" + line_re in literals
    assert "(?d)" + request_re in literals


def test_parse_pig_month_list_is_case_sensitive_jan_to_dec():
    text = (SCRIPTS / "parse.pig").read_text(encoding="utf-8")
    assert "matches 'Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec'" in text


def test_query_scripts_load_through_the_shared_macro():
    for name in ("q1.pig", "q2.pig", "q3.pig"):
        text = (SCRIPTS / name).read_text(encoding="utf-8")
        assert "IMPORT '/etl/pig/common_load.pig';" in text
        assert "load_parsed('$PARSED')" in text
