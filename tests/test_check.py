"""Tests for ``rawseal check``, which reads JSON Lines files of other recorders."""

from __future__ import annotations

import gzip
import json
import os
import re
import subprocess
import sys
import tracemalloc
from pathlib import Path

import pytest
import zstandard as zstd

from rawseal.check import check_files
from rawseal.cli import main as cli_main

REPO_ROOT = Path(__file__).resolve().parents[1]
T0 = 1_768_435_200_000  # 2026-01-15T00:00:00Z


def _write(path: Path, *lines: object, end: str = "\n") -> Path:
    text = "\n".join(line if isinstance(line, str) else json.dumps(line) for line in lines)
    path.write_text(text + end, encoding="utf-8")
    return path


def _numbers(path: Path, *numbers: object) -> Path:
    return _write(path, *({"u": n} for n in numbers))


def _found(*paths: Path, **options: object) -> list[tuple[str, int | None, str]]:
    return [
        (p.kind, p.line, p.message) for report in check_files(paths, **options) for p in report.problems
    ]


def test_clean_files_have_no_problems_in_every_format(tmp_path: Path) -> None:
    first = b"".join(b'{"u":%d,"E":%d}\n' % (n, T0 + n) for n in range(5000))
    second = b"".join(b'{"u":%d,"E":%d}\n' % (n, T0 + n) for n in range(5000, 9000))
    third = b"".join(b'{"u":%d,"E":%d}\n' % (n, T0 + n) for n in range(9000, 9500))
    (tmp_path / "a.jsonl").write_bytes(first)
    # The content decides, so other names work. Both formats may hold several parts.
    (tmp_path / "b.data").write_bytes(gzip.compress(second[:7000]) + gzip.compress(second[7000:]))
    skippable = b"\x50\x2a\x4d\x18\x04\x00\x00\x00note"
    (tmp_path / "c.zst").write_bytes(
        skippable + zstd.compress(third[:700]) + skippable + zstd.compress(third[700:])
    )
    paths = [tmp_path / "a.jsonl", tmp_path / "b.data", tmp_path / "c.zst"]
    reports = list(check_files(paths, seq_field="u", time_field="E"))
    assert [(r.lines, r.problems, r.complete) for r in reports] == [
        (5000, [], True), (4000, [], True), (500, [], True),
    ]
    assert reports[0].earliest_ns == T0 * 1_000_000


def test_gap_repeat_and_step_back(tmp_path: Path) -> None:
    path = _numbers(tmp_path / "a.jsonl", 1, 2, 4, 8, 8, 5, 6)
    assert _found(path, seq_field="u") == [
        ("gap", 3, "1 number missing (3)"),
        ("gap", 4, "3 numbers missing (5 to 7)"),
        ("repeat", 5, "number 8 is repeated"),
        ("back", 6, "number goes back from 8 to 5"),
    ]
    assert _found(path) == []


def test_numbers_and_times_go_on_in_the_next_file(tmp_path: Path) -> None:
    a = _write(tmp_path / "a", {"u": 1, "E": 5000}, {"u": 2, "E": 6000})
    b = _write(tmp_path / "b", {"u": 5, "E": 5000}, {"u": 7, "E": 7000})
    options = {"seq_field": "u", "time_field": "E"}
    assert _found(a, b, **options) == [
        ("gap", 1, "2 numbers missing (3 to 4) since the file before"),
        ("time-back", 1, "time goes back by 1 s, from 1970-01-01T00:00:06Z to 1970-01-01T00:00:05Z "
                         "since the file before"),
        ("gap", 2, "1 number missing (6)"),
    ]
    assert _found(a, b, per_file=True, **options) == [("gap", 2, "1 number missing (6)")]


def test_large_and_quoted_numbers_stay_exact(tmp_path: Path) -> None:
    big = 2**53
    path = _write(
        tmp_path / "a", {"u": big}, {"u": str(big + 1)}, {"u": big + 2}, {"u": str(big + 4)}, {"u": 10**60},
    )
    assert _found(path, seq_field="u") == [
        ("gap", 4, f"1 number missing ({big + 3})"),
        ("gap", 5, f"{10**60 - big - 5:,} numbers missing ({big + 5} to {10**60 - 1})"),
    ]


def test_nested_and_missing_fields_and_wrong_values(tmp_path: Path) -> None:
    path = _write(
        tmp_path / "a", {"data": {"u": 1}}, {"data": {}}, {"data": 7}, [1], {"data": {"u": 2}},
        {"data": {"u": None}}, {"data": {"u": True}}, {"data": {"u": 2.5}}, {"data": {"u": "x" * 50}},
        {"data": {"u": {}}}, {"data": {"u": [3]}}, {"data": {"u": 3}},
    )
    assert _found(path, seq_field="data.u") == [
        ("no-field", 2, "no field 'data.u'"),
        ("no-field", 3, "no field 'data.u'"),
        ("no-field", 4, "no field 'data.u'"),
        ("bad-value", 6, "field 'data.u' is null"),
        ("bad-value", 7, "field 'data.u' is true"),
        ("bad-value", 8, "field 'data.u' is not a whole number: '2.5'"),
        ("bad-value", 9, f"field 'data.u' is not a whole number: '{'x' * 37}...'"),
        ("bad-value", 10, "field 'data.u' is an object"),
        ("bad-value", 11, "field 'data.u' is a list"),
    ]


@pytest.mark.parametrize(
    ("unit", "values", "shown"),
    [
        ("s", ["1768435200.5", 1768435200.25], "2026-01-15T00:00:00.25Z"),
        ("ms", [T0 + 250, T0], "2026-01-15T00:00:00Z"),
        ("us", [T0 * 1000 + 250_000, T0 * 1000 + 1], "2026-01-15T00:00:00.000001Z"),
        ("ns", [T0 * 10**6 + 9, T0 * 10**6 + 8], "2026-01-15T00:00:00.000000008Z"),
        ("iso", ["2026-01-15T01:00:00.5+01:00", "2026-01-15T00:00:00.4Z"], "2026-01-15T00:00:00.4Z"),
        ("iso", ["2026-01-15 00:00:01", "2026-01-15"], "2026-01-15T00:00:00Z"),
    ],
)
def test_time_that_goes_back_in_every_unit(
    tmp_path: Path, unit: str, values: list[object], shown: str,
) -> None:
    path = _write(tmp_path / "a", *({"E": value} for value in values))
    (kind, line, message), = _found(path, time_field="E", time_unit=unit)
    assert (kind, line) == ("time-back", 2)
    assert message.endswith("to " + shown)
    assert _found(path, time_field="E", time_unit=unit, max_back_ns=10**9) == []


def test_small_steps_back_add_up(tmp_path: Path) -> None:
    path = _write(tmp_path / "a", *({"E": n} for n in (1000, 999, 998, 997, 998, 1001)))
    assert _found(path, time_field="E", max_back_ns=2_000_000) == [
        ("time-back", 4, "time goes back by 0.003 s, from 1970-01-01T00:00:01Z to 1970-01-01T00:00:00.997Z"),
    ]


def test_after_a_step_back_the_check_goes_on_from_there(tmp_path: Path) -> None:
    before = _write(tmp_path / "a", {"E": 9000})
    path = _write(tmp_path / "b", *({"E": n} for n in (5000, 6000, 7000, 4000)))
    first, second = _found(before, path, time_field="E")
    assert first[1:] == (1, "time goes back by 4 s, from 1970-01-01T00:00:09Z to 1970-01-01T00:00:05Z "
                            "since the file before")
    assert second[1:] == (4, "time goes back by 3 s, from 1970-01-01T00:00:07Z to 1970-01-01T00:00:04Z")


@pytest.mark.parametrize(
    ("unit", "value"),
    [("ms", "2026-01-15"), ("ms", T0 * 10**6), ("s", "1e999"), ("s", "9" * 5000), ("ms", "NaN"), ("ms", ""),
     ("iso", T0), ("iso", "0001-01-01T00:00:00+14:00"), ("iso", "soon")],
)
def test_a_value_that_is_no_time_is_reported(tmp_path: Path, unit: str, value: object) -> None:
    path = _write(tmp_path / "a", {"E": value})
    (kind, line, message), = _found(path, time_field="E", time_unit=unit)
    assert (kind, line) == ("bad-value", 1)
    assert "is not " in message


def test_lines_that_are_not_json(tmp_path: Path) -> None:
    path = tmp_path / "a"
    path.write_bytes(
        b'\xef\xbb\xbf{"u":1}\r\n\n  \n{"u":2\n{"u":NaN}\n\x00\x00\x00\n{"u":"\xff"}\n' + b"[" * 200_000
        + b'\n{"u":2}\n'
    )
    report, = check_files([path], seq_field="u")
    assert [(p.kind, p.line) for p in report.problems] == [("not-json", n) for n in (4, 5, 6, 7, 8)]
    assert report.lines == 7, "blank lines are not counted"
    assert "character 7" in report.problems[0].message
    assert "NaN" in report.problems[1].message
    assert "UTF-8" in report.problems[3].message


def test_last_line_without_a_newline(tmp_path: Path) -> None:
    whole = _write(tmp_path / "whole", {"u": 1}, {"u": 3}, end="")
    cut = _write(tmp_path / "cut", {"u": 4}, '{"u":', end="")
    assert _found(whole, cut, seq_field="u") == [
        ("gap", 2, "1 number missing (2)"),
        ("cut-off", 2, "the last line has no newline at its end"),
        ("cut-off", 2, "the last line is cut off"),
    ]


@pytest.mark.parametrize("compress", [gzip.compress, zstd.ZstdCompressor(write_checksum=True).compress])
def test_truncated_and_damaged_compressed_files(tmp_path: Path, compress) -> None:
    lines = [b'{"u":%d,"x":"%s"}\n' % (n, os.urandom(40).hex().encode()) for n in range(20_000)]
    data = compress(b"".join(lines))
    path = tmp_path / "a"
    for size in (len(data) - 1, len(data) // 2, 10):
        path.write_bytes(data[:size])
        report, = check_files([path], seq_field="u")
        assert dict(report.counts) == {"cut-off": 1}
        assert f"cut off after line {report.lines:,}" in report.problems[0].message
        assert not report.complete
        if size == len(data) - 1:
            assert report.lines == len(lines), "lines before the cut are still checked"
    half = len(data) // 2
    for damaged in (data[:half] + bytes(40) + data[half + 40 :], data[:10] + b"\xff" * 50):
        path.write_bytes(damaged)
        report, = check_files([path])
        assert not report.complete
        assert report.counts["damaged"] == 1


def test_a_zstd_file_cut_between_two_lines_is_not_taken_for_complete(tmp_path: Path) -> None:
    # A stream reader gives the first block and then ends without an error.
    writer = zstd.ZstdCompressor().compressobj()
    first = writer.compress(b'{"u":1}\n') + writer.flush(zstd.COMPRESSOBJ_FLUSH_BLOCK)
    path = tmp_path / "a.zst"
    path.write_bytes(first)
    report, = check_files([path], seq_field="u")
    assert (report.lines, dict(report.counts)) == (1, {"cut-off": 1})


def test_thin_file_is_compared_with_the_files_before_it(tmp_path: Path) -> None:
    sizes = (1000, 1201, 0, 400, 1100)
    paths = [_write(tmp_path / str(i), *["{}"] * n, end="\n" * bool(n)) for i, n in enumerate(sizes)]
    assert _found(*paths, min_volume_ratio=0.5) == [
        ("low-volume", None, "0 lines, below 0.5 x the median 1,100.5 of the 2 earlier files"),
        ("low-volume", None, "400 lines, below 0.5 x the median 1,100.5 of the 2 earlier files"),
    ]
    assert _found(*paths[3:], paths[3], min_volume_ratio=0.5, baseline_files=1) == [
        ("low-volume", None, "400 lines, below 0.5 x the median 1,100 of the 1 earlier file"),
    ]
    assert _found(*paths) == []


def test_a_file_that_was_not_read_to_its_end_is_no_baseline(tmp_path: Path) -> None:
    cut, whole = tmp_path / "cut", _write(tmp_path / "whole", *["{}"] * 10)
    cut.write_bytes(gzip.compress(b"{}\n" * 1000)[:-1])
    assert [kind for kind, _, _ in _found(whole, cut, whole, min_volume_ratio=1)] == ["cut-off"]


def test_every_problem_is_counted_and_the_first_are_listed(tmp_path: Path) -> None:
    path = _write(tmp_path / "a", *[{}] * 50, {"u": 1}, {"u": 3})
    report, = check_files([path], seq_field="u", max_problems=2)
    assert [(p.kind, p.line) for p in report.problems] == [("no-field", 1), ("no-field", 2), ("gap", 52)]
    assert report.counts == {"no-field": 50, "gap": 1}
    assert report.problem_count == 51


def test_files_are_not_loaded_into_memory(tmp_path: Path) -> None:
    padding = (b'{"pad":"' + b"x" * 20_000 + b'"}\n') * 5_000
    content = {
        "plain": padding,
        "gz": gzip.compress(padding, 1),
        "zst": zstd.compress(padding),
        # A few bytes for hundreds of MiB: the line limit has to stop it early.
        "bomb": zstd.compress(bytes(300 << 20)),
    }
    for name, data in content.items():
        (tmp_path / name).write_bytes(data)
        content[name] = b""
    del padding, data
    for name in content:
        tracemalloc.start()
        report, = check_files([tmp_path / name], max_record_bytes=1 << 20)
        peak = tracemalloc.get_traced_memory()[1]
        tracemalloc.stop()
        assert peak < 16 << 20, f"{name}: {peak >> 20} MiB"
        assert report.counts == ({"too-long": 1} if name == "bomb" else {})


def test_a_line_over_the_limit_ends_the_file(tmp_path: Path) -> None:
    path = _write(tmp_path / "a", {}, '"' + "x" * 98 + '"', '"' + "x" * 99 + '"', {})
    report, = check_files([path], max_record_bytes=100)
    assert (report.lines, report.complete) == (2, False)
    assert [(p.kind, p.line) for p in report.problems] == [("too-long", 3)]


def test_bad_options_are_refused(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    path = str(_numbers(tmp_path / "a", 1))
    for options in (
        ["--min-volume-ratio", "0"], ["--min-volume-ratio", "1.5"], ["--min-volume-ratio", "nan"],
        ["--baseline-files", "3"], ["--baseline-files", "0", "--min-volume-ratio", "0.5"],
        ["--max-problems", "0"], ["--max-record-bytes", "0"], ["--seq-field", ""],
        ["--time-unit", "s"], ["--max-back", "1"],
    ):
        assert cli_main(["check", path, *options]) == 2, options
        assert capsys.readouterr().err.startswith("error: ")
    for text in ("-1", "x", "nan", "inf", "1e30"):
        with pytest.raises(SystemExit) as exc:
            cli_main(["check", path, "--time-field", "u", f"--max-back={text}"])
        assert exc.value.code == 2
    with pytest.raises(ValueError):
        next(check_files([Path(path)], time_unit="h"))
    with pytest.raises(ValueError):
        next(check_files([Path(path)], max_back_ns=-1))


def test_exit_codes_and_text(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    good, bad = _numbers(tmp_path / "good", 1, 2), _numbers(tmp_path / "bad", 5, *range(7, 40, 2))
    empty, gone = _write(tmp_path / "empty", end=""), tmp_path / "gone"
    before = sorted((p.name, p.stat().st_mtime_ns) for p in tmp_path.iterdir())

    assert cli_main(["check", str(good)]) == 0
    assert capsys.readouterr().out == f"{good}: 2 lines, ok\n0 problems in 1 file\n"

    assert cli_main(["check", str(good), str(gone), str(empty)]) == 1
    assert capsys.readouterr().out == (
        f"{good}: 2 lines, ok\n{gone}: cannot be read: No such file or directory\n"
        f"{empty}: empty, nothing to check\n1 problem in 3 files\n"
    )

    assert cli_main(["check", str(bad), "--seq-field", "u", "--max-problems", "1"]) == 1
    assert capsys.readouterr().out == (
        f"{bad}: line 2: 1 number missing (6)\n{bad}: 16 more of the kind gap\n17 problems in 1 file\n"
    )

    cut = tmp_path / "cut"
    cut.write_bytes(gzip.compress(b"{}\n")[:10])
    assert cli_main(["check", str(cut)]) == 1, "a cut-off file is a finding even without one whole line"
    assert "cut off after line 0" in capsys.readouterr().out
    cut.unlink()

    for args in ([str(gone)], [str(empty)], [str(tmp_path)], [str(gone), str(empty)]):
        assert cli_main(["check", *args]) == 2
        assert "nothing was checked" in capsys.readouterr().err
    assert cli_main(["check", str(good), "--seq-field", "U", "--time-field", "u"]) == 2
    assert "no line has the field 'U'\n" in capsys.readouterr().err

    assert sorted((p.name, p.stat().st_mtime_ns) for p in tmp_path.iterdir()) == before


def test_json_output(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    path = _write(tmp_path / "a", {"u": 1, "E": T0}, {"u": 3, "E": T0 + 1500})
    assert cli_main(["check", str(path), "--seq-field", "u", "--time-field", "E", "--json"]) == 1
    assert json.loads(capsys.readouterr().out) == {
        "ok": False,
        "error": None,
        "files": [{
            "path": str(path), "lines": 2,
            "earliest": "2026-01-15T00:00:00Z", "latest": "2026-01-15T00:00:01.5Z",
            "problem_counts": {"gap": 1},
            "problems": [{"kind": "gap", "line": 2, "message": "1 number missing (2)"}],
        }],
    }
    two_days = str(_write(tmp_path / "b", {"E": T0}, {"E": T0 + 86_400_000}))
    assert cli_main(["check", two_days, "--time-field", "E"]) == 0
    assert "2 lines, 2026-01-15T00:00:00Z to 2026-01-16T00:00:00Z, ok" in capsys.readouterr().out
    assert cli_main(["check", str(path), "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["ok"] is True
    assert cli_main(["check", str(tmp_path / "gone"), "--json"]) == 2
    out = capsys.readouterr()
    assert json.loads(out.out)["error"] == "nothing was checked: no file could be read, or all are empty"


def test_closed_pipe_and_odd_file_names(tmp_path: Path) -> None:
    path = Path(os.fsdecode(os.fsencode(tmp_path) + b"/odd\xff.jsonl"))
    try:
        _numbers(path, 1, 2)
    except OSError:
        pytest.skip("this file system accepts only UTF-8 names")
    command = [sys.executable, "-m", "rawseal", "check", os.fsencode(path)]
    whole = subprocess.run(command, cwd=REPO_ROOT, capture_output=True, check=False)
    assert (whole.returncode, whole.stderr) == (0, b"")
    assert b"odd\\udcff.jsonl: 2 lines, ok" in whole.stdout

    read_end, write_end = os.pipe()
    os.close(read_end)
    with os.fdopen(write_end, "wb") as closed:
        for extra in ([], ["--json"]):
            proc = subprocess.run(
                command + extra, cwd=REPO_ROOT, stdout=closed, stderr=subprocess.PIPE, check=False,
            )
            assert (proc.returncode, proc.stderr) == (1, b"")


def test_readme_example(tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch) -> None:
    """The command and its output in the README are what the command really prints."""
    readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    command, expected = re.search(r"```console\n\$ rawseal check (.*?)\n(.*?)```", readme, re.S).groups()
    (tmp_path / "data").mkdir()
    number = 0
    for day, minutes in ((18, 1440), (19, 1440), (20, 120)):
        lines = []
        for minute in range(minutes):
            number += 4 if (day, minute) == (19, 700) else 1
            lines.append({"E": T0 + ((day - 15) * 1440 + minute) * 60_000, "u": number})
        text = "".join(json.dumps(line) + "\n" for line in lines)
        (tmp_path / "data" / f"2026-01-{day}.jsonl.gz").write_bytes(gzip.compress(text.encode()))
    monkeypatch.chdir(tmp_path)
    args = command.replace("\\\n", " ").replace("data/*.jsonl.gz", " ".join(
        sorted(str(p.relative_to(tmp_path)) for p in tmp_path.glob("data/*"))
    )).split()
    assert cli_main(["check", *args]) == 1
    assert capsys.readouterr().out == expected


def test_the_place_of_a_byte_that_is_not_utf8_counts_from_one(tmp_path: Path) -> None:
    path = tmp_path / "a"
    # Six bytes, {"u":", stand before the bad one.
    path.write_bytes(b'{"u":"ok"}\n{"u":"\xff"}\n\xff\n')
    problems = _found(path)
    assert [(kind, line) for kind, line, _ in problems] == [("not-json", 2), ("not-json", 3)]
    assert problems[0][2] == "not valid JSON (not UTF-8 at byte 7)"
    assert problems[1][2] == "not valid JSON (not UTF-8 at byte 1)"


@pytest.mark.parametrize(
    ("limit", "outside"),
    [
        # 0001-01-01T00:00:00Z is -62135596800, and the first accepted time is one day later.
        (-62_135_596_800 + 86_400, -1),
        # 9999-12-31T23:59:59Z is 253402300799, and the last accepted time is the start of that day.
        (253_402_300_799 - 86_399, 1),
    ],
)
def test_the_earliest_and_the_latest_time_are_accepted(tmp_path: Path, limit: int, outside: int) -> None:
    path = _write(tmp_path / "a", {"E": limit})
    report, = check_files([path], time_field="E", time_unit="s")
    assert (report.problems, report.earliest_ns, report.latest_ns) == ([], limit * 10**9, limit * 10**9)
    path = _write(tmp_path / "b", {"E": limit + outside})
    assert [kind for kind, _, _ in _found(path, time_field="E", time_unit="s")] == ["bad-value"]


def test_the_default_baseline_is_seven_files(tmp_path: Path) -> None:
    # The seven files before the last one have the median 10. With one file more or one file less,
    # there are as many files with 1000 lines as with 10, and the median is 505.
    sizes = (1000, 10, 10, 10, 10, 1000, 1000, 1000, 10)
    paths = [_write(tmp_path / str(i), *["{}"] * n) for i, n in enumerate(sizes)]
    *_, last = check_files(paths, min_volume_ratio=0.5)
    assert last.problems == []
    for files in (6, 8):
        *_, last = check_files(paths, min_volume_ratio=0.5, baseline_files=files)
        assert [p.kind for p in last.problems] == ["low-volume"]


def test_ten_problems_of_each_kind_are_listed_by_default(tmp_path: Path) -> None:
    path = _write(tmp_path / "a", *[{}] * 12)
    report, = check_files([path], seq_field="u")
    assert [p.line for p in report.problems] == list(range(1, 11))
    assert report.counts == {"no-field": 12}


def _contract_file(path: Path, lines_by_contract: dict[str, int]) -> Path:
    lines = []
    for contract, count in lines_by_contract.items():
        lines.extend({"contract": contract, "u": n} for n in range(count))
    return _write(path, *lines)


def test_volume_by_reports_one_silent_instrument(tmp_path: Path) -> None:
    """One contract that goes silent is named, and nothing else is."""
    paths = [
        _contract_file(tmp_path / f"d{i}.jsonl", {f"C{n}": 100 for n in range(1, 9)})
        for i in range(1, 8)
    ]
    # The last day: C2 stops after 5 of its usual 100 lines.
    paths.append(_contract_file(tmp_path / "d8.jsonl", {f"C{n}": 100 for n in range(1, 9)} | {"C2": 5}))
    assert _found(*paths, min_volume_ratio=0.5, volume_by="contract") == [
        ("volume-low", None, "contract C2 has 5 lines, below 0.5 x the median 100 of the 7 earlier files"),
    ]


def test_volume_by_new_value_and_few_lines_stay_quiet(tmp_path: Path) -> None:
    paths = [
        _contract_file(tmp_path / f"d{i}.jsonl", {"C1": 100, "C2": 100, "C3": 3})
        for i in range(1, 4)
    ]
    # C3 has only 3 lines a day: below the minimum median, so it is never compared.
    # C9 is new today: no baseline of its own yet.
    paths.append(_contract_file(tmp_path / "d4.jsonl", {"C1": 100, "C2": 100, "C3": 3, "C9": 1}))
    assert _found(*paths, min_volume_ratio=0.5, volume_by="contract") == []


def test_volume_by_gone_value_reported_once(tmp_path: Path) -> None:
    paths = [
        _contract_file(tmp_path / f"d{i}.jsonl", {"C1": 100, "C2": 100})
        for i in range(1, 3)
    ]
    # First day without C2: reported once ...
    paths.append(_contract_file(tmp_path / "d3.jsonl", {"C1": 100}))
    found = _found(*paths, min_volume_ratio=0.5, volume_by="contract")
    assert found == [("volume-gone", None, "contract C2 is not seen today; it was in the previous file")]
    # ... and the next day, when the previous file also lacks it, not again.
    paths.append(_contract_file(tmp_path / "d4.jsonl", {"C1": 100}))
    assert [k for k, _, _ in _found(*paths, min_volume_ratio=0.5, volume_by="contract")] == [
        "volume-gone"
    ]


def test_volume_by_line_without_the_field(tmp_path: Path) -> None:
    paths = [
        _contract_file(tmp_path / f"d{i}.jsonl", {"C1": 100, "C2": 100})
        for i in range(1, 3)
    ]
    paths.append(_write(
        tmp_path / "d3.jsonl",
        {"contract": "C1", "u": 1}, {"u": 2},
        *({"contract": "C2", "u": n} for n in range(3, 103)),
        *({"contract": "C1", "u": n} for n in range(103, 200)),
    ))
    found = _found(*paths, min_volume_ratio=0.5, volume_by="contract")
    assert ("no-field", 2, "no field 'contract'") in found
    assert all(kind == "no-field" for kind, _, _ in found)


def test_volume_by_unique_field_stops_instead_of_filling_memory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import rawseal.check as check_module
    monkeypatch.setattr(check_module, "_VOLUME_BY_MAX_VALUES", 50)
    paths = [
        _contract_file(tmp_path / f"d{i}.jsonl", {f"C{n}": 3 for n in range(60)})
        for i in range(1, 3)
    ]
    reports = list(check_files(paths, min_volume_ratio=0.5, volume_by="contract"))
    kinds = [p.kind for p in reports[0].problems]
    assert kinds == ["volume-by"]
    assert reports[0].problems[0].message.startswith(
        "field 'contract' has more than 50 values in this file"
    )
    # Both files overflow, and each says so once.
    assert [p.kind for p in reports[1].problems] == ["volume-by"]
    assert all(
        p.message.startswith("field 'contract' has more than 50 values")
        for r in reports for p in r.problems
    )


def test_volume_by_cli_errors_and_output(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    paths = [
        _contract_file(tmp_path / f"d{i}.jsonl", {"C1": 100, "C2": 100})
        for i in range(1, 3)
    ]
    paths.append(_contract_file(tmp_path / "d3.jsonl", {"C1": 100}))
    names = [str(p) for p in paths]
    assert cli_main(["check", *names, "--volume-by", "contract"]) == 2
    assert "--volume-by needs --min-volume-ratio" in capsys.readouterr().err
    assert cli_main(["check", *names, "--min-volume-ratio", "0.5", "--volume-by", "contract"]) == 1
    out = capsys.readouterr().out
    assert "contract C2 is not seen today; it was in the previous file" in out
