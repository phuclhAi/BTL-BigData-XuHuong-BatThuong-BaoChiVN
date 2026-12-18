"""Chuỗi TF-IDF MapReduce (batch/mapreduce/tfidf_mr.py), giả lập shuffle của Hadoop Streaming bằng sort."""
import math
import os
import subprocess
import sys

SCRIPT = os.path.join(os.path.dirname(__file__), "..", "batch", "mapreduce", "tfidf_mr.py")


def step(name, lines, env=None):
    out = subprocess.run([sys.executable, SCRIPT, name], input="\n".join(lines) + "\n", capture_output=True,
                         text=True, encoding="utf-8", env={**os.environ, "PYTHONIOENCODING": "utf-8", **(env or {})},
                         check=True).stdout
    return [ln for ln in out.split("\n") if ln]


def shuffle(lines):
    return sorted(lines, key=lambda s: s.encode("utf-8"))     # Hadoop so khóa theo byte


def run_chain(docs, top_k=2, combiner=True):
    inp = [f"{d}\t{' '.join(toks)}" for d, toks in docs.items()]
    m1 = step("map1", inp)
    if combiner:
        m1 = step("sum", shuffle(m1))
    j1 = step("sum", shuffle(m1))
    j2 = step("reduce2", shuffle(step("map2", j1)))
    j3 = step("reduce3", shuffle(step("map3", j2)), {"N_DOCS": str(len(docs))})
    return step("reduce4", shuffle(step("map4", j3)), {"TOP_K": str(top_k)})


DOCS = {"d1": ["bão", "số", "bão", "hà_nội"], "d2": ["bão", "vàng", "giá"], "d3": ["giá", "vàng", "tăng", "giá"]}


def test_tfidf_values_and_ranking():
    out = [ln.split("\t") for ln in run_chain(DOCS)]
    got = {(d, int(r)): (t, float(s)) for d, r, t, s in out}
    assert got[("d1", 1)] == ("hà_nội", round(0.25 * math.log(3), 6))     # tf 1/4, df 1
    assert got[("d1", 2)][0] == "số"                                        # hòa điểm -> theo thứ tự từ
    assert got[("d3", 1)] == ("tăng", round(0.25 * math.log(3), 6))
    assert abs(got[("d3", 2)][1] - 0.5 * math.log(3 / 2)) < 1e-6           # giá: tf 2/4, df 2


def test_combiner_does_not_change_result():
    assert run_chain(DOCS, combiner=True) == run_chain(DOCS, combiner=False)
