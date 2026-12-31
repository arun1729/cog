"""
SPARQL benchmark: CogDB against rdflib's in-memory store.

    python test/benchmark_sparql.py                  # ~20k triples
    python test/benchmark_sparql.py --people 20000   # ~190k triples
    python test/benchmark_sparql.py --quick          # smoke run
    python test/benchmark_sparql.py --json out.json

Engines

    cogdb          CogDB storage, memory view on  + rdflib's SPARQL engine,
                   with CogDB's parsed-query cache and join planner
    cogdb-disk     the same with the memory view off
    cogdb-plain    CogDB storage, memory view on  + rdflib's engine as it
                   comes: every query parsed again, rdflib's own join order
    rdflib-memory  rdflib's in-memory store       + rdflib's engine as it comes

How to read the columns: cogdb-plain against rdflib-memory is what the storage
adapter costs (same engine, same plan, same parsing). cogdb against
cogdb-plain is what the query cache and the planner buy.

Every query's result is compared across engines before any time is reported.
A mismatch is printed and makes the run exit non-zero.

Timings: each store is closed and reopened before the queries run. "first" is
the first execution of a query on the reopened store (tables not yet touched
by this process; the OS page cache is warm). "warm" is the median of the
following runs. CogDB runs with its default flush_interval=1.

Another engine can be timed alongside these by adding a factory to
EXTRA_ENGINES before calling main(); see that variable.
"""
import argparse
import json
import os
import resource
import shutil
import statistics
import sys
import tempfile
import time
import warnings

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import rdflib
from rdflib import Literal, URIRef
from rdflib.namespace import RDF, XSD

from cog.config import CogConfig
from cog.torque import Graph

# name -> factory(work_dir) for further engines to time. An engine needs
# load(triples), reopen(), query(text, ordered) returning comparable rows,
# update(text), count() and close(); see MemoryEngine.
EXTRA_ENGINES = {}

EX = "http://example.org/"
PREFIX = "PREFIX ex: <%s>\n" % EX
NUMERIC = {str(XSD.integer), str(XSD.decimal), str(XSD.double), str(XSD.float)}


def iri(name):
    return URIRef(EX + name)


def build_dataset(people, attributes):
    """A deterministic social graph.

    Few predicates carry most of the triples (type, name, knows, ...), every
    third person knows p0 (a hub), reportsTo forms a tree, and `attributes`
    extra predicates hold five triples each, so the graph has many small
    predicate tables, as real RDF data does.
    """
    cities = max(4, people // 50)
    companies = max(2, people // 20)
    t = []
    for i in range(people):
        p = iri("p%d" % i)
        t.append((p, RDF.type, iri("Person")))
        t.append((p, iri("name"), Literal("Person %d" % i)))
        t.append((p, iri("email"), Literal("p%d@example.org" % i)))
        t.append((p, iri("age"), Literal(18 + (i * 7) % 60)))
        t.append((p, iri("city"), iri("city%d" % (i % cities))))
        t.append((p, iri("worksAt"), iri("c%d" % (i % companies))))
        t.append((p, iri("knows"), iri("p%d" % ((i + 1) % people))))
        t.append((p, iri("knows"), iri("p%d" % ((i * 7 + 3) % people))))
        if i % 3 == 0 and i:
            t.append((p, iri("knows"), iri("p0")))
        if i:
            t.append((p, iri("reportsTo"), iri("p%d" % ((i - 1) // 3))))
    for c in range(companies):
        company = iri("c%d" % c)
        t.append((company, RDF.type, iri("Company")))
        t.append((company, iri("name"), Literal("Company %d" % c)))
        t.append((company, iri("industry"), Literal("industry %d" % (c % 8))))
        t.append((company, iri("locatedIn"), iri("city%d" % (c % cities))))
    for a in range(attributes):
        for m in range(5):
            t.append((iri("p%d" % ((a * 13 + m * 101) % people)), iri("attr%d" % a), Literal(a * m)))
    return list(dict.fromkeys(t))


def queries(people):
    some = "p%d" % (people // 2)
    last = "p%d" % (people - 1)
    return [
        ("point lookup", "SELECT ?o WHERE { ex:%s ex:name ?o }" % some, False),
        ("reverse lookup", "SELECT ?s WHERE { ?s ex:worksAt ex:c1 }", False),
        ("literal lookup", 'SELECT ?s WHERE { ?s ex:email "%s@example.org" }' % some, False),
        ("star, 4 properties", "SELECT ?n ?a ?c ?w WHERE { ex:%s ex:name ?n ; ex:age ?a ; ex:city ?c ; ex:worksAt ?w }" % some, False),
        ("2-hop join", "SELECT ?c WHERE { ex:%s ex:knows ?b . ?b ex:knows ?c }" % some, False),
        ("3-way join", "SELECT ?p ?i WHERE { ?p ex:worksAt ?c . ?c ex:industry ?i . ?c ex:locatedIn ex:city1 }", False),
        ("typed join", "SELECT ?p ?c WHERE { ?p a ex:Person . ?c a ex:Company . ?p ex:worksAt ?c }", False),
        ("join, hub and rare anchor", "SELECT ?s WHERE { ?s ex:knows ex:p0 . ?s ex:worksAt ex:c3 }", False),
        ("join, two anchors + edge", "SELECT ?p ?q WHERE { ?p ex:city ex:city3 . ?q ex:worksAt ex:c1 . ?p ex:knows ?q }", False),
        ("join, selective pattern first", 'SELECT ?p ?n WHERE { ?p ex:email "%s@example.org" . ?p a ex:Person . ?p ex:name ?n }' % some, False),
        ("join, selective pattern last", 'SELECT ?p ?n WHERE { ?p a ex:Person . ?p ex:name ?n . ?p ex:email "%s@example.org" }' % some, False),
        ("all properties of a subject", "SELECT ?p ?o WHERE { ex:%s ?p ?o }" % some, False),
        ("everything pointing at a hub", "SELECT ?s ?p WHERE { ?s ?p ex:p0 }", False),
        ("optional", "SELECT ?p ?v WHERE { ?p ex:worksAt ex:c1 OPTIONAL { ?p ex:attr5 ?v } }", False),
        ("filter on a number", "SELECT ?p WHERE { ?p ex:age ?a FILTER(?a >= 70) }", False),
        ("group by + count", "SELECT ?c (COUNT(?p) AS ?n) WHERE { ?p ex:city ?c } GROUP BY ?c", False),
        ("order by + limit", "SELECT ?p ?a WHERE { ?p ex:age ?a } ORDER BY DESC(?a) ?p LIMIT 10", True),
        ("count by type", "SELECT (COUNT(?s) AS ?n) WHERE { ?s a ex:Person }", False),
        ("property path +", "SELECT ?x WHERE { ex:%s ex:reportsTo+ ?x }" % last, False),
        ("small predicate scan", "SELECT ?s ?o WHERE { ?s ex:attr7 ?o }", False),
        ("distinct predicates", "SELECT DISTINCT ?p WHERE { ?s ?p ?o }", False),
        ("count all triples", "SELECT (COUNT(*) AS ?n) WHERE { ?s ?p ?o }", False),
    ]


def updates(people):
    fresh = " . ".join("ex:n%d ex:knows ex:p%d ; ex:name 'New %d'" % (i, i % people, i) for i in range(500))
    return [
        ("insert 1000 triples", "INSERT DATA { %s }" % fresh),
        ("move everyone out of a city", "DELETE { ?p ex:city ex:city1 } INSERT { ?p ex:city ex:city2 } WHERE { ?p ex:city ex:city1 }"),
        ("delete every edge into a hub", "DELETE WHERE { ?s ex:knows ex:p0 }"),
        ("delete one subject", "DELETE WHERE { ex:p7 ?p ?o }"),
    ]


# ---------------------------------------------------------------- engines

def rdflib_key(term):
    if term is None:
        return None
    if isinstance(term, Literal) and str(term.datatype) in NUMERIC:
        return float(term)
    return str(term)


class RdflibEngine:
    """rdflib's SPARQL engine over some rdflib graph."""

    def query(self, text, ordered):
        rows = [tuple(rdflib_key(x) for x in row) for row in self.view.query(PREFIX + text)]
        return rows if ordered else sorted(rows, key=repr)

    def update(self, text):
        self.view.update(PREFIX + text)

    def count(self):
        return len(self.view)


class CogEngine(RdflibEngine):
    def __init__(self, home, memory_view):
        self.home, self.memory_view = home, memory_view
        self.calls = {}
        self.open()

    def open(self):
        config = CogConfig(COG_HOME="bench", COG_PATH_PREFIX=self.home)
        config.CUSTOM_COG_DB_PATH = None
        self.graph = Graph("bench", config=config, use_memory_view=self.memory_view)
        self.view = self.graph.rdf()
        store, calls = self.view.store, self.calls
        original = store.triples

        def counted(pattern, context=None):
            shape = "".join("?" if x is None else c for x, c in zip(pattern, "spo"))
            calls[shape] = calls.get(shape, 0) + 1
            return original(pattern, context)
        store.triples = counted

    def load(self, triples):
        self.view.store.addN((s, p, o, None) for s, p, o in triples)

    def reopen(self):
        self.graph.close()
        self.open()

    def close(self):
        self.graph.close()


class CogPlainEngine(CogEngine):
    """CogDB storage under rdflib's engine exactly as rdflib-memory gets it:
    no parsed-query cache, no join planner."""

    def query(self, text, ordered):
        from rdflib.plugins.sparql import CUSTOM_EVALS
        planner = CUSTOM_EVALS.pop("cogdb.join_order", None)
        try:
            rows = [tuple(rdflib_key(x) for x in row)
                    for row in self.view.query(PREFIX + text, use_store_provided=False)]
        finally:
            if planner is not None:
                CUSTOM_EVALS["cogdb.join_order"] = planner
        return rows if ordered else sorted(rows, key=repr)


class MemoryEngine(RdflibEngine):
    def __init__(self):
        self.view = rdflib.Graph()

    def load(self, triples):
        self.view.addN((s, p, o, self.view) for s, p, o in triples)

    def reopen(self):
        pass

    def close(self):
        pass


# ---------------------------------------------------------------- run

def timed(fn):
    start = time.perf_counter()
    result = fn()
    return (time.perf_counter() - start) * 1000.0, result


def fmt(ms):
    if ms is None:
        return "-"
    return "%.3f" % ms if ms < 10 else ("%.1f" % ms if ms < 1000 else "%.0f" % ms)


def table(title, header, rows):
    widths = [max(len(str(r[i])) for r in [header] + rows) for i in range(len(header))]
    print("\n" + title)
    for r in [header, ["-" * w for w in widths]] + rows:
        print("  " + "  ".join(str(c).ljust(w) if i == 0 else str(c).rjust(w)
                               for i, (c, w) in enumerate(zip(r, widths))))


def ensure_file_limit(predicates):
    """Every CogDB predicate table keeps three files open, and this benchmark
    opens three graphs. Raise the soft limit on open files if it is too low,
    or stop with an explanation rather than fail midway."""
    needed = 3 * 3 * (predicates + 2) + 256 + 256 * len(EXTRA_ENGINES)
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft >= needed:
        return
    target = needed if hard == resource.RLIM_INFINITY else min(needed, hard)
    try:
        resource.setrlimit(resource.RLIMIT_NOFILE, (target, hard))
    except (ValueError, OSError):
        target = soft
    if target < needed:
        sys.exit("This run needs about %d open files (three CogDB graphs x %d predicate tables x 3 files) "
                 "and the limit is %d. Raise it (ulimit -n %d) or use fewer predicates (--attributes)."
                 % (needed, predicates + 2, target, needed))
    print("raised the open-file limit from %d to %d for this run" % (soft, target))


def open_file_count():
    for path in ("/dev/fd", "/proc/self/fd"):
        if os.path.isdir(path):
            return len(os.listdir(path))
    return None


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--people", type=int, default=2000)
    parser.add_argument("--attributes", type=int, default=300, help="extra small predicates")
    parser.add_argument("--repeat", type=int, default=5)
    parser.add_argument("--quick", action="store_true", help="200 people, 20 attributes, 2 repeats")
    parser.add_argument("--json", help="write raw results to this file")
    args = parser.parse_args()
    if args.quick:
        args.people, args.attributes, args.repeat = 200, 20, 2
    warnings.simplefilter("ignore")

    # Build rdflib's SPARQL grammar now (about 100 ms, once per process), so
    # it is not charged to whichever engine happens to run first.
    list(rdflib.Graph().query("SELECT ?s WHERE { ?s ?p ?o }"))
    rdflib.Graph().update("INSERT DATA { <urn:a> <urn:b> <urn:c> }")

    triples = build_dataset(args.people, args.attributes)
    predicates = len({p for _, p, _ in triples})
    print("dataset: %d triples, %d predicates, %d people" % (len(triples), predicates, args.people))
    ensure_file_limit(predicates)

    work = tempfile.mkdtemp(prefix="cog_sparql_bench_")
    files_before = open_file_count()
    engines = {"cogdb": CogEngine(os.path.join(work, "cog"), True),
               "cogdb-disk": CogEngine(os.path.join(work, "cogdisk"), False),
               "cogdb-plain": CogPlainEngine(os.path.join(work, "cogplain"), True),
               "rdflib-memory": MemoryEngine()}
    for name, factory in EXTRA_ENGINES.items():
        engines[name] = factory(os.path.join(work, name))
    names = list(engines)
    results = {"dataset": {"triples": len(triples), "predicates": predicates}, "load": {}, "queries": {}, "updates": {}}
    mismatches = []

    try:
        for name in names:
            results["load"][name] = timed(lambda: engines[name].load(triples))[0]
        table("load (ms)", ["", *names], [["%d triples" % len(triples)] + [fmt(results["load"][n]) for n in names]])
        files_open = open_file_count()
        if files_open is not None and files_before is not None:
            print("\nopen files held by the three CogDB graphs after loading: %d (%.1f per predicate table per graph)" % (
                files_open - files_before, (files_open - files_before) / (3.0 * (predicates + 2))))
        scan = {}
        for name in names:
            engines[name].reopen()
            scan[name], count = timed(engines[name].count)
            assert count == len(triples), name
            engines[name].reopen()  # counting touched every table; start the queries cold
        table("first count of all triples after reopening (ms)", ["", *names],
              [["len(graph)"] + [fmt(scan[n]) for n in names]])
        results["first_scan"] = scan

        first_rows, warm_rows, call_rows = [], [], []
        for title, text, ordered in queries(args.people):
            first, warm, answers = {}, {}, {}
            for name in names:
                engine = engines[name]
                if isinstance(engine, CogEngine):
                    engine.calls.clear()
                first[name], answers[name] = timed(lambda: engine.query(text, ordered))
                if name == "cogdb":
                    calls = dict(engine.calls)
                if first[name] > 20000:  # too slow to repeat: report the one run
                    warm[name] = first[name]
                else:
                    runs = [timed(lambda: engine.query(text, ordered))[0] for _ in range(args.repeat)]
                    warm[name] = statistics.median(runs)
            reference = answers["rdflib-memory"]
            for name in names:
                if answers[name] != reference:
                    mismatches.append((title, name, len(answers[name]), len(reference)))
            results["queries"][title] = {"rows": len(reference), "first": first, "warm": warm, "store_calls": calls}
            ratio = ["%.1fx" % (warm["cogdb-plain"] / warm["rdflib-memory"])]
            ratio += ["%.1fx" % (warm["cogdb"] / warm[extra]) for extra in EXTRA_ENGINES]
            warm_rows.append([title, len(reference)] + [fmt(warm[n]) for n in names] + ratio)
            first_rows.append([title] + [fmt(first[n]) for n in names])
            call_rows.append([title, sum(calls.values()),
                              " ".join("%s:%d" % kv for kv in sorted(calls.items(), key=lambda kv: -kv[1]))])
        ratio_header = ["plain/mem"] + ["cog/" + extra for extra in EXTRA_ENGINES]
        table("queries, warm: median of %d runs (ms)" % args.repeat, ["query", "rows", *names, *ratio_header], warm_rows)
        table("queries, first run after reopening (ms)", ["query", *names], first_rows)
        table("store lookups the engine made on cogdb, by pattern shape (s/p/o bound, ? unbound)",
              ["query", "lookups", "by shape"], call_rows)

        update_rows = []
        for title, text in updates(args.people):
            took = {name: timed(lambda: engines[name].update(text))[0] for name in names}
            counts = {name: engines[name].count() for name in names}
            if len(set(counts.values())) != 1:
                mismatches.append((title, "triple counts", counts, None))
            results["updates"][title] = took
            update_rows.append([title, counts["rdflib-memory"]] + [fmt(took[n]) for n in names])
        table("updates, one run each (ms)", ["update", "triples after", *names], update_rows)
    finally:
        for engine in engines.values():
            engine.close()
        shutil.rmtree(work, ignore_errors=True)

    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    peak_mb = peak / (1024.0 * 1024.0) if sys.platform == "darwin" else peak / 1024.0
    print("\npeak memory of this process, all engines together: %.0f MB" % peak_mb)
    results["peak_rss_mb"] = peak_mb

    if args.json:
        with open(args.json, "w") as f:
            json.dump(results, f, indent=1)
    if mismatches:
        print("\nRESULT MISMATCHES (engine answers differ from rdflib-memory):")
        for m in mismatches:
            print("  ", m)
        return 1
    print("\nall engines returned identical results for every query and update")
    return 0


if __name__ == "__main__":
    sys.exit(main())
