#!/usr/bin/env python3
"""
Avian Aggregator acceptance tests. Python 3.8+ standard library only, so it runs on an air-gapped node.

The oracle is the expected-counts file the generator writes next to the CSV. The live map must match
it exactly, on every view replica: no missing sightings, no duplicates, nothing left over from before
a reset.

Scenarios
  clean            reset, drop 30k sightings, require an exact match within the deadline
  chaos            same, but kill an aggregator replica mid-stream (exactly-once under failure)
  reset-midflight  drop a large and a small file, reset while they are in flight, then drop a fresh
                   file: the final map must equal the fresh file alone
  history          A, then B, then Clear, then C: the history map at each moment must equal
                   A, A+B, (archived) A+B, and C exactly
  scenario-tool    run the built-in scenario player in both modes (direct to Kafka, files to the
                   inbox); what the map counted must equal what the player sent, exactly
  autoreset        the scenario player Clears the map mid-run on its own, and deliberately injects
                   data stamped before the Clear (a transaction left open across it, late
                   stragglers, a file landing just before it). Cases: both modes, with and without
                   retained species, an aggregator killed right after the Clear, plus
                   --autoreset-repeat runs with random timing and random retained species. Every
                   replica must match the sender's oracle exactly (after + retained species), the
                   history map at "now" must equal the live map, and the injected old-generation
                   data must be seen being dropped (or kept, for retained species)
  throughput       a run in each mode, sent faster than it is processed: the scenario panel's
                   averages must agree with an independent measurement. Processed must equal
                   sent (plus any backlog at the start), the processing time must match when this
                   script sees every sighting and checklist on the map, and the sending time must
                   match this script's clock
  verify           compare the live map with an existing expected file (no reset, no generation)
  all              every scenario above except verify, in sequence

Examples (Swarm node that hosts the inbox):
  tools/loadtest.py all --url http://localhost:8080 \\
      --inbox /srv/avian/inbox --generator-inbox /data/inbox \\
      --generator "docker run --rm -u 10001 -v /srv/avian/inbox:/data/inbox avian-aggregator/app:0.5.0 loadgen" \\
      --kill-cmd "docker kill \\$(docker ps -q -f name=avian_aggregator | head -n1)"
"""
import argparse
import json
import os
import random
import shlex
import subprocess
import sys
import time
import urllib.error
import urllib.request

# ----------------------------------------------------------------------------- HTTP


def http_json(url, method="GET", timeout=10, body=None):
    data = None
    headers = {}
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    elif method == "POST":
        data = b""
    req = urllib.request.Request(url, method=method, data=data, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def snapshot(url):
    return http_json(url.rstrip("/") + "/api/snapshot")


def stats(url):
    return http_json(url.rstrip("/") + "/api/stats")


def wait_idle(url, quiet_s=4, max_s=300):
    """Wait until totals stop changing, so a backlog from earlier traffic (a warm-up, a scenario
    someone left running) is not counted against this test's clock."""
    deadline = time.time() + max_s
    last, quiet_since = None, time.time()
    while time.time() < deadline:
        t = stats(url)["totals"]
        now = (t["sightings"], t.get("checklists", 0))
        if now != last:
            last, quiet_since = now, time.time()
        elif time.time() - quiet_since >= quiet_s:
            return
        time.sleep(0.5)
    print("WARN cluster still busy after %ss; continuing" % max_s)


def reset(url, wait_s=90):
    # Generous timeout: the first transaction on a freshly started cluster can take a while.
    wait_idle(url)
    marker = http_json(url.rstrip("/") + "/api/reset", method="POST", timeout=60)
    deadline = time.time() + wait_s
    while time.time() < deadline:
        s = stats(url)
        if s["reset"]["resetId"] == marker["resetId"] and s["resetComplete"] \
                and s["totals"]["sightings"] == 0:
            return marker["resetId"]
        time.sleep(0.2)
    raise SystemExit("FAIL reset %s did not complete within %ss" % (marker["resetId"], wait_s))

# ----------------------------------------------------------------------------- oracle


def load_expected(path):
    """Sightings per cell|species plus effort per cell (prefixed "effort:"), in one comparable dict."""
    with open(path) as f:
        doc = json.load(f)
    return doc, oracle_comparable(doc)


LIVE_LAYER_KEYS = ("track:", "route:", "zone:")


def as_comparable(payload):
    """Sightings per cell|species, effort per cell ("effort:"), per tagged bird ("track:") the
    number of fixes counted plus the time of its newest fix on the current leg, the start of the
    bird's current route ("route:"), and every zone on the map ("zone:")."""
    out = {c["cell"] + "|" + c["species"]: (c["sightings"], c["birds"]) for c in payload["cells"]}
    for e in payload.get("effort", []):
        out["effort:" + e["cell"]] = (e["checklists"], e["minutes"])
    for t in payload.get("tracks") or []:
        newest = int(max(p[2] for p in t["points"])) if t["points"] else None
        out["track:" + t["tagId"]] = (t["fixes"], newest)
        if t.get("plan"):
            out["route:" + t["tagId"]] = (t["plan"]["startMs"], 0)
    for z in payload.get("zones") or []:
        out["zone:" + z["zoneId"]] = (1, 0)
    return out


def without_tracks(comparable):
    """History is sightings and effort only; tracks, routes and zones are live layers."""
    return {k: v for k, v in comparable.items() if not k.startswith(LIVE_LAYER_KEYS)}


def merge_expected(*parts):
    out = {}
    for part in parts:
        for k, (a, b) in part.items():
            if k.startswith(("route:", "zone:")):
                out[k] = (a, b)  # the latest route / the zone, whichever part published it last
            elif k.startswith("track:"):
                x, y = out.get(k, (0, b))
                newest = [v for v in (y, b) if v is not None]
                out[k] = (x + a, max(newest) if newest else None)  # fixes add up; newest fix wins
            else:
                x, y = out.get(k, (0, 0))
                out[k] = (x + a, y + b)
    return out


def live_cells(url):
    snap = snapshot(url)
    return snap, as_comparable(snap)


def compare(expected, actual):
    missing = [k for k in expected if k not in actual]
    extra = [k for k in actual if k not in expected]
    wrong = [k for k in expected if k in actual and expected[k] != actual[k]]
    return missing, extra, wrong


def wait_for_match(urls, expected, timeout_s, started_at):
    """Polls every replica until each one matches exactly, or the deadline passes.

    Polls the cheap /api/stats totals first and only pulls the full snapshot once the totals line up,
    so the checker doesn't steal CPU from the system it is timing.
    """
    deadline = started_at + timeout_s
    exp_sightings = sum(v[0] for k, v in expected.items() if "|" in k and ":" not in k.split("|")[0])
    exp_birds = sum(v[1] for k, v in expected.items() if "|" in k and ":" not in k.split("|")[0])
    matched = {}
    last = {}
    last_actual = {}
    while time.time() < deadline + 5 and len(matched) < len(urls):
        for url in urls:
            if url in matched:
                continue
            try:
                totals = stats(url)["totals"]
                if totals["sightings"] > exp_sightings:
                    # More than expected can never fix itself: duplicates or pre-reset leakage.
                    _, actual = live_cells(url)
                    report(url, expected, actual)
                    last[url] = "%d/%d sightings: too many" % (totals["sightings"], exp_sightings)
                    return matched, last, False
                if totals["sightings"] != exp_sightings or totals["birds"] != exp_birds:
                    last[url] = "%d/%d sightings" % (totals["sightings"], exp_sightings)
                    continue
                seen_at = time.time()
                _, actual = live_cells(url)
            except (urllib.error.URLError, OSError) as e:
                last[url] = "unreachable: %s" % e
                continue
            missing, extra, wrong = compare(expected, actual)
            if not (missing or extra or wrong):
                matched[url] = seen_at - started_at
            else:
                # Usually effort still catching up; only reported if the deadline passes.
                last[url] = "totals match but %d missing keys, %d extra keys, %d wrong counts" % (
                    len(missing), len(extra), len(wrong))
                last_actual[url] = actual
        time.sleep(0.25)
    ok = len(matched) == len(urls) and all(t <= timeout_s for t in matched.values())
    for url, actual in last_actual.items():
        if url not in matched:
            report(url, expected, actual)
    return matched, last, ok


def report(url, expected, actual):
    missing, extra, wrong = compare(expected, actual)
    print("  %s mismatch detail:" % url)
    for label, keys in (("missing", missing), ("extra", extra), ("wrong", wrong)):
        for k in keys[:5]:
            print("    %-7s %-40s expected=%s actual=%s" % (label, k, expected.get(k), actual.get(k)))

# ----------------------------------------------------------------------------- generation


def generate(args, seed, count, name, invalid=25):
    exp_rel = "_expected/expected-%s.json" % name
    cmd = shlex.split(args.generator) + [
        "--count", str(count), "--seed", str(seed), "--invalid", str(invalid),
        "--name", name, "--h3-res", str(args.h3_res),
        "--inbox", args.generator_inbox.rstrip("/"),
        "--expected", args.generator_inbox.rstrip("/") + "/" + exp_rel]
    t0 = time.time()
    subprocess.run(cmd, check=True, stdout=subprocess.DEVNULL)
    return os.path.join(args.inbox, exp_rel), t0


def wait_for_file_written(args, name):
    path = os.path.join(args.inbox, "sightings", name + ".csv")
    while not os.path.exists(path):
        time.sleep(0.01)

# ----------------------------------------------------------------------------- scenarios


def print_result(title, matched, last, ok, timeout_s):
    print("%s %s" % ("PASS" if ok else "FAIL", title))
    for url, t in sorted(matched.items()):
        print("  %-28s exact match after %5.2fs (deadline %ss)" % (url, t, timeout_s))
    for url, msg in last.items():
        if url not in matched:
            print("  %-28s %s" % (url, msg))
    return ok


def scenario_clean(args, chaos=False):
    title = "chaos: exact counts with an aggregator killed mid-stream" if chaos \
        else "clean: %d sightings, exact counts on every replica" % args.count
    reset(args.urls[0])
    seed = int(time.time()) % 100000
    name = "%s-%d" % ("chaos" if chaos else "clean", seed)
    if chaos:
        # Generate in the background so the kill lands while sightings are flowing.
        proc_start = time.time()
        exp_path, t0 = generate(args, seed, args.count, name)
        time.sleep(args.kill_after)
        print("  killing an aggregator replica: %s" % args.kill_cmd)
        subprocess.run(args.kill_cmd, shell=True, check=False)
        if args.restart_cmd:
            # What Swarm's restart policy does, so later scenarios start with every replica up.
            time.sleep(2)
            subprocess.run(args.restart_cmd, shell=True, check=False,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        t0 = proc_start
    else:
        exp_path, t0 = generate(args, seed, args.count, name)
    _, expected = load_expected(exp_path)
    matched, last, ok = wait_for_match(args.urls, expected, args.timeout, t0)
    return print_result(title, matched, last, ok, args.timeout)


def scenario_reset_midflight(args):
    title = "reset-midflight: nothing sent before a reset is counted after it"
    reset(args.urls[0])
    seed = int(time.time()) % 100000
    # A large file the ingester will still be chunking when the reset lands, plus a small one.
    generate(args, seed, args.big_count, "before-big-%d" % seed, invalid=0)
    generate(args, seed + 1, 500, "before-small-%d" % seed, invalid=0)
    # Wait until pre-reset data is visibly flowing, so the reset lands mid-file, not before it.
    flowing_by = time.time() + 30
    while stats(args.urls[0])["totals"]["sightings"] < args.reset_after_sightings \
            and time.time() < flowing_by:
        time.sleep(0.1)
    before = stats(args.urls[0])["totals"]["sightings"]
    reset_id = reset(args.urls[0])
    print("  reset %s issued with %d pre-reset sightings already counted" % (reset_id, before))
    exp_path, t0 = generate(args, seed + 2, args.count, "after-%d" % seed)
    _, expected = load_expected(exp_path)
    matched, last, ok = wait_for_match(args.urls, expected, args.timeout, t0)
    # Hold the match briefly: a late pre-reset chunk would show up as extra counts.
    time.sleep(3)
    for url in args.urls:
        _, actual = live_cells(url)
        missing, extra, wrong = compare(expected, actual)
        if missing or extra or wrong:
            ok = False
            last[url] = "drifted after match"
            matched.pop(url, None)
            report(url, expected, actual)
    discarded = os.path.join(args.inbox, "sightings", "discarded")
    if os.path.isdir(discarded):
        names = sorted(n for n in os.listdir(discarded) if n.endswith(".csv"))
        print("  discarded/ holds: %s" % (", ".join(names[-4:]) or "(nothing)"))
    return print_result(title, matched, last, ok, args.timeout)


def history_map(url, at_ms):
    return http_json(url.rstrip("/") + "/api/history/map?at=%d" % at_ms, timeout=30)


def wait_history_caught_up(url, expected, at_ms, timeout_s=30):
    """History lags the live map by up to a second (the aggregator flushes buckets once a second)."""
    deadline = time.time() + timeout_s
    actual = {}
    while time.time() < deadline:
        actual = as_comparable(history_map(url, at_ms))
        if actual == expected:
            return True, actual
        time.sleep(0.5)
    return False, actual


def scenario_history(args):
    title = "history: the map at every moment, across a Clear, matches exactly"
    url = args.urls[0]
    reset(url)
    seed = int(time.time()) % 100000
    checkpoints = []
    for label, n in (("A", 3000), ("B", 3000)):
        exp_path, t0 = generate(args, seed + len(checkpoints), n, "hist-%s-%d" % (label, seed), invalid=0)
        _, exp = load_expected(exp_path)
        cumulative = merge_expected(*(c[2] for c in checkpoints), exp)
        _, _, ok = wait_for_match([url], cumulative, args.timeout, t0)
        if not ok:
            return print_result(title, {}, {url: "live map never matched %s" % label}, False, args.timeout)
        checkpoints.append((label, int(time.time() * 1000), exp))
        time.sleep(11)  # next data lands in a later 10 s bucket than this checkpoint
    before_clear_ms = int(time.time() * 1000)
    reset(url)
    time.sleep(1)
    exp_path, t0 = generate(args, seed + 9, 2000, "hist-C-%d" % seed, invalid=0)
    _, exp_c = load_expected(exp_path)
    _, _, ok = wait_for_match([url], exp_c, args.timeout, t0)
    after_ms = int(time.time() * 1000)

    a, b = checkpoints[0][2], checkpoints[1][2]
    # Moments before the Clear are "archived": they belong to an earlier generation than the live map.
    checks = [("at A", checkpoints[0][1], a, True), ("at A+B", checkpoints[1][1], merge_expected(a, b), True),
              ("just before Clear (archived)", before_clear_ms, merge_expected(a, b), True),
              ("after Clear: C only", after_ms, exp_c, False)]
    all_ok = ok
    for label, at_ms, exp, archived in checks:
        good, actual = wait_history_caught_up(url, without_tracks(exp), at_ms)
        m = history_map(url, at_ms)
        good = good and m["archived"] == archived
        all_ok = all_ok and good
        print("  %-32s %s (%d keys, archived=%s)" % (label, "exact" if good else "MISMATCH",
                                                     len(actual), m["archived"]))
        if not good:
            report(url, exp, actual)
    return print_result(title, {url: 0.0} if all_ok else {}, {} if all_ok else {url: "see above"},
                        all_ok, args.timeout)


def scenario_tool(args):
    """Plays the built-in scenario in both modes; the map must count exactly what was sent."""
    title = "scenario-tool: direct-to-Kafka and files-to-inbox, map == sent, exactly"
    url = args.urls[0].rstrip("/")
    all_ok = True
    for mode in ("KAFKA", "FILES"):
        reset(url)
        body = json.dumps({"mode": mode, "rate": args.scenario_rate,
                           "durationSeconds": args.scenario_seconds, "seed": 7}).encode()
        req = urllib.request.Request(url + "/api/scenario/start", data=body, method="POST",
                                     headers={"Content-Type": "application/json"})
        urllib.request.urlopen(req, timeout=15).read()
        started = time.time()
        while http_json(url + "/api/scenario")["running"]:
            time.sleep(0.5)
        st = http_json(url + "/api/scenario")
        sent = (st["sentSightings"], st["sentBirds"], st["sentChecklists"], st["sentMinutes"])
        deadline = time.time() + args.timeout
        got = None
        while time.time() < deadline:
            t = stats(url)["totals"]
            got = (t["sightings"], t["birds"], t["checklists"], t["minutes"])
            if got == sent:
                break
            time.sleep(0.25)
        done = time.time() - started
        ok = got == sent
        all_ok = all_ok and ok
        print("  %-6s target %d/s for %ds: sent %d sightings (%.0f/s achieved), counted %d, %s, "
              "all counted %.1fs after start" % (mode, args.scenario_rate, args.scenario_seconds,
                                                 sent[0], sent[0] / max(1, st["elapsedMs"] / 1000.0),
                                                 got[0] if got else -1,
                                                 "exact" if ok else "MISMATCH %s vs %s" % (got, sent), done))
    return print_result(title, {url: 0.0} if all_ok else {}, {} if all_ok else {url: "see above"},
                        all_ok, args.timeout)


def scenario_throughput(args):
    """The run's sent and processed averages must agree with an independent measurement."""
    title = "throughput: a run's sent and processed averages match an independent measurement"
    url = args.urls[0].rstrip("/")
    all_ok = True
    for mode in ("KAFKA", "FILES"):
        reset(url)
        wait_idle(url)
        body = json.dumps({"mode": mode, "rate": args.throughput_rate,
                           "durationSeconds": args.throughput_seconds, "seed": 11}).encode()
        req = urllib.request.Request(url + "/api/scenario/start", data=body, method="POST",
                                     headers={"Content-Type": "application/json"})
        urllib.request.urlopen(req, timeout=15).read()
        posted = time.time()
        sending_ended = map_done = None
        deadline = posted + args.throughput_seconds + args.timeout * 3
        st = m = None
        while time.time() < deadline:
            st = http_json(url + "/api/scenario")
            m = st.get("messages") or {}
            now = time.time()
            if not st["running"] and sending_ended is None:
                sending_ended = now
            t = stats(url)["totals"]
            # independent end of processing: every sighting and checklist sent is on the map
            if sending_ended and map_done is None and t["sightings"] == st["sentSightings"] \
                    and t["checklists"] == st["sentChecklists"]:
                map_done = now
            if map_done and m.get("caughtUp"):
                break
            time.sleep(0.1)
        if not (map_done and m and m.get("caughtUp")):
            print("  %-6s did not finish within the deadline (map done: %s, caught up: %s)"
                  % (mode, bool(map_done), bool(m and m.get("caughtUp"))))
            all_ok = False
            continue
        indep_ms = map_done * 1000.0 - st["startedAtMs"]
        indep_send_s = sending_ended - posted
        checks = [
            ("processed == sent + backlog at start (exactly once)",
             m["processed"] == m["sent"] + m["backlogAtStart"]),
            ("processing time within max(1 s, 3%%) of the map's: %+.2f s"
             % ((m["processingMs"] - indep_ms) / 1000.0),
             abs(m["processingMs"] - indep_ms) <= max(1000.0, 0.03 * indep_ms)),
            ("sending time within max(1 s, 5%%) of this script's clock: %+.2f s"
             % (st["elapsedMs"] / 1000.0 - indep_send_s),
             abs(st["elapsedMs"] / 1000.0 - indep_send_s) <= max(1.0, 0.05 * indep_send_s)),
        ]
        print("  %-6s target %d sightings/s for %ds: sent %d messages at %d/s, processed %d at %d/s "
              "in %.2fs (map: %.2fs)" % (mode, args.throughput_rate, args.throughput_seconds,
                                         m["sent"], m["sentPerSecond"], m["processed"],
                                         m["processedPerSecond"], m["processingMs"] / 1000.0,
                                         indep_ms / 1000.0))
        for name, ok in checks:
            print("           %s %s" % ("ok  " if ok else "FAIL", name))
            all_ok = all_ok and ok
    return print_result(title, {url: 0.0} if all_ok else {}, {} if all_ok else {url: "see above"},
                        all_ok, args.timeout)


def oracle_comparable(doc):
    cells = {k: (v["sightings"], v["birds"]) for k, v in doc["cells"].items()}
    for cell, v in doc.get("effort", {}).items():
        cells["effort:" + cell] = (v["checklists"], v["minutes"])
    for tag, v in (doc.get("tracks") or {}).items():
        cells["track:" + tag] = (v["fixes"], v["lastFixedAtMs"])
        if v.get("routeStartMs") is not None:
            cells["route:" + tag] = (v["routeStartMs"], 0)
    for zone_id in doc.get("zones") or []:
        cells["zone:" + zone_id] = (1, 0)
    return cells


def aggregator_counters(args):
    """Per replica: (droppedPreReset, retainedInFlight). Counters live in process memory."""
    out = {}
    for u in args.aggregator_status or []:
        try:
            st = http_json(u.rstrip("/") + "/api/status", timeout=5)
            out[u] = (st.get("droppedPreReset", 0), st.get("retainedInFlight", 0))
        except (urllib.error.URLError, OSError):
            out[u] = (0, 0)
    return out


def counter_delta(before, after):
    """Summed growth; a replica whose counter went down was restarted, so count from zero."""
    dropped = kept = 0
    for u, (d1, k1) in after.items():
        d0, k0 = before.get(u, (0, 0))
        dropped += d1 - d0 if d1 >= d0 else d1
        kept += k1 - k0 if k1 >= k0 else k1
    return dropped, kept


def wait_reset_applied(urls, reset_id, timeout_s):
    """Every replica has seen the Clear applied on every partition (so the map only grows now)."""
    deadline = time.time() + timeout_s
    pending = set(urls)
    while pending and time.time() < deadline:
        for u in list(pending):
            s = stats(u)
            if s["reset"]["resetId"] == reset_id and s["resetComplete"]:
                pending.discard(u)
        time.sleep(0.25)
    return not pending


def scenario_autoreset(args):
    title = "autoreset: a Clear in the middle of a run leaks nothing, on every replica"
    url = args.urls[0].rstrip("/")
    species = http_json(url + "/api/scenario/species")
    rng = random.Random(args.autoreset_seed)
    d = args.autoreset_seconds
    cases = [
        ("KAFKA", [], False, d // 2),
        ("KAFKA", species[:2], False, d // 2),
        ("FILES", [], False, d // 2),
        ("FILES", species[3:4], False, d // 2),
    ]
    if args.kill_cmd:
        cases.append(("KAFKA", species[:1], True, d // 2))
    for i in range(args.autoreset_repeat):
        mode = "KAFKA" if i % 2 == 0 else "FILES"
        keep = rng.sample(species, rng.choice([0, 0, 1, 2, 3]))
        cases.append((mode, sorted(keep), False, rng.randint(2, d - 2)))

    all_ok = True
    print("  %-5s %-6s %-34s %5s %8s %8s %9s %9s  %s" % (
        "case", "mode", "kept species", "at s", "before", "after", "dropped", "kept-old", "result"))
    for n, (mode, keep, chaos, at) in enumerate(cases, 1):
        reset(url)
        c0 = aggregator_counters(args)
        body = {"mode": mode, "rate": args.scenario_rate, "durationSeconds": d, "seed": 1000 + n,
                "autoResetAtSeconds": at, "retainSpecies": keep, "stragglers": args.stragglers}
        http_json(url + "/api/scenario/start", method="POST", body=body, timeout=15)
        started = time.time()
        killed = False
        st = {}
        while True:
            st = http_json(url + "/api/scenario")
            if chaos and not killed and (st.get("autoReset") or {}).get("resetId"):
                time.sleep(args.kill_after)
                kill = subprocess.run(args.kill_cmd, shell=True, check=False)
                killed = True
                if kill.returncode != 0:
                    print("  WARN case #%d: the kill command failed (replica not running?)" % n)
                if args.restart_cmd:
                    time.sleep(2)
                    subprocess.run(args.restart_cmd, shell=True, check=False,
                                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            if not st["running"]:
                break
            time.sleep(0.5)
        auto = st.get("autoReset") or {}
        exp = http_json(url + "/api/scenario/expected")
        problems = []
        if st.get("lastError"):
            problems.append("player error: " + st["lastError"])
        if not exp.get("valid"):
            problems.append("oracle invalid: %s" % exp.get("note"))
        if not auto.get("resetId"):
            problems.append("auto-reset never fired")
        ok = not problems
        if ok and not wait_reset_applied(args.urls, auto["resetId"], args.timeout):
            ok, problems = False, ["reset not applied on every replica in time"]
        expected = oracle_comparable(exp)
        if ok:
            matched, last, ok = wait_for_match(args.urls, expected, args.timeout + d, started)
            if not ok:
                problems.append("map != oracle: %s" % last)
        if ok:
            # The history store must agree: "the map now" from DuckDB == the live map.
            now_ms = int(time.time() * 1000)
            for u in args.urls:
                hist_ok, actual = wait_history_caught_up(u, without_tracks(expected), now_ms)
                if not hist_ok:
                    ok = False
                    missing, extra, wrong = compare(without_tracks(expected), actual)
                    problems.append("history at now on %s: %d missing, %d extra, %d wrong"
                                    % (u, len(missing), len(extra), len(wrong)))
        dropped, kept = counter_delta(c0, aggregator_counters(args))
        injected = auto.get("stragglersSent", 0) or auto.get("filesBeforeReset", 0)
        if ok and mode == "KAFKA" and args.aggregator_status and injected and dropped == 0:
            ok = False
            problems.append("injected old-generation data was never seen being dropped")
        all_ok = all_ok and ok
        label = ", ".join(keep) if keep else "(none: full Clear)"
        print("  %-5s %-6s %-34s %5d %8d %8d %9s %9s  %s%s" % (
            "#%d%s" % (n, "*" if chaos else ""), mode, label[:34], at,
            exp["beforeReset"]["sightings"], (exp.get("afterReset") or {}).get("sightings", 0),
            dropped if args.aggregator_status else "-", kept if args.aggregator_status else "-",
            "exact" if ok else "FAIL", "" if ok else "  " + "; ".join(problems)))
    if args.kill_cmd:
        print("  (* = an aggregator replica was killed %.1fs after the Clear)" % args.kill_after)
    print("  dropped = old-generation records the aggregators refused; kept-old = old-generation "
          "records of a kept species that were still counted")
    return print_result(title, {url: 0.0} if all_ok else {},
                        {} if all_ok else {url: "see the table above"}, all_ok, args.timeout)


def scenario_verify(args):
    doc, expected = load_expected(args.expected)
    matched, last, ok = wait_for_match(args.urls, expected, args.timeout,
                                       doc.get("writtenAtEpochMs", time.time() * 1000) / 1000.0)
    return print_result("verify %s" % args.expected, matched, last, ok, args.timeout)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("scenario", choices=["clean", "chaos", "reset-midflight", "history",
                                        "scenario-tool", "autoreset", "throughput", "verify",
                                        "all"])
    p.add_argument("--url", dest="urls", action="append",
                   help="view-api base URL; repeat to check several replicas")
    p.add_argument("--inbox", default="/srv/avian/inbox", help="inbox root as seen by this script")
    p.add_argument("--generator-inbox", default=None, help="inbox root as seen by the generator")
    p.add_argument("--generator", default="java -jar loadgen/target/avian-loadgen.jar")
    p.add_argument("--kill-cmd", default="", help="shell command that kills one aggregator replica")
    p.add_argument("--count", type=int, default=30000)
    p.add_argument("--big-count", type=int, default=200000)
    p.add_argument("--timeout", type=float, default=60.0, help="deadline in seconds")
    p.add_argument("--kill-after", type=float, default=1.0)
    p.add_argument("--reset-after-sightings", type=int, default=2000,
                   help="reset-midflight: press Clear once this many pre-reset sightings are counted")
    p.add_argument("--h3-res", type=int, default=4)
    p.add_argument("--scenario-rate", type=int, default=5000, help="scenario-tool: sightings/s")
    p.add_argument("--scenario-seconds", type=int, default=10, help="scenario-tool: run length")
    p.add_argument("--throughput-rate", type=int, default=6000,
                   help="throughput: sightings/s (above what 2 vCPUs keep up with, so it catches up)")
    p.add_argument("--throughput-seconds", type=int, default=20, help="throughput: run length")
    p.add_argument("--expected", help="expected file for the verify scenario")
    p.add_argument("--restart-cmd", default="",
                   help="shell command that restarts the killed aggregator (Swarm does this itself)")
    p.add_argument("--aggregator-status", action="append",
                   help="aggregator /api/status base URL; repeat. Proves injected data was dropped")
    p.add_argument("--autoreset-seconds", type=int, default=16, help="autoreset: run length")
    p.add_argument("--autoreset-repeat", type=int, default=6,
                   help="autoreset: extra runs with random Clear time and random kept species")
    p.add_argument("--autoreset-seed", type=int, default=20261119)
    p.add_argument("--stragglers", type=int, default=2000,
                   help="autoreset: old-generation sightings injected around each Clear")
    args = p.parse_args()
    args.urls = args.urls or ["http://localhost:8080"]
    args.generator_inbox = args.generator_inbox or args.inbox

    runs = {"clean": lambda: scenario_clean(args),
            "chaos": lambda: scenario_clean(args, chaos=True),
            "reset-midflight": lambda: scenario_reset_midflight(args),
            "history": lambda: scenario_history(args),
            "scenario-tool": lambda: scenario_tool(args),
            "autoreset": lambda: scenario_autoreset(args),
            "throughput": lambda: scenario_throughput(args),
            "verify": lambda: scenario_verify(args)}
    order = ["clean", "chaos", "reset-midflight", "history", "scenario-tool", "autoreset",
             "throughput"] \
        if args.scenario == "all" else [args.scenario]
    if "chaos" in order and not args.kill_cmd:
        raise SystemExit("chaos needs --kill-cmd")
    results = [runs[s]() for s in order]
    sys.exit(0 if all(results) else 1)


if __name__ == "__main__":
    main()
