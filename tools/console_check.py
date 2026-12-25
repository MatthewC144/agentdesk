"""Run Playwright against a disposable local AgentDesk instance. Writes PNGs in cwd."""
import json

from playwright.sync_api import sync_playwright

from lab import ROOT, PORT, attempt, call, name, plan, require
from sdk_import import canonical_mapping, normalize

BASE = f"http://127.0.0.1:{PORT}"
FIRST = '#attempts details[data-task="answer"][data-attempt="1"]'


def open_run(page, run, cursor):
    page.goto(f"{BASE}/#{run}", wait_until="domcontentloaded")
    wait_cursor(page, cursor)
    page.wait_for_selector(f"#events tr:nth-child({min(cursor, 100)})")


def wait_cursor(page, cursor):
    page.wait_for_function("n => document.querySelector('#cursor').textContent === 'Snapshot · Cursor '+n",
                           arg=cursor)


def screenshot(page, prefix):
    for width in [1360, 390]:
        page.set_viewport_size({"width": width, "height": 940})
        require(page.evaluate("document.documentElement.scrollWidth") <= width, "layout overflow")
        require(page.evaluate("""() => Array.from(document.querySelectorAll('.scroll,#attempts'))
                                .every(n=>n.scrollWidth<=n.clientWidth)"""), "panel overflow")
        page.screenshot(path=f"console-{prefix}{width}.png", full_page=True)
    page.set_viewport_size({"width": 1360, "height": 940})


def coverage(page, label):
    page.wait_for_function("text => document.querySelector('#coverage').textContent === text", arg=label)


def smoke(page):
    run = name("monitor")
    path = "/runs/" + run
    events = (attempt("assistant", 1, 31) + attempt("research", 1, 7, "FAILED")
              + attempt("research", 2, 19) + attempt("tests", 1, 12))
    call("PUT", path, plan("assistant", "research", "tests"))
    call("POST", path + "/events", events[:6])
    open_run(page, run, 6)
    call("POST", path + "/events", events[6:])
    page.wait_for_selector("#events tr:nth-child(12)")
    wait_cursor(page, 12)
    require(page.inner_text("#usage") == "69", "retry total")
    coverage(page, "Unknown")
    require(page.locator("#tasks tr").count() == 3, "tasks")
    require(page.locator("#events tr").count() == 12, "SSE update")
    page.locator("#verify").click()
    page.wait_for_selector("#check.good")
    screenshot(page, "")
    page.wait_for_function("!document.querySelector('#sidebar').inert")
    page.locator("#search").fill(name("absent"))
    page.locator("#find button").click()
    page.wait_for_selector("#check.bad")
    require(page.locator("#events tr,#attempts details,#tasks tr").count() == 0, "stale selection")
    page.locator("#search").fill(run)
    page.locator("#find button").click()
    page.wait_for_selector("#events tr:nth-child(12)")
    page.locator("#refresh").click()
    page.wait_for_selector("#events tr:nth-child(12)")
    wait_cursor(page, 12)
    require(page.locator("#attempts details").count() == 4, "stale attempts")
    print("PASS live update, verification, missing run, reselection, refresh, desktop and mobile")


def retry_fixture():
    examples = ROOT / "examples"
    mapping = json.loads((examples / "retry-plan.json").read_text())
    lead, success, failure = (examples / "retry.jsonl").read_text().splitlines()
    _, tree, early = normalize([lead, success], mapping)
    _, _, late = normalize([failure], mapping)
    require(len(early) == 5 and len(late) == 3 and late[-1]["kind"] == "FAILED", "SDK fixture")
    run = name("late")
    call("PUT", "/runs/" + run, tree)
    return run, "/runs/" + run + "/events", early, late


def assert_retry(page):
    require(page.inner_text("#cursor") == "Snapshot · Cursor 8", "stale cursor")
    require(page.inner_text("#history") == "Complete", "history")
    require(page.inner_text("#usage") == "42", "total")
    require(page.inner_text("#unknown") == "Some usage unknown", "unknown usage")
    coverage(page, "3 / 3")
    require("#2 · SUCCEEDED" in page.locator("#tasks tr").filter(has_text="answer").inner_text(), "latest")
    require("FAILED" in page.inner_text(FIRST) and "Usage unknown" in page.inner_text(FIRST), "failure")
    require(page.locator("#events tr").count() == 8, "event count")
    require(not page.is_visible("#sync") and not page.is_visible("#check.bad"), "stale error")


def retry(page):
    run, path, early, late = retry_fixture()
    call("POST", path, early)
    open_run(page, run, 5)
    require(page.inner_text("#history") == "Incomplete" and "UNSEEN" in page.inner_text(FIRST),
            "earlier attempt absent")
    coverage(page, "2 / 3")
    require("answer #1" in page.inner_text("#coverageNote"), "mapped earlier attempt")
    # One browser clock for request initiation and both DOM changes. No routing in this trial.
    page.evaluate("""async ([path, events]) => {
      const elapsed = {};
      const watch = new MutationObserver(() => {
        if(document.querySelector('#events tr:first-child td:first-child')?.textContent==='8' &&
           document.querySelector('#events tr:first-child td:nth-child(5)').textContent==='FAILED')
          elapsed.failureRowMs ??= performance.now()-start;
        if(document.querySelector('#cursor').textContent==='Snapshot · Cursor 8' &&
           document.querySelector('#unknown').textContent==='Some usage unknown')
          elapsed.summaryMs ??= performance.now()-start;
        if(elapsed.failureRowMs!==undefined && elapsed.summaryMs!==undefined) watch.disconnect();
      });
      watch.observe(document.querySelector('#detail'),{subtree:true,childList:true});
      const start = performance.now();
      const response = await fetch(path,{method:'POST',headers:{'Content-Type':'application/json'},
        body:JSON.stringify(events)});
      if(!response.ok || (await response.json()).cursor!==8) throw new Error('POST failed');
      window.measured=elapsed;
    }""", [path, late])
    page.wait_for_function("window.measured.failureRowMs>=0 && window.measured.summaryMs>=0")
    times = page.evaluate("window.measured")
    print(json.dumps(dict(test="POST start to Chromium DOM", run=run, **times)))
    assert_retry(page)
    page.locator(FIRST + " summary").click()
    require("USAGE_UNKNOWN" in page.inner_text(FIRST) and "Cursor 8" in page.inner_text(FIRST), "timeline")
    page.click("[data-view=recovery]")
    page.wait_for_selector("#drill")
    require("2 → 0" in page.inner_text("#record"), "recording")
    require(page.request.get(BASE + "/restore.jsonl").body() == (ROOT / "evidence/restore.jsonl").read_bytes(),
            "recording source")
    page.locator("#drill summary").click()
    require(page.locator("#missing li").count() == 2, "missing IDs")
    page.click("[data-view=monitor]")
    screenshot(page, "retry-")
    require(call("POST", path, early + late)["cursor"] == 8, "duplicate POST")
    page.locator("#refresh").click()
    page.wait_for_selector("#events tr:nth-child(8)")
    assert_retry(page)
    print("PASS SDK 5→8, mapped 2/3→3/3, duplicate POST, recorded recovery 2→0")


def unseen_retry(page):
    run, path, early, late = retry_fixture()
    # Only lead and the first, failed generation. No gap in the observed prefix.
    state = call("POST", path, early[:2] + late)
    require(state["complete"] and state["hasUnknownUsage"] and state["cursor"] == 5, state)
    open_run(page, run, 5)
    coverage(page, "2 / 3")
    require("answer #2" in page.inner_text("#coverageNote"), "missing second attempt")
    require(page.inner_text("#history") == "Complete" and "FAILED" in page.inner_text("#tasks"),
            "observed prefix")
    page.set_input_files("#mapFile", ROOT / "examples/sdk-plan.json")
    coverage(page, "Unknown")
    require("mismatch" in page.inner_text("#coverageNote").lower(), "wrong mapping")
    mapping = json.loads((ROOT / "examples/retry-plan.json").read_text())
    page.set_input_files("#mapFile", dict(name="plan.json", mimeType="application/json",
                                          buffer=canonical_mapping(mapping)))
    coverage(page, "2 / 3")
    call("POST", path, early[2:])
    wait_cursor(page, 8)
    assert_retry(page)
    print("PASS complete observed prefix, missing mapped retry, invalid and valid local plan, 2/3→3/3")


def stale_response(page, status):
    run, path, early, late = retry_fixture()
    call("POST", path, early[:2])
    open_run(page, run, 2)
    url = BASE + "/runs/" + run
    # Hold the cursor-5 response until the real cursor-8 response has been rendered.
    held = []
    page.route(url, lambda route: held.append(route), times=1)
    with page.expect_request(url):
        state = call("POST", path, early[2:])
    require(state["cursor"] == 5, state)
    page.wait_for_selector("#events tr:nth-child(5)")
    call("POST", path, late)
    wait_cursor(page, 8)
    assert_retry(page)
    with page.expect_response(url) as response:
        held[0].fulfill(status=status, json=state)
    require(response.value.status == status and response.value.json() == state, "delayed response")
    page.evaluate("new Promise(done => requestAnimationFrame(()=>requestAnimationFrame(done)))")
    assert_retry(page)
    print(f"PASS delayed cursor-5 HTTP {status} after cursor 8")


def long_history(page):
    run = name("overflow")
    path = "/runs/" + run
    call("PUT", path, plan("seed", "a", "b", "c"))
    start, usage, terminal = attempt("seed", 1, 10, "FAILED")
    rows = [terminal] + [event for task in "abc" for n in range(1, 13)
                         for event in attempt(task, n, 1)]
    call("POST", path + "/events", rows)
    open_run(page, run, 109)
    seed = '#attempts details[data-task="seed"]'
    require("Missing seq 1, 2" in page.inner_text(seed), "terminal before start")
    call("POST", path + "/events", [start, dict(usage, kind="USAGE_ZERO", tokens=0)])
    wait_cursor(page, 111)
    require(page.locator("#events tr").count() == 100, "window")
    require(page.locator("#events tr:last-child td:first-child").inner_text() == "12", "window start")
    require(page.locator("#attempts details").count() == 37, "attempts")
    require(all(s in page.inner_text(seed) for s in ("FAILED", "Complete", "0 observed tokens")), "old attempt")
    page.click(seed + " summary")
    page.click(seed + " .textBtn")
    require(page.locator("#events tr").count()==3 and
            page.inner_text("#events tr:last-child td:first-child")=="1", "older event drilldown")
    print("PASS terminal before start, explicit zero, 37 attempts beyond 100-row journal")


def offline(page):
    page.goto((ROOT / "evidence/recovery.html").as_uri())
    raw = [json.loads(line) for line in (ROOT / "evidence/restore.jsonl").read_text().splitlines()]
    for button, step, count in [("before", "stale", 2), ("after", "repaired", 0)]:
        page.click("#" + button)
        require(json.loads(page.text_content("#raw")) == next(r for r in raw if r["test"] == step), step)
        require(page.locator("#bar .absent").count() == count, "offline recording")
    require(page.locator("#ids code").count() == 2, "event IDs")
    print("PASS offline recording matches both source rows")


def main():
    with sync_playwright() as pw:
        browser = pw.chromium.launch(headless=True)
        page = browser.new_page(viewport={"width": 1360, "height": 940})
        page.set_default_timeout(10000)
        errors = []
        page.on("pageerror", lambda e: errors.append(str(e)))
        smoke(page)
        retry(page)
        unseen_retry(page)
        stale_response(page, 200)
        stale_response(page, 503)
        long_history(page)
        offline(page)
        require(not errors, errors)
        browser.close()


if __name__ == "__main__":
    main()
