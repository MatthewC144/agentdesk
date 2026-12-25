"""Exercise the operator's main path. Use only with a disposable service."""
import json
from playwright.sync_api import sync_playwright
from console_check import BASE, coverage, wait_cursor
from console_preview import build
from lab import ROOT, attempt, call, name, plan, require


def size(page, width):
    page.set_viewport_size(dict(width=width, height=970 if width > 840 else 844))
    page.wait_for_function("document.querySelector('#sidebar').inert === (innerWidth <= 840)")
    clipped = page.evaluate("""() => [...document.querySelectorAll(
      'html,main,header,.card,.sectionHead,.traceGrid,.scroll,#attempts,button,.metrics,td'
    )].filter(n=>n.clientWidth && n.scrollWidth>n.clientWidth+1).map(n=>n.outerHTML.slice(0,120))""")
    require(not clipped, (width, clipped))


def preview(p):
    doc = ROOT / "evidence/AgentDesk-Preview.html"
    require(doc.read_text() == build(), "stale offline preview")
    requests = []
    p.on("request", lambda r: requests.append(r.url) if r.url.startswith("http") else None)
    p.goto(doc.as_uri())
    wait_cursor(p, 18)
    require(p.inner_text("#status") == "Sample data" and p.is_hidden("#hold"), "sample label")
    for width in (1360, 1024, 841, 768, 661, 390, 320):
        size(p, width)
        if width in (1360, 390):
            p.screenshot(animations="disabled", path=f"overview-{width}.png")
    p.click("#menu")
    require(p.evaluate("document.activeElement.id") == "search", "drawer focus")
    p.keyboard.press("Escape")
    require(p.evaluate("document.activeElement.id") == "menu", "focus return")
    p.click("#menu")
    p.click('[title="support-retry-02"]')
    coverage(p, "2 / 3")
    require(p.is_hidden("#scrim"), "drawer remains open")
    size(p, 1360)
    p.click('[title="support-retry-03"]')
    coverage(p, "3 / 3")
    p.click('[title="research-pipeline-07"]')
    p.click("#toIssues")
    require(p.locator("#attempts details:visible").count() == 1, "issues")
    p.click(".sequence .textBtn:visible")
    require(p.locator("#events tr").count() == 3 and "retrieval" in p.inner_text("#scope"), "scope")
    p.select_option("#kind", "FAILED")
    with p.expect_download() as download:
        p.click("#download")
    result = json.loads(download.value.path().read_text())
    require(len(result["events"]) == 1 and result["events"][0]["kind"] == "FAILED"
            and result["source"] == "sample", "export")
    p.evaluate("scrollTo(0,0)")
    p.screenshot(animations="disabled", path="failure.png")
    p.click("#clear")
    require(p.locator("#events tr").count() == 18, "reset")
    p.click("#byTask")
    require(p.locator("#tasks tr:visible").count() == 5, "by task")
    size(p, 320)
    size(p, 1360)
    p.click("#verify")
    p.wait_for_selector("#check.good")
    for view in ("service", "recovery"):
        p.click(f"[data-view={view}]")
        size(p, 1360)
        p.screenshot(animations="disabled", path=view+".png")
        size(p, 320)
        size(p, 1360)
    require("poll" in p.text_content("#transport"), "transport")
    require(p.locator("#blocks .absent").count() == 2, "stale backup")
    p.click("#after")
    require("0 missing" in p.inner_text("#recoveryOutcome"), "repaired backup")
    require(not requests, requests)
    print("PASS offline preview, seven widths, drawer, keyboard, retry coverage, filter, export, reset, task, service and recovery")


def live(p):
    run = name("journal")
    path = "/runs/" + run
    call("PUT", path, plan("review"))
    rows = attempt("review", 1, 100)
    call("POST", path+"/events", rows[:1])
    p.route("**/stream?seconds=30", lambda r: r.fulfill(content_type="text/event-stream",
            body="id: 3\nevent: agent\ndata: {}\n\n"), times=1)
    p.goto(BASE + "/#" + run, wait_until="domcontentloaded")
    p.wait_for_selector("#streamAlert")
    p.click("#verify")
    p.wait_for_selector("#check.good")
    require(p.is_visible("#streamAlert"), "verification masked stream gap")
    p.click("#reconnect")
    p.wait_for_selector("#events tr")
    p.click("#hold")
    call("POST", path+"/events", rows[1:])
    wait_cursor(p, 3)
    require("2 new events" in p.inner_text("#held") and p.locator("#events tr").count()==1, "pause")
    p.click("#hold")
    p.wait_for_selector("#events tr:nth-child(3)")
    p.route("**/verify", lambda r: r.abort("timedout"), times=1)
    p.click("#verify")
    p.wait_for_selector("#check.bad")
    require("unknown" in p.inner_text("#check"), "timeout")
    p.click("#verify")
    p.wait_for_selector("#check.good")
    p.route(BASE + "/runs/denied", lambda r: r.fulfill(status=403))
    p.fill("#search", "denied")
    p.click("#find button")
    p.wait_for_selector("#check.bad")
    require("Access denied" in p.inner_text("#check") and p.is_hidden("#summary"), "permission")
    p.route("**/ops/overview", lambda r: r.fulfill(json=dict(call("GET", "/ops/overview"),runIds=[])))
    p.goto(BASE+"/?empty", wait_until="domcontentloaded")
    p.wait_for_selector("#emptyActions")
    require(p.inner_text("#emptyTitle")=="No runs yet","empty")
    p.click("#emptyActions a")
    wait_cursor(p, 18)
    require(p.inner_text("#status")=="Sample data", "served sample")
    print("PASS injected gap, verification, real reconnect, pause/resume, timeout/retry, denied, empty and hosted sample")


def main():
    with sync_playwright() as pw:
        browser = pw.chromium.launch(headless=True)
        for test in (preview, live):
            page = browser.new_page()
            errors = []
            page.on("pageerror", lambda e: errors.append(str(e)))
            page.set_default_timeout(7000)
            test(page)
            require(not errors, errors)
            page.close()
        browser.close()


if __name__ == "__main__":
    main()
