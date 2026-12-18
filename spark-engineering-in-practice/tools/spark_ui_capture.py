"""Spark UI capture by method B3 (D-144): driver REST facts plus an in-notebook
headless-browser screenshot of sc.uiWebUrl. No tunnels, no proxies, no
hard-coded localhost:4040: the UI address is the one the application printed.

Used by the S01 notebooks while the application waits in --pause (live), before
spark.stop(). Captions state what is shown and make no timing claim.

    from spark_ui_capture import rest_json, screenshot, sha256_file
"""
import hashlib
import json
import os
import urllib.request


def rest_json(ui_url, app_id, path, timeout=5.0):
    """GET <ui_url>/api/v1/applications/<app_id><path>; returns (url, raw_text, parsed)."""
    url = "%s/api/v1/applications/%s%s" % (ui_url, app_id, path)
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        raw = resp.read().decode("utf-8")
    return url, raw, json.loads(raw)


def app_id_of(ui_url, timeout=5.0):
    with urllib.request.urlopen(ui_url + "/api/v1/applications", timeout=timeout) as resp:
        apps = json.loads(resp.read().decode("utf-8"))
    return apps[0]["id"]


def sha256_file(path):
    with open(path, "rb") as fh:
        return hashlib.sha256(fh.read()).hexdigest()


def save_text(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(text)
    print("wrote %s bytes=%d sha256=%s" % (path, os.path.getsize(path), sha256_file(path)))


def screenshot(shots, width=1600, height=1100):
    """shots: list of dicts with url, path, caption and optional actions.

    Each action is ("click_text", text) / ("click_selector", css) / ("wait_selector", css)
    / ("wait_ms", n). Saves full-page PNGs and prints size and SHA-256.

    A notebook kernel (Colab, Jupyter) runs an asyncio loop in its main thread and
    Playwright's sync API refuses to start there, so the browser work runs in a
    worker thread, which has no loop; errors are re-raised in the caller.
    """
    import threading
    box = {}

    def work():
        try:
            box["done"] = _screenshot(shots, width, height)
        except BaseException as exc:  # handed back to the caller unchanged
            box["error"] = exc

    t = threading.Thread(target=work, name="b3-screenshot")
    t.start()
    t.join()
    if "error" in box:
        raise box["error"]
    return box["done"]


def _screenshot(shots, width, height):
    from playwright.sync_api import sync_playwright
    done = []
    with sync_playwright() as pw:
        browser = pw.chromium.launch(headless=True)
        page = browser.new_page(viewport={"width": width, "height": height}, device_scale_factor=2)
        for shot in shots:
            page.goto(shot["url"], wait_until="networkidle")
            for kind, arg in shot.get("actions", []):
                try:
                    if kind == "click_text":
                        page.get_by_text(arg, exact=False).first.click(timeout=5000)
                    elif kind == "click_selector":
                        page.locator(arg).first.click(timeout=5000)
                    elif kind == "wait_selector":
                        page.wait_for_selector(arg, timeout=10000)
                    elif kind == "wait_ms":
                        page.wait_for_timeout(int(arg))
                    print("action ok: %s %s" % (kind, arg))
                except Exception as exc:  # recorded; the capture note says what is missing
                    print("action FAILED: %s %s (%s)" % (kind, arg, exc.__class__.__name__))
            os.makedirs(os.path.dirname(shot["path"]), exist_ok=True)
            page.screenshot(path=shot["path"], full_page=True)
            print("screenshot %s url=%s bytes=%d sha256=%s" % (shot["path"], shot["url"],
                                                                os.path.getsize(shot["path"]),
                                                                sha256_file(shot["path"])))
            print("caption: %s" % shot["caption"])
            done.append(shot["path"])
        browser.close()
    return done
