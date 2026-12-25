"""Build a self-contained read-only console using the bundled sample receipts."""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
STATIC = ROOT / "src/main/resources/static"


def build():
    archive = dict(data=json.loads((STATIC / "sample.json").read_text()),
                   plan=(STATIC / "retry.canonical.json").read_text(),
                   restore=(STATIC / "restore.jsonl").read_text())
    payload = json.dumps(archive).replace("</", "<\\/")
    html = (STATIC / "index.html").read_text()
    assets = '<link rel="stylesheet" href="/console.css"><script defer src="/console.js"></script>'
    assert html.count(assets) == 1
    html = html.replace(assets, "<style>" + (STATIC / "console.css").read_text() + "</style>")
    script = (STATIC / "console.js").read_text()
    return html.replace("</body>", f"<script>window.agentDeskArchive={payload};</script><script>{script}</script></body>")


if __name__ == "__main__":
    (ROOT / "evidence/AgentDesk-Preview.html").write_text(build())
