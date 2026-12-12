"""Build a self-contained local report using only the packaged examples or explicit input."""

from base64 import b64encode
from importlib.resources import files
from pathlib import Path

from .evidence import check, load_data
from .repair import repair, run_lab
from .workflow import canonical, require


def content(program=None):
    before = run_lab()
    patch = repair()
    after = run_lab(patch=patch)
    fresh = run_lab(patch=patch, fresh=True)
    study = load_data("bench")
    study.pop("cases")
    panels = {"before": before, "after": after, "fresh": fresh}
    if program is not None:
        result = check(program)
        panels["local"] = {"offline": result, "workflow": result.get("workflow", "local")}
    data = {"panels": panels, "study": study, "proof": load_data("profile")}
    # Escape at the HTML boundary, including strings in explicitly supplied workflows.
    payload = (
        canonical(data).replace("<", r"\u003c").replace(">", r"\u003e").replace("&", r"\u0026")
    )
    template = files("replica").joinpath("viewer.html").read_text(encoding="utf8")
    require(template.count("__REPLICA_DATA__") == 1, "invalid viewer template")
    assets = files("replica").joinpath("data")
    font = b64encode(assets.joinpath("Geist.woff2").read_bytes()).decode()
    license_text = assets.joinpath("OFL.txt").read_text(encoding="utf8").replace("*/", "* /")
    return (
        template.replace("__GEIST_FONT__", font)
        .replace("__GEIST_OFL__", license_text)
        .replace("__REPLICA_DATA__", payload)
    )


def render(path, program=None):
    html = content(program)
    with Path(path).open("x", encoding="utf8") as f:
        f.write(html)
    return {"viewer": str(path), "embedded_workflow": program is not None}
