"""Record the public API responses for the offline walkthrough."""
import json
from lab import attempt, call, name, plan, require

p = "/runs/" + name("walk")
a = attempt("lead", 1, 31)
b = attempt("research", 2, 19)
c = attempt("tests", 1, 12)
older = attempt("research", 1, 7, "FAILED")
steps = []
tree = plan("lead", "research", "tests")
steps.append(dict(request=tree, state=call("PUT", p, tree)))
for group in [a, b[::-1], [b[1]], c[:2], older, [c[2]]]:
    steps.append(dict(request=group, state=call("POST", p+"/events", group)))
steps.append(dict(request=None, state=call("POST", p+"/replay")))
require(steps[-1]["state"] == steps[-2]["state"], "replay mismatch")
print(json.dumps(steps, indent=2))
