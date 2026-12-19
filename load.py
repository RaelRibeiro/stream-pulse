import json
import math
import sqlite3
import time
from pulse import Store

with sqlite3.connect(":memory:") as db:
    store = Store(db)
    samples = []
    for batch in range(100):
        rows = [json.dumps(dict(id=str(batch*100+i), shop="east", cents=250,
                              timestamp="2026-01-01T12:00:00Z")) for i in range(100)]
        start = time.perf_counter()
        with db:
            for raw in rows:
                if store.write(raw) != "accepted" or store.write(raw) != "duplicate":
                    raise RuntimeError("Unexpected replay result")
        samples.append(round(1000*(time.perf_counter()-start), 4))
    if store.totals() != [("east","2026-01-01T12",10000,2500000)]:
        raise RuntimeError("Incorrect aggregate")
    print(json.dumps({"batch":200, "unique":10000, "duplicates":10000, "samples_ms":samples,
                      "percentiles_ms":{p:sorted(samples)[math.ceil(len(samples)*p/100)-1] for p in [50,95,99]}},indent=2))
