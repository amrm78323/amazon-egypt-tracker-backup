# Shadow isolation test (manager msg 5142), standalone (no monitor_scan
# import): fetch_one returns a tuple, shadow unpacks [1], errors caught.
def fetch_ok(a):
    return (a, {"status": "priced", "price": 3645.0, "detail": None})

def fetch_boom(a):
    raise RuntimeError("boom")

def shadow_read(fetch, asin):
    try:
        got = fetch(asin)[1]
        return {"status": got["status"], "price": got.get("price")}
    except Exception as e:
        return {"status": "error", "detail": f"{type(e).__name__}: {e}"}

assert shadow_read(fetch_ok, "B000OCQ17K") == {"status": "priced", "price": 3645.0}
assert shadow_read(fetch_boom, "X")["status"] == "error"
print("shadow isolation test OK")
