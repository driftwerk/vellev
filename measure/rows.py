"""The row check: what a tenant holds against what was sent to it. Batches may
differ in size, so each row's batch is found by the batch's own first row and
count."""
import array, base64, bisect, math


def floats(b64):
    a = array.array("f")
    a.frombytes(base64.b64decode(b64))
    return a


def same_vector(held, sent):
    """The same bits, or the same direction where the store keeps unit length."""
    if held == sent:
        return True
    a, b = floats(held or ""), floats(sent)
    if len(a) != len(b):
        return False
    la, lb = math.sqrt(sum(x * x for x in a)), math.sqrt(sum(x * x for x in b))
    return la > 0 and lb > 0 and all(abs(x / la - y / lb) < 1e-5 for x, y in zip(a, b))


def check(name, acked, refused, unknown, held, expected, row_id):
    """(line to print, rows wrong in any way) for one tenant. acked, refused and
    unknown are [first, count] of each batch; held is every row the tenant
    holds; expected(n) is (text, vector) of row number n, row_id(n) its id."""
    spans = sorted([(first, count, kind)
                    for kind, batches in (("acked", acked), ("refused", refused), ("unknown", unknown))
                    for first, count in batches])
    starts = [first for first, _, _ in spans]

    def sent_in(n):
        at = bisect.bisect_right(starts, n) - 1
        if at < 0 or n >= spans[at][0] + spans[at][1]:
            return None
        return spans[at][2]

    total = sum(count for _, count in acked)
    unanswered = sum(count for _, count in unknown)
    seen = set()
    acked_held = unknown_held = wrong = refused_held = unsent = 0
    for row in held:
        n = int(row["id"][-12:], 16)
        was = sent_in(n)
        if was is None or row["id"] != row_id(n) or n in seen:
            unsent += 1
            continue
        seen.add(n)
        words, vector = expected(n)
        if row["properties"] != {"body": words} or not same_vector(row.get("vector_base64"), vector):
            wrong += 1
        acked_held += was == "acked"
        unknown_held += was == "unknown"
        refused_held += was == "refused"
    missing = total - acked_held
    line = (f"{name}: acked {total} held {len(seen) + unsent} missing {missing} wrong {wrong} "
            f"refused_yet_held {refused_held} never_sent_yet_held {unsent} "
            f"unanswered {unanswered} of which held {unknown_held}")
    return line, missing + wrong + refused_held + unsent
