from judge import judge

def life(times, ran, died):
    return {"rows": [(t, 500, {"a": 1}) for t in times], "ran": ran, "died": died}

def seconds(a, b):
    return [x / 2 for x in range(int(a * 2), int(b * 2) + 1)]

# Killed, restarted, survived: what stage 1 called void.
why, notes = judge([life(seconds(0, 145.5), 146.2, True), life(seconds(0, 80), 80.2, False)], [])
assert why is None, why
assert len(notes) == 1 and "0.70s" in notes[0], notes
# Blind for the last 60 s before the kill: kept, and said.
why, notes = judge([life(seconds(0, 40), 100, True)], [])
assert why is None and "60.00s" in notes[0], (why, notes)
# A hole while the node ran, in either life, voids.
assert "life 1" in judge([life(seconds(0, 10) + seconds(40, 90), 90, True)], [])[0]
assert "life 2" in judge([life(seconds(0, 90), 90, True), life(seconds(0, 5), 80, False)], [])[0]
# Killed again before a sample was taken: noted, not void.
why, notes = judge([life(seconds(0, 90), 90, True), life([], 0.1, True)], [])
assert why is None and len(notes) == 2, (why, notes)
assert judge([], [])[0] and judge([life(seconds(0, 9), 9, False)], ["boom"])[0]
print("judge ok")
