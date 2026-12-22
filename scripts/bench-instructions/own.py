#!/usr/bin/env python3
"""The instructions a callgrind run spent in one object's own code.

    own.py CALLGRIND_OUT OBJECT_SUBSTRING

Prints two integers, `own libc`: the self cost of every function in an
object whose path contains OBJECT_SUBSTRING (the bench binary: the code
under test, and the generic std code compiled into it), and the self cost
of all the rest (libc's memcpy and malloc, the dynamic loader). Only the
first is gated. The second is not deterministic: how many instructions
memcpy and malloc take depends on where a buffer happens to lie, so two
runs of one commit differ in it, by up to a per cent of a search.

A call's cost is written after its `calls=` line and is the callee's
inclusive cost, already counted as the callee's own, so it is skipped.
"""
import re
import sys

COST = re.compile(r"^[+\-*]?\d*\s+(\d+)\s*$|^[+\-*]\d*\s+(\d+)\s*$")
NAMED = re.compile(r"^(c?ob)=\((\d+)\)(?:\s+(.*))?$")


def own_and_rest(lines, wanted):
    objects = {}
    current = None
    own = rest = 0
    after_calls = False
    for line in lines:
        line = line.rstrip("\n")
        named = NAMED.match(line)
        if named:
            kind, ident, name = named.groups()
            if name is not None:
                objects[ident] = name
            if kind == "ob":
                current = objects.get(ident, "")
            continue
        if line.startswith("calls="):
            after_calls = True
            continue
        if line[:1] in "+-*0123456789" and line:
            if after_calls:
                after_calls = False
                continue
            fields = line.split()
            if len(fields) >= 2 and fields[-1].isdigit():
                cost = int(fields[-1])
                if current is not None and wanted in current:
                    own += cost
                else:
                    rest += cost
    return own, rest


if __name__ == "__main__":
    with open(sys.argv[1]) as handle:
        own, rest = own_and_rest(handle, sys.argv[2])
    print(own, rest)
