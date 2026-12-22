#!/usr/bin/env python3
"""The rules own.py keeps: written first, on a callgrind file made by hand."""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from own import own_and_rest

OUT = """version: 1
creator: callgrind-3.22.0
cmd: /x/bench case
events: Ir
ob=(1) /x/target/release/deps/bench-abc
fl=(1) src.rs
fn=(1) search
10 100
+2 50
cob=(2) /lib/libc.so.6
cfn=(2) memcpy
calls=3 0
+1 9999
ob=(2) /lib/libc.so.6
fl=(2) string.S
fn=(2) memcpy
5 40
ob=(1)
fn=(3) rank
7 25
"""


def check(want, got, what):
    if want != got:
        print(f"{what}: expected {want}, got {got}", file=sys.stderr)
        sys.exit(1)


own, rest = own_and_rest(OUT.splitlines(), "deps/bench-")
check(175, own, "the bench's own self cost (100 + 50 + 25), the call's inclusive 9999 skipped")
check(40, rest, "libc's self cost")
own, rest = own_and_rest(OUT.splitlines(), "no-such-object")
check(0, own, "an object that is not there")
check(215, rest, "everything else when nothing matches")
