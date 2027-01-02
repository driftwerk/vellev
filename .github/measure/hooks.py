"""Scratch: the notes in state.rs, put into whichever side's copy is built."""

import pathlib

path = pathlib.Path("crates/vellev-storage/src/state.rs")
source = path.read_text()


def after(anchor, add, which=0, of=1):
    global source
    assert source.count(anchor) == of, (anchor, source.count(anchor))
    at = -1
    for _ in range(which + 1):
        at = source.index(anchor, at + 1)
    at += len(anchor)
    source = source[:at] + add + source[at:]


after(
    "    pub(crate) fn peak(&self) -> usize {\n",
    '        crate::probe::note(|| format!("{self:?}"));\n',
)
after(
    "            besides += index.rows.running_bytes() as f64 * share;\n",
    """            crate::probe::note(|| {
                format!(
                    "flush-filter share={share} counted={} actual={}",
                    index.rows.running_bytes(),
                    index.rows.resident()
                )
            });
""",
)
# The flush's, then the merge's.
text = "        reckoning.indexed = besides + text;\n"
for which, who in ((1, "merge"), (0, "flush")):
    after(
        "            .map(|field| field.dictionary() + field.postings)\n            .sum();\n",
        f"""        crate::probe::note(|| {{
            format!(
                "{who}-terms filters-and-codes={{besides}} dictionary={{}} postings={{}}",
                fields.iter().map(RunField::dictionary).sum::<f64>(),
                fields.iter().map(|field| field.postings).sum::<f64>()
            )
        }});
""",
        which,
        2,
    )
path.write_text(source)
