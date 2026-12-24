"""Temporary (VEL-71): put a delay where a suspected race lies."""
import sys


def put(path, anchor, text, after=False):
    source = open(path).read()
    assert source.count(anchor) == 1, (path, anchor, source.count(anchor))
    new = anchor + text if after else text + anchor
    open(path, "w").write(source.replace(anchor, new))


case = sys.argv[1]
if case == "warm":
    put(
        "crates/vellev-node/src/warm.rs",
        "let file = match std::fs::File::open(&path) {",
        "std::thread::sleep(std::time::Duration::from_millis(500));\n        ",
    )
elif case == "warm-open":
    put(
        "crates/vellev-node/src/reading.rs",
        "let follower = Follower::open_through(",
        "tokio::time::sleep(std::time::Duration::from_millis(300)).await;\n        ",
    )
elif case == "embed":
    api = "crates/vellev/tests/api.rs"
    # The other test embeds while the first is between its two looks.
    put(
        api,
        "async fn a_read_turned_away_after_something_costly_was_done_for_it_stays_counted() {\n",
        "    tokio::time::sleep(std::time::Duration::from_secs(5)).await;\n",
        after=True,
    )
    put(
        api,
        'let words_only = json!({ "text": "never embedded"',
        "tokio::time::sleep(std::time::Duration::from_secs(15)).await;\n    ",
    )
elif case == "turn-not-taken":
    put(
        "crates/vellev-storage/src/partition.rs",
        "let loading = disk.loading().await.map_err(unreached)?;",
        "tokio::time::sleep(std::time::Duration::from_secs(1)).await;\n                ",
    )
elif case == "thread-not-at-open":
    put(
        "crates/vellev-storage/src/partition.rs",
        "let _loading = loading;\n",
        "                    std::thread::sleep(std::time::Duration::from_secs(1));\n",
        after=True,
    )
else:
    sys.exit("unknown case " + case)
