import sys

PATH = "crates/vellev-storage/src/partition.rs"
TURN = "                let loading = disk.loading().await.map_err(unreached)?;\n"
MAP = "                    let column = Column::map(&name, &path);\n"
KEPT = "                    let _loading = loading;\n"
READ = "                let read = disk.run_while_it_gets_on(SUMMED_AT_ONCE, move |progress| {\n"

# Each edit: the text to find, once, and what takes its place.
CHANGES = {
    # The load is late to take the turn.
    "before-turn": [(TURN, "                tokio::time::sleep(Duration::from_millis(500)).await;\n" + TURN)],
    # Its thread is late to open the file.
    "before-open": [(MAP, "                    std::thread::sleep(Duration::from_secs(1));\n" + MAP)],
    # A fault in the product: the turn goes with whoever waits, not with the thread.
    "turn-with-waiter": [(KEPT, ""), (READ, "                let _held = loading;\n" + READ)],
}

text = open(PATH).read()
for find, put in CHANGES[sys.argv[1]]:
    assert text.count(find) == 1, find
    text = text.replace(find, put)
open(PATH, "w").write(text)
