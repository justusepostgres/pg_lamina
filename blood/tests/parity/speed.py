"""Time of every query in two result files: speed.py RUST BLOOD"""
import sys


def load(path):
    return [int(line.split("\t", 2)[1]) / 1000 for line in open(path, errors="replace")]


rust, blood = load(sys.argv[1]), load(sys.argv[2])
cells = [f"Q{i:<2} {r:8.1f} {b:8.1f} {'slower' if b > 1.2 * r + 1 else '':6}" for i, (r, b) in enumerate(zip(rust, blood))]
half = (len(cells) + 1) // 2
print("query, Rust and Blood in ms")
for i in range(half):
    print(cells[i], "  ", cells[i + half] if i + half < len(cells) else "")
print(f"Rust {sum(rust) / 1000:.2f} s, Blood {sum(blood) / 1000:.2f} s")
