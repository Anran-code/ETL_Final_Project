"""Extend the artificial SNAP fixture with a recurring mean and an exact cutoff."""
import sys
from pathlib import Path


def score_fixture(original):
    # Existing m1 has scores 5 and 3 across two versions. Existing m2 has 4.
    # Totals become 33/7 and 21/7, so only m1 qualifies for Q09 (mean > 3).
    yield original.rstrip()
    for asin, scores in (("B000000001", [5] * 5), ("B000000004", [2, 3, 3, 3, 3, 3])):
        for i, score in enumerate(scores):
            user = f"fixture-{asin}-{i}"
            yield (f"product/productId: {asin}\nreview/userId: {user}\nreview/profileName: {user}\n"
                   f"review/helpfulness: 0/0\nreview/score: {score}.0\nreview/time: 1609459200\n"
                   "review/summary: Artificial\nreview/text: Artificial score boundary fixture.")


if __name__ == "__main__":
    print("\n\n".join(score_fixture(Path(sys.argv[1]).read_text(encoding="utf-8"))))
