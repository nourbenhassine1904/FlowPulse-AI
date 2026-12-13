"""Preuve de consommation et dernier déclenchement du watermark."""


def drained(progress, expected):
    if expected <= 0:
        return False
    for name in ("fixed", "sliding"):
        batches = {p["batchId"]:p["numInputRows"] for p in progress if p["name"] == name}
        if (not batches or max(batches) != len(batches)-1 or
                sum(batches.values()) != expected or batches[max(batches)] != 0):
            return False
    return True
