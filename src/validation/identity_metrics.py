"""Cross-source pairwise identity metrics, independent of the matching rules."""
from collections import Counter, defaultdict
from itertools import combinations

SOURCES = ("crm", "web", "pos", "mobile")
SOURCE_PAIRS = tuple(combinations(SOURCES, 2))


def _pairs(groups):
    result = Counter()
    for counts in groups.values():
        for left, right in SOURCE_PAIRS:
            result[(left, right)] += counts[left] * counts[right]
    return result


def _metrics(tp, predicted, actual):
    return {
        "tp": tp, "fp": predicted - tp, "fn": actual - tp,
        "predicted_pairs": predicted, "truth_pairs": actual,
        "precision": tp / predicted if predicted else None,
        "recall": tp / actual if actual else None,
    }


def score_identity_pairs(truth, predictions):
    """Score one population at one effective time and knowledge cutoff.

    Keys are (source, canonical source ID). Truth values are independent
    entity labels, not evidence tokens. Every population member must have
    an explicit prediction; None denotes abstention. Standalone prediction
    labels are distinct for each identity. Count all cross-source pairs
    implied by clusters, including indirect POS/mobile/web links.
    """
    if not truth or set(truth) != set(predictions):
        raise ValueError("Truth and prediction populations must match and be nonempty")
    actual_groups = defaultdict(Counter)
    predicted_groups = defaultdict(Counter)
    intersections = defaultdict(Counter)
    for key, entity in truth.items():
        if (not isinstance(key, tuple) or len(key) != 2
                or key[0] not in SOURCES or not isinstance(key[1], str)
                or not key[1].strip()):
            raise ValueError("Invalid source identity")
        if not isinstance(entity, str) or not entity.strip():
            raise ValueError("Missing ground-truth label")
        group = predictions[key]
        if group is not None and (not isinstance(group, str) or not group.strip()):
            raise ValueError("Invalid predicted label")
        actual_groups[entity][key[0]] += 1
        if group is not None:
            predicted_groups[group][key[0]] += 1
            intersections[(entity, group)][key[0]] += 1

    actual, predicted, correct = map(_pairs, (actual_groups, predicted_groups, intersections))
    result = _metrics(sum(correct.values()), sum(predicted.values()), sum(actual.values()))
    linked = sum(sum(c.values()) for c in predicted_groups.values() if len(c) > 1)
    result.update({
        "identities": len(truth),
        "linked_identities": linked,
        "unresolved_identities": len(truth) - linked,
        "coverage": linked / len(truth),
        "by_source_pair": {
            f"{a}:{b}": _metrics(correct[(a, b)], predicted[(a, b)], actual[(a, b)])
            for a, b in SOURCE_PAIRS
        },
        "passes_thresholds": bool(
            result["predicted_pairs"] and result["truth_pairs"]
            and 100 * result["tp"] >= 98 * result["predicted_pairs"]
            and 100 * result["tp"] >= 90 * result["truth_pairs"]
        ),
    })
    return result
