import hashlib
import re
import unittest

from src.utils.lineage import (
    make_web_occurrence_key,
    mobile_batch_id,
    mobile_occurrence_key,
    pos_batch_id,
    pos_occurrence_key,
    web_batch_id,
    web_occurrence_key,
)


def _baseline_web_occurrence_key(file_sha256: str, ordinal: int) -> str:
    if not re.fullmatch(r"[0-9a-f]{64}", file_sha256):
        raise ValueError("Invalid source SHA-256")
    if type(ordinal) is not int or ordinal < 1:
        raise ValueError("Invalid record ordinal")
    return hashlib.sha256(f"web:{file_sha256}:{ordinal}".encode("utf-8")).hexdigest()


class TestLineage(unittest.TestCase):

    def test_deterministic_key(self):
        checksum = "a" * 64

        self.assertEqual(
            web_occurrence_key(checksum, 1),
            web_occurrence_key(checksum, 1)
        )

    def test_distinct_records(self):
        self.assertNotEqual(
            web_occurrence_key("a" * 64, 1),
            web_occurrence_key("a" * 64, 2)
        )

    def test_distinct_files(self):
        self.assertNotEqual(
            web_occurrence_key("a" * 64, 1),
            web_occurrence_key("b" * 64, 1)
        )

    def test_invalid_inputs(self):
        with self.assertRaises(ValueError):
            web_occurrence_key("invalid", 1)

        with self.assertRaises(ValueError):
            web_occurrence_key("a" * 64, 0)

    def test_sha256_contract_and_equivalence_edges(self):
        valid_sha = "0123456789abcdef" * 4
        self.assertEqual(
            web_occurrence_key(valid_sha, 42),
            _baseline_web_occurrence_key(valid_sha, 42),
        )
        bad_hashes = [
            "a" * 63,
            "a" * 65,
            "A" * 64,
            "g" * 64,
            ("a" * 64) + "\n",
            " " + ("a" * 63),
            "\u0430" * 64,  # Cyrillic 'а' homoglyph
        ]
        for bad_sha in bad_hashes:
            with self.subTest(bad_sha=repr(bad_sha)):
                for fn in (web_occurrence_key, pos_occurrence_key, mobile_occurrence_key):
                    with self.assertRaises(ValueError):
                        fn(bad_sha, 1)
                for batch_fn in (web_batch_id, pos_batch_id, mobile_batch_id):
                    with self.assertRaises(ValueError):
                        batch_fn(bad_sha, 1, 1, "1.0")
                with self.assertRaises(ValueError):
                    _baseline_web_occurrence_key(bad_sha, 1)

        for bad_version in ("", "1", "1.0\n", "v1.0"):
            with self.subTest(bad_version=repr(bad_version)):
                for batch_fn in (web_batch_id, pos_batch_id, mobile_batch_id):
                    with self.assertRaises(ValueError):
                        batch_fn(valid_sha, 1, 1, bad_version)

    def test_make_web_occurrence_key_equivalence_and_boundaries(self):
        sha_one = "0123456789abcdef" * 4
        sha_two = "fedcba9876543210" * 4
        compute_one = make_web_occurrence_key(sha_one)
        compute_two = make_web_occurrence_key(sha_two)

        boundary_ordinals = (1, 9, 10, 99999, 100000, 100001, 10**12, 10**19 + 7)
        for ordinal in boundary_ordinals:
            with self.subTest(ordinal=ordinal):
                expected_one = _baseline_web_occurrence_key(sha_one, ordinal)
                expected_two = _baseline_web_occurrence_key(sha_two, ordinal)
                self.assertEqual(compute_one(ordinal), expected_one)
                self.assertEqual(compute_one(ordinal), web_occurrence_key(sha_one, ordinal))
                self.assertEqual(compute_two(ordinal), expected_two)
                self.assertEqual(compute_two(ordinal), web_occurrence_key(sha_two, ordinal))
                self.assertNotEqual(compute_one(ordinal), compute_two(ordinal))

        # Re-query ordinal 1 after calling compute_two to ensure no shared mutable state.
        self.assertEqual(compute_one(1), _baseline_web_occurrence_key(sha_one, 1))

    def test_make_web_occurrence_key_rejects_invalid_checksum_and_ordinals(self):
        for bad_sha in ("", "invalid", "A" * 64, "a" * 63, ("a" * 64) + "\n"):
            with self.subTest(bad_sha=repr(bad_sha)):
                with self.assertRaisesRegex(ValueError, "Invalid source SHA-256"):
                    make_web_occurrence_key(bad_sha)

        compute = make_web_occurrence_key("a" * 64)
        for bad_ordinal in (0, -1, True, False, "1", 1.5, None):
            with self.subTest(bad_ordinal=repr(bad_ordinal)):
                with self.assertRaisesRegex(ValueError, "Invalid record ordinal"):
                    compute(bad_ordinal)


if __name__ == "__main__":
    unittest.main()