import unittest
from datetime import datetime, timezone


class EligibilityUnitTest(unittest.TestCase):
    def setUp(self):
        from app.eligibility import evaluate_performer_eligibility, medical_book_rank

        self.evaluate = evaluate_performer_eligibility
        self.rank = medical_book_rank
        self.now = datetime.now(timezone.utc)
        self.performer = {
            "status": "active",
            "display_name": "Performer",
            "engagement_type": "self_employed",
            "engagement_type_validation_status": "verified",
            "medical_book_status": "food",
            "documents_status": "verified",
            "booking_blocked": False,
            "block_reason": None,
            "merged_into_performer_id": None,
        }
        self.shift = {
            "required_engagement_type": "self_employed",
            "required_medical_book_status": "non_food",
        }

    def test_ready_performer_is_eligible(self):
        result = self.evaluate(self.performer, self.shift, self.now)
        self.assertEqual(result, {"can_book": True, "reasons": []})

    def test_missing_profile_is_incomplete(self):
        result = self.evaluate(None, self.shift, self.now)
        self.assertEqual(result, {"can_book": False, "reasons": ["profile_incomplete"]})

    def test_inactive_profile_is_incomplete_and_account_blocked(self):
        performer = {**self.performer, "status": "inactive"}
        result = self.evaluate(performer, self.shift, self.now)
        self.assertIn("profile_incomplete", result["reasons"])
        self.assertIn("account_blocked", result["reasons"])
        self.assertFalse(result["can_book"])

    def test_documents_statuses(self):
        for status_value, expected in (
            ("none", "documents_pending"),
            ("pending", "documents_pending"),
            ("rejected", "documents_rejected"),
            ("verified", None),
        ):
            with self.subTest(status=status_value):
                result = self.evaluate({**self.performer, "documents_status": status_value}, self.shift, self.now)
                self.assertEqual(result["reasons"], [expected] if expected else [])

    def test_null_documents_status_is_legacy_compatible(self):
        result = self.evaluate({**self.performer, "documents_status": None}, self.shift, self.now)
        self.assertEqual(result, {"can_book": True, "reasons": []})

    def test_engagement_type_verification_and_mismatch(self):
        pending = self.evaluate(
            {**self.performer, "engagement_type_validation_status": "pending"}, self.shift, self.now
        )
        self.assertEqual(pending["reasons"], ["engagement_type_not_verified"])
        mismatch = self.evaluate(
            {**self.performer, "engagement_type": "gph"}, self.shift, self.now
        )
        self.assertEqual(mismatch["reasons"], ["engagement_type_not_verified"])

    def test_medical_book_rank_rules(self):
        self.assertEqual(self.rank("none"), 0)
        self.assertEqual(self.rank("non_food"), 1)
        self.assertEqual(self.rank("food"), 2)
        missing = self.evaluate({**self.performer, "medical_book_status": "non_food"}, {
            "required_engagement_type": None,
            "required_medical_book_status": "food",
        }, self.now)
        self.assertEqual(missing["reasons"], ["medical_book_missing"])
        no_requirement = self.evaluate({**self.performer, "medical_book_status": "none"}, {
            "required_engagement_type": None,
            "required_medical_book_status": None,
        }, self.now)
        self.assertTrue(no_requirement["can_book"])

    def test_blocked_performer_reasons(self):
        rating_blocked = self.evaluate(
            {**self.performer, "booking_blocked": True, "block_reason": "rating_zero"}, self.shift, self.now
        )
        self.assertEqual(rating_blocked["reasons"], ["rating_blocked"])
        account_blocked = self.evaluate(
            {**self.performer, "booking_blocked": False, "block_reason": "manual"}, self.shift, self.now
        )
        self.assertEqual(account_blocked["reasons"], ["account_blocked"])

    def test_multiple_reasons_are_combined(self):
        result = self.evaluate(
            {
                **self.performer,
                "documents_status": "rejected",
                "engagement_type_validation_status": "pending",
                "medical_book_status": "none",
                "booking_blocked": True,
            },
            {"required_engagement_type": "gph", "required_medical_book_status": "food"},
            self.now,
        )
        self.assertFalse(result["can_book"])
        self.assertEqual(
            result["reasons"],
            [
                "documents_rejected",
                "engagement_type_not_verified",
                "medical_book_missing",
                "rating_blocked",
            ],
        )


if __name__ == "__main__":
    unittest.main()
