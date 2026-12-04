import unittest

from fastapi import HTTPException
from pydantic import ValidationError

from app import main as api


BASE_PAYLOAD = {
    "display_name": "Contract Performer",
    "source_version": 1,
}


class PerformerSyncContractTest(unittest.TestCase):
    def test_person_id_is_required(self):
        with self.assertRaises(ValidationError) as context:
            api.PerformerSync.model_validate(BASE_PAYLOAD)
        errors = context.exception.errors()
        self.assertEqual(errors[0]["loc"], ("person_id",))
        self.assertEqual(errors[0]["type"], "missing")

    def test_legacy_employee_id_without_person_id_is_rejected(self):
        with self.assertRaises(ValidationError) as context:
            api.PerformerSync.model_validate({**BASE_PAYLOAD, "employee_id": "42"})
        self.assertIn("person_id", str(context.exception))

    def test_explicit_null_person_id_reports_required(self):
        with self.assertRaises(ValidationError) as context:
            api.PerformerSync.model_validate({**BASE_PAYLOAD, "person_id": None})
        self.assertIn("person_id is required", str(context.exception))

    def test_legacy_employee_id_is_ignored_when_person_id_is_present(self):
        payload = api.PerformerSync.model_validate(
            {**BASE_PAYLOAD, "person_id": "42", "employee_id": "999"}
        )
        self.assertNotIn("employee_id", api.PerformerSync.model_fields)
        self.assertNotIn("employee_id", payload.model_dump())
        self.assertEqual(api.resolve_performer_person_id(payload), 42)

    def test_integer_person_id_is_normalized_to_decimal_string(self):
        payload = api.PerformerSync.model_validate({**BASE_PAYLOAD, "person_id": 42})
        self.assertEqual(payload.person_id, "42")

    def test_float_and_bool_person_id_are_rejected(self):
        for value in (42.0, True):
            with self.subTest(value=value):
                with self.assertRaises(ValidationError):
                    api.PerformerSync.model_validate({**BASE_PAYLOAD, "person_id": value})

    def test_non_numeric_person_id_is_rejected(self):
        payload = api.PerformerSync.model_validate({**BASE_PAYLOAD, "person_id": "12a"})
        with self.assertRaises(HTTPException) as context:
            api.resolve_performer_person_id(payload)
        self.assertEqual(context.exception.status_code, 422)
        self.assertEqual(context.exception.detail["code"], "validation_error")
        self.assertEqual(
            context.exception.detail["message"], "person_id must be a decimal BIGINT string"
        )

    def test_non_positive_person_id_is_rejected(self):
        for value in ("0", "-5"):
            with self.subTest(value=value):
                payload = api.PerformerSync.model_validate({**BASE_PAYLOAD, "person_id": value})
                with self.assertRaises(HTTPException) as context:
                    api.resolve_performer_person_id(payload)
                self.assertEqual(context.exception.status_code, 422)
                self.assertEqual(context.exception.detail["code"], "validation_error")
                self.assertEqual(context.exception.detail["message"], "person_id must be positive")

    def test_resolver_returns_person_id_without_conflict_branch(self):
        payload = api.PerformerSync.model_validate(
            {**BASE_PAYLOAD, "person_id": "7", "employee_id": "5"}
        )
        self.assertEqual(api.resolve_performer_person_id(payload), 7)


if __name__ == "__main__":
    unittest.main()
