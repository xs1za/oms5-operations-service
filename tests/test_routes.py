import unittest

from fastapi.routing import APIRoute


class RouteContractTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from app import main as api

        cls.api = api
        cls.routes = {
            route.path: route
            for route in api.app.routes
            if isinstance(route, APIRoute)
        }

    def test_internal_performer_handlers_use_internal_paths(self):
        self.assertIn("/internal/performers/sync", self.routes)
        self.assertIn("/internal/performers/by-person/{person_id}", self.routes)
        self.assertNotIn("/performers/sync", self.routes)
        self.assertNotIn("/performers/by-person/{person_id}", self.routes)

    def test_public_performer_read_requires_user_and_service_token(self):
        dependencies = [
            dependency.call
            for dependency in self.routes["/performers/{performer_id}"].dependant.dependencies
        ]
        self.assertIn(self.api.require_service_token, dependencies)
        self.assertIn(self.api.require_principal, dependencies)

    def test_internal_performer_read_requires_only_service_token(self):
        dependencies = [
            dependency.call
            for dependency in self.routes["/internal/performers/by-person/{person_id}"].dependant.dependencies
        ]
        self.assertIn(self.api.require_service_token, dependencies)
        self.assertNotIn(self.api.require_principal, dependencies)


if __name__ == "__main__":
    unittest.main()
