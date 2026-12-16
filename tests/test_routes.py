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

    def test_catalog_routes_order_and_methods(self):
        route_ids = [
            (route.path, method)
            for route in self.api.app.routes
            if isinstance(route, APIRoute)
            for method in route.methods
        ]
        self.assertIn(("/shifts/available", "GET"), route_ids)
        self.assertIn(("/shifts/{shift_id}", "GET"), route_ids)
        self.assertIn(("/shifts/{shift_id}", "PATCH"), route_ids)
        self.assertLess(
            route_ids.index(("/shifts/available", "GET")),
            route_ids.index(("/shifts/{shift_id}", "GET")),
        )
        self.assertIn("/operations/rate-cards", self.routes)
        self.assertIn("/operations/rate-cards/{card_id}", self.routes)
        self.assertIn("/operations/rate-cards/{card_id}/lines", self.routes)
        self.assertIn("/operations/settings", self.routes)

    def test_catalog_routes_require_user_jwt(self):
        for path in ("/shifts/available", "/shifts/{shift_id}"):
            dependencies = [
                dependency.call
                for dependency in self.routes[path].dependant.dependencies
            ]
            self.assertIn(self.api.require_principal, dependencies)
            self.assertNotIn(self.api.require_service_token, dependencies)


if __name__ == "__main__":
    unittest.main()
