"""Default type per tag, on an explicitly disposable local *_test PostgreSQL DB."""

import os
import unittest
from unittest.mock import patch

import psycopg2.extensions
from fastapi.testclient import TestClient
from test_tag_model import app


TEST_DSN = os.getenv("SPENDING_TEST_DATABASE_URL", "")


@unittest.skipUnless(TEST_DSN, "Set SPENDING_TEST_DATABASE_URL to a disposable local test DB")
class TagDefaultTypeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        config = psycopg2.extensions.parse_dsn(TEST_DSN)
        host = config.get("host", "")
        if not config.get("dbname", "").endswith("_test") or not (
            host in ("localhost", "127.0.0.1") or host.startswith("/tmp/")
        ):
            raise RuntimeError("Integration tests require an explicitly named local _test database")
        cls.patches = [patch.object(app, "DATABASE_URL", TEST_DSN),
                       patch.object(app, "_pool", None), patch.object(app, "LOCAL_DEV", False)]
        for item in cls.patches:
            item.start()
        app.init_db()
        cls.client = TestClient(app.app)

    @classmethod
    def tearDownClass(cls):
        cls.client.close()
        app.app.dependency_overrides.clear()
        if app._pool:
            app._pool.closeall()
        for item in reversed(cls.patches):
            item.stop()

    def setUp(self):
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute("TRUNCATE users, upload_jobs RESTART IDENTITY CASCADE")
                cur.execute("INSERT INTO users(email,name) VALUES('tags@example.test','Owner'),"
                            "('other@example.test','Other') RETURNING id")
                self.uid, self.other_uid = [item[0] for item in cur.fetchall()]
                cur.execute("""INSERT INTO tags(user_id,name,excluded_from_spending) VALUES
                               (%s,'Groceries',FALSE),(%s,'Salary',FALSE),(%s,'Transfers',TRUE),
                               (%s,'Card payment',TRUE),(%s,'Groceries',FALSE) RETURNING id""",
                            (self.uid,) * 4 + (self.other_uid,))
                (self.groceries, self.salary, self.transfers,
                 self.payment, self.other_groceries) = [item[0] for item in cur.fetchall()]
        self.user = {"id": self.uid, "role": "owner", "is_owner": True, "email": "tags@example.test"}
        app.app.dependency_overrides[app.get_current_user] = lambda: self.user

    def insert(self, amount, tag, *, kind=None, owner=None):
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute("""INSERT INTO transactions(user_id,date,description,amount,source,
                               dedup_key,primary_tag_id,transaction_type)
                               VALUES(%s,'2026-11-02','SYNTHETIC',%s,'Example',%s,%s,%s) RETURNING id""",
                            (owner or self.uid, amount, f"k-{amount}-{tag}-{kind}-{owner}", tag, kind))
                return cur.fetchone()[0]

    def row(self, tx_id):
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT transaction_type, type_source, type_revision FROM transactions WHERE id=%s",
                            (tx_id,))
                return cur.fetchone()

    def set_default(self, name, kind):
        response = self.client.patch("/api/tags/default-type", json={"name": name, "default_type": kind})
        self.assertEqual(response.status_code, 200, response.text)
        return response.json()

    def test_default_backfills_existing_rows_and_keeps_hand_typed_ones(self):
        charge = self.insert(40, self.groceries)
        credit = self.insert(-12, self.groceries)
        by_hand = self.insert(25, self.groceries, kind="transfer")
        foreign = self.insert(30, self.other_groceries, owner=self.other_uid)
        self.assertEqual(self.row(charge), (None, None, 0))
        self.assertEqual(self.row(by_hand)[:2], ("transfer", "manual"))

        result = self.set_default("Groceries", "expense")
        self.assertEqual((result["updated"], result["kept_manual"]), (2, 1))
        self.assertEqual(self.row(charge), ("expense", "tag", 1))
        self.assertEqual(self.row(credit)[:2], ("refund", "tag"))
        self.assertEqual(self.row(by_hand)[:2], ("transfer", "manual"))
        self.assertEqual(self.row(foreign), (None, None, 0))
        tags = {t["name"]: t["default_type"] for t in self.client.get("/api/tags").json()["tags"]}
        self.assertEqual(tags["Groceries"], "expense")

        # New rows pick the default up as they arrive.
        self.assertEqual(self.row(self.insert(9, self.groceries))[:2], ("expense", "tag"))
        # Changing or clearing the default follows through; hand-typed rows stay.
        self.set_default("Groceries", "transfer")
        self.assertEqual(self.row(credit)[:2], ("transfer", "tag"))
        self.set_default("Groceries", None)
        self.assertEqual(self.row(charge)[:2], (None, None))
        self.assertEqual(self.row(by_hand)[:2], ("transfer", "manual"))

    def test_rows_follow_their_tag_and_amount(self):
        self.set_default("Groceries", "expense")
        self.set_default("Salary", "income")
        tx = self.insert(50, self.groceries)
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute("UPDATE transactions SET primary_tag_id=%s WHERE id=%s", (self.salary, tx))
        self.assertEqual(self.row(tx)[:2], ("income", "tag"))
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute("UPDATE transactions SET primary_tag_id=%s, amount=-50 WHERE id=%s",
                            (self.groceries, tx))
        self.assertEqual(self.row(tx)[:2], ("refund", "tag"))
        self.client.delete("/api/tags?name=Groceries")
        self.assertEqual(self.row(tx)[:2], (None, None))

    def test_hand_typing_wins_and_clearing_returns_to_the_tag(self):
        self.set_default("Groceries", "expense")
        tx = self.insert(20, self.groceries)
        revision = self.row(tx)[2]
        put = self.client.put(f"/api/transactions/{tx}/type",
                              json={"transaction_type": "transfer", "expected_revision": revision})
        self.assertEqual(put.status_code, 200, put.text)
        self.assertEqual((put.json()["transaction_type"], put.json()["type_source"]), ("transfer", "manual"))
        self.set_default("Groceries", "refund")
        self.assertEqual(self.row(tx)[:2], ("transfer", "manual"))
        cleared = self.client.put(f"/api/transactions/{tx}/type",
                                  json={"transaction_type": None, "expected_revision": put.json()["type_revision"]})
        self.assertEqual((cleared.json()["transaction_type"], cleared.json()["type_source"]), ("refund", "tag"))
        listed = self.client.get("/api/transactions").json()["transactions"]
        self.assertEqual(next(t for t in listed if t["id"] == tx)["type_source"], "tag")

    def test_permissions_and_validation(self):
        self.assertEqual(self.client.patch("/api/tags/default-type",
                                           json={"name": "Groceries", "default_type": "fee"}).status_code, 422)
        self.assertEqual(self.client.patch("/api/tags/default-type",
                                           json={"name": "Missing", "default_type": "expense"}).status_code, 404)
        self.user["role"] = "read"
        self.assertEqual(self.client.patch("/api/tags/default-type",
                                           json={"name": "Groceries", "default_type": "expense"}).status_code, 403)

    def test_upgrade_seed_guesses_defaults_and_backfills(self):
        charge = self.insert(40, self.groceries)
        pay = self.insert(-3000, self.salary)
        move = self.insert(500, self.transfers)
        card = self.insert(-800, self.payment)
        by_hand = self.insert(-15, self.groceries, kind="income")
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute(app.SEED_TAG_DEFAULT_TYPES_SQL)
                cur.execute("SELECT name, default_type FROM tags WHERE user_id=%s", (self.uid,))
                defaults = dict(cur.fetchall())
        self.assertEqual(defaults, {"Groceries": "expense", "Salary": "income",
                                    "Transfers": "transfer", "Card payment": None})
        self.assertEqual(self.row(charge)[:2], ("expense", "tag"))
        self.assertEqual(self.row(pay)[:2], ("income", "tag"))
        self.assertEqual(self.row(move)[:2], ("transfer", "tag"))
        self.assertEqual(self.row(card)[:2], (None, None))
        self.assertEqual(self.row(by_hand)[:2], ("income", "manual"))

    def test_single_transaction_matches_the_list_row_and_is_owner_scoped(self):
        mine = self.insert(12.5, self.groceries, kind="expense")
        other = self.insert(9, self.other_groceries, owner=self.other_uid)
        listed = self.client.get("/api/transactions").json()["transactions"]
        self.assertEqual([self.client.get(f"/api/transactions/{mine}").json()], listed)
        self.assertEqual(self.client.get(f"/api/transactions/{other}").status_code, 404)


if __name__ == "__main__":
    unittest.main()
