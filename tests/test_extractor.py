import json
import unittest

from app.extractor import MIN_PO_TOKEN_LENGTH, PotokenExtractor


class TokenPayloadTests(unittest.TestCase):
    def setUp(self):
        self.visitor_data = "visitor-data-" + ("v" * 40)
        self.po_token = "p" * (MIN_PO_TOKEN_LENGTH + 20)

    def payload(self):
        return json.dumps(
            {
                "context": {
                    "client": {
                        "visitorData": self.visitor_data,
                    }
                },
                "serviceIntegrityDimensions": {
                    "poToken": self.po_token,
                },
            }
        )

    def test_valid_player_payload_is_accepted(self):
        token, reason = PotokenExtractor._parse_token_payload(self.payload())

        self.assertEqual(reason, "ok")
        self.assertIsNotNone(token)
        self.assertEqual(token.potoken, self.po_token)
        self.assertEqual(token.visitor_data, self.visitor_data)
        self.assertGreater(token.updated, 0)

    def test_empty_body_is_rejected(self):
        token, reason = PotokenExtractor._parse_token_payload(None)

        self.assertIsNone(token)
        self.assertEqual(reason, "missing_post_data")

    def test_invalid_json_is_rejected(self):
        token, reason = PotokenExtractor._parse_token_payload("{")

        self.assertIsNone(token)
        self.assertEqual(reason, "invalid_json")

    def test_missing_visitor_data_is_rejected(self):
        payload = json.dumps(
            {
                "serviceIntegrityDimensions": {
                    "poToken": self.po_token,
                }
            }
        )
        token, reason = PotokenExtractor._parse_token_payload(payload)

        self.assertIsNone(token)
        self.assertEqual(reason, "visitor_data_missing")

    def test_short_nonempty_po_token_is_accepted_per_cobalt_contract(self):
        payload = json.dumps(
            {
                "context": {
                    "client": {
                        "visitorData": self.visitor_data,
                    }
                },
                "serviceIntegrityDimensions": {
                    "poToken": "too-short",
                },
            }
        )
        token, reason = PotokenExtractor._parse_token_payload(payload)

        self.assertIsNotNone(token)
        self.assertEqual(reason, "ok")
        self.assertEqual(token.potoken, "too-short")


    def test_empty_po_token_is_rejected(self):
        payload = json.dumps(
            {
                "context": {"client": {"visitorData": self.visitor_data}},
                "serviceIntegrityDimensions": {"poToken": ""},
            }
        )
        token, reason = PotokenExtractor._parse_token_payload(payload)
        self.assertIsNone(token)
        self.assertEqual(reason, "po_token_missing")

    def test_cobalt_response_uses_expected_field_names(self):
        token, reason = PotokenExtractor._parse_token_payload(self.payload())

        self.assertEqual(reason, "ok")
        response = token.to_dict()
        self.assertEqual(
            set(response.keys()),
            {"updated", "potoken", "visitor_data"},
        )


if __name__ == "__main__":
    unittest.main()
