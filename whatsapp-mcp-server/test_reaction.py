import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer

import main
import whatsapp


class _RecordingHandler(BaseHTTPRequestHandler):
    requests_seen = []
    status_code = 200
    response_body = {"success": True, "message": "Reaction sent"}

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(length).decode("utf-8"))
        self.__class__.requests_seen.append((self.path, body))
        self.send_response(self.__class__.status_code)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(self.__class__.response_body).encode("utf-8"))

    def log_message(self, format, *args):
        return


class TestSendReaction(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = HTTPServer(("127.0.0.1", 0), _RecordingHandler)
        cls.port = cls.server.server_address[1]
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def setUp(self):
        _RecordingHandler.requests_seen = []
        _RecordingHandler.status_code = 200
        _RecordingHandler.response_body = {"success": True, "message": "Reaction sent"}
        self._orig_base = whatsapp.WHATSAPP_API_BASE_URL
        whatsapp.WHATSAPP_API_BASE_URL = f"http://127.0.0.1:{self.port}/api"

    def tearDown(self):
        whatsapp.WHATSAPP_API_BASE_URL = self._orig_base

    def test_send_reaction_posts_to_react_endpoint(self):
        result = main.send_reaction(
            chat_jid="120363000000000001@g.us",
            message_id="MSG1",
            reaction="✅",
        )
        self.assertEqual(result, {"success": True, "message": "Reaction sent"})
        self.assertEqual(
            _RecordingHandler.requests_seen,
            [
                (
                    "/api/react",
                    {
                        "chat_jid": "120363000000000001@g.us",
                        "message_id": "MSG1",
                        "reaction": "✅",
                    },
                )
            ],
        )

    def test_send_reaction_includes_optional_sender(self):
        result = main.send_reaction(
            chat_jid="120363000000000001@g.us",
            message_id="MSG1",
            reaction="✅",
            sender="100000000000001@lid",
        )
        self.assertTrue(result["success"])
        self.assertEqual(
            _RecordingHandler.requests_seen[0][1]["sender"],
            "100000000000001@lid",
        )

    def test_send_reaction_validates_required_fields(self):
        result = main.send_reaction(chat_jid="", message_id="MSG1", reaction="✅")
        self.assertFalse(result["success"])
        self.assertEqual(_RecordingHandler.requests_seen, [])

    def test_send_reaction_propagates_http_error(self):
        _RecordingHandler.status_code = 500
        _RecordingHandler.response_body = {"success": False, "message": "Not connected"}
        result = main.send_reaction(
            chat_jid="120363000000000001@g.us",
            message_id="MSG1",
            reaction="✅",
        )
        self.assertFalse(result["success"])
        self.assertIn("500", result["message"])


if __name__ == "__main__":
    unittest.main()
