import os
import unittest
from unittest.mock import patch

from api import _lib
from lib.source_monitor import build_incident_section


class DigestTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, POSTMARK_SERVER_TOKEN="test"))
        self.settings = dict(enabled=True, recipientEmails=["ops@example.org"],
                             senderEmail="desk@example.org", expiryAlertDays=2,
                             newTenderEnabled=True, expiryAlertEnabled=True)
        self.enterContext(patch.object(_lib, "get_notification_settings", return_value=self.settings))
        self.send = self.enterContext(patch.object(_lib, "send_postmark_email"))
        self.mark = self.enterContext(patch.object(_lib, "mark_notification_sent"))
        for name in ("expiring", "expired"):
            self.enterContext(patch.object(_lib, f"get_{name}_rows_for_notification",
                                           return_value=[dict(id=name, title=name)]))
        self.alerts = []
        for kind in ("open", "remind", "resolve"):
            html, text = build_incident_section(kind, kind + " source", {}, [3, 0], None)
            self.alerts.append(dict(kind=kind, html=html, text=text))

    def deliver(self, alerts):
        return _lib.send_notifications(upserted_rows=[dict(id="1", title="Photo brief")],
                                       existing_rows=[], now_iso="2026-12-20", alerts=alerts)

    def test_all_categories_share_one_message(self):
        result = self.deliver(self.alerts)
        self.send.assert_called_once()
        message = self.send.call_args.kwargs
        self.assertEqual(message["html_body"].count("<html>"), 1)
        for field in ("html_body", "text_body"):
            for label in ("Photo brief", "About to expire in 2 days", "Expired tenders",
                          "open source", "remind source", "resolve source"):
                self.assertIn(label, message[field])
        self.assertEqual(self.mark.call_count, 3)
        self.assertEqual(result["sourceAlertSentCount"], 3)

    def test_sources_only_and_empty_run(self):
        self.settings.update(newTenderEnabled=False, expiryAlertEnabled=False)
        self.deliver([])
        self.send.assert_not_called()
        self.deliver(self.alerts)
        self.send.assert_called_once()
        self.assertNotIn("Photo brief", self.send.call_args.kwargs["text_body"])
        self.mark.assert_not_called()

    def test_disabled(self):
        self.settings["enabled"] = False
        self.deliver(self.alerts)
        self.send.assert_not_called()

    def test_delivery_failure_does_not_mark_tenders(self):
        self.send.side_effect = RuntimeError("failed")
        with self.assertRaises(RuntimeError):
            self.deliver(self.alerts)
        self.mark.assert_not_called()
