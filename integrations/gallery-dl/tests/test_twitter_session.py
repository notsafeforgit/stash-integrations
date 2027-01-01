from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from gallery_dl import exception
from gallery_dl.extractor.utils.twitter_transaction_id import ClientTransaction

from stash_ingest.gallery import NativeDownloadJob, twitter_evidence, twitter_session
from stash_ingest.runs import SourceFailure


def response(url, status=200, location=None, history=()):
    headers = {"Location": location} if location else {}
    return SimpleNamespace(url=url, status_code=status, reason="Found" if status == 302 else "OK",
                           headers=headers, history=list(history), text="")


def extractor(result):
    return SimpleNamespace(root="https://x.com", log=Mock(), config=Mock(return_value=None),
                           request=Mock(return_value=result), cache=Mock())


def classified(target, call, *args):
    producer = Mock()

    def fail(code, scope, **details):
        raise SourceFailure(code, scope, **details)

    producer.fail_source.side_effect = fail
    job = SimpleNamespace(extractor=target, producer=producer, _native_scope="service:twitter")
    with unittest.TestCase().assertRaises(SourceFailure) as raised:
        NativeDownloadJob._source_operation(job, call, *args)
    return raised.exception.code


class TwitterSessionTests(unittest.TestCase):
    def test_verification_redirect_during_transaction_setup_is_a_challenge(self):
        target = extractor(response("https://x.com/i/jf/", 302, "https://x.com/account/access"))
        twitter_session(target)
        self.assertEqual(classified(target, ClientTransaction().initialize, target), "challenge")

    def test_login_redirect_is_an_authentication_failure(self):
        for location in ("/i/flow/login?redirect_after_login=%2F", "https://x.com/login"):
            with self.subTest(location=location):
                target = extractor(response("https://x.com/i/jf/", 302, location))
                twitter_session(target)
                self.assertEqual(classified(target, target.request, "https://x.com/i/jf/"), "authentication")

    def test_followed_redirect_is_detected(self):
        landed = response("https://x.com/account/access",
                          history=[response("https://x.com/home", 302, "/account/access")])
        target = extractor(landed)
        twitter_session(target)
        with self.assertRaises(exception.ChallengeError):
            target.request("https://x.com/home")

    def test_ordinary_responses_and_redirects_pass_through(self):
        for result in (response("https://x.com/i/api/graphql/abc/UserMedia"),
                       response("https://x.com/i/jf/", 302, "https://x.com/home"),
                       response("https://x.com/i/api/graphql/abc/UserByRestId", 404)):
            with self.subTest(url=result.url, status=result.status_code):
                target = extractor(result)
                twitter_session(target)
                self.assertIs(target.request(result.url, method="GET"), result)

    def test_installing_twice_wraps_once(self):
        original = Mock(return_value=response("https://x.com/"))
        target = SimpleNamespace(request=original)
        twitter_session(target)
        wrapped = target.request
        twitter_session(target)
        self.assertIs(target.request, wrapped)
        target.request("https://x.com/")
        original.assert_called_once_with("https://x.com/")

    def test_twitter_evidence_recovers_expanded_website_from_profile_bio(self):
        class FakeTwitterExtractor:
            def __init__(self):
                self._user_cache = {}
                self.request = Mock(return_value=response("https://x.com/"))

            def _transform_user(self, user):
                # Mirrors upstream gallery-dl checking plural "websites" and omitting url
                return {"id": int(user["rest_id"]), "name": user["core"]["screen_name"], "description": "Bio"}

        user = {
            "rest_id": "1975428019092406272",
            "core": {"screen_name": "sipjasminetea"},
            "website": {"url": "https://t.co/qiRTbqfZfa"},
            "profile_bio": {
                "description": "New parody account",
                "entities": {
                    "description": {},
                    "url": {
                        "urls": [{
                            "url": "https://t.co/qiRTbqfZfa",
                            "expanded_url": "https://link.me/jasmineteaa",
                        }]
                    },
                },
            },
        }
        target = FakeTwitterExtractor()
        twitter_evidence(target)
        wrapped = target._transform_user
        twitter_evidence(target)
        self.assertIs(target._transform_user, wrapped)
        self.assertEqual("https://link.me/jasmineteaa", target._transform_user(user)["url"])

    def test_twitter_evidence_expands_legacy_tco_website_url(self):
        class FakeLegacyExtractor:
            def __init__(self):
                self.request = Mock(return_value=response("https://x.com/"))

            def _transform_user(self, user):
                return {"id": 123, "name": "example", "url": "https://t.co/short123"}

        user = {
            "id_str": "123",
            "url": "https://t.co/short123",
            "entities": {
                "url": {
                    "urls": [{
                        "url": "https://t.co/short123",
                        "expanded_url": "https://onlyfans.com/example",
                    }]
                }
            },
        }
        target = FakeLegacyExtractor()
        twitter_evidence(target)
        self.assertEqual("https://onlyfans.com/example", target._transform_user(user)["url"])


if __name__ == "__main__":
    unittest.main()
