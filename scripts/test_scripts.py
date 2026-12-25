"""Offline self-check for the helper scripts: run `pytest test_scripts.py` from scripts/."""

import sys
from unittest.mock import MagicMock

import pytest
import requests

for name in ("transformers", "langchain_ollama", "langchain_core", "langchain_core.prompts"):
    sys.modules.setdefault(name, MagicMock())
sys.modules.setdefault("pydantic", MagicMock(BaseModel=object))

import fetch_reddit_data as scraper
import fix_csv


def _t1(comment_id, parent_id):
    return {"kind": "t1", "data": {"id": comment_id, "parent_id": parent_id, "author": "a"}}


def _shape(comments):
    return {c["id"]: _shape(c["replies"]) for c in comments}


def test_more_children_are_attached_to_their_parents(monkeypatch):
    initial = [_t1("top", "t3_post"), {"kind": "more", "data": {"children": ["x"]}}]
    more = [
        _t1("grandchild", "t1_child"),  # parent comes later in the same batch
        _t1("child", "t1_top"),  # parent already in the tree
        _t1("orphan", "t1_removed"),
        _t1("root", "t3_post"),
        _t1("child", "t1_top"),  # repeated
    ]

    def fake_get(url, params=None):
        response = MagicMock()
        if "morechildren" in url:
            response.json.return_value = {"json": {"data": {"things": more}}}
        else:
            response.json.return_value = [{}, {"data": {"children": initial}}]
        return response

    monkeypatch.setattr(scraper, "reddit_get", fake_get)
    comments = scraper.fetch_top_comments("/r/crunchyroll/comments/post/title/")

    assert _shape(comments) == {"top": {"child": {"grandchild": {}}}, "orphan": {}, "root": {}}
    assert "parent_id" not in str(comments)


def test_failed_comment_batch_is_not_hidden(monkeypatch):
    monkeypatch.setattr(scraper, "reddit_get", MagicMock(side_effect=requests.HTTPError("403")))

    with pytest.raises(requests.HTTPError):
        scraper.fetch_more_children("t3_post", ["x"])


@pytest.mark.parametrize(
    "post, comments, expected",
    [([0.6, 0.6], [0.0], 0.42), ([0.6, 0.2], [], 0.4), ([], [0.5], 0.5), ([], [], 0.0), ([1.0], [1.0], 0.8)],
)
def test_combine_scores(post, comments, expected):
    assert scraper.combine_scores(post, comments) == expected


@pytest.mark.parametrize("status, attempts", [(403, 1), (429, 5)])
def test_reddit_get_gives_up(monkeypatch, status, attempts):
    response = requests.Response()
    response.status_code = status
    get = MagicMock(return_value=response)
    monkeypatch.setattr(scraper.requests, "get", get)
    monkeypatch.setattr(scraper.time, "sleep", lambda seconds: None)

    with pytest.raises(requests.HTTPError):
        scraper.reddit_get("https://example.invalid")
    assert get.call_count == attempts


def test_service_discussion_keeps_its_device():
    row = {"link_flair_text": "Service Discussion", "device": "Roku"}
    assert fix_csv.check_flair_device(row) is None


@pytest.mark.parametrize("broken", ["issue", "platform"])
def test_model_failure_is_not_hidden(broken):
    chains = {"issue": MagicMock(), "platform": MagicMock()}
    chains[broken].invoke.side_effect = ConnectionError("Ollama is down")

    with pytest.raises(ConnectionError):
        scraper.extract_categories(chains["issue"], chains["platform"], "title", "body")
