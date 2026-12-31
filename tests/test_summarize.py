import pytest
import json
import os
import summarize as summarize_module
from unittest.mock import patch, MagicMock
import requests

from summarize import SummarizerClient, build_from_env


class TestSummarizerClientInit:
    """Test suite for SummarizerClient initialization."""
    
    def test_docker_provider_initialization(self):
        """
        Test initialization of docker provider client.
        
        Verifies:
        - Client created successfully
        - Provider set correctly
        """
        client = SummarizerClient(provider="docker", base_url="http://localhost:8100", model="neural-chat")
        
        assert client.provider == "docker"
        assert client.model == "neural-chat"
    
    def test_lmstudio_provider_initialization(self):
        """Test initialization of lmstudio provider client."""
        client = SummarizerClient(provider="lmstudio", base_url="http://localhost:1234", model="llama2")
        
        assert client.provider == "lmstudio"
        assert client.model == "llama2"
    
    def test_openrouter_provider_initialization(self):
        """Test initialization of openrouter provider client."""
        client = SummarizerClient(provider="openrouter", api_key="test_key", model="openai/gpt-4")
        
        assert client.provider == "openrouter"
        assert client.api_key == "test_key"
        assert client.model == "openai/gpt-4"
    
    def test_invalid_provider_raises_error(self):
        """Test that invalid provider raises ValueError."""
        with pytest.raises(ValueError) as exc_info:
            SummarizerClient(provider="invalid", model="test")
        
        assert "unknown provider" in str(exc_info.value).lower()
    
    def test_provider_case_insensitive(self):
        """Test that provider name is case-insensitive."""
        client = SummarizerClient(provider="DOCKER", base_url="http://localhost:8100", model="test")
        
        assert client.provider == "docker"


class TestEndpointDetection:
    """Test suite for dynamic endpoint detection."""
    
    def test_endpoint_bare_host(self):
        """
        Test endpoint detection for bare host (no /v1 suffix).
        
        Verifies:
        - /v1/chat/completions appended
        """
        client = SummarizerClient(provider="docker", base_url="http://localhost:8100", model="test")
        endpoint = client._get_endpoint()
        
        assert endpoint == "http://localhost:8100/v1/chat/completions"
    
    def test_endpoint_v1_suffix(self):
        """
        Test endpoint detection for /v1 suffix.
        
        Verifies:
        - /chat/completions appended
        """
        client = SummarizerClient(provider="docker", base_url="http://localhost:8100/v1", model="test")
        endpoint = client._get_endpoint()
        
        assert endpoint == "http://localhost:8100/v1/chat/completions"
    
    def test_endpoint_full_path(self):
        """
        Test endpoint detection for full path.
        
        Verifies:
        - Used as-is
        """
        client = SummarizerClient(provider="docker", base_url="http://localhost:8100/v1/chat/completions", model="test")
        endpoint = client._get_endpoint()
        
        assert endpoint == "http://localhost:8100/v1/chat/completions"
    
    def test_openrouter_endpoint(self):
        """Test that openrouter uses correct endpoint."""
        client = SummarizerClient(provider="openrouter", api_key="key", model="test")
        endpoint = client._get_endpoint()
        
        assert endpoint == "https://openrouter.ai/api/v1/chat/completions"
    
    def test_missing_base_url_raises_error(self):
        """Test that missing base_url for docker raises error."""
        client = SummarizerClient(provider="docker", model="test")
        
        with pytest.raises(ValueError):
            client._get_endpoint()


class TestRequestBodyBuilding:
    """Test suite for request body construction."""
    
    def test_docker_provider_no_stream_field(self):
        """
        Test that docker provider doesn't include stream field.
        
        Verifies:
        - response_format is not sent (the prompt asks for bare JSON)
        - max_tokens cap present
        - stream field absent
        """
        client = SummarizerClient(provider="docker", base_url="http://localhost:8100", model="test")
        body = client._build_request_body("Test transcript")
        
        assert "response_format" not in body
        assert body["max_tokens"] == summarize_module.DEFAULT_MAX_TOKENS
        assert "stream" not in body
    
    def test_lmstudio_provider_stream_false(self):
        """
        Test that lmstudio provider includes stream=false.
        
        Verifies:
        - stream field set to false
        """
        client = SummarizerClient(provider="lmstudio", base_url="http://localhost:1234", model="llama2")
        body = client._build_request_body("Test transcript")
        
        assert body["stream"] is False
        assert "response_format" not in body
    
    def test_openrouter_provider_stream_false(self):
        """Test that openrouter includes stream=false."""
        client = SummarizerClient(provider="openrouter", api_key="key", model="test")
        body = client._build_request_body("Test transcript")
        
        assert body["stream"] is False
        assert "response_format" not in body
    
    def test_request_body_has_required_fields(self):
        """
        Test that request body includes all required fields.
        
        Verifies:
        - model, messages
        """
        client = SummarizerClient(provider="docker", base_url="http://localhost:8100", model="test-model")
        body = client._build_request_body("Test transcript content")
        
        assert body["model"] == "test-model"
        assert "messages" in body
        assert len(body["messages"]) == 2
        assert body["messages"][0]["role"] == "system"
        assert body["messages"][1]["role"] == "user"
        assert "speaker_map" in body["messages"][1]["content"]
        assert "Test transcript content" in body["messages"][1]["content"]


class TestChatTemplateKwargs:
    def _client(self):
        return SummarizerClient(provider="docker", base_url="http://localhost:8100", model="m")

    def test_not_sent_by_default(self, monkeypatch):
        monkeypatch.delenv("SUMMARIZER_CHAT_TEMPLATE_KWARGS", raising=False)
        assert "chat_template_kwargs" not in self._client()._build_request_body("t")

    def test_sent_when_configured(self, monkeypatch):
        monkeypatch.setenv("SUMMARIZER_CHAT_TEMPLATE_KWARGS", '{"enable_thinking": false}')
        body = self._client()._build_request_body("t")
        assert body["chat_template_kwargs"] == {"enable_thinking": False}

    def test_invalid_json_is_ignored(self, monkeypatch):
        monkeypatch.setenv("SUMMARIZER_CHAT_TEMPLATE_KWARGS", "{nope")
        assert "chat_template_kwargs" not in self._client()._build_request_body("t")


class TestHeadersBuilding:
    """Test suite for HTTP headers construction."""
    
    def test_docker_provider_no_auth_header(self):
        """Test that docker provider doesn't include auth header."""
        client = SummarizerClient(provider="docker", base_url="http://localhost:8100", model="test")
        headers = client._build_headers()
        
        assert "Authorization" not in headers
        assert "Content-Type" in headers
    
    def test_lmstudio_provider_no_auth_header(self):
        """Test that lmstudio provider doesn't include auth header."""
        client = SummarizerClient(provider="lmstudio", base_url="http://localhost:1234", model="llama2")
        headers = client._build_headers()
        
        assert "Authorization" not in headers
    
    def test_openrouter_provider_auth_header(self):
        """
        Test that openrouter provider includes Authorization header.
        
        Verifies:
        - Bearer token format
        """
        client = SummarizerClient(provider="openrouter", api_key="test_key_123", model="openai/gpt-4")
        headers = client._build_headers()
        
        assert "Authorization" in headers
        assert headers["Authorization"] == "Bearer test_key_123"
    
    def test_openrouter_missing_api_key_raises_error(self):
        """Test that openrouter without api_key raises error."""
        client = SummarizerClient(provider="openrouter", model="test")
        
        with pytest.raises(ValueError) as exc_info:
            client._build_headers()
        
        assert "api_key" in str(exc_info.value).lower()


class TestSummarization:
    """Test suite for summarization functionality."""
    
    def test_successful_summarization(self):
        """
        Test successful summarization with valid response.
        
        Mocks HTTP response with valid OpenAI-compatible format.
        """
        client = SummarizerClient(provider="docker", base_url="http://localhost:8100", model="test")
        
        summary_json = {
            "meeting_subject": "Q2 Planning",
            "speakers": ["John", "Sarah"],
            "action_items": [{"assigned_to": "John", "action": "Follow up"}],
            "discussion_topics": ["Budget"],
            "resourcing": ["Team A"]
        }
        
        mock_response = MagicMock()
        mock_response.json.return_value = {
            "choices": [
                {
                    "message": {
                        "content": json.dumps(summary_json)
                    }
                }
            ]
        }
        
        with patch("requests.post", return_value=mock_response):
            result = client.summarize("Test transcript with enough content for summarization")
            
            assert result is not None
            assert result["meeting_subject"] == "Q2 Planning"
            assert len(result["speakers"]) == 2
    
    def test_http_error_returns_none(self):
        """Test that HTTP errors return None."""
        client = SummarizerClient(provider="docker", base_url="http://localhost:8100", model="test")
        
        with patch("requests.post", side_effect=requests.RequestException("Connection failed")):
            result = client.summarize("Test transcript")
            
            assert result is None
            assert "Connection failed" in client.last_error

    def test_model_not_found_discovers_and_retries_model(self):
        """Test that model-not-found errors trigger /v1/models discovery and retry."""
        client = SummarizerClient(
            provider="docker",
            base_url="http://localhost:8100",
            model="missing-model",
        )

        bad_response = MagicMock()
        bad_response.status_code = 404
        bad_response.text = "Model not found: missing-model"
        http_error = requests.HTTPError("404 Client Error: Model not found")
        http_error.response = bad_response
        bad_response.raise_for_status.side_effect = http_error

        models_response = MagicMock()
        models_response.json.return_value = {
            "data": [{"id": "missing-model"}, {"id": "working-model"}]
        }

        summary_json = {
            "meeting_subject": "Recovered Model",
            "speakers": [],
            "action_items": [],
            "discussion_topics": [],
            "resourcing": [],
        }
        good_response = MagicMock()
        good_response.json.return_value = {
            "choices": [{"message": {"content": json.dumps(summary_json)}}]
        }

        with patch("requests.post", side_effect=[bad_response, good_response]) as mock_post, patch(
            "requests.get", return_value=models_response
        ) as mock_get:
            result = client.summarize("Test transcript")

        assert result["meeting_subject"] == "Recovered Model"
        assert client.model == "working-model"
        mock_get.assert_called_once_with(
            "http://localhost:8100/v1/models",
            headers={"Content-Type": "application/json"},
            timeout=30,
        )
        assert mock_post.call_args_list[0].kwargs["json"]["model"] == "missing-model"
        assert mock_post.call_args_list[1].kwargs["json"]["model"] == "working-model"
    
    def test_timeout_error_returns_none(self):
        """Test that timeout errors return None."""
        client = SummarizerClient(provider="docker", base_url="http://localhost:8100", model="test")
        
        with patch("requests.post", side_effect=requests.Timeout("Timed out")):
            result = client.summarize("Test transcript", timeout=5)
            
            assert result is None
            assert "timed out after 5s" in client.last_error
    
    def test_invalid_json_response_returns_none(self):
        """Test that invalid JSON in response returns None."""
        client = SummarizerClient(provider="docker", base_url="http://localhost:8100", model="test")
        
        mock_response = MagicMock()
        mock_response.json.return_value = {
            "choices": [
                {
                    "message": {
                        "content": "Not valid JSON"
                    }
                }
            ]
        }
        
        with patch("requests.post", return_value=mock_response):
            result = client.summarize("Test transcript")
            
            assert result is None
            assert "Failed to parse summary JSON" in client.last_error
            assert "Not valid JSON" in client.last_error
    
    def test_empty_message_returns_none(self):
        """Test that empty message content returns None."""
        client = SummarizerClient(provider="docker", base_url="http://localhost:8100", model="test")
        
        mock_response = MagicMock()
        mock_response.json.return_value = {
            "choices": [
                {
                    "message": {
                        "content": ""
                    }
                }
            ]
        }
        
        with patch("requests.post", return_value=mock_response):
            result = client.summarize("Test transcript")
            
            assert result is None
            assert "empty message content" in client.last_error


class TestBuildFromEnv:
    """Test suite for build_from_env() factory function."""
    
    def test_docker_from_env(self, monkeypatch):
        """Test building docker client from environment."""
        monkeypatch.setenv("SUMMARIZER_PROVIDER", "docker")
        monkeypatch.setenv("SUMMARIZER_BASE_URL", "http://localhost:8100")
        monkeypatch.setenv("SUMMARIZER_MODEL", "neural-chat")
        
        client = build_from_env()
        
        assert client.provider == "docker"
        assert client.base_url == "http://localhost:8100"
        assert client.model == "neural-chat"
    
    def test_lmstudio_from_env(self, monkeypatch):
        """Test building lmstudio client from environment."""
        monkeypatch.setenv("SUMMARIZER_PROVIDER", "lmstudio")
        monkeypatch.setenv("SUMMARIZER_BASE_URL", "http://localhost:1234")
        monkeypatch.setenv("SUMMARIZER_MODEL", "llama2")
        
        client = build_from_env()
        
        assert client.provider == "lmstudio"
    
    def test_openrouter_from_env(self, monkeypatch):
        """Test building openrouter client from environment."""
        monkeypatch.setenv("SUMMARIZER_PROVIDER", "openrouter")
        monkeypatch.setenv("SUMMARIZER_API_KEY", "test_key")
        monkeypatch.setenv("OPENROUTER_MODEL", "openai/gpt-4")
        
        client = build_from_env()
        
        assert client.provider == "openrouter"
        assert client.api_key == "test_key"
        assert client.model == "openai/gpt-4"
    
    def test_missing_provider_raises_error(self, monkeypatch):
        """Test that missing SUMMARIZER_PROVIDER raises error."""
        monkeypatch.delenv("SUMMARIZER_PROVIDER", raising=False)
        
        with pytest.raises(ValueError):
            build_from_env()
    
    def test_docker_missing_base_url_raises_error(self, monkeypatch):
        """Test that docker without SUMMARIZER_BASE_URL raises error."""
        monkeypatch.setenv("SUMMARIZER_PROVIDER", "docker")
        monkeypatch.delenv("SUMMARIZER_BASE_URL", raising=False)
        
        with pytest.raises(ValueError):
            build_from_env()
    
    def test_openrouter_missing_api_key_raises_error(self, monkeypatch):
        """Test that openrouter without API key raises error."""
        monkeypatch.setenv("SUMMARIZER_PROVIDER", "openrouter")
        monkeypatch.delenv("SUMMARIZER_API_KEY", raising=False)
        
        with pytest.raises(ValueError):
            build_from_env()


def _chat_reply(payload):
    response = MagicMock()
    response.json.return_value = {"choices": [{"message": {"content": json.dumps(payload)}}]}
    return response


LABELLED = (
    "[00:01] speaker_0: Hi everyone, this is Dana. Thanks for joining.\n"
    "[00:09] speaker_1: Thanks Dana, Sam here.\n"
    "[00:15] speaker_2: Sam, can you send the budget? Also Priya will join later.\n"
    "[00:20] speaker_1: Sure, I will send the budget."
)


class TestSplitTranscript:
    def test_splits_on_line_boundaries(self):
        text = "\n".join(f"line {i:02d}" for i in range(10))  # 7 chars each
        windows = summarize_module.split_transcript(text, 20)
        assert "\n".join(windows) == text
        assert all(len(w) <= 20 for w in windows)
        assert len(windows) > 1

    def test_oversized_line_is_hard_split(self):
        windows = summarize_module.split_transcript("x" * 25, 10)
        assert windows == ["x" * 10, "x" * 10, "x" * 5]

    def test_short_transcript_is_one_window(self):
        assert summarize_module.split_transcript("a\nb", 100) == ["a\nb"]


class TestSpeakerMap:
    def test_labels_replaced_and_speakers_deduped(self):
        summary = {
            "meeting_subject": "Budget",
            "speakers": ["speaker_1", "speaker_2", "speaker_0"],
            "action_items": [{"assigned_to": "speaker_1", "action": "Send budget to speaker_0"}],
            "discussion_topics": ["speaker_2 asked speaker_1 about budget"],
            "resourcing": [],
            "speaker_map": {"speaker_0": "Dana", "speaker_1": "Sam", "speaker_2": "Sam"},
        }
        result = summarize_module.apply_speaker_map(summary, LABELLED)
        assert result["speakers"] == ["Dana", "Sam"]
        assert result["action_items"][0] == {"assigned_to": "Sam", "action": "Send budget to Dana"}
        assert result["discussion_topics"] == ["Sam asked Sam about budget"]
        assert result["speaker_map"]["speaker_2"] == "Sam"

    def test_unknown_names_keep_labels(self):
        summary = {
            "speakers": ["speaker_0", "speaker_1"],
            "speaker_map": {"speaker_0": "Dana", "speaker_1": None},
        }
        result = summarize_module.apply_speaker_map(summary, LABELLED)
        assert result["speakers"] == ["Dana", "speaker_1", "speaker_2"]

    def test_hallucinated_labels_and_label_names_are_dropped(self):
        summary = {
            "speakers": ["speaker_9", "speaker_1"],
            "speaker_map": {"speaker_9": "Ghost", "speaker_1": "speaker_0"},
        }
        result = summarize_module.apply_speaker_map(summary, LABELLED)
        assert "speaker_9" not in result["speaker_map"]
        assert result["speaker_map"]["speaker_1"] is None
        assert result["speakers"] == ["speaker_0", "speaker_1", "speaker_2"]

    def test_label_prefix_is_not_partially_replaced(self):
        labelled = "[00:01] speaker_1: hi\n[00:02] speaker_10: hello"
        summary = {"speakers": ["speaker_10"], "speaker_map": {"speaker_1": "Sam", "speaker_10": None}}
        result = summarize_module.apply_speaker_map(summary, labelled)
        assert result["speakers"] == ["Sam", "speaker_10"]

    def test_legacy_transcript_drops_speaker_map(self):
        summary = {"speakers": ["Ann"], "speaker_map": {"speaker_0": "Ann"}}
        result = summarize_module.apply_speaker_map(summary, "plain text without labels")
        assert "speaker_map" not in result
        assert result["speakers"] == ["Ann"]

    def test_missing_speaker_map_is_fine(self):
        result = summarize_module.apply_speaker_map({"speakers": ["a", "a"]}, LABELLED)
        assert result["speakers"] == ["speaker_0", "speaker_1", "speaker_2"]
        assert result["speaker_map"] == {}

    def test_mentioned_people_are_not_speakers(self):
        summary = {"speakers": ["Dana", "Priya"], "speaker_map": {"speaker_0": "Dana"}}
        result = summarize_module.apply_speaker_map(summary, LABELLED)
        assert "Priya" not in result["speakers"]


class TestParticipants:
    TRANSCRIPT = (
        "[00:01] speaker_0: one two three four five six\n"
        "[00:05] speaker_1: alpha beta\n"
        "[00:07] speaker_2: gamma delta\n"
        "[00:09] speaker_0: seven eight"
    )

    def test_word_counts_by_label(self):
        assert summarize_module.word_counts_by_label(self.TRANSCRIPT) == {
            "speaker_0": 8, "speaker_1": 2, "speaker_2": 2,
        }

    def test_participants_merge_labels_and_compute_share(self):
        summary = {
            "participants": [
                {"speaker": "speaker_0", "contributions": ["Proposed the Q3 budget"]},
                {"speaker": "speaker_1", "contributions": ["Asked about headcount"]},
                {"speaker": "speaker_2", "contributions": ["Will send the forecast by Friday"]},
                {"speaker": "Priya", "contributions": ["Was only mentioned"]},
            ],
            "speaker_map": {"speaker_0": "Dana", "speaker_1": "Sam", "speaker_2": "Sam"},
        }
        result = summarize_module.apply_speaker_map(summary, self.TRANSCRIPT)
        assert result["participants"] == [
            {"speaker": "Dana", "word_share_pct": 66.7, "contributions": ["Proposed the Q3 budget"]},
            {
                "speaker": "Sam",
                "word_share_pct": 33.3,
                "contributions": ["Asked about headcount", "Will send the forecast by Friday"],
            },
        ]

    def test_speakers_missing_from_model_output_still_listed(self):
        result = summarize_module.apply_speaker_map({"speaker_map": {}}, self.TRANSCRIPT)
        assert [p["speaker"] for p in result["participants"]] == ["speaker_0", "speaker_1", "speaker_2"]
        assert all(p["contributions"] == [] for p in result["participants"])

    def test_name_match_is_case_insensitive_and_string_contributions_accepted(self):
        summary = {
            "participants": [{"speaker": "dana", "contributions": "Owns the rollout"}],
            "speaker_map": {"speaker_0": "Dana"},
        }
        result = summarize_module.apply_speaker_map(summary, self.TRANSCRIPT)
        assert result["participants"][0]["contributions"] == ["Owns the rollout"]

    def test_malformed_entries_are_ignored(self):
        summary = {"participants": ["Dana", {"contributions": ["x"]}, {"speaker": " "}]}
        result = summarize_module.apply_speaker_map(summary, self.TRANSCRIPT)
        assert len(result["participants"]) == 3

    def test_legacy_transcript_keeps_model_participants_without_share(self):
        summary = {"participants": [{"speaker": "Ann", "contributions": ["Led the call"]}]}
        result = summarize_module.apply_speaker_map(summary, "plain text without labels")
        assert result["participants"] == [{"speaker": "Ann", "contributions": ["Led the call"]}]

    def test_legacy_transcript_without_participants_has_no_key(self):
        result = summarize_module.apply_speaker_map({"speakers": ["Ann"]}, "plain text")
        assert "participants" not in result

    def test_schema_and_merge_prompts_request_participants(self):
        assert "participants" in summarize_module.SCHEMA_PROMPT
        assert "participants" in SummarizerClient._merge_prompt([{}])

    def test_deterministic_merge_concatenates_participants(self):
        merged = summarize_module.merge_summaries([
            {"participants": [{"speaker": "speaker_0", "contributions": ["a"]}]},
            {"participants": [{"speaker": "speaker_0", "contributions": ["b"]}]},
        ])
        result = summarize_module.apply_speaker_map(merged, self.TRANSCRIPT)
        assert result["participants"][0]["contributions"] == ["a", "b"]


class TestMergeSummaries:
    def test_merge_dedupes_and_merges_speaker_maps(self):
        merged = summarize_module.merge_summaries([
            {"meeting_subject": "", "speakers": ["A"], "discussion_topics": ["T1"],
             "action_items": [{"assigned_to": "A", "action": "x"}], "resourcing": [],
             "speaker_map": {"speaker_0": None}},
            {"meeting_subject": "Plan", "speakers": ["a", "B"], "discussion_topics": ["T1", "T2"],
             "action_items": [{"assigned_to": "A", "action": "x"}], "resourcing": ["R"],
             "speaker_map": {"speaker_0": "Dana"}},
        ])
        assert merged["meeting_subject"] == "Plan"
        assert merged["speakers"] == ["A", "B"]
        assert merged["discussion_topics"] == ["T1", "T2"]
        assert len(merged["action_items"]) == 1
        assert merged["speaker_map"] == {"speaker_0": "Dana"}


class TestLongTranscriptSummarization:
    def _client(self):
        return SummarizerClient(provider="docker", base_url="http://localhost:8100", model="test")

    def _partial(self, subject):
        return {
            "meeting_subject": subject, "speakers": ["speaker_0"], "action_items": [],
            "discussion_topics": [subject], "resourcing": [],
            "speaker_map": {"speaker_0": "Dana"},
        }

    def test_short_transcript_makes_one_request(self):
        with patch("requests.post", return_value=_chat_reply(self._partial("One"))) as mock_post:
            result = self._client().summarize(LABELLED)
        assert mock_post.call_count == 1
        assert result["speakers"] == ["Dana", "speaker_1", "speaker_2"]
        assert result["speaker_map"]["speaker_0"] == "Dana"

    def test_long_transcript_maps_then_reduces(self, monkeypatch):
        monkeypatch.setenv("SUMMARIZER_MAX_INPUT_CHARS", "150")
        replies = [
            _chat_reply(self._partial("P1")), _chat_reply(self._partial("P2")),
            _chat_reply(self._partial("P3")), _chat_reply(self._partial("P4")),
        ]
        reducer = _chat_reply(self._partial("Merged"))
        windows = summarize_module.split_transcript(LABELLED, 150)
        assert len(windows) > 1
        side = replies[: len(windows)] + [reducer]

        with patch("requests.post", side_effect=side) as mock_post:
            result = self._client().summarize(LABELLED)

        assert mock_post.call_count == len(windows) + 1
        first_prompt = mock_post.call_args_list[0].kwargs["json"]["messages"][1]["content"]
        assert f"part 1 of {len(windows)}" in first_prompt
        last_prompt = mock_post.call_args_list[-1].kwargs["json"]["messages"][1]["content"]
        assert "Partial summaries" in last_prompt
        assert result["meeting_subject"] == "Merged"

    def test_failed_part_returns_none(self, monkeypatch):
        monkeypatch.setenv("SUMMARIZER_MAX_INPUT_CHARS", "150")
        client = self._client()
        with patch(
            "requests.post",
            side_effect=[_chat_reply(self._partial("P1")), requests.RequestException("boom")],
        ):
            assert client.summarize(LABELLED) is None
        assert "part 2/" in client.last_error

    def test_failed_reduce_falls_back_to_deterministic_merge(self, monkeypatch):
        monkeypatch.setenv("SUMMARIZER_MAX_INPUT_CHARS", "150")
        n = len(summarize_module.split_transcript(LABELLED, 150))
        side = [_chat_reply(self._partial(f"P{i}")) for i in range(n)] + [requests.RequestException("boom")]
        with patch("requests.post", side_effect=side):
            result = self._client().summarize(LABELLED)
        assert result["meeting_subject"] == "P0"
        assert result["discussion_topics"] == [f"P{i}" for i in range(n)]

    def test_reduce_batches_when_partials_exceed_limit(self, monkeypatch):
        monkeypatch.setenv("SUMMARIZER_MAX_INPUT_CHARS", "150")
        client = self._client()
        partials = [self._partial(f"Topic number {i} " + "x" * 40) for i in range(4)]
        with patch.object(client, "_chat_json", side_effect=lambda s, u, t: self._partial("merged")) as chat:
            result = client._reduce(partials, 150, 30)
        assert result["meeting_subject"] == "merged"
        assert chat.call_count >= 2  # batches, then a final merge


class TestParseJsonObject:
    def test_bare_json(self):
        assert summarize_module.parse_json_object('{"a": 1}') == {"a": 1}

    def test_fenced_json(self):
        assert summarize_module.parse_json_object('```json\n{"a": 1}\n```') == {"a": 1}

    def test_json_with_surrounding_prose(self):
        assert summarize_module.parse_json_object('Here you go: {"a": {"b": 2}} Thanks') == {"a": {"b": 2}}

    def test_garbage_raises(self):
        with pytest.raises(json.JSONDecodeError):
            summarize_module.parse_json_object("not json at all")


class TestReasoningTruncationRetry:
    def _client(self):
        return SummarizerClient(provider="docker", base_url="http://localhost:8100", model="m")

    def _truncated(self, content=None):
        response = MagicMock()
        response.json.return_value = {
            "choices": [{"message": {"content": content}, "finish_reason": "length"}],
            "usage": {"completion_tokens": 100},
        }
        return response

    def test_max_tokens_is_configurable(self, monkeypatch):
        monkeypatch.setenv("SUMMARIZER_MAX_TOKENS", "1234")
        assert self._client()._build_request_body("t")["max_tokens"] == 1234

    def test_empty_truncated_reply_retries_with_reasoning_off(self, monkeypatch):
        monkeypatch.setenv("SUMMARIZER_NO_REASONING_KWARGS", '{"enable_thinking": false}')
        monkeypatch.setenv("SUMMARIZER_CHAT_TEMPLATE_KWARGS", '{"enable_thinking": true}')
        good = _chat_reply({"meeting_subject": "Recovered", "speakers": []})
        with patch("requests.post", side_effect=[self._truncated(None), good]) as mock_post:
            result = self._client().summarize("plain transcript")
        assert result["meeting_subject"] == "Recovered"
        first, second = [c.kwargs["json"] for c in mock_post.call_args_list]
        assert first["chat_template_kwargs"] == {"enable_thinking": True}
        assert second["chat_template_kwargs"] == {"enable_thinking": False}

    def test_cut_off_json_also_retries(self, monkeypatch):
        monkeypatch.setenv("SUMMARIZER_NO_REASONING_KWARGS", '{"enable_thinking": false}')
        good = _chat_reply({"meeting_subject": "Recovered"})
        with patch("requests.post", side_effect=[self._truncated('{"meeting_subj'), good]) as mock_post:
            result = self._client().summarize("plain transcript")
        assert result["meeting_subject"] == "Recovered"
        assert mock_post.call_count == 2

    def test_no_retry_without_configuration(self, monkeypatch):
        monkeypatch.delenv("SUMMARIZER_NO_REASONING_KWARGS", raising=False)
        client = self._client()
        with patch("requests.post", return_value=self._truncated(None)) as mock_post:
            assert client.summarize("plain transcript") is None
        assert mock_post.call_count == 1
        assert "empty message content" in client.last_error

    def test_retry_happens_only_once(self, monkeypatch):
        monkeypatch.setenv("SUMMARIZER_NO_REASONING_KWARGS", '{"enable_thinking": false}')
        with patch("requests.post", side_effect=[self._truncated(None), self._truncated(None)]) as mock_post:
            assert self._client().summarize("plain transcript") is None
        assert mock_post.call_count == 2
