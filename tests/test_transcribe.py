import pytest
from unittest.mock import patch, MagicMock, mock_open
from pathlib import Path
import requests

from transcribe import (
    verify_transcript,
    validate_seglst,
    render_seglst,
    transcribe_audio_seglst,
    transcribe_file_seglst,
    transcribe_file,
    is_service_available,
    _content_type_for_path,
    TranscriptionError
)


def seg(speaker, start, end, words, session_id="normalized_16k_mono"):
    return {
        "speaker": speaker,
        "start_time": start,
        "end_time": end,
        "words": words,
        "session_id": session_id,
    }


SAMPLE_SEGLST = [
    seg("speaker_1", 6.0, 8.0, "Sounds good to me, let us get started."),
    seg("speaker_0", 1.68, 5.76, "This meeting is to plan for Jira and compliance."),
    seg("speaker_0", 5.8, 6.5, "Everyone ready?"),
]


class TestTranscriptVerification:
    """Test suite for transcript verification logic."""
    
    def test_transcript_verification_passes_valid_transcript(self):
        """
        Test that valid transcript passes all verification checks.
        
        Verifies:
        - Length > 50 characters
        - Does not start with "{"
        - Does not contain summary markers
        """
        valid_transcript = (
            "This is a valid transcript from a real meeting. We discussed many topics "
            "including product strategy, customer feedback, and quarterly planning. "
            "The discussion was productive and everyone participated in the conversation."
        )
        
        assert verify_transcript(valid_transcript) is True
    
    def test_transcript_verification_rejects_short_text(self):
        """
        Test that transcripts shorter than 50 characters are rejected.
        
        Verifies:
        - Length check is enforced
        """
        short_transcript = "This is too short"
        
        assert verify_transcript(short_transcript) is False
    
    def test_transcript_verification_rejects_json(self):
        """
        Test that JSON-like text is rejected (starts with "{").
        
        Verifies:
        - JSON marker detection prevents malformed data
        """
        json_text = '{"meeting_subject": "test", "speakers": ["John"], "action_items": [{"assigned_to": "John", "action": "Follow up"}]}'
        
        assert verify_transcript(json_text) is False
    
    def test_transcript_verification_rejects_action_items_marker(self):
        """
        Test that text with "action items:" marker is rejected.
        
        Verifies:
        - Auto-generated summary marker detection
        """
        bad_transcript = (
            "This is a long enough transcript to pass length check. "
            "However, it contains the action items: marker which indicates "
            "it's an auto-generated summary rather than a real transcript. "
            "It should be rejected."
        )
        
        assert verify_transcript(bad_transcript) is False
    
    def test_transcript_verification_rejects_discussion_topics_marker(self):
        """
        Test that text with "discussion topics:" marker is rejected.
        
        Verifies:
        - Auto-generated summary marker detection
        """
        bad_transcript = (
            "This is a sufficiently long transcript that would normally pass. "
            "But it contains discussion topics: marker which indicates "
            "it's not a real meeting transcript but a summary document. "
            "It should fail verification."
        )
        
        assert verify_transcript(bad_transcript) is False
    
    def test_transcript_verification_rejects_meeting_subject_prefix(self):
        """
        Test that text starting with "meeting subject:" is rejected.
        
        Verifies:
        - Summary format prefix detection
        """
        bad_transcript = "Meeting subject: Q2 Strategy Discussion and this is extra text to make it long enough to pass the length check"
        
        assert verify_transcript(bad_transcript) is False
    
    def test_transcript_verification_case_insensitive(self):
        """
        Test that verification checks are case-insensitive.
        
        Verifies:
        - All marker checks work with mixed case
        """
        bad_upper = "This is a very long transcript with content. ACTION ITEMS: should be rejected even with uppercase markers"
        bad_mixed = "Long enough content for the check. Discussion Topics: are also rejected with mixed case handling"
        
        assert verify_transcript(bad_upper) is False
        assert verify_transcript(bad_mixed) is False
    
    def test_transcript_verification_with_whitespace(self):
        """
        Test that verification handles leading/trailing whitespace.
        
        Verifies:
        - Whitespace stripping is consistent
        """
        valid_with_spaces = "  \n  This is a valid transcript with enough content to pass the length check. It has proper content and no markers.  \n  "
        
        assert verify_transcript(valid_with_spaces) is True
    
    def test_transcript_verification_rejects_non_string(self):
        """
        Test that non-string inputs are rejected.
        
        Verifies:
        - Type checking prevents crashes
        """
        assert verify_transcript(None) is False
        assert verify_transcript(123) is False
        assert verify_transcript([]) is False


class TestDiarizedTranscriptVerification:
    def test_diarized_transcript_may_say_action_items(self):
        text = (
            "[00:01] speaker_0: Okay, action items: Bipin owns the Jira migration.\n"
            "[00:09] speaker_1: And discussion topics: we still need the compliance review."
        )
        assert verify_transcript(text) is True

    def test_diarized_transcript_with_hours_and_names(self):
        text = "[1:02:03] Karl: Meeting subject: let us wrap up the quarterly planning review now."
        assert verify_transcript(text) is True

    def test_rendered_seglst_round_trip_passes(self):
        segments = validate_seglst(SAMPLE_SEGLST + [
            seg("speaker_1", 9.0, 12.0, "Action items: I will send the notes afterwards."),
        ])
        assert verify_transcript(render_seglst(segments)) is True

    def test_diarized_transcript_still_needs_length(self):
        assert verify_transcript("[00:01] speaker_0: Hi.") is False

    def test_unlabelled_summary_text_still_rejected(self):
        text = "Summary of the call. Action items: follow up with the vendor about the renewal."
        assert verify_transcript(text) is False


class TestSegLSTValidation:
    """Test suite for SegLST validation and rendering."""

    def test_valid_payload_is_sorted_and_cleaned(self):
        result = validate_seglst(SAMPLE_SEGLST)
        assert [s["start_time"] for s in result] == [1.68, 5.8, 6.0]

    def test_overlapping_segments_are_allowed(self):
        result = validate_seglst([seg("a", 0, 5, "one"), seg("b", 3, 8, "two")])
        assert len(result) == 2

    def test_empty_text_segments_are_dropped(self):
        result = validate_seglst([seg("a", 0, 1, "   "), seg("a", 1, 2, "kept")])
        assert [s["words"] for s in result] == ["kept"]

    @pytest.mark.parametrize(
        "payload",
        [
            {"text": "legacy shape"},
            [],
            ["not a dict"],
            [seg("", 0, 1, "x")],
            [seg("a", 5, 1, "x")],
            [seg("a", -1, 1, "x")],
            [seg("a", "0", 1, "x")],
            [{"speaker": "a", "start_time": 0, "end_time": 1, "words": ["x"]}],
            [seg("a", 0, 1, "   ")],
        ],
    )
    def test_invalid_payloads_return_none(self, payload):
        assert validate_seglst(payload) is None

    def test_render_merges_consecutive_same_speaker(self):
        text = render_seglst(validate_seglst(SAMPLE_SEGLST))
        assert text.splitlines() == [
            "[00:01] speaker_0: This meeting is to plan for Jira and compliance. Everyone ready?",
            "[00:06] speaker_1: Sounds good to me, let us get started.",
        ]

    def test_render_uses_hours_for_long_meetings(self):
        text = render_seglst([seg("a", 3700, 3705, "late")])
        assert text == "[1:01:40] a: late"

    def test_render_empty(self):
        assert render_seglst([]) == ""


class TestTranscriptionService:
    """Test suite for transcription service integration."""

    def _mock_response(self, payload):
        response = MagicMock()
        response.json.return_value = payload
        return response

    def test_successful_transcription_returns_segments(self, monkeypatch, synthetic_wav):
        monkeypatch.setenv("TRANSCRIBE_BASE_URL", "http://asus:8080")

        with patch("requests.post", return_value=self._mock_response(SAMPLE_SEGLST)) as mock_post:
            result = transcribe_audio_seglst(str(synthetic_wav))

        assert len(result) == 3
        call = mock_post.call_args
        assert call.args[0] == "http://asus:8080/transcribe"
        assert set(call.kwargs["files"]) == {"file"}
        assert "data" not in call.kwargs

    def test_session_id_is_overridden(self, monkeypatch, synthetic_wav):
        monkeypatch.setenv("TRANSCRIBE_BASE_URL", "http://asus:8080")

        with patch("requests.post", return_value=self._mock_response(SAMPLE_SEGLST)):
            result = transcribe_audio_seglst(str(synthetic_wav), session_id="drive-123")

        assert {s["session_id"] for s in result} == {"drive-123"}

    def test_endpoint_path_is_configurable(self, monkeypatch, synthetic_wav):
        monkeypatch.setenv("TRANSCRIBE_BASE_URL", "http://asus:8080/")
        monkeypatch.setenv("TRANSCRIBE_ENDPOINT_PATH", "v2/transcribe")

        with patch("requests.post", return_value=self._mock_response(SAMPLE_SEGLST)) as mock_post:
            transcribe_audio_seglst(str(synthetic_wav))

        assert mock_post.call_args.args[0] == "http://asus:8080/v2/transcribe"

    def test_http_error_returns_none_and_logs(self, monkeypatch, synthetic_wav, caplog):
        monkeypatch.setenv("TRANSCRIBE_BASE_URL", "http://asus:8080")

        with patch("requests.post", side_effect=requests.RequestException("Connection failed")):
            result = transcribe_audio_seglst(str(synthetic_wav))

        assert result is None
        assert any("error" in record.message.lower() for record in caplog.records)

    def test_timeout_returns_none_and_logs(self, monkeypatch, synthetic_wav, caplog):
        monkeypatch.setenv("TRANSCRIBE_BASE_URL", "http://asus:8080")
        monkeypatch.setenv("TRANSCRIBE_TIMEOUT_SECONDS", "5")

        with patch("requests.post", side_effect=requests.Timeout("Request timed out")) as mock_post:
            result = transcribe_audio_seglst(str(synthetic_wav))

        assert result is None
        assert any("timed out" in record.message.lower() for record in caplog.records)

    def test_missing_transcribe_base_url_raises_error(self, monkeypatch, synthetic_wav):
        monkeypatch.delenv("TRANSCRIBE_BASE_URL", raising=False)

        with pytest.raises(TranscriptionError):
            transcribe_audio_seglst(str(synthetic_wav))

    def test_invalid_response_json_returns_none(self, monkeypatch, synthetic_wav):
        monkeypatch.setenv("TRANSCRIBE_BASE_URL", "http://asus:8080")
        mock_response = MagicMock()
        mock_response.json.side_effect = ValueError("Invalid JSON")

        with patch("requests.post", return_value=mock_response):
            assert transcribe_audio_seglst(str(synthetic_wav)) is None

    def test_legacy_text_response_is_rejected(self, monkeypatch, synthetic_wav):
        monkeypatch.setenv("TRANSCRIBE_BASE_URL", "http://asus:8080")

        with patch("requests.post", return_value=self._mock_response({"text": "old shape"})):
            assert transcribe_audio_seglst(str(synthetic_wav)) is None

    def test_missing_audio_file_returns_none(self, monkeypatch, tmp_path):
        monkeypatch.setenv("TRANSCRIBE_BASE_URL", "http://asus:8080")

        with patch("requests.post") as mock_post:
            assert transcribe_audio_seglst(str(tmp_path / "missing.mp3")) is None
        mock_post.assert_not_called()


class TestTranscribeFile:
    """Test suite for high-level transcribe_file functions."""

    LONG_SEGLST = [
        seg("speaker_0", 0.0, 4.0, "This is a sufficiently long and valid transcript from our meeting."),
        seg("speaker_1", 4.0, 9.0, "We discussed plans without any problematic markers or issues at all."),
    ]

    def _mock_response(self, payload):
        response = MagicMock()
        response.json.return_value = payload
        return response

    def test_successful_transcription_returns_segments_and_text(self, monkeypatch, synthetic_wav):
        monkeypatch.setenv("TRANSCRIBE_BASE_URL", "http://asus:8080")

        with patch("requests.post", return_value=self._mock_response(self.LONG_SEGLST)):
            segments, text = transcribe_file_seglst(str(synthetic_wav))

        assert len(segments) == 2
        assert text.startswith("[00:00] speaker_0: This is a sufficiently long")
        assert "\n[00:04] speaker_1:" in text

    def test_transcribe_file_returns_text_only(self, monkeypatch, synthetic_wav):
        monkeypatch.setenv("TRANSCRIBE_BASE_URL", "http://asus:8080")

        with patch("requests.post", return_value=self._mock_response(self.LONG_SEGLST)):
            result = transcribe_file(str(synthetic_wav))

        assert isinstance(result, str)
        assert "speaker_1" in result

    def test_failed_transcription_returns_none(self, monkeypatch, synthetic_wav):
        monkeypatch.setenv("TRANSCRIBE_BASE_URL", "http://asus:8080")

        with patch("requests.post", side_effect=requests.RequestException("Service unavailable")):
            assert transcribe_file_seglst(str(synthetic_wav)) is None
            assert transcribe_file(str(synthetic_wav)) is None

    def test_too_short_transcript_returns_none(self, monkeypatch, synthetic_wav):
        monkeypatch.setenv("TRANSCRIBE_BASE_URL", "http://asus:8080")

        with patch("requests.post", return_value=self._mock_response([seg("a", 0, 1, "Short")])):
            assert transcribe_file_seglst(str(synthetic_wav)) is None


class TestServiceAvailability:
    def test_available_when_health_endpoint_answers(self, monkeypatch):
        monkeypatch.setenv("TRANSCRIBE_BASE_URL", "http://asus:8080/")
        with patch("transcribe.requests.get") as mock_get:
            mock_get.return_value.raise_for_status.return_value = None
            assert is_service_available() is True
        assert mock_get.call_args.args[0] == "http://asus:8080/openapi.json"

    def test_health_path_is_configurable(self, monkeypatch):
        monkeypatch.setenv("TRANSCRIBE_BASE_URL", "http://asus:8080")
        monkeypatch.setenv("TRANSCRIBE_HEALTH_PATH", "/health")
        with patch("transcribe.requests.get") as mock_get:
            is_service_available()
        assert mock_get.call_args.args[0] == "http://asus:8080/health"

    def test_unavailable_on_connection_error(self, monkeypatch, caplog):
        monkeypatch.setenv("TRANSCRIBE_BASE_URL", "http://asus:8080")
        with patch(
            "transcribe.requests.get",
            side_effect=requests.ConnectionError("Connection refused"),
        ):
            assert is_service_available() is False
        assert "unavailable" in caplog.text

    def test_unavailable_on_http_error(self, monkeypatch):
        monkeypatch.setenv("TRANSCRIBE_BASE_URL", "http://asus:8080")
        with patch("transcribe.requests.get") as mock_get:
            mock_get.return_value.raise_for_status.side_effect = requests.HTTPError("502")
            assert is_service_available() is False

    def test_missing_base_url_raises(self, monkeypatch):
        monkeypatch.delenv("TRANSCRIBE_BASE_URL", raising=False)
        with pytest.raises(TranscriptionError):
            is_service_available()


@pytest.mark.parametrize(
    "name,expected",
    [
        ("a.mp3", "audio/mpeg"),
        ("a.M4A", "audio/mp4"),
        ("a.ogg", "audio/ogg"),
        ("a.opus", "audio/ogg"),
        ("a.xyz", "application/octet-stream"),
    ],
)
def test_content_type_for_original_uploads(name, expected):
    assert _content_type_for_path(name) == expected
