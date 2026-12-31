import os
import re
import json
import logging
import requests


logger = logging.getLogger(__name__)


def extract_model_ids(payload):
    """Extract model IDs from common OpenAI-compatible /v1/models responses."""
    if isinstance(payload, dict):
        models = payload.get("data", [])
    elif isinstance(payload, list):
        models = payload
    else:
        return []

    model_ids = []
    for model in models:
        if isinstance(model, dict):
            model_id = model.get("id") or model.get("name")
        else:
            model_id = str(model)
        if model_id:
            model_ids.append(model_id)
    return model_ids


def looks_like_model_not_found(status_code, body_text, exception_text=""):
    """Return True when a service response indicates the requested model is unavailable."""
    text = f"{body_text or ''} {exception_text or ''}".lower()
    if status_code not in {400, 404, 422}:
        return False
    return "model" in text and any(
        marker in text
        for marker in [
            "not found",
            "does not exist",
            "not exist",
            "not served",
            "not available",
            "unknown model",
        ]
    )


DEFAULT_MAX_INPUT_CHARS = 80000
DEFAULT_MAX_TOKENS = 32768

SYSTEM_PROMPT = (
    "You are an expert meeting summarizer. "
    "Analyze the provided meeting transcript and generate a structured and DETAILED summary in JSON format. "
    "Group discussion subjects and topics by person where possible. "
    "Return ONLY valid JSON with no markdown or code fences."
)

SPEAKER_RULES = (
    "The transcript lines look like '[MM:SS] speaker_N: text'. The speaker_N labels come from automatic "
    "diarization: they are consistent across the whole transcript, but one person may be split across "
    "several labels. Work out each speaker's real name from the dialogue only: self-introductions, being "
    "addressed by name just before that speaker replies, or roll calls. Do not guess; if there is no clear "
    "evidence for a label, its name is null. Several labels may map to the same name. People who are only "
    "mentioned or discussed are not meeting participants. Wherever a speaker's name is known, use the name "
    "instead of the speaker_N label in the summary; otherwise use the label as-is."
)

SCHEMA_PROMPT = (
    "Return JSON with the exact keys:\n"
    "meeting_subject (string), speakers (array of strings), "
    "participants (array of objects, one per person who spoke, each with 'speaker' (their name, or their "
    "speaker_N label when the name is unknown) and 'contributions' (array of 2-6 specific strings covering "
    "the points they made, positions they took, questions they raised and commitments they gave)), "
    "action_items (array of objects with 'assigned_to' and 'action' fields; each action must be specific "
    "enough to act on without reading the transcript), "
    "discussion_topics (array of objects, one per distinct subject discussed, so cover every subject "
    "rather than merging them, at most 20 and as many as the meeting needs; each has 'topic' and 'details' "
    "fields: 'topic' is a short title and "
    "'details' is a thorough paragraph of 4-8 sentences covering what was said and by whom, concrete facts "
    "such as names, numbers, dates and tools, the reasoning, decisions made, and open questions; never a "
    "one-line summary), resourcing (array of strings), "
    "speaker_map (object mapping every speaker_N label that appears in the transcript to a real name "
    "string, or null when unknown)."
)

SUMMARY_LIST_KEYS = ["speakers", "discussion_topics", "resourcing"]
SPEAKER_LABEL_RE = re.compile(r"^\[[^\]]*\]\s*(\S+):", re.MULTILINE)
TRANSCRIPT_TURN_RE = re.compile(r"^\[[^\]]*\]\s*(\S+):[ \t]*(.*)$", re.MULTILINE)


def parse_json_object(message):
    """
    Parse a JSON object from model output.

    Accepts bare JSON, JSON wrapped in markdown code fences, or JSON surrounded
    by stray prose. Raises json.JSONDecodeError if no object can be parsed.
    """
    try:
        return json.loads(message)
    except json.JSONDecodeError as first_error:
        text = message.strip()
        fenced = re.match(r"^```[a-zA-Z]*\s*(.*?)\s*```$", text, re.DOTALL)
        if fenced:
            text = fenced.group(1)
        start, end = text.find("{"), text.rfind("}")
        if start != -1 and end > start:
            try:
                return json.loads(text[start:end + 1])
            except json.JSONDecodeError:
                pass
        raise first_error


def get_max_tokens():
    """Return the max_tokens cap for one summarization request (reasoning + answer)."""
    return int(os.getenv("SUMMARIZER_MAX_TOKENS", str(DEFAULT_MAX_TOKENS)))


def get_max_input_chars():
    """Return the largest transcript size (characters) summarized in a single request."""
    return int(os.getenv("SUMMARIZER_MAX_INPUT_CHARS", str(DEFAULT_MAX_INPUT_CHARS)))


def split_transcript(transcript, max_chars):
    """
    Split a transcript into consecutive windows of at most max_chars characters.

    Splits only at line (speaker turn) boundaries. A single line longer than
    max_chars is hard-split.
    """
    windows = []
    current = []
    current_len = 0

    def flush():
        nonlocal current, current_len
        if current:
            windows.append("\n".join(current))
            current, current_len = [], 0

    for line in transcript.splitlines():
        while len(line) > max_chars:
            flush()
            windows.append(line[:max_chars])
            line = line[max_chars:]
        added = len(line) + (1 if current else 0)
        if current and current_len + added > max_chars:
            flush()
            added = len(line)
        current.append(line)
        current_len += added
    flush()
    return windows


def extract_speaker_labels(transcript):
    """Return the set of speaker labels that appear in a rendered transcript."""
    return set(SPEAKER_LABEL_RE.findall(transcript))


def word_counts_by_label(transcript):
    """Count words spoken per speaker label in a rendered transcript."""
    counts = {}
    for label, text in TRANSCRIPT_TURN_RE.findall(transcript):
        counts[label] = counts.get(label, 0) + len(text.split())
    return counts


def _normalize_participants(participants):
    """Coerce model participant entries to [{'speaker': str, 'contributions': [str]}]."""
    normalized = []
    if not isinstance(participants, list):
        return normalized
    for entry in participants:
        if not isinstance(entry, dict):
            continue
        speaker = entry.get("speaker") or entry.get("name")
        if not isinstance(speaker, str) or not speaker.strip():
            continue
        contributions = entry.get("contributions") or []
        if isinstance(contributions, str):
            contributions = [contributions]
        if not isinstance(contributions, list):
            contributions = []
        normalized.append(
            {
                "speaker": speaker.strip(),
                "contributions": [c.strip() for c in contributions if isinstance(c, str) and c.strip()],
            }
        )
    return normalized


def build_participants(participants, transcript, names):
    """
    Build the per-speaker section from the model's participants and the transcript.

    For diarized transcripts, one entry per person who actually spoke (labels
    mapped to the same name are combined), ordered by words spoken, each with
    word_share_pct computed from the transcript, and the model's contributions
    for that person (matched case-insensitively). Entries for people who never
    spoke are dropped. For unlabelled transcripts the model's entries are kept
    without a word share.
    """
    model_entries = _normalize_participants(participants)
    counts = word_counts_by_label(transcript)

    if not counts:
        return model_entries

    person_words = {}
    for label, count in counts.items():
        person = names.get(label) or label
        person_words[person] = person_words.get(person, 0) + count
    total = sum(person_words.values()) or 1

    contributions = {}
    for entry in model_entries:
        contributions.setdefault(entry["speaker"].lower(), []).extend(entry["contributions"])

    result = []
    for person, count in sorted(person_words.items(), key=lambda item: -item[1]):
        result.append(
            {
                "speaker": person,
                "word_share_pct": round(100 * count / total, 1),
                "contributions": _dedupe(contributions.pop(person.lower(), [])),
            }
        )
    if contributions:
        logger.info(f"Dropped participant entries for non-speakers: {sorted(contributions)}")
    return result


def _dedupe(items):
    seen = set()
    result = []
    for item in items:
        key = json.dumps(item, sort_keys=True) if not isinstance(item, str) else item.strip().lower()
        if key not in seen:
            seen.add(key)
            result.append(item)
    return result


def merge_summaries(partials):
    """
    Deterministically merge partial summaries (fallback when the LLM merge fails).

    Concatenates and de-duplicates list fields, merges speaker maps (first
    non-null name wins) and uses the first non-empty meeting_subject.
    """
    merged = {
        "meeting_subject": next(
            (p.get("meeting_subject") for p in partials if p.get("meeting_subject")), ""
        ),
        "action_items": _dedupe(
            item for p in partials for item in (p.get("action_items") or [])
        ),
        "speaker_map": {},
    }
    for key in SUMMARY_LIST_KEYS:
        merged[key] = _dedupe(item for p in partials for item in (p.get(key) or []))
    # Entries for the same person are combined later by build_participants.
    merged["participants"] = [
        entry for p in partials for entry in (p.get("participants") or [])
    ]
    for p in partials:
        speaker_map = p.get("speaker_map")
        if isinstance(speaker_map, dict):
            for label, name in speaker_map.items():
                if merged["speaker_map"].get(label) is None:
                    merged["speaker_map"][label] = name
    return merged


def _clean_speaker_map(speaker_map, labels):
    """Keep only entries for labels present in the transcript with a usable name."""
    if not isinstance(speaker_map, dict):
        return {}
    cleaned = {}
    for label, name in speaker_map.items():
        if label not in labels:
            continue
        if isinstance(name, str) and name.strip() and name.strip() not in labels:
            cleaned[label] = name.strip()
        else:
            cleaned[label] = None
    return cleaned


def apply_speaker_map(summary, transcript):
    """
    Validate the model's speaker_map against the transcript and use it.

    - Drops map entries for labels that do not occur in the transcript
      (hallucinated labels) and names that are themselves labels.
    - Replaces remaining speaker_N labels in every summary string with the
      mapped names.
    - Rebuilds the speakers list from the labels that spoke (names where known,
      de-duplicated since several labels may be one person), which excludes
      people who were only mentioned.
    - Builds the participants section (see build_participants): one entry
      per person who spoke with their word share and contributions.
    - Leaves legacy transcripts without speaker labels untouched apart from
      removing any speaker_map the model invented.
    """
    labels = extract_speaker_labels(transcript)
    speaker_map = _clean_speaker_map(summary.get("speaker_map"), labels)

    names = {label: name for label, name in speaker_map.items() if name}
    if names:
        pattern = re.compile(
            r"(?<![\w])(" + "|".join(re.escape(l) for l in sorted(names, key=len, reverse=True)) + r")(?![\w])"
        )

        def replace(value):
            if isinstance(value, str):
                return pattern.sub(lambda m: names[m.group(1)], value)
            if isinstance(value, list):
                return [replace(v) for v in value]
            if isinstance(value, dict):
                return {k: replace(v) for k, v in value.items()}
            return value

        summary = {k: replace(v) for k, v in summary.items() if k != "speaker_map"}
    else:
        summary = {k: v for k, v in summary.items() if k != "speaker_map"}

    if labels:
        # Participants are exactly the labels that spoke; the model's own list tends
        # to include people who were merely mentioned.
        ordered = sorted(labels, key=lambda l: [int(t) if t.isdigit() else t for t in re.split(r"(\d+)", l)])
        summary["speakers"] = _dedupe([names.get(label) or label for label in ordered])
        summary["speaker_map"] = speaker_map
    elif isinstance(summary.get("speakers"), list):
        summary["speakers"] = _dedupe(summary["speakers"])

    participants = build_participants(summary.get("participants"), transcript, names)
    if participants:
        summary["participants"] = participants
    else:
        summary.pop("participants", None)
    return summary


class SummarizerClient:
    """
    Client for interacting with summarization LLM services.
    
    Supports three providers:
    - docker: local Ollama/docker container with libcudart
    - lmstudio: local LM Studio application
    - openrouter: OpenRouter API (https://openrouter.ai)
    
    All providers must support OpenAI-compatible /v1/chat/completions endpoint.
    """
    
    def __init__(self, provider, base_url=None, api_key=None, model=None):
        """
        Initialize summarizer client.
        
        Args:
            provider (str): One of 'docker', 'lmstudio', 'openrouter'
            base_url (str, optional): For docker/lmstudio: http://host:port
                                      For openrouter: ignored (always https://openrouter.ai/api)
            api_key (str, optional): Bearer token for openrouter only
            model (str, optional): Model name to use
        """
        self.provider = provider.lower()
        self.base_url = base_url.rstrip("/") if base_url else None
        self.api_key = api_key
        self.model = model
        self.last_error = None
        
        if self.provider not in ["docker", "lmstudio", "openrouter"]:
            raise ValueError(f"Unknown provider: {provider}. Must be docker, lmstudio, or openrouter.")
        
        logger.info(f"Initialized SummarizerClient: provider={self.provider}, model={self.model}")

    def _record_error(self, message):
        """Save and log the latest summarization failure reason."""
        self.last_error = message
        logger.error(message)

    def _get_models_endpoint(self):
        """Return the OpenAI-compatible models endpoint for this provider."""
        if self.provider == "openrouter":
            return "https://openrouter.ai/api/v1/models"

        if not self.base_url:
            raise ValueError(f"{self.provider} provider requires base_url")

        if self.base_url.endswith("/v1/chat/completions"):
            return self.base_url[: -len("/chat/completions")] + "/models"
        if self.base_url.endswith("/v1"):
            return f"{self.base_url}/models"
        return f"{self.base_url}/v1/models"

    def list_available_models(self, timeout=30):
        """List available model IDs from the configured provider."""
        endpoint = self._get_models_endpoint()
        headers = self._build_headers()
        try:
            response = requests.get(endpoint, headers=headers, timeout=timeout)
            response.raise_for_status()
            model_ids = extract_model_ids(response.json())
        except Exception as e:
            self._record_error(f"Unable to list summarizer models from {endpoint}: {e}")
            return []

        if not model_ids:
            self._record_error(f"No summarizer models returned from {endpoint}")
            return []

        logger.info(f"Available summarizer models: {model_ids}")
        return model_ids

    def _fallback_models(self, timeout):
        """Return candidate fallback models excluding the currently failing model."""
        return [model for model in self.list_available_models(timeout=timeout) if model != self.model]
    
    def _get_endpoint(self):
        """
        Get the chat completions endpoint for this provider.
        
        DYNAMIC ENDPOINT DETECTION (docker + lmstudio only):
          base = SUMMARIZER_BASE_URL.rstrip("/")
          if   base.endswith("/v1/chat/completions") → use as-is
          elif base.endswith("/v1")                  → append "/chat/completions"
          else                                       → append "/v1/chat/completions"
        
        Returns:
            str: Full URL to /v1/chat/completions endpoint
        """
        if self.provider == "openrouter":
            return "https://openrouter.ai/api/v1/chat/completions"
        
        # docker or lmstudio
        if not self.base_url:
            raise ValueError(f"{self.provider} provider requires base_url")
        
        # Dynamic endpoint detection
        if self.base_url.endswith("/v1/chat/completions"):
            return self.base_url
        elif self.base_url.endswith("/v1"):
            return f"{self.base_url}/chat/completions"
        else:
            return f"{self.base_url}/v1/chat/completions"
    
    def _build_body(self, system_prompt, user_prompt, no_reasoning=False):
        """
        Build a chat completions request body.

        Docker: no stream field
        LMStudio / OpenRouter: include "stream": false
        (response_format is intentionally not sent; the prompt asks for bare JSON)
        """
        body = {
            "model": self.model,
            # Hard cap (reasoning + answer) to force the engine to yield or stop infinite loops
            "max_tokens": get_max_tokens(),
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
        }

        if self.provider in ["lmstudio", "openrouter"]:
            body["stream"] = False

        # Optional vLLM chat-template switches, e.g. {"enable_thinking": false} to stop
        # reasoning models from spending the whole token budget on hidden reasoning.
        template_kwargs = os.getenv(
            "SUMMARIZER_NO_REASONING_KWARGS" if no_reasoning else "SUMMARIZER_CHAT_TEMPLATE_KWARGS"
        )
        if template_kwargs:
            try:
                body["chat_template_kwargs"] = json.loads(template_kwargs)
            except json.JSONDecodeError as e:
                logger.warning(f"Ignoring invalid chat template kwargs {template_kwargs!r}: {e}")

        return body

    def _build_request_body(self, transcript):
        """Build the request body for summarizing a whole transcript in one call."""
        return self._build_body(SYSTEM_PROMPT, self._summary_prompt(transcript))

    @staticmethod
    def _summary_prompt(transcript, part=None, total=None):
        """User prompt for a whole transcript, or for one part of a long one."""
        if part is None:
            scope = "this meeting transcript"
        else:
            scope = (
                f"part {part} of {total} of a long meeting transcript. Summarize only this part; "
                f"the parts will be merged afterwards"
            )
        return (
            f"Please give a VERY DETAILED summary of {scope} where topics are grouped by topics, "
            f"detailed and SPECIFIC action items are grouped by assignee, and identify any decisions made. "
            f"{SPEAKER_RULES} {SCHEMA_PROMPT}\n\n"
            f"Transcript:\n{transcript}"
        )

    @staticmethod
    def _merge_prompt(partials):
        return (
            "Below are JSON summaries of consecutive parts of ONE meeting. Merge them into a single "
            "final summary: combine duplicate topics and action items, keep every specific action item, "
            "decision and owner, choose one meeting_subject for the whole meeting, and merge the "
            "speaker_map entries (prefer a real name over null; keep labels that never got a name as null), "
            "and merge participants entries for the same person, combining their contributions. "
            f"{SCHEMA_PROMPT}\n\nPartial summaries:\n{json.dumps(partials, indent=1)}"
        )

    def _build_headers(self):
        """
        Build HTTP headers for request.
        
        Docker: no auth header
        LMStudio: no auth header
        OpenRouter: Authorization: Bearer {api_key}
        
        Returns:
            dict: Headers for request
        """
        headers = {
            "Content-Type": "application/json",
        }
        
        if self.provider == "openrouter":
            if not self.api_key:
                raise ValueError("OpenRouter requires SUMMARIZER_API_KEY")
            headers["Authorization"] = f"Bearer {self.api_key}"
        
        return headers
    
    def _chat_json(self, system_prompt, user_prompt, timeout, no_reasoning=False):
        """
        POST one chat completion and parse the reply as a JSON object.

        Handles model discovery fallback. Returns the parsed dict, or None with
        self.last_error set.
        """
        endpoint = self._get_endpoint()
        headers = self._build_headers()
        body = self._build_body(system_prompt, user_prompt, no_reasoning)

        logger.info(f"Sending summarization request to {self.provider} ({endpoint})")

        try:
            response = requests.post(
                endpoint,
                json=body,
                headers=headers,
                timeout=timeout
            )
            response.raise_for_status()

        except requests.Timeout as e:
            self._record_error(
                f"Summarization timed out after {timeout}s calling {endpoint}: {e}"
            )
            return None

        except requests.RequestException as e:
            response = getattr(e, "response", None)
            if response is not None:
                status = getattr(response, "status_code", "unknown")
                body_text = getattr(response, "text", "") or ""
                if looks_like_model_not_found(status, body_text, str(e)):
                    logger.warning(
                        "Summarizer model %s was not found; attempting model discovery",
                        self.model,
                    )
                    for fallback_model in self._fallback_models(timeout=min(timeout, 30)):
                        logger.info("Retrying summarization with discovered model: %s", fallback_model)
                        self.model = fallback_model
                        body = self._build_body(system_prompt, user_prompt, no_reasoning)
                        try:
                            response = requests.post(
                                endpoint,
                                json=body,
                                headers=headers,
                                timeout=timeout,
                            )
                            response.raise_for_status()
                            break
                        except requests.RequestException as fallback_error:
                            self._record_error(
                                "Summarization fallback model failed: "
                                f"model={fallback_model}, endpoint={endpoint}, exception={fallback_error}"
                            )
                    else:
                        return None
                else:
                    self._record_error(
                        "Summarization service error: "
                        f"provider={self.provider}, endpoint={endpoint}, "
                        f"status={status}, body={body_text[:500]}, exception={e}"
                    )
                    return None
            else:
                self._record_error(
                    "Summarization service error: "
                    f"provider={self.provider}, endpoint={endpoint}, exception={e}"
                )
                return None

        # Parse response
        try:
            result = response.json()

            # Extract message content (OpenAI-compatible format)
            if "choices" not in result or not result["choices"]:
                self._record_error(
                    "Invalid summarization response: missing choices array"
                )
                return None

            choice = result["choices"][0]
            message = choice.get("message", {}).get("content", "")
            truncated = choice.get("finish_reason") == "length"

            if truncated and not no_reasoning and self._can_retry_without_reasoning():
                # A reasoning model can spend the whole token budget thinking. If the
                # reply was cut off before a complete answer, retry with reasoning off.
                complete = False
                if message:
                    try:
                        parse_json_object(message)
                        complete = True
                    except json.JSONDecodeError:
                        pass
                if not complete:
                    logger.warning(
                        "Summarizer hit max_tokens (%s) before finishing (usage=%s); "
                        "retrying with reasoning disabled",
                        body.get("max_tokens"),
                        result.get("usage"),
                    )
                    return self._chat_json(system_prompt, user_prompt, timeout, no_reasoning=True)

            if not message:
                self._record_error("Invalid summarization response: empty message content")
                return None

            # Parse JSON from message content
            try:
                parsed = parse_json_object(message)
            except json.JSONDecodeError as e:
                self._record_error(
                    f"Failed to parse summary JSON: {e}; "
                    f"content_preview={message[:500]}"
                )
                logger.debug(f"Message content: {message[:200]}")
                return None

            if not isinstance(parsed, dict):
                self._record_error(
                    f"Summary JSON is not an object: {type(parsed).__name__}"
                )
                return None
            return parsed

        except Exception as e:
            self.last_error = f"Unexpected error during summarization: {e}"
            logger.exception(self.last_error)
            return None

    @staticmethod
    def _can_retry_without_reasoning():
        return bool(os.getenv("SUMMARIZER_NO_REASONING_KWARGS"))

    def _reduce(self, partials, max_chars, timeout):
        """
        Merge partial summaries into one with the LLM.

        Merges in batches when the partials do not fit in one request, repeating
        until a single summary remains. If an LLM merge fails, falls back to a
        deterministic merge so the (expensive) map step is not wasted.
        """
        def merge(batch):
            merged = self._chat_json(SYSTEM_PROMPT, self._merge_prompt(batch), timeout)
            if merged is None:
                logger.warning(
                    "LLM merge of %d partial summaries failed (%s); using deterministic merge",
                    len(batch),
                    self.last_error,
                )
                merged = merge_summaries(batch)
            return merged

        while len(partials) > 1:
            if len(json.dumps(partials)) <= max_chars:
                return merge(partials)

            batches, batch, size = [], [], 0
            for partial in partials:
                partial_size = len(json.dumps(partial))
                if len(batch) >= 2 and size + partial_size > max_chars:
                    batches.append(batch)
                    batch, size = [], 0
                batch.append(partial)
                size += partial_size
            if batch:
                batches.append(batch)

            partials = [merge(b) if len(b) > 1 else b[0] for b in batches]

        return partials[0]

    def summarize(self, transcript, timeout=120):
        """
        Summarize a transcript using the configured provider.

        Transcripts longer than SUMMARIZER_MAX_INPUT_CHARS (default 80000) are
        split at speaker-turn boundaries, each part is summarized, and the
        partial summaries are merged. The speaker_map returned by the model is
        validated against the transcript and applied to the summary text.

        Args:
            transcript (str): Meeting transcript text
            timeout (int): Request timeout in seconds, per request (default: 120)

        Returns:
            dict: Parsed summary with keys: meeting_subject, speakers, participants,
                  action_items, discussion_topics, resourcing, and speaker_map
                  (when the transcript has speaker labels); or None if a request
                  failed
        """
        self.last_error = None
        max_chars = get_max_input_chars()
        windows = split_transcript(transcript, max_chars) if len(transcript) > max_chars else [transcript]

        if len(windows) == 1:
            summary = self._chat_json(SYSTEM_PROMPT, self._summary_prompt(windows[0]), timeout)
        else:
            logger.info(
                f"Transcript is {len(transcript)} chars; summarizing in {len(windows)} parts "
                f"(SUMMARIZER_MAX_INPUT_CHARS={max_chars})"
            )
            partials = []
            for index, window in enumerate(windows, start=1):
                logger.info(f"Summarizing part {index}/{len(windows)}")
                partial = self._chat_json(
                    SYSTEM_PROMPT,
                    self._summary_prompt(window, part=index, total=len(windows)),
                    timeout,
                )
                if partial is None:
                    self._record_error(
                        f"Summarization of part {index}/{len(windows)} failed: {self.last_error}"
                    )
                    return None
                partials.append(partial)
            summary = self._reduce(partials, max_chars, timeout)

        if summary is None:
            return None

        logger.info("Summarization successful")
        return apply_speaker_map(summary, transcript)


def build_from_env():
    """
    Create a SummarizerClient from environment variables.
    
    Environment variables required:
    - SUMMARIZER_PROVIDER: docker | lmstudio | openrouter
    - SUMMARIZER_BASE_URL: for docker/lmstudio (host:port format)
    - SUMMARIZER_API_KEY: for openrouter only
    - SUMMARIZER_MODEL: model name for docker/lmstudio
    - OPENROUTER_MODEL: routing string for openrouter only
    - SUMMARIZER_TIMEOUT_SECONDS: optional, default 120
    
    Returns:
        SummarizerClient: Configured client instance
        
    Raises:
        ValueError: If required environment variables are missing or invalid
    """
    provider = os.getenv("SUMMARIZER_PROVIDER")
    if not provider:
        raise ValueError("SUMMARIZER_PROVIDER not set in .env")
    
    provider = provider.lower()
    
    if provider in ["docker", "lmstudio"]:
        base_url = os.getenv("SUMMARIZER_BASE_URL")
        if not base_url:
            raise ValueError(f"{provider} provider requires SUMMARIZER_BASE_URL")
        
        model = os.getenv("SUMMARIZER_MODEL")
        if not model:
            raise ValueError(f"{provider} provider requires SUMMARIZER_MODEL")
        
        return SummarizerClient(
            provider=provider,
            base_url=base_url,
            model=model
        )
    
    elif provider == "openrouter":
        api_key = os.getenv("SUMMARIZER_API_KEY")
        if not api_key:
            raise ValueError("openrouter provider requires SUMMARIZER_API_KEY")
        
        model = os.getenv("OPENROUTER_MODEL")
        if not model:
            raise ValueError("openrouter provider requires OPENROUTER_MODEL")
        
        return SummarizerClient(
            provider="openrouter",
            api_key=api_key,
            model=model
        )
    
    else:
        raise ValueError(f"Unknown SUMMARIZER_PROVIDER: {provider}")
