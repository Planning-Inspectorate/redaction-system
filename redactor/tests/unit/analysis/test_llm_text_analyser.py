import hashlib
import os
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import MagicMock, Mock, patch

import pytest
from openai import (
    APIConnectionError,
    APIStatusError,
    BadRequestError,
    ConflictError,
    InternalServerError,
    LengthFinishReasonError,
    RateLimitError,
)
from pydantic import ValidationError
from tenacity import stop_after_attempt, wait_none

from src.analysis.text import (
    MAX_RETRY_WAIT_SECONDS,
    LLMTextAnalyser,
    LLMTextAnalyserConfig,
    get_chunk_id,
    handle_last_retry_error,
    is_transient_api_error,
    merge_redaction_decisions,
    update_max_tokens,
    wait_for_retry_after,
)
from src.monitoring import LoggingUtil
from src.types import (
    LLMDetailedRedactionResultFormat,
    LLMExclusionDecision,
    LLMRedactionDecision,
    LLMRedactionResultFormat,
    LLMTextRedactionResult,
)

MODULE = "src.analysis.text"


@pytest.fixture(autouse=True)
def _clear_shared_limits():
    LLMTextAnalyser._SHARED_LIMITS.clear()
    LLMTextAnalyser._CLIENT = None
    yield
    LLMTextAnalyser._SHARED_LIMITS.clear()
    LLMTextAnalyser._CLIENT = None


class MockLLMChatCompletion:
    def __init__(self, choices, usage):
        self.choices = choices
        self.usage = usage


class MockLLMChatCompletionChoice:
    def __init__(self, message):
        self.message = message


class MockLLMChatCompletionChoiceMessage:
    def __init__(self, parsed):
        self.parsed = parsed


class MockLLMChatCompletionUsage:
    def __init__(self, prompt_tokens, completion_tokens):
        self.prompt_tokens = prompt_tokens
        self.completion_tokens = completion_tokens
        self.total_tokens = prompt_tokens + completion_tokens


class MockOpenAIAPIResponse:
    request = None
    status_code = None

    def __init__(self, status_code=None, headers=None):
        self.status_code = status_code
        self.headers = headers or {}


def _status_error(error_class, status_code=None, headers=None):
    return error_class(
        "message",
        response=MockOpenAIAPIResponse(status_code, headers),
        body="body",
    )


def _retry_state(exception, attempt_number=1):
    return Mock(
        outcome=Mock(exception=Mock(return_value=exception)),
        attempt_number=attempt_number,
    )


@pytest.mark.parametrize(
    "exception",
    [
        APIConnectionError(request=Mock()),
        _status_error(RateLimitError, 429),
        _status_error(ConflictError, 409),
        _status_error(InternalServerError, 500),
        _status_error(APIStatusError, 408),
    ],
)
def test__is_transient_api_error(exception):
    assert is_transient_api_error(exception)


@pytest.mark.parametrize(
    "exception",
    [
        _status_error(BadRequestError, 400),
        _status_error(APIStatusError, 404),
        ValueError("not an API error"),
    ],
)
def test__is_transient_api_error__not_transient(exception):
    assert not is_transient_api_error(exception)


@pytest.mark.parametrize(
    ("headers", "expected_wait"),
    [
        ({"retry-after-ms": "2500"}, 2.5),
        ({"retry-after": "3"}, 3.0),
        ({"retry-after-ms": "1500", "retry-after": "2"}, 1.5),
        ({"retry-after": "600"}, MAX_RETRY_WAIT_SECONDS),
    ],
)
def test__wait_for_retry_after__uses_header(headers, expected_wait):
    exception = _status_error(RateLimitError, 429, headers)

    assert wait_for_retry_after(_retry_state(exception)) == expected_wait


@pytest.mark.parametrize(
    "exception",
    [
        _status_error(RateLimitError, 429),
        _status_error(RateLimitError, 429, {"retry-after": "Wed, 21 Oct 2026"}),
        TimeoutError("no response"),
    ],
)
def test__wait_for_retry_after__falls_back_to_exponential_backoff(exception):
    wait = wait_for_retry_after(_retry_state(exception, attempt_number=3))

    assert 1 <= wait <= MAX_RETRY_WAIT_SECONDS


TOKEN_RATE_LIMIT = 3000000
REQUEST_RATE_LIMIT = 3000


def test_handle_last_retry_error():
    retry_state = Mock()
    retry_state.outcome = Mock()
    retry_state.outcome.exception.return_value = Exception(
        "Test exception for last retry"
    )
    handle_last_retry_error(retry_state)
    LoggingUtil.log_info.assert_called_with(
        "All retry attempts failed: Test exception for last retry\n"
        "Returning None for this chunk."
    )


class TestUpdateMaxTokens:
    def test_updates_tokens(self):
        retry_state = Mock()
        retry_state.kwargs = {"max_completion_tokens": 1000}
        update_max_tokens(retry_state)
        LoggingUtil.log_info.assert_called_with(
            "Updating max_completion_tokens to 2000 for next attempt."
        )
        assert retry_state.kwargs["max_completion_tokens"] == 2000

    def test_caps_at_max_tokens(self):
        retry_state = Mock()
        retry_state.kwargs = {"max_completion_tokens": 20000}
        update_max_tokens(retry_state)
        LoggingUtil.log_info.assert_called_with(
            "Updating max_completion_tokens to 32000 for next attempt."
        )
        assert retry_state.kwargs["max_completion_tokens"] == 32000

    def test_defaults_to_analyser_limit(self):
        retry_state = Mock()
        retry_state.kwargs = {}
        retry_state.args = (
            Mock(config=LLMTextAnalyserConfig(model="gpt-5.6-luna", max_tokens=1500)),
        )
        update_max_tokens(retry_state)
        LoggingUtil.log_info.assert_called_with(
            "Updating max_completion_tokens to 3000 for next attempt."
        )
        assert retry_state.kwargs["max_completion_tokens"] == 3000

    def test_no_analyser_limit(self):
        retry_state = Mock()
        retry_state.kwargs = {}
        retry_state.args = (
            Mock(config=LLMTextAnalyserConfig(model="gpt-5.6-luna", max_tokens=None)),
        )
        update_max_tokens(retry_state)
        assert retry_state.kwargs["max_completion_tokens"] == 2000


def _decision(
    text,
    clause_ids=("T1",),
    confidence="high",
    reason="a reason",
    data_subject="third_party",
):
    return LLMRedactionDecision(
        text=text,
        data_subject=data_subject,
        clause_ids=list(clause_ids),
        reason=reason,
        confidence=confidence,
    )


def _exclusion(text):
    return LLMExclusionDecision(text=text, clause_ids=["D1"], reason="councillor")


def create_mock_detailed_chat_completion(redactions, excluded=()):
    return MockLLMChatCompletion(
        choices=[
            MockLLMChatCompletionChoice(
                message=MockLLMChatCompletionChoiceMessage(
                    parsed=LLMDetailedRedactionResultFormat(
                        redactions=list(redactions), excluded=list(excluded)
                    )
                )
            )
        ],
        usage=MockLLMChatCompletionUsage(prompt_tokens=5, completion_tokens=4),
    )


def test_get_chunk_id():
    """
    - Given some chunk text
    - When I get its chunk ID
    - Then it is the first 16 hex characters of the text's SHA-256 digest, so it
      is the same in every process
    """
    expected = hashlib.sha256(b"chunk A").hexdigest()[:16]

    assert get_chunk_id("chunk A") == expected
    assert get_chunk_id("chunk B") != expected


class TestMergeRedactionDecisions:
    def test_merged_decision_is_highest_confidence(self):
        """
        - Given two chunks that both redact a span with different clauses and confidence
        - When I merge their decisions
        - Then there is one decision for the span with the highest confidence, every
        clause and data subject, and one occurrence per chunk with its reason
        """
        first = LLMDetailedRedactionResultFormat(
            redactions=[_decision("Joan Brown", ["T1"], "low", "first reason")],
            excluded=[_exclusion("Cllr Raj Patel")],
        )
        second = LLMDetailedRedactionResultFormat(
            redactions=[
                _decision(
                    "Joan Brown", ["T1", "M2"], "high", "second reason", "author"
                ),
                _decision("Mary Jones"),
            ],
            excluded=[],
        )

        redactions, excluded = merge_redaction_decisions([(0, first), (1, second)])

        assert redactions == (
            {
                "text": "Joan Brown",
                "confidence": "high",
                "clause_ids": ["T1", "M2"],
                "data_subjects": ["third_party", "author"],
                "chunk_count": 2,
                "occurrences": [
                    {
                        "chunk_index": 0,
                        "data_subject": "third_party",
                        "clause_ids": ["T1"],
                        "reason": "first reason",
                        "confidence": "low",
                    },
                    {
                        "chunk_index": 1,
                        "data_subject": "author",
                        "clause_ids": ["T1", "M2"],
                        "reason": "second reason",
                        "confidence": "high",
                    },
                ],
            },
            {
                "text": "Mary Jones",
                "confidence": "high",
                "clause_ids": ["T1"],
                "data_subjects": ["third_party"],
                "chunk_count": 1,
                "occurrences": [
                    {
                        "chunk_index": 1,
                        "data_subject": "third_party",
                        "clause_ids": ["T1"],
                        "reason": "a reason",
                        "confidence": "high",
                    },
                ],
            },
        )
        assert excluded == (
            {
                "text": "Cllr Raj Patel",
                "clause_ids": ["D1"],
                "conflicts_with_redaction": False,
                "chunk_count": 1,
                "occurrences": [
                    {
                        "chunk_index": 0,
                        "clause_ids": ["D1"],
                        "reason": "councillor",
                    },
                ],
            },
        )

    @pytest.mark.parametrize(
        "excluded_text,redacted_text",
        [
            ("Mary Jones", "Mary Jones"),
            # A term wrapped onto two lines in one chunk is still a conflict
            ("Mary\nJones", "Mary Jones"),
        ],
    )
    def test_exclusion_redacted_elsewhere_is_flagged(
        self, excluded_text, redacted_text
    ):
        """
        - Given a span that one chunk excludes and another chunk redacts, even if the
          two differ only by line breaks
        - When I merge their decisions
        - Then the exclusion is kept and flagged as conflicting with a redaction
        """
        first = LLMDetailedRedactionResultFormat(
            redactions=[], excluded=[_exclusion(excluded_text)]
        )
        second = LLMDetailedRedactionResultFormat(
            redactions=[_decision(redacted_text)], excluded=[]
        )

        redactions, excluded = merge_redaction_decisions([(0, first), (1, second)])

        assert [r["text"] for r in redactions] == [redacted_text]
        assert [(e["text"], e["conflicts_with_redaction"]) for e in excluded] == [
            (excluded_text, True)
        ]

    def test_ordered_by_chunk_index(self):
        """
        - Given chunk responses that arrive out of order, as with parallel processing
        - When I merge their decisions
        - Then spans and occurrences are ordered by chunk index
        """
        first = LLMDetailedRedactionResultFormat(
            redactions=[_decision("Joan Brown", reason="first")], excluded=[]
        )
        second = LLMDetailedRedactionResultFormat(
            redactions=[
                _decision("Mary Jones"),
                _decision("Joan Brown", reason="second"),
            ],
            excluded=[],
        )

        redactions, _ = merge_redaction_decisions([(1, second), (0, first)])

        assert [r["text"] for r in redactions] == ["Joan Brown", "Mary Jones"]
        assert [o["reason"] for o in redactions[0]["occurrences"]] == [
            "first",
            "second",
        ]

    def test_chunk_count_counts_distinct_chunks(self):
        """
        - Given a chunk that repeats the same span
        - When I merge its decisions
        - Then each repeat is an occurrence but the chunk is only counted once
        """
        first = LLMDetailedRedactionResultFormat(
            redactions=[_decision("Joan Brown"), _decision("Joan Brown")], excluded=[]
        )
        second = LLMDetailedRedactionResultFormat(
            redactions=[
                _decision("Joan Brown", reason="second"),
            ],
            excluded=[],
        )

        redactions, _ = merge_redaction_decisions([(0, first), (1, second)])

        assert len(redactions[0]["occurrences"]) == 3
        assert redactions[0]["chunk_count"] == 2


class TestLLMTextAnalyserConfig:
    def test_reasoning_effort_default(self):
        assert LLMTextAnalyserConfig(model="gpt-5.6-luna").reasoning_effort is None

    @pytest.mark.parametrize("reasoning_effort", ["minimal", "low", "medium", "high"])
    def test_reasoning_effort(self, reasoning_effort):
        config = LLMTextAnalyserConfig(
            model="gpt-5.6-luna", reasoning_effort=reasoning_effort
        )
        assert config.reasoning_effort == reasoning_effort

    def test_invalid_reasoning_effort(self):
        with pytest.raises(ValidationError):
            LLMTextAnalyserConfig(model="gpt-5.6-luna", reasoning_effort="extreme")


@pytest.mark.parametrize(
    ("model", "reasoning_effort", "expected_kwargs"),
    [
        (
            "gpt-5.6-luna",
            "low",
            {"max_completion_tokens": 1000, "reasoning_effort": "low"},
        ),
        ("gpt-5.6-luna", None, {"max_completion_tokens": 1000}),
    ],
)
@patch.object(LLMTextAnalyser, "__init__", return_value=None)
def test_invoke_chain_sets_reasoning_effort(
    mock_llm_text_analyser_init, model, reasoning_effort, expected_kwargs
):
    """reasoning_effort is only sent for reasoning models, and only when it is set"""
    llm_text_analyser = LLMTextAnalyser()
    llm_text_analyser.config = LLMTextAnalyserConfig(
        model=model, reasoning_effort=reasoning_effort
    )
    llm_text_analyser.llm = Mock()
    api_messages = [{"role": "user", "content": "hello"}]

    llm_text_analyser.invoke_chain(api_messages, LLMRedactionResultFormat, 1000)

    llm_text_analyser.llm.chat.completions.parse.assert_called_once_with(
        model=model,
        messages=api_messages,
        response_format=LLMRedactionResultFormat,
        **expected_kwargs,
    )


class TestInit:
    def test_sets_rate_limits_costs_and_client(self):
        with (
            patch(f"{MODULE}.get_bearer_token_provider") as mock_get_token_provider,
            patch(f"{MODULE}.AzureOpenAI") as mock_azure_openai,
        ):
            llm_text_analyser_config = LLMTextAnalyserConfig(
                model="gpt-5.6-luna",
                token_rate_limit=2000,
            )
            llm_text_analyser = LLMTextAnalyser(llm_text_analyser_config)

        assert llm_text_analyser.config.token_rate_limit == 2000
        assert llm_text_analyser.config.token_encoding_name == "o200k_base"

        assert llm_text_analyser.input_token_cost == pytest.approx(16 * 1e-8)
        assert llm_text_analyser.completion_token_cost == pytest.approx(91 * 1e-8)

        # A provider lets the client renew its own token instead of using one that expires
        client_kwargs = mock_azure_openai.call_args.kwargs
        assert (
            client_kwargs["azure_ad_token_provider"]
            is mock_get_token_provider.return_value
        )
        assert "azure_ad_token" not in client_kwargs

        # Retries are left to _analyse_text_chunk, so they are not multiplied
        assert client_kwargs["max_retries"] == 0

    def test_shares_client_between_analysers(self):
        with (
            patch(f"{MODULE}.get_bearer_token_provider"),
            patch(f"{MODULE}.AzureOpenAI") as mock_azure_openai,
        ):
            first = LLMTextAnalyser(LLMTextAnalyserConfig(model="gpt-5.6-luna"))
            second = LLMTextAnalyser(LLMTextAnalyserConfig(model="gpt-5.6-luna"))

        mock_azure_openai.assert_called_once()
        assert second.llm is first.llm

    def test_shares_limits_with_matching_analysers(self):
        with (
            patch(f"{MODULE}.get_bearer_token_provider"),
            patch(f"{MODULE}.AzureOpenAI"),
        ):
            first = LLMTextAnalyser(LLMTextAnalyserConfig(model="gpt-5.6-luna"))
            second = LLMTextAnalyser(LLMTextAnalyserConfig(model="gpt-5.6-luna"))
            other = LLMTextAnalyser(
                LLMTextAnalyserConfig(model="gpt-5.6-luna", token_rate_limit=2000)
            )

        assert second.request_rate_limiter is first.request_rate_limiter
        assert second.token_rate_limiter is first.token_rate_limiter
        assert other.token_rate_limiter is not first.token_rate_limiter


class TestSetModelDetails:
    @patch.object(LLMTextAnalyser, "__init__", return_value=None)
    def test_sets_details_and_costs(self, mock_llm_text_analyser_init):
        llm_text_analyser = LLMTextAnalyser()
        llm_text_analyser.config = LLMTextAnalyserConfig(
            model="gpt-5.6-luna",
            token_rate_limit=TOKEN_RATE_LIMIT / 10,
            request_rate_limit=REQUEST_RATE_LIMIT / 10,
        )
        llm_text_analyser._set_model_details()

        assert llm_text_analyser.config.token_rate_limit == TOKEN_RATE_LIMIT / 10
        assert llm_text_analyser.config.request_rate_limit == REQUEST_RATE_LIMIT / 10

        assert llm_text_analyser.input_token_cost == pytest.approx(16 * 1e-8)
        assert llm_text_analyser.completion_token_cost == pytest.approx(91 * 1e-8)

    @patch.object(LLMTextAnalyser, "__init__", return_value=None)
    def test_sets_quota_allocation_from_env(
        self, mock_llm_text_analyser_init, monkeypatch
    ):
        monkeypatch.setenv("LLM_QUOTA_ALLOCATION", "0.8")
        llm_text_analyser = LLMTextAnalyser()
        llm_text_analyser.config = LLMTextAnalyserConfig(model="gpt-5.6-luna")

        llm_text_analyser._set_model_details()

        assert llm_text_analyser.config.token_rate_limit == TOKEN_RATE_LIMIT * 0.8
        assert llm_text_analyser.config.request_rate_limit == REQUEST_RATE_LIMIT * 0.8

    @patch.object(LLMTextAnalyser, "__init__", return_value=None)
    def test_quota_allocation_split_between_processes(
        self, mock_llm_text_analyser_init, monkeypatch
    ):
        """Each worker process enforces its own limits, so they share the instance's quota"""
        monkeypatch.setenv("LLM_QUOTA_ALLOCATION", "0.8")
        monkeypatch.setenv("FUNCTIONS_WORKER_PROCESS_COUNT", "4")
        llm_text_analyser = LLMTextAnalyser()
        llm_text_analyser.config = LLMTextAnalyserConfig(model="gpt-5.6-luna")

        llm_text_analyser._set_model_details()

        assert llm_text_analyser.config.token_rate_limit == TOKEN_RATE_LIMIT * 0.2
        assert llm_text_analyser.config.request_rate_limit == REQUEST_RATE_LIMIT * 0.2

    @patch.object(LLMTextAnalyser, "__init__", return_value=None)
    def test_sets_deployment_limits_from_env(
        self, mock_llm_text_analyser_init, monkeypatch
    ):
        # A tenth of the default limits, as for a smaller deployment
        monkeypatch.setenv("LLM_TOKEN_RATE_LIMIT", str(TOKEN_RATE_LIMIT // 10))
        monkeypatch.setenv("LLM_REQUEST_RATE_LIMIT", str(REQUEST_RATE_LIMIT // 10))
        llm_text_analyser = LLMTextAnalyser()
        llm_text_analyser.config = LLMTextAnalyserConfig(
            model="gpt-5.6-luna", request_rate_limit=REQUEST_RATE_LIMIT
        )

        llm_text_analyser._set_model_details()

        # The default is the allocated share, and a configured limit is capped at the maximum
        assert llm_text_analyser.config.token_rate_limit == TOKEN_RATE_LIMIT / 10 * 0.5
        assert llm_text_analyser.config.request_rate_limit == REQUEST_RATE_LIMIT / 10

    @patch.object(LLMTextAnalyser, "__init__", return_value=None)
    def test_caps_token_rate_limit(
        self,
        mock_llm_text_analyser_init,
    ):
        llm_text_analyser = LLMTextAnalyser()
        llm_text_analyser.config = LLMTextAnalyserConfig(
            model="gpt-5.6-luna",
            token_rate_limit=TOKEN_RATE_LIMIT * 3,
            request_rate_limit=REQUEST_RATE_LIMIT / 10,
        )

        llm_text_analyser._set_model_details()

        assert llm_text_analyser.config.token_rate_limit == TOKEN_RATE_LIMIT
        LoggingUtil.log_info.assert_called_with(
            "Token rate limit for model gpt-5.6-luna exceeds maximum. "
            f"Setting to maximum of {TOKEN_RATE_LIMIT} tokens per minute."
        )

    @patch.object(LLMTextAnalyser, "__init__", return_value=None)
    def test_caps_request_rate_limit(
        self,
        mock_llm_text_analyser_init,
    ):
        llm_text_analyser = LLMTextAnalyser()
        llm_text_analyser.config = LLMTextAnalyserConfig(
            model="gpt-5.6-luna",
            token_rate_limit=TOKEN_RATE_LIMIT / 10,
            request_rate_limit=REQUEST_RATE_LIMIT * 2,
        )

        llm_text_analyser._set_model_details()

        assert llm_text_analyser.config.request_rate_limit == REQUEST_RATE_LIMIT
        LoggingUtil.log_info.assert_called_with(
            "Request rate limit for model gpt-5.6-luna exceeds maximum. "
            f"Setting to maximum of {REQUEST_RATE_LIMIT} requests per minute."
        )

    @patch.object(LLMTextAnalyser, "__init__", return_value=None)
    def test_uses_default_for_zero_token_request_rate_limit(
        self,
        mock_llm_text_analyser_init,
    ):
        llm_text_analyser = LLMTextAnalyser()
        llm_text_analyser.config = LLMTextAnalyserConfig(
            model="gpt-5.6-luna",
            token_rate_limit=0,
            request_rate_limit=0,
        )

        llm_text_analyser._set_model_details()

        assert llm_text_analyser.config.token_rate_limit == TOKEN_RATE_LIMIT * 0.5
        assert llm_text_analyser.config.request_rate_limit == REQUEST_RATE_LIMIT * 0.5

    @patch.object(LLMTextAnalyser, "__init__", return_value=None)
    def test_raises_for_invalid_model(
        self,
        mock_llm_text_analyser_init,
    ):
        llm_text_analyser = LLMTextAnalyser()
        llm_text_analyser.config = LLMTextAnalyserConfig(
            model="not-a-real-model",
        )

        with pytest.raises(ValueError) as exc:
            llm_text_analyser._set_model_details()

        assert "Model not-a-real-model is not supported." in str(exc.value)


class TestSetWorkers:
    @patch.object(LLMTextAnalyser, "__init__", return_value=None)
    @patch(f"{MODULE}.os.cpu_count", return_value=8)
    def test_uses_default_max_concurrent_requests(
        self, mock_llm_text_analyser_init, mock_cpu_count
    ):
        llm_text_analyser = LLMTextAnalyser()
        llm_text_analyser.config = LLMTextAnalyserConfig(
            model="gpt-5.6-luna",
        )
        llm_text_analyser._set_workers()

        assert llm_text_analyser.config.max_concurrent_requests == 12

    @patch.object(LLMTextAnalyser, "__init__", return_value=None)
    @patch(f"{MODULE}.os.cpu_count", return_value=8)
    def test_caps_at_max_concurrent_requests_with_excessive_value(
        self, mock_llm_text_analyser_init, mock_cpu_count
    ):
        llm_text_analyser = LLMTextAnalyser()
        llm_text_analyser.config = LLMTextAnalyserConfig(
            model="gpt-5.6-luna",
        )
        llm_text_analyser._set_workers(40)

        assert llm_text_analyser.config.max_concurrent_requests == 12

    @patch.object(LLMTextAnalyser, "__init__", return_value=None)
    @patch(f"{MODULE}.os.cpu_count", return_value=8)
    def test_sets_max_concurrent_requests_to_one_when_zero_cpu_count(
        self, mock_llm_text_analyser_init, mock_cpu_count
    ):
        llm_text_analyser = LLMTextAnalyser()
        llm_text_analyser.config = LLMTextAnalyserConfig(
            model="gpt-5.6-luna",
        )
        llm_text_analyser._set_workers(0)

        assert llm_text_analyser.config.max_concurrent_requests == 1

    @patch.object(LLMTextAnalyser, "__init__", return_value=None)
    @patch(f"{MODULE}.os.cpu_count", return_value=40)
    def test_caps_at_max_concurrent_requests_with_high_cpu_count(
        self, mock_llm_text_analyser_init, mock_cpu_count
    ):
        llm_text_analyser = LLMTextAnalyser()
        llm_text_analyser.config = LLMTextAnalyserConfig(
            model="gpt-5.6-luna",
        )
        llm_text_analyser._set_workers()

        assert llm_text_analyser.config.max_concurrent_requests == 32


@patch(f"{MODULE}.get_encoding")
def test_num_tokens_consumed_with_encoding_error(mock_get_encoding):
    mock_encoding = Mock()
    mock_encoding.encode.side_effect = Exception("Encoding error")
    mock_get_encoding.return_value = mock_encoding

    llm_text_analyser_config = LLMTextAnalyserConfig(
        model="gpt-5.6-luna",
    )
    llm_text_analyser = LLMTextAnalyser(llm_text_analyser_config)
    system_prompt = "This is a system prompt."
    user_prompt = "This is a user prompt."

    num_tokens = llm_text_analyser._num_tokens_consumed(
        llm_text_analyser.create_api_message(system_prompt, user_prompt)
    )
    assert num_tokens == 0


def test_create_api_message():
    llm_text_analyser_config = LLMTextAnalyserConfig(
        model="gpt-5.6-luna",
    )
    llm_text_analyser = LLMTextAnalyser(llm_text_analyser_config)

    system_prompt = "This is a system prompt."
    user_prompt = "This is a user prompt."
    expected_message = [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": user_prompt},
    ]
    actual_message = llm_text_analyser.create_api_message(system_prompt, user_prompt)
    assert actual_message == expected_message


def create_mock_chat_completion(
    redaction_strings=None, prompt_tokens=5, completion_tokens=4
):
    if redaction_strings is None:
        redaction_strings = ["string A", "string B"]
    return MockLLMChatCompletion(
        choices=[
            MockLLMChatCompletionChoice(
                message=MockLLMChatCompletionChoiceMessage(
                    parsed=LLMRedactionResultFormat(redaction_strings=redaction_strings)
                )
            )
        ],
        usage=MockLLMChatCompletionUsage(
            prompt_tokens=prompt_tokens, completion_tokens=completion_tokens
        ),
    )


class TestComputeCosts:
    def test_computes_input_and_completion_costs(self):
        llm_text_analyser_config = LLMTextAnalyserConfig(
            model="gpt-5.6-luna",
        )
        llm_text_analyser = LLMTextAnalyser(llm_text_analyser_config)
        llm_text_analyser.input_token_cost = 1
        llm_text_analyser.completion_token_cost = 2

        mock_chat_completion = create_mock_chat_completion(
            prompt_tokens=10, completion_tokens=15
        )

        llm_text_analyser._compute_costs(mock_chat_completion.usage)

        assert llm_text_analyser.input_token_count == 10
        assert llm_text_analyser.completion_token_count == 15
        assert llm_text_analyser.total_cost == 40

    def test_computes_cached_and_reasoning_tokens(self):
        """
        - Given an LLM usage object that includes cached input and reasoning token details
        - When I call _compute_costs
        - Then the cached and reasoning token counts should be accumulated
        """
        llm_text_analyser = LLMTextAnalyser(LLMTextAnalyserConfig(model="gpt-5.6-luna"))
        llm_text_analyser.input_token_cost = 1
        llm_text_analyser.completion_token_cost = 2
        usage = MockLLMChatCompletionUsage(prompt_tokens=10, completion_tokens=15)
        usage.prompt_tokens_details = Mock(cached_tokens=6, cache_write_tokens=0)
        usage.completion_tokens_details = Mock(reasoning_tokens=9)

        llm_text_analyser._compute_costs(usage)
        llm_text_analyser._compute_costs(usage)

        assert llm_text_analyser.cached_input_token_count == 12
        assert llm_text_analyser.reasoning_token_count == 18


class TestAnalyseTextChunk:
    @patch.object(
        LLMTextAnalyser,
        "create_api_message",
        return_value=[{"role": "system", "content": "system prompt"}],
    )
    @patch.object(LLMTextAnalyser, "_num_tokens_consumed", return_value=10)
    def test_computes_costs_and_uses_request_semaphore_and_rate_limiters(
        self, mock_num_tokens_consumed, mock_create_api_message
    ):
        mock_chat_completion = create_mock_chat_completion()
        redaction_strings = mock_chat_completion.choices[
            0
        ].message.parsed.redaction_strings
        expected_result = (mock_chat_completion, redaction_strings)

        llm_text_analyser_config = LLMTextAnalyserConfig(
            model="gpt-5.6-luna",
        )
        llm_text_analyser = LLMTextAnalyser(llm_text_analyser_config)
        llm_text_analyser.request_semaphore = Mock()
        llm_text_analyser.request_rate_limiter = Mock()
        llm_text_analyser.token_rate_limiter = Mock()
        llm_text_analyser.input_token_cost = 1
        llm_text_analyser.completion_token_cost = 2

        with patch.object(
            LLMTextAnalyser, "invoke_chain", return_value=mock_chat_completion
        ):
            actual_result = llm_text_analyser._analyse_text_chunk(
                system_prompt="system prompt", user_prompt=""
            )

        assert expected_result == actual_result

        assert llm_text_analyser.input_token_count == 5
        assert llm_text_analyser.completion_token_count == 4
        assert llm_text_analyser.total_cost == 13

        llm_text_analyser.request_semaphore.acquire.assert_called_once()
        llm_text_analyser.request_semaphore.release.assert_called_once()

        llm_text_analyser.request_rate_limiter.wait.assert_called_once_with(
            timeout=60.0
        )
        # 10 prompt tokens plus the 4,000 max_tokens
        llm_text_analyser.token_rate_limiter.wait.assert_called_once_with(
            4010, timeout=60.0
        )
        # The 4 completion tokens used are kept and the rest of the allowance refunded
        llm_text_analyser.token_rate_limiter.refund.assert_called_once_with(3996)

    @patch.object(
        LLMTextAnalyser,
        "create_api_message",
        return_value=[{"role": "user", "content": "John Smith lives here"}],
    )
    @patch.object(LLMTextAnalyser, "_num_tokens_consumed", return_value=10)
    def test_content_is_only_audit_logged(
        self, mock_num_tokens_consumed, mock_create_api_message
    ):
        mock_chat_completion = create_mock_chat_completion(
            redaction_strings=["John Smith"]
        )
        llm_text_analyser = LLMTextAnalyser(LLMTextAnalyserConfig(model="gpt-5.6-luna"))
        llm_text_analyser.request_semaphore = Mock()
        llm_text_analyser.request_rate_limiter = Mock()
        llm_text_analyser.token_rate_limiter = Mock()

        with patch.object(
            LLMTextAnalyser, "invoke_chain", return_value=mock_chat_completion
        ):
            llm_text_analyser._analyse_text_chunk(
                system_prompt="system prompt", user_prompt=""
            )

        audit_messages = [c.args[0] for c in LoggingUtil.log_audit.call_args_list]
        info_messages = [c.args[0] for c in LoggingUtil.log_info.call_args_list]
        assert any("John Smith lives here" in message for message in audit_messages)
        assert any("John Smith" in message for message in audit_messages)
        assert not any("John Smith" in message for message in info_messages)

    @patch.object(
        LLMTextAnalyser,
        "create_api_message",
        return_value=[{"role": "system", "content": "system prompt"}],
    )
    @patch.object(LLMTextAnalyser, "_num_tokens_consumed", return_value=10)
    def test_retry_starts_from_config_limit(self, mock_num_tokens, mock_api_message):
        """A truncated first attempt retries at double the configured limit, not 2000"""
        llm_text_analyser_config = LLMTextAnalyserConfig(
            model="gpt-5.6-luna", max_tokens=1500
        )
        truncated = Mock(usage=None)
        successful = MagicMock(usage=None)
        successful.choices[0].message.parsed.redaction_strings = ["string A"]
        with patch.object(
            LLMTextAnalyser,
            "invoke_chain",
            side_effect=[LengthFinishReasonError(completion=truncated), successful],
        ):
            llm_text_analyser = LLMTextAnalyser(llm_text_analyser_config)
            llm_text_analyser._analyse_text_chunk.retry.wait = wait_none()
            llm_text_analyser._analyse_text_chunk.retry.stop = stop_after_attempt(2)

            llm_text_analyser._analyse_text_chunk(
                system_prompt="system prompt", user_prompt=""
            )

            calls = LLMTextAnalyser.invoke_chain.call_args_list
            assert [call.args[-1] for call in calls] == [1500, 3000]

    @patch.object(
        LLMTextAnalyser,
        "create_api_message",
        return_value=[{"role": "system", "content": "system prompt"}],
    )
    @patch.object(LLMTextAnalyser, "_num_tokens_consumed", return_value=10)
    def test_timeout_on_request_semaphore(
        self, mock_num_tokens_consumed, mock_create_api_message
    ):
        llm_text_analyser_config = LLMTextAnalyserConfig(
            model="gpt-5.6-luna",
            request_timeout=1,
        )
        llm_text_analyser = LLMTextAnalyser(llm_text_analyser_config)
        llm_text_analyser.request_semaphore = Mock()
        llm_text_analyser.request_rate_limiter = Mock()
        llm_text_analyser.token_rate_limiter = Mock()

        llm_text_analyser._analyse_text_chunk.retry.wait = wait_none()
        llm_text_analyser._analyse_text_chunk.retry.stop = stop_after_attempt(1)

        llm_text_analyser.request_semaphore.acquire.return_value = False

        result = llm_text_analyser._analyse_text_chunk(
            system_prompt="system prompt", user_prompt="", chunk_id="id0"
        )

        assert result is None  # Timeout occurred, so None is returned

        llm_text_analyser.request_semaphore.acquire.assert_called_once()
        llm_text_analyser.request_semaphore.release.assert_not_called()

        llm_text_analyser.request_rate_limiter.wait.acquire.assert_not_called()
        llm_text_analyser.token_rate_limiter.wait.release.assert_not_called()

        logging_util_calls = LoggingUtil.log_exception.call_args_list
        logging_util_calls_as_string = [str(x) for x in logging_util_calls]
        timeout_error = str(
            TimeoutError(
                "(chunk ID id0) Timeout while waiting for request semaphore to be available."
            )
        )
        assert any(timeout_error in x for x in logging_util_calls_as_string), (
            f"Expected {timeout_error} to be called. Called list was {logging_util_calls}"
        )

    @patch.object(
        LLMTextAnalyser,
        "create_api_message",
        return_value=[{"role": "system", "content": "system prompt"}],
    )
    @patch.object(LLMTextAnalyser, "_num_tokens_consumed", return_value=10)
    def test_no_retry_on_bad_request(self, mock_num_tokens, mock_api_message):
        with patch.object(
            LLMTextAnalyser,
            "invoke_chain",
            side_effect=_status_error(BadRequestError, 400),
        ):
            llm_text_analyser = LLMTextAnalyser(
                LLMTextAnalyserConfig(model="gpt-5.6-luna")
            )
            llm_text_analyser._analyse_text_chunk.retry.wait = wait_none()
            llm_text_analyser._analyse_text_chunk.retry.stop = stop_after_attempt(3)

            with pytest.raises(BadRequestError):
                llm_text_analyser._analyse_text_chunk(
                    system_prompt="system prompt", user_prompt=""
                )

            assert LLMTextAnalyser.invoke_chain.call_count == 1

    @patch.object(
        LLMTextAnalyser,
        "invoke_chain",
        side_effect=Exception("Some LLM invocation error"),
    )
    @patch.object(
        LLMTextAnalyser,
        "create_api_message",
        return_value=[{"role": "system", "content": "system prompt"}],
    )
    @patch.object(LLMTextAnalyser, "_num_tokens_consumed", return_value=10)
    def test_timeout_on_rate_limit(
        self, mock_num_tokens_consumed, mock_create_api_message, mock_invoke_chain
    ):
        llm_text_analyser = LLMTextAnalyser(
            LLMTextAnalyserConfig(model="gpt-5.6-luna", token_timeout=1)
        )
        llm_text_analyser.request_semaphore = Mock()
        llm_text_analyser.request_rate_limiter = Mock()
        llm_text_analyser.token_rate_limiter = Mock()
        llm_text_analyser.token_rate_limiter.wait.side_effect = TimeoutError("too long")

        llm_text_analyser._analyse_text_chunk.retry.wait = wait_none()
        llm_text_analyser._analyse_text_chunk.retry.stop = stop_after_attempt(1)

        result = llm_text_analyser._analyse_text_chunk(
            system_prompt="system prompt", user_prompt=""
        )

        assert result is None  # The timeout is retried, then the chunk is skipped
        llm_text_analyser.token_rate_limiter.wait.assert_called_once_with(
            4010, timeout=1
        )
        llm_text_analyser.token_rate_limiter.refund.assert_not_called()
        mock_invoke_chain.assert_not_called()
        llm_text_analyser.request_semaphore.release.assert_called_once()

    @patch.object(
        LLMTextAnalyser,
        "invoke_chain",
        side_effect=Exception("Some LLM invocation error"),
    )
    @patch.object(
        LLMTextAnalyser,
        "create_api_message",
        return_value=[{"role": "system", "content": "system prompt"}],
    )
    @patch.object(LLMTextAnalyser, "_num_tokens_consumed", return_value=10)
    def test_raises_exception_on_invoke_chain_error(
        self, mock_num_tokens_consumed, mock_create_api_message, mock_invoke_chain
    ):
        llm_text_analyser_config = LLMTextAnalyserConfig(
            model="gpt-5.6-luna",
        )
        llm_text_analyser = LLMTextAnalyser(llm_text_analyser_config)

        llm_text_analyser._analyse_text_chunk.retry.stop = stop_after_attempt(1)

        with pytest.raises(Exception):  # noqa: B017
            llm_text_analyser._analyse_text_chunk(
                system_prompt="system prompt", user_prompt=""
            )
            LoggingUtil.log_exception.assert_called_with(
                "An error occurred while processing the chunk: Some LLM invocation error"
            )

    @patch.object(
        LLMTextAnalyser,
        "create_api_message",
        return_value=[{"role": "system", "content": "system prompt"}],
    )
    @patch.object(LLMTextAnalyser, "_num_tokens_consumed", return_value=10)
    def test_raises_exception_on_length_finish_reason_error(
        self, mock_num_tokens_consumed, mock_create_api_message
    ):
        llm_text_analyser_config = LLMTextAnalyserConfig(
            model="gpt-5.6-luna",
        )
        llm_text_analyser = LLMTextAnalyser(llm_text_analyser_config)

        llm_text_analyser._analyse_text_chunk.retry.stop = stop_after_attempt(1)
        completion = create_mock_chat_completion()

        with (
            pytest.raises(Exception),  # noqa: B017
            patch.object(
                LLMTextAnalyser,
                "invoke_chain",
                side_effect=LengthFinishReasonError(completion=completion),
            ),
        ):
            llm_text_analyser._analyse_text_chunk(
                system_prompt="system prompt", user_prompt=""
            )
            LoggingUtil.log_exception.assert_called_with(
                "An error occurred while processing the chunk: Could not parse content as"
                f"the length limit was reached - {completion.usage}"
            )

    @pytest.mark.parametrize(
        "exception",
        [
            RateLimitError("message", response=MockOpenAIAPIResponse(), body="body"),
            APIConnectionError(request=Mock()),
            _status_error(InternalServerError, 503),
            TimeoutError("Some LLM invocation error"),
            LengthFinishReasonError(completion=create_mock_chat_completion()),
            AttributeError("'str' object has no attribute 'choices'"),
        ],
    )
    @patch.object(
        LLMTextAnalyser,
        "create_api_message",
        return_value=[{"role": "system", "content": "system prompt"}],
    )
    @patch.object(LLMTextAnalyser, "_num_tokens_consumed", return_value=10)
    def test_retries_on_exception(self, mock_num_tokens, mock_api_message, exception):
        mock_chat_completion = create_mock_chat_completion()
        redaction_strings = mock_chat_completion.choices[
            0
        ].message.parsed.redaction_strings

        llm_text_analyser_config = LLMTextAnalyserConfig(
            model="gpt-5.6-luna",
        )
        with patch.object(
            LLMTextAnalyser,
            "invoke_chain",
            side_effect=[
                exception,
                create_mock_chat_completion(["string A", "string B"]),
            ],
        ):
            llm_text_analyser = LLMTextAnalyser(llm_text_analyser_config)

            llm_text_analyser._analyse_text_chunk.retry.wait = wait_none()
            llm_text_analyser._analyse_text_chunk.retry.stop = stop_after_attempt(2)

            actual_result = llm_text_analyser._analyse_text_chunk(
                system_prompt="system prompt",
                user_prompt="",
                max_completion_tokens=1000,
            )

            assert LLMTextAnalyser.invoke_chain.call_count == 2
            assert isinstance(actual_result[0], MockLLMChatCompletion)
            assert actual_result[1] == redaction_strings

            if isinstance(exception, LengthFinishReasonError):
                # Last call should have updated max_completion_tokens to 2000
                assert LLMTextAnalyser.invoke_chain.call_args.args[-1] == 2000

    @patch.object(
        LLMTextAnalyser,
        "create_api_message",
        return_value=[{"role": "system", "content": "system prompt"}],
    )
    @patch.object(LLMTextAnalyser, "_num_tokens_consumed", return_value=10)
    def test_include_rationale(self, mock_num_tokens_consumed, mock_create_api_message):
        """
        - Given an analyser with include_rationale enabled
        - When I analyse a chunk
        - Then the detailed format is requested, the strings are returned, and the
        decisions' reasons are not logged
        """
        completion = create_mock_detailed_chat_completion(
            [_decision("Joan Brown", reason="uninvolved neighbour")],
            [_exclusion("Cllr Raj Patel")],
        )
        llm_text_analyser = LLMTextAnalyser(
            LLMTextAnalyserConfig(model="gpt-5.6-luna", include_rationale=True)
        )
        llm_text_analyser.request_semaphore = Mock()
        llm_text_analyser.request_rate_limiter = Mock()
        llm_text_analyser.token_rate_limiter = Mock()

        with patch.object(
            LLMTextAnalyser, "invoke_chain", return_value=completion
        ) as mock_invoke_chain:
            response, redaction_strings = llm_text_analyser._analyse_text_chunk(
                system_prompt="system prompt", user_prompt=""
            )

        assert mock_invoke_chain.call_args.args[1] is LLMDetailedRedactionResultFormat
        assert response is completion
        assert redaction_strings == ["Joan Brown"]
        logged = " ".join(str(c) for c in LoggingUtil.log_info.call_args_list)
        assert "uninvolved neighbour" not in logged
        assert "Cllr Raj Patel" not in logged


class TestAnalyseText:
    def test_returns_correct_metadata_and_redaction_strings(self):
        llm_text_analyser_config = LLMTextAnalyserConfig(
            model="gpt-5.6-luna",
        )
        llm_text_analyser = LLMTextAnalyser(llm_text_analyser_config)
        llm_text_analyser.request_semaphore = Mock()
        llm_text_analyser.request_rate_limiter = Mock()
        llm_text_analyser.token_rate_limiter = Mock()
        llm_text_analyser.input_token_cost = 1
        llm_text_analyser.completion_token_cost = 2

        results = [
            (create_mock_chat_completion(["string A"]), ["string A"]),
            (create_mock_chat_completion(["string B"]), ["string B"]),
        ]
        results_iter = iter(results)

        def side_effect(*args, **kwargs):
            result = next(results_iter)
            llm_text_analyser._compute_costs(result[0].usage)
            return result

        with patch.object(
            LLMTextAnalyser, "_analyse_text_chunk"
        ) as mock_analyse_text_chunk:
            mock_analyse_text_chunk.side_effect = side_effect
            actual_result = llm_text_analyser.analyse_text(
                system_prompt="system prompt",
                text_chunks=["redaction string A", "redaction string B"],
            )

        assert actual_result.metadata == LLMTextRedactionResult.LLMResultMetadata(
            request_count=2,
            input_token_count=10,
            completion_token_count=8,
            total_token_count=18,
            total_cost=26.0,
        )

        # Output may be unordered due to parallel execution
        assert set(actual_result.redaction_strings) == {"string A", "string B"}

        assert llm_text_analyser.input_token_count == 10
        assert llm_text_analyser.completion_token_count == 8
        assert llm_text_analyser.total_cost == 26.0

    def test_include_rationale_merges_decisions(self):
        """
        - Given an analyser with include_rationale enabled
        - When I analyse two chunks that both redact the same span
        - Then the result has one merged decision for it alongside the strings
        """
        llm_text_analyser = LLMTextAnalyser(
            LLMTextAnalyserConfig(model="gpt-5.6-luna", include_rationale=True)
        )
        results = iter(
            [
                (
                    create_mock_detailed_chat_completion([_decision("Joan Brown")]),
                    ["Joan Brown"],
                ),
                (
                    create_mock_detailed_chat_completion(
                        [_decision("Joan Brown", confidence="low")],
                        [_exclusion("Cllr Raj Patel")],
                    ),
                    ["Joan Brown"],
                ),
            ]
        )

        with patch.object(
            LLMTextAnalyser,
            "_analyse_text_chunk",
            side_effect=lambda *args, **kwargs: next(results),
        ):
            actual_result = llm_text_analyser.analyse_text(
                system_prompt="system prompt", text_chunks=["chunk A", "chunk B"]
            )

        assert actual_result.redaction_strings == ("Joan Brown",)
        assert [d["text"] for d in actual_result.redaction_decisions] == ["Joan Brown"]
        assert actual_result.redaction_decisions[0]["confidence"] == "high"
        assert actual_result.redaction_decisions[0]["chunk_count"] == 2
        assert [d["text"] for d in actual_result.excluded_decisions] == [
            "Cllr Raj Patel"
        ]

    def test_no_rationale_has_no_decisions(self):
        llm_text_analyser = LLMTextAnalyser(LLMTextAnalyserConfig(model="gpt-5.6-luna"))

        with patch.object(
            LLMTextAnalyser,
            "_analyse_text_chunk",
            return_value=(create_mock_chat_completion(["string A"]), ["string A"]),
        ):
            actual_result = llm_text_analyser.analyse_text(
                system_prompt="system prompt", text_chunks=["chunk A"]
            )

        assert actual_result.redaction_decisions == ()
        assert actual_result.excluded_decisions == ()

    @patch.object(
        LLMTextAnalyser, "analyse_text", LLMTextAnalyser.analyse_text.__wrapped__
    )
    def test_include_rationale_traces_chunks(self):
        """
        - Given an analyser with include_rationale enabled processing chunks in parallel
        - When each chunk returns a different decision
        - Then each occurrence carries the index of the chunk it came from, whose
          stable ID is in the chunk summaries
        """
        llm_text_analyser = LLMTextAnalyser(
            LLMTextAnalyserConfig(
                model="gpt-5.6-luna", include_rationale=True, max_concurrent_requests=4
            )
        )
        results = {
            "chunk A": (
                create_mock_detailed_chat_completion([_decision("Joan Brown")]),
                ["Joan Brown"],
            ),
            "chunk B": (
                create_mock_detailed_chat_completion([_decision("Mary Jones")]),
                ["Mary Jones"],
            ),
        }

        with patch.object(
            LLMTextAnalyser,
            "_analyse_text_chunk",
            side_effect=lambda system_prompt, user_prompt, chunk_id=None: results[
                user_prompt
            ],
        ):
            actual_result = llm_text_analyser.analyse_text(
                system_prompt="system prompt", text_chunks=["chunk A", "chunk B"]
            )

        sources = {
            d["text"]: [o["chunk_index"] for o in d["occurrences"]]
            for d in actual_result.redaction_decisions
        }
        assert sources == {"Joan Brown": [0], "Mary Jones": [1]}
        assert [s["chunk_id"] for s in actual_result.chunk_summaries] == [
            get_chunk_id("chunk A"),
            get_chunk_id("chunk B"),
        ]

    @patch.object(
        LLMTextAnalyser, "analyse_text", LLMTextAnalyser.analyse_text.__wrapped__
    )
    def test_check_pool_size(self):
        llm_text_analyser_config = LLMTextAnalyserConfig(
            model="gpt-5.6-luna", max_concurrent_requests=4
        )
        llm_text_analyser = LLMTextAnalyser(llm_text_analyser_config)

        with (
            patch.object(
                ThreadPoolExecutor, "submit", return_value=None
            ) as mock_executor_submit,
            patch(f"{MODULE}.as_completed", return_value=[]),
            patch.object(
                ThreadPoolExecutor, "__init__", return_value=None
            ) as mock_executor_init,
            patch.object(
                ThreadPoolExecutor, "__exit__", return_value=None
            ) as mock_executor_exit,
        ):
            llm_text_analyser.analyse_text(
                system_prompt="system prompt",
                text_chunks=["redaction string A", "redaction string B"] * 20,
            )

        mock_executor_init.assert_called_once_with(max_workers=4)
        assert mock_executor_submit.call_count == 40
        mock_executor_exit.assert_called_once()

    @patch.object(
        LLMTextAnalyser, "analyse_text", LLMTextAnalyser.analyse_text.__wrapped__
    )
    @patch(f"{MODULE}.os.cpu_count", return_value=8)
    def test_override_pool_size(self, mock_cpu_count):
        llm_text_analyser_config = LLMTextAnalyserConfig(
            model="gpt-5.6-luna", max_concurrent_requests=4
        )
        llm_text_analyser = LLMTextAnalyser(llm_text_analyser_config)

        # Override to test that the value is respected
        llm_text_analyser.config.max_concurrent_requests = 40

        with (
            patch.object(
                ThreadPoolExecutor, "submit", return_value=None
            ) as mock_executor_submit,
            patch(f"{MODULE}.as_completed", return_value=[]),
            patch.object(
                ThreadPoolExecutor, "__init__", return_value=None
            ) as mock_executor_init,
            patch.object(
                ThreadPoolExecutor, "__exit__", return_value=None
            ) as mock_executor_exit,
        ):
            llm_text_analyser.analyse_text(
                system_prompt="system prompt",
                text_chunks=["redaction string A", "redaction string B"] * 20,
            )

        max_workers = min(32, (os.cpu_count() or 1) + 4)
        assert llm_text_analyser.config.max_concurrent_requests == max_workers

        mock_executor_init.assert_called_once_with(max_workers=max_workers)
        assert mock_executor_submit.call_count == 40
        mock_executor_exit.assert_called_once()

    @patch(f"{MODULE}.get_encoding")
    @patch("time.sleep", return_value=None)
    def test_stops_if_budget_exceeded(self, mock_time_sleep, mock_get_encoding):
        llm_text_analyser_config = LLMTextAnalyserConfig(
            model="gpt-5.6-luna",
            budget=12.0,
        )
        llm_text_analyser = LLMTextAnalyser(llm_text_analyser_config)
        llm_text_analyser.input_token_cost = 1
        llm_text_analyser.completion_token_cost = 2

        with patch.object(LLMTextAnalyser, "invoke_chain") as mock_invoke_chain:
            mock_invoke_chain.side_effect = [
                create_mock_chat_completion(["string A"]),
                create_mock_chat_completion(["string B"]),
            ]
            actual_result = llm_text_analyser.analyse_text(
                system_prompt="system prompt",
                text_chunks=["redaction string A", "redaction string B"],
            )

        # Only first call processed
        assert (actual_result.redaction_strings == ("string A",)) or (
            actual_result.redaction_strings == ("string B",)
        )

    @patch(f"{MODULE}.get_encoding")
    def test_sequential_processing_on_single_chunk(self, mock_get_encoding):
        """When there is only 1 chunk, max_workers=1 and processing is sequential
        (no ThreadPoolExecutor)"""
        llm_text_analyser_config = LLMTextAnalyserConfig(
            model="gpt-5.6-luna",
        )
        llm_text_analyser = LLMTextAnalyser(llm_text_analyser_config)
        llm_text_analyser.request_semaphore = Mock()
        llm_text_analyser.request_rate_limiter = Mock()
        llm_text_analyser.token_rate_limiter = Mock()
        llm_text_analyser.input_token_cost = 1
        llm_text_analyser.completion_token_cost = 2

        with (
            patch.object(LLMTextAnalyser, "invoke_chain") as mock_invoke_chain,
            patch.object(
                ThreadPoolExecutor, "__init__", return_value=None
            ) as mock_executor_init,
        ):
            mock_invoke_chain.return_value = create_mock_chat_completion(["string A"])
            actual_result = llm_text_analyser.analyse_text(
                system_prompt="system prompt",
                text_chunks=["single chunk"],
            )

        # Should not have created a ThreadPoolExecutor
        mock_executor_init.assert_not_called()

        assert actual_result.redaction_strings == ("string A",)
        assert actual_result.metadata.request_count == 1

    @patch(f"{MODULE}.get_encoding")
    def test_sequential_failed_chunk_counted(self, mock_get_encoding):
        """
        - Given a chunk whose analysis returns no result after all retries
        - When analyse_text processes chunks sequentially
        - Then processing should continue and the failure should be counted in metadata
        """
        llm_text_analyser = LLMTextAnalyser(
            LLMTextAnalyserConfig(model="gpt-5.6-luna", max_concurrent_requests=1)
        )

        with patch.object(
            LLMTextAnalyser,
            "_analyse_text_chunk",
            side_effect=[
                None,
                (create_mock_chat_completion(["string B"]), ["string B"]),
            ],
        ):
            actual_result = llm_text_analyser.analyse_text(
                system_prompt="system prompt",
                text_chunks=["chunk A", "chunk B"],
            )

        assert actual_result.redaction_strings == ("string B",)
        assert actual_result.metadata.request_count == 2
        assert actual_result.metadata.failed_chunk_count == 1

    @patch.object(
        LLMTextAnalyser, "analyse_text", LLMTextAnalyser.analyse_text.__wrapped__
    )
    def test_parallel_failed_chunk_counted(self):
        """
        - Given a chunk whose analysis returns no result after all retries
        - When analyse_text processes chunks in parallel
        - Then the failure should be counted in metadata
        """
        llm_text_analyser = LLMTextAnalyser(
            LLMTextAnalyserConfig(model="gpt-5.6-luna", max_concurrent_requests=4)
        )
        results = {
            "chunk A": None,
            "chunk B": (create_mock_chat_completion(["string B"]), ["string B"]),
        }

        with patch.object(
            LLMTextAnalyser,
            "_analyse_text_chunk",
            side_effect=lambda system_prompt, user_prompt, chunk_id=None: results[
                user_prompt
            ],
        ):
            actual_result = llm_text_analyser.analyse_text(
                system_prompt="system prompt",
                text_chunks=["chunk A", "chunk B"],
            )

        assert actual_result.redaction_strings == ("string B",)
        assert actual_result.metadata.failed_chunk_count == 1

    @patch.object(
        LLMTextAnalyser, "analyse_text", LLMTextAnalyser.analyse_text.__wrapped__
    )
    def test_max_workers_limited_by_chunk_count(self):
        """max_workers should be min(max_concurrent_requests, chunk_count)"""
        llm_text_analyser_config = LLMTextAnalyserConfig(
            model="gpt-5.6-luna", max_concurrent_requests=10
        )
        llm_text_analyser = LLMTextAnalyser(llm_text_analyser_config)

        with (
            patch.object(
                ThreadPoolExecutor, "submit", return_value=None
            ) as mock_executor_submit,
            patch(f"{MODULE}.as_completed", return_value=[]),
            patch.object(
                ThreadPoolExecutor, "__init__", return_value=None
            ) as mock_executor_init,
            patch.object(
                ThreadPoolExecutor, "__exit__", return_value=None
            ) as mock_executor_exit,
        ):
            llm_text_analyser.analyse_text(
                system_prompt="system prompt",
                text_chunks=["chunk A", "chunk B", "chunk C"],  # 3 chunks < 10 workers
            )

        # max_workers should be 3 (chunk count), not 10 (max_concurrent_requests)
        mock_executor_init.assert_called_once_with(max_workers=3)
        assert mock_executor_submit.call_count == 3
        mock_executor_exit.assert_called_once()

    @patch(f"{MODULE}.get_encoding")
    def test_sequential_budget_exceeded(self, mock_get_encoding):
        """Budget check in sequential path should stop processing after budget is exceeded"""
        llm_text_analyser_config = LLMTextAnalyserConfig(
            model="gpt-5.6-luna",
            budget=12.0,
            max_concurrent_requests=1,
        )
        llm_text_analyser = LLMTextAnalyser(llm_text_analyser_config)
        llm_text_analyser.input_token_cost = 1
        llm_text_analyser.completion_token_cost = 2

        with patch.object(LLMTextAnalyser, "invoke_chain") as mock_invoke_chain:
            mock_invoke_chain.side_effect = [
                create_mock_chat_completion(["string A"]),
                create_mock_chat_completion(["string B"]),
                create_mock_chat_completion(["string C"]),
            ]
            actual_result = llm_text_analyser.analyse_text(
                system_prompt="system prompt",
                text_chunks=["chunk A", "chunk B", "chunk C"],
            )

        # Budget of 12 is exceeded after first call (cost = 13), so only 1 chunk processed
        assert actual_result.redaction_strings == ("string A",)
        assert mock_invoke_chain.call_count == 1

    @patch("time.sleep", return_value=None)
    def test_budget_exceeded_chunks_skipped(
        self,
        mock_time_sleep,
    ):
        """
        - Given a budget that is exceeded after the first chunk
        - When analyse_text processes chunks sequentially
        - Then the unprocessed chunks are summarised as skipped
        """
        llm_text_analyser = LLMTextAnalyser(
            LLMTextAnalyserConfig(
                model="gpt-5.6-luna", budget=1.0, max_concurrent_requests=1
            )
        )

        def side_effect(system_prompt, user_prompt, chunk_id=None):
            llm_text_analyser.total_cost = 2.0
            return create_mock_chat_completion(["string A"]), ["string A"]

        with patch.object(
            LLMTextAnalyser, "_analyse_text_chunk", side_effect=side_effect
        ):
            actual_result = llm_text_analyser.analyse_text(
                system_prompt="system prompt",
                text_chunks=["chunk A", "chunk B"],
            )

        assert [s["status"] for s in actual_result.chunk_summaries] == ["ok", "skipped"]


class TestCheckBudget:
    def test_raises_when_budget_exceeded(self):
        llm_text_analyser_config = LLMTextAnalyserConfig(
            model="gpt-5.6-luna",
            budget=10.0,
        )
        llm_text_analyser = LLMTextAnalyser(llm_text_analyser_config)
        llm_text_analyser.total_cost = 10.0

        with pytest.raises(RuntimeError, match="Budget of £10.00 exceeded"):
            llm_text_analyser._check_budget()

    def test_no_raise_when_under_budget(self):
        llm_text_analyser_config = LLMTextAnalyserConfig(
            model="gpt-5.6-luna",
            budget=10.0,
        )
        llm_text_analyser = LLMTextAnalyser(llm_text_analyser_config)
        llm_text_analyser.total_cost = 5.0

        # Should not raise
        llm_text_analyser._check_budget()

    def test_no_raise_when_no_budget_set(self):
        llm_text_analyser_config = LLMTextAnalyserConfig(
            model="gpt-5.6-luna",
        )
        llm_text_analyser = LLMTextAnalyser(llm_text_analyser_config)
        llm_text_analyser.total_cost = 99999.0

        # Should not raise when no budget configured
        llm_text_analyser._check_budget()
